//! Durable job admission and binding; scheduling and execution remain driven by the same Runtime.
pub mod background;
pub use background::{BackgroundRemoteChildRecord, BackgroundTaskRecord};
pub mod schedule;
pub mod signal;

pub use schedule::*;
pub use signal::{
    SignalAck, SignalRecord, SignalRequest, SignalStatus, ThreadInboxItem, ThreadInboxStatus,
};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Row, SqliteConnection};

use crate::{DefinitionKind, DefinitionRef, Error, Result};

/// Complete, immutable request for a job.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct TaskSpec {
    pub request_id: String,
    pub target: DefinitionRef,
    pub input: Value,
    pub due_at: DateTime<Utc>,
}

/// Job state before binding to a run; once bound, status is governed by the run itself.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EnqueueState {
    Queued,
    Blocked,
    Cancelled,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct TaskRecord {
    pub id: String,
    pub spec: TaskSpec,
    pub run_id: Option<crate::RunId>,
    pub enqueue_state: Option<EnqueueState>,
    pub error: Option<String>,
    pub created_at: String,
}

impl TaskSpec {
    pub fn new(
        request_id: impl Into<String>,
        target: DefinitionRef,
        input: Value,
        due_at: DateTime<Utc>,
    ) -> Self {
        Self {
            request_id: request_id.into(),
            target,
            input,
            due_at,
        }
    }

    pub fn with_due_at(mut self, due_at: DateTime<Utc>) -> Self {
        self.due_at = due_at;
        self
    }

    pub fn with_input(mut self, input: Value) -> Self {
        self.input = input;
        self
    }

    fn validate(&self) -> Result<()> {
        if self.request_id.is_empty() || self.target.id.is_empty() || self.target.version.is_empty()
        {
            return Err(Error::Invalid(
                "task request and target version cannot be empty".into(),
            ));
        }
        if !matches!(
            self.target.kind,
            DefinitionKind::Agent | DefinitionKind::Workflow
        ) {
            return Err(Error::Invalid(
                "task target must be an agent or workflow".into(),
            ));
        }
        if self.target.kind == DefinitionKind::Agent && !self.input.is_string() {
            return Err(Error::Invalid("agent input must be a string".into()));
        }
        if self.target.kind == DefinitionKind::Agent && self.target.version.starts_with("preview-")
        {
            return Err(Error::Invalid(
                "preview version must be run through preview entry".into(),
            ));
        }
        Ok(())
    }
}

/// Executed inside SDK migration transactions; tables must not be created ad hoc at runtime.
pub(crate) const TASKS_DDL: &[&str] = &[
    "CREATE TABLE tasks (id TEXT PRIMARY KEY, request_id TEXT NOT NULL UNIQUE, spec TEXT NOT NULL, due_at_s INTEGER NOT NULL, due_at_ns INTEGER NOT NULL, run_id TEXT UNIQUE REFERENCES runs(id), enqueue_state TEXT, error TEXT, created_at TEXT NOT NULL, CHECK ((run_id IS NULL AND enqueue_state IS NOT NULL AND enqueue_state IN ('queued','blocked','cancelled')) OR (run_id IS NOT NULL AND enqueue_state IS NULL)))",
    "CREATE INDEX tasks_due ON tasks(enqueue_state,due_at_s,due_at_ns,id)",
];

fn from_row(row: &sqlx::sqlite::SqliteRow) -> Result<TaskRecord> {
    let state: Option<&str> = row.get("enqueue_state");
    let enqueue_state = match state {
        Some("queued") => Some(EnqueueState::Queued),
        Some("blocked") => Some(EnqueueState::Blocked),
        Some("cancelled") => Some(EnqueueState::Cancelled),
        None => None,
        Some(_) => return Err(Error::Internal("invalid task state".into())),
    };
    Ok(TaskRecord {
        id: row.get("id"),
        spec: crate::runtime::decode(row.get("spec"))?,
        run_id: row.get("run_id"),
        enqueue_state,
        error: row.get("error"),
        created_at: row.get("created_at"),
    })
}

/// Callers must hold the write gate and transaction. Identical requests return the existing job; conflicts never overwrite.
pub(crate) async fn enqueue_in_tx(
    db: &mut SqliteConnection,
    spec: &TaskSpec,
) -> Result<TaskRecord> {
    spec.validate()?;
    if let Some(row) = sqlx::query("SELECT * FROM tasks WHERE request_id=?")
        .bind(&spec.request_id)
        .fetch_optional(&mut *db)
        .await?
    {
        let task = from_row(&row)?;
        return if task.spec == *spec {
            Ok(task)
        } else {
            Err(Error::Conflict(
                "request_id is already used for a different task".into(),
            ))
        };
    }
    if sqlx::query("SELECT id FROM runs WHERE request_id=?")
        .bind(&spec.request_id)
        .fetch_optional(&mut *db)
        .await?
        .is_some()
    {
        return Err(Error::Conflict(
            "request_id is already used for another run".into(),
        ));
    }
    if sqlx::query("SELECT request_id FROM judge_reservations WHERE request_id=?")
        .bind(&spec.request_id)
        .fetch_optional(&mut *db)
        .await?
        .is_some()
    {
        return Err(Error::Conflict(
            "request_id is already reserved by evaluation".into(),
        ));
    }
    let data = crate::runtime::encode(spec)?;
    sqlx::query("INSERT OR IGNORE INTO tasks(id,request_id,spec,due_at_s,due_at_ns,enqueue_state,created_at) VALUES(?,?,?,?,?,'queued',?)")
        .bind(crate::runtime::typed_id(crate::runtime::IdKind::Task)).bind(&spec.request_id).bind(data)
        .bind(spec.due_at.timestamp()).bind(i64::from(spec.due_at.timestamp_subsec_nanos())).bind(crate::runtime::now())
        .execute(&mut *db).await?;
    let row = sqlx::query("SELECT * FROM tasks WHERE request_id=?")
        .bind(&spec.request_id)
        .fetch_one(&mut *db)
        .await?;
    let task = from_row(&row)?;
    if task.spec != *spec {
        return Err(Error::Conflict(
            "request_id is already used for a different task".into(),
        ));
    }
    Ok(task)
}

pub(crate) async fn get(db: &mut SqliteConnection, id: &str) -> Result<Option<TaskRecord>> {
    sqlx::query("SELECT * FROM tasks WHERE id=?")
        .bind(id)
        .fetch_optional(db)
        .await?
        .as_ref()
        .map(from_row)
        .transpose()
}

/// Returns only due, admissible jobs; blocked jobs must be explicitly re-queued.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) async fn due(
    db: &mut SqliteConnection,
    now: DateTime<Utc>,
    limit: u32,
) -> Result<Vec<TaskRecord>> {
    let rows = sqlx::query("SELECT * FROM tasks WHERE enqueue_state='queued' AND (due_at_s<? OR (due_at_s=? AND due_at_ns<=?)) ORDER BY due_at_s,due_at_ns,id LIMIT ?")
        .bind(now.timestamp()).bind(now.timestamp()).bind(i64::from(now.timestamp_subsec_nanos())).bind(i64::from(limit)).fetch_all(db).await?;
    rows.iter().map(from_row).collect()
}

async fn due_excluding(
    db: &mut SqliteConnection,
    now: DateTime<Utc>,
    limit: u32,
    in_flight: &std::sync::Mutex<std::collections::HashSet<String>>,
) -> Result<Vec<TaskRecord>> {
    let in_flight_len = in_flight.lock().map(|g| g.len()).unwrap_or(0);
    let fetch_limit = i64::from(limit).saturating_add(i64::try_from(in_flight_len).unwrap_or(0));
    let rows = sqlx::query("SELECT * FROM tasks WHERE enqueue_state='queued' AND (due_at_s<? OR (due_at_s=? AND due_at_ns<=?)) ORDER BY due_at_s,due_at_ns,id LIMIT ?")
        .bind(now.timestamp())
        .bind(now.timestamp())
        .bind(i64::from(now.timestamp_subsec_nanos()))
        .bind(fetch_limit)
        .fetch_all(db)
        .await?;
    let parsed: Vec<TaskRecord> = rows.iter().map(from_row).collect::<Result<_>>()?;
    let guard = in_flight.lock().unwrap();
    Ok(parsed
        .into_iter()
        .filter(|task| !guard.contains(&task.id))
        .take(limit as usize)
        .collect())
}

/// Called in the same transaction as Run creation and its initial snapshot; callers must verify the Run's request identity first.
pub(crate) async fn bind_in_tx(
    db: &mut SqliteConnection,
    task_id: &str,
    run_id: &crate::RunId,
) -> Result<TaskRecord> {
    let task = get(&mut *db, task_id)
        .await?
        .ok_or_else(|| Error::NotFound("task does not exist".into()))?;
    if let Some(existing) = &task.run_id {
        return if existing == run_id {
            Ok(task)
        } else {
            Err(Error::Conflict(
                "task is already bound to another run".into(),
            ))
        };
    }
    if task.enqueue_state != Some(EnqueueState::Queued) {
        return Err(Error::Conflict("task cannot be admitted".into()));
    }
    let run = sqlx::query("SELECT request_id FROM runs WHERE id=?")
        .bind(run_id)
        .fetch_optional(&mut *db)
        .await?
        .ok_or_else(|| Error::NotFound("run does not exist".into()))?;
    if run.get::<&str, _>(0) != task.spec.request_id {
        return Err(Error::Conflict(
            "task and run request identity mismatch".into(),
        ));
    }
    sqlx::query("UPDATE tasks SET run_id=?,enqueue_state=NULL,error=NULL WHERE id=? AND enqueue_state='queued'")
        .bind(run_id).bind(task_id).execute(&mut *db).await?;
    get(db, task_id)
        .await?
        .ok_or_else(|| Error::Internal("task does not exist after binding".into()))
}

/// Cancels only jobs not yet bound to a run; bound jobs must have `StopIntent` written by the SDK in the same transaction.
pub(crate) async fn cancel_unbound_in_tx(
    db: &mut SqliteConnection,
    task_id: &str,
) -> Result<TaskRecord> {
    let task = get(&mut *db, task_id)
        .await?
        .ok_or_else(|| Error::NotFound("task does not exist".into()))?;
    if task.run_id.is_some() {
        return Err(Error::Conflict(
            "task bound to a run must stop the run".into(),
        ));
    }
    sqlx::query(
        "UPDATE tasks SET enqueue_state='cancelled',error=NULL WHERE id=? AND run_id IS NULL",
    )
    .bind(task_id)
    .execute(&mut *db)
    .await?;
    get(db, task_id)
        .await?
        .ok_or_else(|| Error::Internal("task does not exist after cancellation".into()))
}

/// Max due jobs or timed waits processed per wakeup.
const DUE_BATCH: u32 = 64;
/// Fallback polling interval when no deadline is known; missed notifications self-heal within this bound.
const IDLE_RECHECK: std::time::Duration = std::time::Duration::from_secs(30);

/// Due timed waits: indexed by numeric deadline and creation order, in bounded batches.
async fn due_timers(
    db: &mut SqliteConnection,
    now: DateTime<Utc>,
    limit: u32,
) -> Result<Vec<String>> {
    let pending = crate::runtime::encode(&crate::suspension::WaitStatus::Pending)?;
    Ok(sqlx::query_scalar("SELECT id FROM waits WHERE status=? AND wake_at_s IS NOT NULL AND (wake_at_s<? OR (wake_at_s=? AND wake_at_ns<=?)) ORDER BY wake_at_s,wake_at_ns,created_seq LIMIT ?")
        .bind(pending).bind(now.timestamp()).bind(now.timestamp()).bind(i64::from(now.timestamp_subsec_nanos())).bind(i64::from(limit))
        .fetch_all(db).await?)
}

struct InFlightGuard<T: Eq + std::hash::Hash> {
    set: std::sync::Arc<std::sync::Mutex<std::collections::HashSet<T>>>,
    id: T,
    sched: std::sync::Arc<tokio::sync::Notify>,
}

impl<T: Eq + std::hash::Hash> Drop for InFlightGuard<T> {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.set.lock() {
            guard.remove(&self.id);
        }
        self.sched.notify_one();
    }
}

/// Nearest future deadline (queued job, timed wait, active schedule, or ready thread inbox) for precise sleeping.
async fn next_deadline(
    db: &mut SqliteConnection,
    in_flight_tasks: &std::sync::Mutex<std::collections::HashSet<String>>,
    in_flight_inbox: &std::sync::Mutex<std::collections::HashSet<crate::ThreadId>>,
    check_timers: bool,
    check_schedules: bool,
    check_tasks: bool,
    check_inbox: bool,
) -> Result<Option<DateTime<Utc>>> {
    if check_inbox
        && !signal::due_inbox_threads(&mut *db, 1, in_flight_inbox)
            .await?
            .is_empty()
    {
        return Ok(Some(Utc::now()));
    }
    let task = if check_tasks {
        let in_flight_len = in_flight_tasks.lock().map(|g| g.len()).unwrap_or(0);
        let task_rows: Vec<(String, i64, i64)> = sqlx::query_as(
            "SELECT id,due_at_s,due_at_ns FROM tasks WHERE enqueue_state='queued' ORDER BY due_at_s,due_at_ns,id LIMIT ?",
        )
        .bind(1_i64.saturating_add(i64::try_from(in_flight_len).unwrap_or(0)))
        .fetch_all(&mut *db)
        .await?;
        let guard = in_flight_tasks.lock().unwrap();
        task_rows
            .into_iter()
            .find(|(id, _, _)| !guard.contains(id))
            .map(|(_, s, ns)| (s, ns))
    } else {
        None
    };
    let timer = if check_timers {
        let pending = crate::runtime::encode(&crate::suspension::WaitStatus::Pending)?;
        sqlx::query_as::<_, (i64, i64)>(
            "SELECT wake_at_s,wake_at_ns FROM waits WHERE status=? AND wake_at_s IS NOT NULL ORDER BY wake_at_s,wake_at_ns LIMIT 1",
        )
        .bind(pending)
        .fetch_optional(&mut *db)
        .await?
    } else {
        None
    };
    let sched = if check_schedules {
        schedule::next_schedule_deadline(&mut *db).await?
    } else {
        None
    };
    Ok([task, timer, sched]
        .into_iter()
        .flatten()
        .min()
        .and_then(|(s, ns)| DateTime::from_timestamp(s, u32::try_from(ns).ok()?)))
}

/// Keeps the dispatcher alive when one lookup fails: the error is logged, the work stays queued,
/// and the next wake-up retries it.
fn or_logged<T: Default, E: std::fmt::Display>(result: std::result::Result<T, E>, what: &str) -> T {
    match result {
        Ok(value) => value,
        Err(error) => {
            tracing::warn!(error = %error, "{what} failed");
            T::default()
        }
    }
}

/// Starts the Runtime-tracked dispatcher; holds only a weak reference while waiting to avoid retaining the workspace lock.
pub(crate) fn start_dispatcher(runtime: &crate::Runtime) -> Result<()> {
    use std::sync::atomic::Ordering;
    let weak = std::sync::Arc::downgrade(&runtime.inner);
    let shutdown = runtime.inner.shutdown.clone();
    let pool = runtime.inner.pool.clone();
    let sched = runtime.inner.sched.clone();
    let in_flight_tasks =
        std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));
    let in_flight_inbox =
        std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));
    runtime.spawn_tracked(async move {
        loop {
            if weak.strong_count() == 0 || shutdown.is_cancelled() {
                break;
            }
            if let Some(inner) = weak.upgrade()
                && inner.has_background.load(Ordering::Acquire) {
                let runtime = crate::Runtime { inner };
                match runtime.process_background_results().await {
                    Ok(count) if count == DUE_BATCH as usize => continue,
                    Err(error) => tracing::warn!(error = %error, "background processing deferred"),
                    _ => {},
                }
            }
            let Some(flags_inner) = weak.upgrade() else {
                break;
            };
            let check_timers = flags_inner.has_timers.load(Ordering::Acquire);
            let check_schedules = flags_inner.has_schedules.load(Ordering::Acquire);
            let check_tasks = flags_inner.has_tasks.load(Ordering::Acquire);
            let check_inbox = flags_inner.has_inbox.load(Ordering::Acquire);
            drop(flags_inner);

            let (timers, schedules, mut tasks, inbox_threads) =
                if check_timers || check_schedules || check_tasks || check_inbox {
                    match pool.acquire().await {
                        Ok(mut db) => {
                            let now = Utc::now();
                            let timers = if check_timers {
                                or_logged(
                                    due_timers(&mut db, now, DUE_BATCH).await,
                                    "due timer lookup",
                                )
                            } else {
                                Vec::new()
                            };
                            let schedules = if check_schedules {
                                or_logged(
                                    schedule::due_schedules(&mut db, now, DUE_BATCH).await,
                                    "due schedule lookup",
                                )
                            } else {
                                Vec::new()
                            };
                            let tasks = if check_tasks {
                                or_logged(
                                    due_excluding(&mut db, now, DUE_BATCH, &in_flight_tasks)
                                        .await,
                                    "due task lookup",
                                )
                            } else {
                                Vec::new()
                            };
                            let inbox_threads = if check_inbox {
                                or_logged(
                                    signal::due_inbox_threads(&mut db, DUE_BATCH, &in_flight_inbox)
                                        .await,
                                    "due inbox lookup",
                                )
                            } else {
                                Vec::new()
                            };
                            (timers, schedules, tasks, inbox_threads)
                        }
                        Err(error) => {
                            tracing::warn!(error = %error, "dispatcher cannot reach the database");
                            (Vec::new(), Vec::new(), Vec::new(), Vec::new())
                        }
                    }
                } else {
                    (Vec::new(), Vec::new(), Vec::new(), Vec::new())
                };

            // 1. Consume due workflow timers first so slow task embeddings never block timer wakeups.
            for id in &timers {
                if shutdown.is_cancelled() {
                    break;
                }
                let Some(inner) = weak.upgrade() else { break };
                let runtime = crate::Runtime { inner };
                if let Err(error) = runtime.consume_timer(id).await {
                    tracing::warn!(wait_id = %id, error = %error, "timer wake-up deferred");
                }
            }

            // 2. Materialize due schedule ticks into `schedule_fires` and `tasks` atomically.
            for schedule_id in &schedules {
                if shutdown.is_cancelled() {
                    break;
                }
                let Some(inner) = weak.upgrade() else { break };
                let runtime = crate::Runtime { inner };
                if let Err(error) = runtime.process_due_schedule(schedule_id, Utc::now()).await {
                    tracing::warn!(schedule_id = %schedule_id, error = %error, "schedule tick deferred");
                }
            }
            if !schedules.is_empty()
                && tasks.is_empty()
                && let Ok(mut db) = pool.acquire().await
            {
                tasks = or_logged(
                    due_excluding(&mut db, Utc::now(), DUE_BATCH, &in_flight_tasks).await,
                    "due task lookup",
                );
            }

            // 3. Spawn due task admissions concurrently via `spawn_tracked` to eliminate head-of-line blocking.
            for task in &tasks {
                if shutdown.is_cancelled() {
                    break;
                }
                let Some(inner) = weak.upgrade() else { break };
                let runtime = crate::Runtime { inner };
                if !in_flight_tasks.lock().unwrap().insert(task.id.clone()) {
                    continue;
                }
                let guard = InFlightGuard {
                    set: in_flight_tasks.clone(),
                    id: task.id.clone(),
                    sched: sched.clone(),
                };
                let task_id = task.id.clone();
                let shutdown_task = shutdown.clone();
                let task_runtime = runtime.clone();
                if runtime
                    .spawn_tracked(async move {
                        let _guard = guard;
                        if let Err(error) = task_runtime.start_task(&task_id).await
                            && matches!(
                                error,
                                Error::Invalid(_)
                                    | Error::NotFound(_)
                                    | Error::Conflict(_)
                                    | Error::ThreadBusy
                                    | Error::ContextBudgetExceeded
                            )
                            && !shutdown_task.is_cancelled()
                            && let Ok(mut tx) = task_runtime.write_tx().await
                        {
                            let _ = sqlx::query("UPDATE tasks SET enqueue_state='blocked',error=? WHERE id=? AND enqueue_state='queued' AND run_id IS NULL")
                                .bind(error.to_string())
                                .bind(&task_id)
                                .execute(tx.db())
                                .await;
                            let _ = tx.commit().await;
                        }
                    })
                    .is_err()
                {
                    break;
                }
            }

            // 4. Spawn due thread-level FIFO inbox admissions concurrently for idle threads.
            for thread_id in &inbox_threads {
                if shutdown.is_cancelled() {
                    break;
                }
                let Some(inner) = weak.upgrade() else { break };
                let runtime = crate::Runtime { inner };
                if !in_flight_inbox.lock().unwrap().insert(thread_id.clone()) {
                    continue;
                }
                let guard = InFlightGuard {
                    set: in_flight_inbox.clone(),
                    id: thread_id.clone(),
                    sched: sched.clone(),
                };
                let target_thread = thread_id.clone();
                let task_runtime = runtime.clone();
                if runtime
                    .spawn_tracked(async move {
                        let _guard = guard;
                        if let Err(error) = task_runtime.dispatch_thread_inbox(&target_thread).await {
                            tracing::warn!(thread_id = %target_thread, error = %error, "inbox dispatch deferred");
                        }
                    })
                    .is_err()
                {
                    break;
                }
            }

            // A full batch suggests more backlog; fetch another batch immediately after processing.
            let backlog = timers.len() as u32 == DUE_BATCH
                || schedules.len() as u32 == DUE_BATCH
                || tasks.len() as u32 == DUE_BATCH
                || inbox_threads.len() as u32 == DUE_BATCH;
            if backlog {
                continue;
            }

            let notified = sched.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let Some(flags_inner) = weak.upgrade() else {
                break;
            };
            let check_timers = flags_inner.has_timers.load(Ordering::Acquire);
            let check_schedules = flags_inner.has_schedules.load(Ordering::Acquire);
            let check_tasks = flags_inner.has_tasks.load(Ordering::Acquire);
            let check_inbox = flags_inner.has_inbox.load(Ordering::Acquire);
            drop(flags_inner);

            let deadline = if check_timers || check_schedules || check_tasks || check_inbox {
                match pool.acquire().await {
                    Ok(mut db) => next_deadline(
                        &mut db,
                        &in_flight_tasks,
                        &in_flight_inbox,
                        check_timers,
                        check_schedules,
                        check_tasks,
                        check_inbox,
                    )
                    .await
                    .ok()
                    .flatten(),
                    Err(_) => None,
                }
            } else {
                None
            };
            if let Some(at) = deadline {
                match (at - Utc::now()).to_std() {
                    Ok(delay) => {
                        let wait = delay.min(IDLE_RECHECK);
                        tokio::select! {
                            _ = shutdown.cancelled() => break,
                            _ = tokio::time::sleep(wait) => {},
                            _ = &mut notified => {},
                        }
                    }
                    Err(_) => {
                        tokio::task::yield_now().await;
                        continue;
                    }
                }
            } else {
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = tokio::time::sleep(IDLE_RECHECK) => {},
                    _ = &mut notified => {},
                }
            }
        }
    })?;
    Ok(())
}

impl crate::Runtime {
    /// Durably admits a job; duplicate identical requests return the existing job.
    pub async fn enqueue_task(&self, spec: TaskSpec) -> Result<TaskRecord> {
        let mut tx = self.write_tx().await?;
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        if sqlx::query("SELECT id FROM tasks WHERE request_id=?")
            .bind(&spec.request_id)
            .fetch_optional(tx.db())
            .await?
            .is_none()
            && sqlx::query("SELECT id FROM thread_inbox WHERE request_id=?")
                .bind(&spec.request_id)
                .fetch_optional(tx.db())
                .await?
                .is_some()
        {
            return Err(Error::Conflict(
                "request_id is already used for a thread inbox message".into(),
            ));
        }
        if background::ensure_request_unreserved(&spec.request_id).is_err() {
            let existing = sqlx::query("SELECT t.* FROM tasks t WHERE t.request_id=? AND NOT EXISTS (SELECT 1 FROM background_tasks b WHERE b.task_id=t.id)")
                .bind(&spec.request_id).fetch_optional(tx.db()).await?;
            let matching = existing
                .as_ref()
                .map(from_row)
                .transpose()?
                .is_some_and(|task| task.spec == spec);
            if !matching {
                background::ensure_request_unreserved(&spec.request_id)?;
            }
        }
        let task = enqueue_in_tx(tx.db(), &spec).await?;
        self.inner
            .has_tasks
            .store(true, std::sync::atomic::Ordering::Release);
        tx.mark_scheduler_dirty();
        tx.commit().await?;
        Ok(task)
    }

    pub async fn get_task(&self, id: &str) -> Result<TaskRecord> {
        let mut db = self.inner.pool.acquire().await?;
        get(&mut db, id)
            .await?
            .ok_or_else(|| Error::NotFound("task does not exist".into()))
    }

    pub async fn list_tasks(&self) -> Result<Vec<TaskRecord>> {
        let rows = sqlx::query("SELECT * FROM tasks ORDER BY created_at,id")
            .fetch_all(&self.inner.pool)
            .await?;
        rows.iter().map(from_row).collect()
    }

    /// Re-queues a blocked job; request and target version remain unchanged.
    pub async fn retry_task(&self, id: &str) -> Result<TaskRecord> {
        let mut tx = self.write_tx().await?;
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        let changed = sqlx::query("UPDATE tasks SET enqueue_state='queued',error=NULL WHERE id=? AND enqueue_state='blocked' AND run_id IS NULL")
            .bind(id).execute(tx.db()).await?.rows_affected();
        if changed != 1 {
            return Err(Error::Conflict("only blocked tasks can be requeued".into()));
        }
        let task = get(tx.db(), id)
            .await?
            .ok_or_else(|| Error::Internal("task does not exist".into()))?;
        self.inner
            .has_tasks
            .store(true, std::sync::atomic::Ordering::Release);
        tx.mark_scheduler_dirty();
        tx.commit().await?;
        Ok(task)
    }

    /// Cancels a queued item if unbound; if bound, persists a stop intent in the same write transaction.
    pub async fn cancel_task(&self, id: &str) -> Result<TaskRecord> {
        let mut tx = self.write_tx().await?;
        let task = get(tx.db(), id)
            .await?
            .ok_or_else(|| Error::NotFound("task does not exist".into()))?;
        if let Some(run_id) = &task.run_id {
            let run = tx.get_run(run_id).await?;
            if !matches!(
                run.status,
                crate::RunStatus::Waiting
                    | crate::RunStatus::Running
                    | crate::RunStatus::Suspended
                    | crate::RunStatus::OutcomeUnknown
                    | crate::RunStatus::Canceled
            ) {
                return Err(Error::Conflict("current run cannot be cancelled".into()));
            }
            if run.status != crate::RunStatus::Canceled {
                tx.request_stop(
                    run_id,
                    &crate::StopIntent {
                        kind: crate::StopKind::Canceled,
                        error: None,
                        requested_at: crate::runtime::now(),
                    },
                )
                .await?;
            }
            tx.commit().await?;
            match self.cancel(run_id).await {
                Ok(_) | Err(Error::Conflict(_)) => {}
                Err(error) => return Err(error),
            }
            Ok(task)
        } else {
            let task = cancel_unbound_in_tx(tx.db(), id).await?;
            tx.commit().await?;
            Ok(task)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use sqlx::Connection;

    async fn database() -> SqliteConnection {
        let mut db = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        sqlx::query("PRAGMA foreign_keys=ON")
            .execute(&mut db)
            .await
            .unwrap();
        sqlx::query("CREATE TABLE runs(id TEXT PRIMARY KEY, request_id TEXT NOT NULL UNIQUE)")
            .execute(&mut db)
            .await
            .unwrap();
        sqlx::query("CREATE TABLE judge_reservations(request_id TEXT PRIMARY KEY)")
            .execute(&mut db)
            .await
            .unwrap();
        for ddl in TASKS_DDL {
            sqlx::query(*ddl).execute(&mut db).await.unwrap();
        }
        db
    }

    fn spec() -> TaskSpec {
        TaskSpec {
            request_id: "request".into(),
            target: DefinitionRef {
                kind: DefinitionKind::Agent,
                id: "agent".into(),
                version: "1".into(),
            },
            input: Value::String("hello".into()),
            due_at: Utc.timestamp_opt(100, 500).unwrap(),
        }
    }

    #[tokio::test]
    async fn request_identity_and_nanosecond_due_time() {
        let mut db = database().await;
        let original = enqueue_in_tx(&mut db, &spec()).await.unwrap();
        assert_eq!(enqueue_in_tx(&mut db, &spec()).await.unwrap(), original);
        let mut changed = spec();
        changed.input = Value::String("changed".into());
        assert!(matches!(
            enqueue_in_tx(&mut db, &changed).await,
            Err(Error::Conflict(_))
        ));
        assert!(
            due(&mut db, Utc.timestamp_opt(100, 499).unwrap(), 10)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            due(&mut db, spec().due_at, 10).await.unwrap(),
            vec![original]
        );
    }

    #[tokio::test]
    async fn binding_and_cancel_are_transactional() {
        let mut db = database().await;
        let task = enqueue_in_tx(&mut db, &spec()).await.unwrap();
        let mut tx = db.begin().await.unwrap();
        sqlx::query("INSERT INTO runs VALUES('run','request')")
            .execute(&mut *tx)
            .await
            .unwrap();
        let bound = bind_in_tx(&mut tx, &task.id, &"run".into()).await.unwrap();
        assert_eq!(bound.run_id.as_deref(), Some("run"));
        assert_eq!(bound.enqueue_state, None);
        assert!(matches!(
            cancel_unbound_in_tx(&mut tx, &task.id).await,
            Err(Error::Conflict(_))
        ));
        tx.rollback().await.unwrap();
        assert_eq!(get(&mut db, &task.id).await.unwrap(), Some(task.clone()));
        let cancelled = cancel_unbound_in_tx(&mut db, &task.id).await.unwrap();
        assert_eq!(cancelled.enqueue_state, Some(EnqueueState::Cancelled));
        assert_eq!(
            cancel_unbound_in_tx(&mut db, &task.id).await.unwrap(),
            cancelled
        );
        assert!(due(&mut db, spec().due_at, 10).await.unwrap().is_empty());
    }
}
