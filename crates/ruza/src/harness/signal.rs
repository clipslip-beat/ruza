//! Durable signal ledger; wait consumption is completed in the same transaction by `suspension`.
use crate::{Error, ErrorBody, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Row, SqliteConnection};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SignalStatus {
    Pending,
    Consumed,
    Rejected,
    Cancelled,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct SignalRecord {
    pub seq: u64,
    pub run_id: crate::RunId,
    pub signal_id: String,
    pub name: String,
    pub payload: Value,
    pub status: SignalStatus,
    pub wait_id: Option<String>,
    pub created_at: String,
    pub error: Option<ErrorBody>,
    pub consumed_at: Option<String>,
}

/// Externally submitted signal record; `signal_id` is unique within a run.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct SignalRequest {
    pub signal_id: String,
    pub name: String,
    pub payload: Value,
}

/// Admission result; `created` distinguishes initial admission (HTTP 202) from idempotent replay (HTTP 200).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct SignalAck {
    pub record: SignalRecord,
    pub created: bool,
}

/// Upper bound on pending signals read in a single transaction.
pub(crate) const PENDING_BATCH: i64 = 64;

/// Public event data: contains only identity and status, never the payload body.
pub(crate) fn event_data(record: &SignalRecord) -> Value {
    serde_json::json!({
        "signal_id": record.signal_id,
        "name": record.name,
        "seq": record.seq,
        "status": record.status,
        "wait_id": record.wait_id,
        "error": record.error,
    })
}

pub(crate) const SIGNALS_DDL: &[&str] = &[
    "CREATE TABLE signals (seq INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL REFERENCES runs(id), signal_id TEXT NOT NULL, name TEXT NOT NULL, payload TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('pending','consumed','rejected','cancelled')), wait_id TEXT REFERENCES waits(id), created_at TEXT NOT NULL, error TEXT, consumed_at TEXT, UNIQUE(run_id,signal_id))",
    "CREATE INDEX signals_pending ON signals(run_id,name,status,seq)",
];

fn from_row(row: &sqlx::sqlite::SqliteRow) -> Result<SignalRecord> {
    let status = match row.get::<&str, _>("status") {
        "pending" => SignalStatus::Pending,
        "consumed" => SignalStatus::Consumed,
        "rejected" => SignalStatus::Rejected,
        "cancelled" => SignalStatus::Cancelled,
        _ => return Err(Error::Internal("invalid signal state".into())),
    };
    Ok(SignalRecord {
        seq: u64::try_from(row.get::<i64, _>("seq"))
            .map_err(|_| Error::Internal("invalid signal sequence".into()))?,
        run_id: row.get("run_id"),
        signal_id: row.get("signal_id"),
        name: row.get("name"),
        payload: crate::runtime::decode(row.get("payload"))?,
        status,
        wait_id: row.get("wait_id"),
        created_at: row.get("created_at"),
        error: row
            .get::<Option<String>, _>("error")
            .map(|s| crate::runtime::decode(&s))
            .transpose()?,
        consumed_at: row.get("consumed_at"),
    })
}

pub(crate) async fn get_in_tx(
    db: &mut SqliteConnection,
    run_id: &crate::RunId,
    signal_id: &str,
) -> Result<Option<SignalRecord>> {
    sqlx::query("SELECT * FROM signals WHERE run_id=? AND signal_id=?")
        .bind(run_id)
        .bind(signal_id)
        .fetch_optional(db)
        .await?
        .as_ref()
        .map(from_row)
        .transpose()
}

/// Admits a signal inside the caller's write transaction; idempotent for identical content, and conflicts cannot overwrite.
pub(crate) async fn insert_in_tx(
    db: &mut SqliteConnection,
    run_id: &crate::RunId,
    signal_id: &str,
    name: &str,
    payload: &Value,
) -> Result<SignalRecord> {
    if run_id.is_empty() || signal_id.is_empty() || name.is_empty() {
        return Err(Error::Invalid(
            "run, signal ID, and name cannot be empty".into(),
        ));
    }
    let data = crate::runtime::encode(payload)?;
    if data.len() > 16 * 1024 {
        return Err(Error::Invalid("signal payload exceeds 16 KiB".into()));
    }
    sqlx::query("INSERT OR IGNORE INTO signals(run_id,signal_id,name,payload,status,created_at) VALUES(?,?,?,?,'pending',?)")
        .bind(run_id).bind(signal_id).bind(name).bind(data).bind(crate::runtime::now()).execute(&mut *db).await?;
    let row = sqlx::query("SELECT * FROM signals WHERE run_id=? AND signal_id=?")
        .bind(run_id)
        .bind(signal_id)
        .fetch_one(&mut *db)
        .await?;
    let record = from_row(&row)?;
    if record.name != name || record.payload != *payload {
        return Err(Error::Conflict(
            "signal_id is already used for a different signal".into(),
        ));
    }
    Ok(record)
}

/// Reads a bounded batch of pending signals after `after_seq` in ascending `seq` order.
pub(crate) async fn pending_in_tx(
    db: &mut SqliteConnection,
    run_id: &crate::RunId,
    name: &str,
    after_seq: u64,
) -> Result<Vec<SignalRecord>> {
    let after =
        i64::try_from(after_seq).map_err(|_| Error::Internal("invalid signal sequence".into()))?;
    let rows = sqlx::query(
        "SELECT * FROM signals WHERE run_id=? AND name=? AND status='pending' AND seq>? ORDER BY seq LIMIT ?",
    )
    .bind(run_id)
    .bind(name)
    .bind(after)
    .bind(PENDING_BATCH)
    .fetch_all(db)
    .await?;
    rows.iter().map(from_row).collect()
}

/// Lists all signals for a run in admission order (payload is visible to authorized queries).
pub(crate) async fn list_in_tx(
    db: &mut SqliteConnection,
    run_id: &crate::RunId,
) -> Result<Vec<SignalRecord>> {
    sqlx::query("SELECT * FROM signals WHERE run_id=? ORDER BY seq")
        .bind(run_id)
        .fetch_all(db)
        .await?
        .iter()
        .map(from_row)
        .collect()
}

/// Cancels unconsumed signals in the same transaction when stopping a run, returning canceled records for event publishing.
pub(crate) async fn cancel_in_tx(
    db: &mut SqliteConnection,
    run_id: &crate::RunId,
) -> Result<Vec<SignalRecord>> {
    let pending =
        sqlx::query("SELECT * FROM signals WHERE run_id=? AND status='pending' ORDER BY seq")
            .bind(run_id)
            .fetch_all(&mut *db)
            .await?
            .iter()
            .map(from_row)
            .collect::<Result<Vec<_>>>()?;
    sqlx::query("UPDATE signals SET status='cancelled' WHERE run_id=? AND status='pending'")
        .bind(run_id)
        .execute(db)
        .await?;
    Ok(pending
        .into_iter()
        .map(|mut record| {
            record.status = SignalStatus::Cancelled;
            record
        })
        .collect())
}

/// Only admitted signals can be consumed or rejected; the caller updates waits and emits events in the same transaction.
pub(crate) async fn set_status_in_tx(
    db: &mut SqliteConnection,
    run_id: &crate::RunId,
    signal_id: &str,
    status: SignalStatus,
    wait_id: Option<&str>,
    error: Option<&ErrorBody>,
) -> Result<()> {
    let value = match status {
        SignalStatus::Pending => {
            return Err(Error::Invalid("cannot reset an admitted signal".into()));
        }
        SignalStatus::Consumed => "consumed",
        SignalStatus::Rejected => "rejected",
        SignalStatus::Cancelled => "cancelled",
    };
    if sqlx::query("UPDATE signals SET status=?,wait_id=?,error=?,consumed_at=? WHERE run_id=? AND signal_id=? AND status='pending'")
        .bind(value).bind(wait_id).bind(error.map(crate::runtime::encode).transpose()?).bind(if value == "consumed" { Some(crate::runtime::now()) } else { None }).bind(run_id).bind(signal_id).execute(db).await?.rows_affected() != 1 {
        return Err(Error::Conflict("signal does not exist or has already been processed".into()));
    }
    Ok(())
}

/// Lifecycle state of a thread-level queued message.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ThreadInboxStatus {
    Queued,
    Dispatched,
    #[serde(alias = "canceled")]
    Cancelled,
}

impl ThreadInboxStatus {
    fn parse(raw: &str) -> Result<Self> {
        match raw {
            "queued" => Ok(Self::Queued),
            "dispatched" => Ok(Self::Dispatched),
            "cancelled" => Ok(Self::Cancelled),
            _ => Err(Error::Internal("invalid thread inbox status".into())),
        }
    }
}

/// Durable thread-level queued run request executed in FIFO `seq` order once the thread is idle.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ThreadInboxItem {
    pub id: String,
    pub thread_id: crate::ThreadId,
    pub seq: u64,
    pub request_id: String,
    pub status: ThreadInboxStatus,
    pub run_id: Option<crate::RunId>,
    pub request: crate::StartRun,
    pub created_at: String,
}

fn inbox_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<ThreadInboxItem> {
    let seq = u64::try_from(row.get::<i64, _>("seq"))
        .map_err(|_| Error::Internal("invalid thread inbox sequence".into()))?;
    let status = ThreadInboxStatus::parse(row.get::<&str, _>("status"))?;
    Ok(ThreadInboxItem {
        id: row.get("id"),
        thread_id: row.get("thread_id"),
        seq,
        request_id: row.get("request_id"),
        status,
        run_id: row.get("run_id"),
        request: crate::runtime::decode(row.get("data"))?,
        created_at: row.get("created_at"),
    })
}

pub(crate) async fn get_inbox_by_id(
    db: &mut SqliteConnection,
    inbox_id: &str,
) -> Result<Option<ThreadInboxItem>> {
    sqlx::query("SELECT * FROM thread_inbox WHERE id=?")
        .bind(inbox_id)
        .fetch_optional(db)
        .await?
        .as_ref()
        .map(inbox_from_row)
        .transpose()
}

pub(crate) async fn get_inbox_by_request_id(
    db: &mut SqliteConnection,
    request_id: &str,
) -> Result<Option<ThreadInboxItem>> {
    sqlx::query("SELECT * FROM thread_inbox WHERE request_id=?")
        .bind(request_id)
        .fetch_optional(db)
        .await?
        .as_ref()
        .map(inbox_from_row)
        .transpose()
}

pub(crate) async fn thread_has_active_run(
    db: &mut SqliteConnection,
    thread_id: &crate::ThreadId,
) -> Result<bool> {
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM runs WHERE thread_id=? AND json_extract(data,'$.status') IN ('waiting','queued','running','suspended','waiting_approval','outcome_unknown')",
    )
    .bind(thread_id)
    .fetch_one(db)
    .await?;
    Ok(count > 0)
}

pub(crate) async fn due_inbox_threads(
    db: &mut SqliteConnection,
    limit: u32,
    in_flight: &std::sync::Mutex<std::collections::HashSet<crate::ThreadId>>,
) -> Result<Vec<crate::ThreadId>> {
    let in_flight_len = in_flight.lock().map(|g| g.len()).unwrap_or(0);
    let fetch_limit = i64::from(limit).saturating_add(i64::try_from(in_flight_len).unwrap_or(0));
    let rows: Vec<crate::ThreadId> = sqlx::query_scalar(
        "SELECT i.thread_id FROM thread_inbox i JOIN threads t ON t.id=i.thread_id WHERE i.status='queued' AND COALESCE(json_extract(t.data,'$.archived'),0)=0 AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.thread_id=i.thread_id AND json_extract(r.data,'$.status') IN ('waiting','queued','running','suspended','waiting_approval','outcome_unknown')) GROUP BY i.thread_id ORDER BY MIN(i.seq),i.thread_id LIMIT ?",
    )
    .bind(fetch_limit)
    .fetch_all(db)
    .await?;
    let guard = in_flight.lock().unwrap();
    Ok(rows
        .into_iter()
        .filter(|id| !guard.contains(id))
        .take(limit as usize)
        .collect())
}

impl crate::Runtime {
    /// Submits a durable signal to a run, delegating to [`crate::Runtime::ruza_submit_signal`].
    pub async fn submit_signal(
        &self,
        run_id: &crate::RunId,
        signal_id: &str,
        name: &str,
        payload: Value,
    ) -> Result<SignalRecord> {
        let request = SignalRequest {
            signal_id: signal_id.into(),
            name: name.into(),
            payload,
        };
        Ok(self.ruza_submit_signal(run_id, request).await?.record)
    }

    /// Lists all signals for a run in admission order, delegating to [`crate::Runtime::ruza_signals`].
    pub async fn signals(&self, run_id: &crate::RunId) -> Result<Vec<SignalRecord>> {
        self.ruza_signals(run_id).await
    }

    async fn validate_inbox_start_in_tx(
        &self,
        db: &mut SqliteConnection,
        start: &crate::StartRun,
    ) -> Result<()> {
        if start.request_id.is_empty() {
            return Err(Error::Invalid("request_id cannot be empty".into()));
        }
        if start.thread_id.is_empty() {
            return Err(Error::Invalid("thread_id cannot be empty".into()));
        }
        if !start.request_context.is_object()
            || serde_json::to_vec(&start.request_context)?.len() > 16 * 1024
        {
            return Err(Error::Invalid(
                "request context must be a JSON object no larger than 16 KiB".into(),
            ));
        }
        let window = start.context_window;
        if (window.last_messages == 0) != (window.max_chars == 0)
            || i64::try_from(window.last_messages).is_err()
            || i64::try_from(window.max_chars).is_err()
        {
            return Err(Error::Invalid("invalid message window parameters".into()));
        }
        if start.target.id.is_empty() {
            return Err(Error::Invalid("target ID cannot be empty".into()));
        }
        if start.target.kind == crate::TargetKind::Agent
            && start
                .target
                .version
                .as_deref()
                .is_some_and(|v| v.starts_with("preview-"))
        {
            return Err(Error::Invalid(
                "preview version must be run through preview entry".into(),
            ));
        }
        if start.target.kind == crate::TargetKind::Agent {
            crate::runtime::validate_agent_input(&start.input)?;
        }

        let kind = match start.target.kind {
            crate::TargetKind::Workflow => crate::DefinitionKind::Workflow,
            crate::TargetKind::Agent => crate::DefinitionKind::Agent,
        };
        let stored_agent = kind == crate::DefinitionKind::Agent
            && !self.inner.registry.has_static_agent_id(&start.target.id);

        let bound_version = if let Some(version) = &start.target.version {
            if version.is_empty() {
                return Err(Error::Invalid("target version cannot be empty".into()));
            }
            let reference = crate::DefinitionRef {
                kind: kind.clone(),
                id: start.target.id.clone(),
                version: version.clone(),
            };
            if stored_agent {
                if crate::config::get_published(&mut *db, &reference)
                    .await?
                    .is_none()
                {
                    return Err(Error::NotFound("target version is not registered".into()));
                }
                self.materialize_agent_config_in_tx(db, &reference).await?;
            } else if !self.inner.registry.has_version(&reference) {
                return Err(Error::NotFound("target version is not registered".into()));
            }
            version.clone()
        } else if stored_agent {
            let version: Option<String> =
                sqlx::query_scalar("SELECT version FROM agent_config_current WHERE id=?")
                    .bind(&start.target.id)
                    .fetch_optional(&mut *db)
                    .await?;
            let version =
                version.ok_or_else(|| Error::NotFound("published agent does not exist".into()))?;
            let reference = crate::DefinitionRef {
                kind: crate::DefinitionKind::Agent,
                id: start.target.id.clone(),
                version: version.clone(),
            };
            self.materialize_agent_config_in_tx(db, &reference).await?;
            version
        } else {
            let current = match start.target.kind {
                crate::TargetKind::Workflow => self
                    .inner
                    .registry
                    .workflows
                    .get(&start.target.id)
                    .map(|w| w.version.clone()),
                crate::TargetKind::Agent => self
                    .inner
                    .registry
                    .agents
                    .get(&start.target.id)
                    .map(|a| a.version.clone()),
            };
            match current {
                Some(version) => version,
                None if self.inner.registry.has_any_version(&kind, &start.target.id) => {
                    return Err(Error::Conflict(
                        "target has multiple versions and no current version is set".into(),
                    ));
                }
                None => return Err(Error::NotFound("target does not exist".into())),
            }
        };

        if start.target.kind == crate::TargetKind::Workflow {
            self.inner.registry.validate_initial_workflow_input(
                &start.target.id,
                &bound_version,
                &start.input,
            )?;
        }
        Ok(())
    }

    /// Checks a message and adds it to the end of its thread's queue. Also returns whether the
    /// thread is idle, so that the caller can dispatch the message once it has committed.
    pub(crate) async fn insert_inbox_in_tx(
        &self,
        tx: &mut crate::runtime::WriteTxn<'_>,
        start: &crate::StartRun,
    ) -> Result<(String, bool)> {
        self.validate_inbox_start_in_tx(tx.db(), start).await?;

        if sqlx::query("SELECT id FROM runs WHERE request_id=?")
            .bind(&start.request_id)
            .fetch_optional(tx.db())
            .await?
            .is_some()
        {
            return Err(Error::Conflict(
                "request_id is already used for another run".into(),
            ));
        }
        if sqlx::query("SELECT id FROM tasks WHERE request_id=?")
            .bind(&start.request_id)
            .fetch_optional(tx.db())
            .await?
            .is_some()
        {
            return Err(Error::Conflict(
                "request_id is already used for a task".into(),
            ));
        }
        if sqlx::query(
            "SELECT request_id FROM judge_reservations WHERE request_id=? OR thread_id=?",
        )
        .bind(&start.request_id)
        .bind(&start.thread_id)
        .fetch_optional(tx.db())
        .await?
        .is_some()
        {
            return Err(Error::Conflict(
                "request or thread is already reserved by an experiment judge".into(),
            ));
        }

        let raw_thread: Option<String> = sqlx::query_scalar("SELECT data FROM threads WHERE id=?")
            .bind(&start.thread_id)
            .fetch_optional(tx.db())
            .await?;
        let raw_thread =
            raw_thread.ok_or_else(|| Error::NotFound("thread does not exist".into()))?;
        if sqlx::query("SELECT 1 FROM agent_previews WHERE thread_id=?")
            .bind(&start.thread_id)
            .fetch_optional(tx.db())
            .await?
            .is_some()
        {
            return Err(Error::Conflict(
                "preview thread cannot accept queued messages".into(),
            ));
        }
        let thread: crate::Thread = crate::runtime::decode(&raw_thread)?;
        if thread.archived {
            return Err(Error::Conflict(
                "thread is archived; unarchive it first".into(),
            ));
        }

        let next_seq: i64 =
            sqlx::query_scalar("SELECT COALESCE(MAX(seq),0)+1 FROM thread_inbox WHERE thread_id=?")
                .bind(&start.thread_id)
                .fetch_one(tx.db())
                .await?;
        let id = format!("inb_{}", uuid::Uuid::now_v7().simple());
        let created_at = crate::runtime::now();
        sqlx::query(
            "INSERT INTO thread_inbox(id,thread_id,seq,request_id,status,run_id,data,created_at) VALUES(?,?,?,?,'queued',NULL,?,?)",
        )
        .bind(&id)
        .bind(&start.thread_id)
        .bind(next_seq)
        .bind(&start.request_id)
        .bind(crate::runtime::encode(start)?)
        .bind(&created_at)
        .execute(tx.db())
        .await?;

        let idle = !thread_has_active_run(tx.db(), &start.thread_id).await?;
        self.inner
            .has_inbox
            .store(true, std::sync::atomic::Ordering::Release);
        tx.mark_scheduler_dirty();
        Ok((id, idle))
    }

    /// Enqueues a `StartRun` request on a thread's FIFO inbox, immediately dispatching if the thread is idle.
    pub async fn enqueue_thread_message(&self, start: crate::StartRun) -> Result<ThreadInboxItem> {
        let (inbox_id, should_dispatch) = {
            let mut tx = self.write_tx().await?;
            if self.inner.shutdown.is_cancelled() {
                return Err(Error::ShuttingDown);
            }
            if let Some(existing) = get_inbox_by_request_id(tx.db(), &start.request_id).await? {
                let internal =
                    if super::background::ensure_request_unreserved(&start.request_id).is_err() {
                        sqlx::query_scalar::<_, bool>(
                            "SELECT EXISTS(SELECT 1 FROM background_tasks WHERE inbox_id=?)",
                        )
                        .bind(&existing.id)
                        .fetch_one(tx.db())
                        .await?
                    } else {
                        false
                    };
                if internal {
                    return Err(Error::Conflict(
                        "background results cannot be replayed through the external inbox".into(),
                    ));
                }
                if existing.request != start {
                    return Err(Error::Conflict(
                        "request_id is already used for a different inbox message".into(),
                    ));
                }
                let idle = !thread_has_active_run(tx.db(), &start.thread_id).await?;
                let existing_id = existing.id.clone();
                let is_queued = existing.status == ThreadInboxStatus::Queued;
                drop(tx);
                if is_queued && idle {
                    let _ = self.dispatch_thread_inbox(&start.thread_id).await;
                }
                let mut db = self.inner.pool.acquire().await?;
                return get_inbox_by_id(&mut db, &existing_id)
                    .await?
                    .ok_or_else(|| Error::Internal("inbox item missing after replay".into()));
            }

            super::background::ensure_request_unreserved(&start.request_id)?;
            let inserted = self.insert_inbox_in_tx(&mut tx, &start).await?;
            tx.commit().await?;
            inserted
        };

        if should_dispatch {
            let _ = self.dispatch_thread_inbox(&start.thread_id).await;
        }

        let mut db = self.inner.pool.acquire().await?;
        get_inbox_by_id(&mut db, &inbox_id)
            .await?
            .ok_or_else(|| Error::Internal("inbox item missing after insert".into()))
    }

    /// Lists all inbox items for a thread in ascending `seq` order.
    pub async fn list_thread_inbox(
        &self,
        thread_id: &crate::ThreadId,
    ) -> Result<Vec<ThreadInboxItem>> {
        if sqlx::query("SELECT id FROM threads WHERE id=?")
            .bind(thread_id)
            .fetch_optional(&self.inner.pool)
            .await?
            .is_none()
        {
            return Err(Error::NotFound("thread does not exist".into()));
        }
        let rows = sqlx::query("SELECT * FROM thread_inbox WHERE thread_id=? ORDER BY seq ASC")
            .bind(thread_id)
            .fetch_all(&self.inner.pool)
            .await?;
        rows.iter().map(inbox_from_row).collect()
    }

    /// Cancels a queued inbox item before it has been dispatched to a run.
    pub async fn cancel_thread_inbox(&self, inbox_id: &str) -> Result<ThreadInboxItem> {
        let mut tx = self.write_tx().await?;
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        let item = get_inbox_by_id(tx.db(), inbox_id)
            .await?
            .ok_or_else(|| Error::NotFound("inbox item does not exist".into()))?;
        if item.status == ThreadInboxStatus::Cancelled {
            return Ok(item);
        }
        if item.status == ThreadInboxStatus::Dispatched {
            return Err(Error::Conflict(
                "inbox item has already been dispatched; cancel the run instead".into(),
            ));
        }
        if let Some(existing) = sqlx::query("SELECT id,request FROM runs WHERE request_id=?")
            .bind(&item.request_id)
            .fetch_optional(tx.db())
            .await?
        {
            let original: serde_json::Value = crate::runtime::decode(existing.get("request"))?;
            if original.get("budget").is_some()
                || crate::runtime::decode::<crate::StartRun>(existing.get("request"))?
                    != item.request
            {
                return Err(Error::Conflict(
                    "inbox request_id belongs to a different run".into(),
                ));
            }
            sqlx::query(
                "UPDATE thread_inbox SET status='dispatched',run_id=? WHERE id=? AND status='queued'",
            )
            .bind(existing.get::<String, _>("id"))
            .bind(inbox_id)
            .execute(tx.db())
            .await?;
            tx.commit().await?;
            return Err(Error::Conflict(
                "inbox item has already been dispatched; cancel the run instead".into(),
            ));
        }
        sqlx::query("UPDATE thread_inbox SET status='cancelled' WHERE id=? AND status='queued'")
            .bind(inbox_id)
            .execute(tx.db())
            .await?;
        let cancelled = get_inbox_by_id(tx.db(), inbox_id)
            .await?
            .ok_or_else(|| Error::Internal("inbox item missing after cancellation".into()))?;
        tx.commit().await?;
        Ok(cancelled)
    }

    /// Dispatches the head queued inbox item(s) on `thread_id` in strict FIFO `seq` order whenever the thread is idle.
    pub(crate) async fn dispatch_thread_inbox(&self, thread_id: &crate::ThreadId) -> Result<()> {
        loop {
            if self.inner.shutdown.is_cancelled() {
                return Ok(());
            }
            let head = {
                let mut db = self.inner.pool.acquire().await?;
                if thread_has_active_run(&mut db, thread_id).await? {
                    return Ok(());
                }
                let row = sqlx::query(
                    "SELECT * FROM thread_inbox WHERE thread_id=? AND status='queued' ORDER BY seq ASC LIMIT 1",
                )
                .bind(thread_id)
                .fetch_optional(&mut *db)
                .await?;
                let Some(row) = row else {
                    return Ok(());
                };
                inbox_from_row(&row)?
            };
            match self.start_inbox(&head).await {
                Ok(_) => {}
                // The thread is busy or the runtime is stopping: the item stays queued.
                Err(Error::Conflict(_) | Error::ThreadBusy | Error::ShuttingDown) => {
                    return Ok(());
                }
                Err(Error::Invalid(_) | Error::NotFound(_) | Error::ContextBudgetExceeded) => {
                    if !self.inner.shutdown.is_cancelled()
                        && let Ok(mut tx) = self.write_tx().await
                    {
                        let _ = sqlx::query(
                            "UPDATE thread_inbox SET status='cancelled' WHERE id=? AND status='queued'",
                        )
                        .bind(&head.id)
                        .execute(tx.db())
                        .await;
                        let _ = tx.commit().await;
                    }
                }
                Err(other) => return Err(other),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use sqlx::Connection;

    #[tokio::test]
    async fn stale_inbox_head_cannot_admit_after_cancellation() {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = crate::Registry::new();
        registry
            .register_tool::<serde_json::Value, serde_json::Value, _>(
                "unused",
                "1",
                false,
                |_, input| Ok(input),
            )
            .unwrap();
        registry
            .register_workflow(crate::Workflow::new(
                "flow",
                "1",
                crate::WorkflowNode::tool("step", "unused"),
            ))
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("inbox.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let request = crate::StartRun::new(
            "queued",
            &thread.id,
            crate::Target::new(crate::TargetKind::Workflow, "flow").with_version("1"),
            json!({}),
        );
        // Simulate a dispatcher that already read the queued head before cancellation won the gate.
        let mut tx = runtime.write_tx().await.unwrap();
        sqlx::query("INSERT INTO thread_inbox(id,thread_id,seq,request_id,status,run_id,data,created_at) VALUES('head',?,1,'queued','queued',NULL,?,?)")
            .bind(&thread.id).bind(crate::runtime::encode(&request).unwrap()).bind(crate::runtime::now())
            .execute(tx.db()).await.unwrap();
        let head = get_inbox_by_id(tx.db(), "head").await.unwrap().unwrap();
        tx.commit().await.unwrap();
        runtime.cancel_thread_inbox("head").await.unwrap();
        assert!(matches!(
            runtime.start_inbox(&head).await,
            Err(Error::Conflict(_))
        ));
        assert!(
            runtime
                .list_runs(Some(&thread.id))
                .await
                .unwrap()
                .is_empty()
        );
        runtime
            .shutdown(std::time::Duration::from_secs(1))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn legacy_inbox_reconciliation_requires_the_original_request() {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = crate::Registry::new();
        registry
            .register_tool::<serde_json::Value, serde_json::Value, _>(
                "echo",
                "1",
                false,
                |_, input| Ok(input),
            )
            .unwrap();
        registry
            .register_workflow(crate::Workflow::new(
                "flow",
                "1",
                crate::WorkflowNode::tool("step", "echo"),
            ))
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("legacy.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let other = runtime.create_thread(None, None).await.unwrap();
        let original = crate::StartRun::new(
            "legacy",
            &thread.id,
            crate::Target::new(crate::TargetKind::Workflow, "flow"),
            json!({}),
        );
        let run = runtime.start(original.clone()).await.unwrap();
        let mut wrong = original.clone();
        wrong.thread_id = other.id.clone();
        let mut tx = runtime.write_tx().await.unwrap();
        sqlx::query("INSERT INTO thread_inbox(id,thread_id,seq,request_id,status,run_id,data,created_at) VALUES('legacy-head',?,1,'legacy','queued',NULL,?,?)")
            .bind(&other.id).bind(crate::runtime::encode(&wrong).unwrap()).bind(crate::runtime::now())
            .execute(tx.db()).await.unwrap();
        let wrong_head = get_inbox_by_id(tx.db(), "legacy-head")
            .await
            .unwrap()
            .unwrap();
        tx.commit().await.unwrap();
        assert!(matches!(
            runtime.start_inbox(&wrong_head).await,
            Err(Error::Conflict(_))
        ));
        assert!(matches!(
            runtime.cancel_thread_inbox("legacy-head").await,
            Err(Error::Conflict(_))
        ));
        let mut tx = runtime.write_tx().await.unwrap();
        sqlx::query("UPDATE thread_inbox SET thread_id=?,data=? WHERE id='legacy-head'")
            .bind(&thread.id)
            .bind(crate::runtime::encode(&original).unwrap())
            .execute(tx.db())
            .await
            .unwrap();
        let head = get_inbox_by_id(tx.db(), "legacy-head")
            .await
            .unwrap()
            .unwrap();
        tx.commit().await.unwrap();
        assert_eq!(runtime.start_inbox(&head).await.unwrap().id, run.id);
        let items = runtime.list_thread_inbox(&thread.id).await.unwrap();
        assert_eq!(items[0].status, ThreadInboxStatus::Dispatched);
        assert_eq!(items[0].run_id.as_deref(), Some(run.id.as_str()));
        assert_eq!(runtime.start(original).await.unwrap().id, run.id);
        assert_eq!(runtime.list_runs(Some(&thread.id)).await.unwrap().len(), 1);
        runtime
            .shutdown(std::time::Duration::from_secs(1))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn inbox_agent_input_uses_the_same_validation_as_direct_admission() {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = crate::Registry::new();
        registry
            .register_agent(crate::AgentDefinition::new(
                "agent",
                "1",
                crate::AgentModel::Scripted {
                    turns: vec![crate::ScriptedTurn::text("done")],
                },
            ))
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("input.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        for (index, input) in [
            json!([]),
            json!([{"type":"text","text":12}]),
            json!({}),
            json!("x".repeat(4 * 1024 * 1024 + 1)),
        ]
        .into_iter()
        .enumerate()
        {
            let request = crate::StartRun::new(
                format!("invalid-{index}"),
                &thread.id,
                crate::Target::new(crate::TargetKind::Agent, "agent"),
                input,
            );
            assert!(matches!(
                runtime.enqueue_thread_message(request).await,
                Err(Error::Invalid(_))
            ));
        }
        assert!(
            runtime
                .list_thread_inbox(&thread.id)
                .await
                .unwrap()
                .is_empty()
        );
        let request = crate::StartRun::new(
            "valid",
            &thread.id,
            crate::Target::new(crate::TargetKind::Agent, "agent"),
            json!([{"type":"text","text":"hello"}]),
        );
        let item = runtime.enqueue_thread_message(request).await.unwrap();
        assert_eq!(item.status, ThreadInboxStatus::Dispatched);
        runtime
            .shutdown(std::time::Duration::from_secs(1))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn identity_fifo_rejection_and_size_limit() {
        let mut db = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        sqlx::query("CREATE TABLE runs(id TEXT PRIMARY KEY)")
            .execute(&mut db)
            .await
            .unwrap();
        sqlx::query("CREATE TABLE waits(id TEXT PRIMARY KEY)")
            .execute(&mut db)
            .await
            .unwrap();
        for ddl in SIGNALS_DDL {
            sqlx::query(*ddl).execute(&mut db).await.unwrap();
        }
        sqlx::query("INSERT INTO runs VALUES('run')")
            .execute(&mut db)
            .await
            .unwrap();
        let first = insert_in_tx(&mut db, &"run".into(), "one", "event", &json!(1))
            .await
            .unwrap();
        assert_eq!(
            insert_in_tx(&mut db, &"run".into(), "one", "event", &json!(1))
                .await
                .unwrap(),
            first
        );
        assert!(matches!(
            insert_in_tx(&mut db, &"run".into(), "one", "event", &json!(2)).await,
            Err(Error::Conflict(_))
        ));
        insert_in_tx(&mut db, &"run".into(), "two", "event", &json!(2))
            .await
            .unwrap();
        assert_eq!(
            pending_in_tx(&mut db, &"run".into(), "event", 0)
                .await
                .unwrap()
                .iter()
                .map(|s| s.signal_id.as_str())
                .collect::<Vec<_>>(),
            vec!["one", "two"]
        );
        set_status_in_tx(
            &mut db,
            &"run".into(),
            "one",
            SignalStatus::Rejected,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            pending_in_tx(&mut db, &"run".into(), "event", 0)
                .await
                .unwrap()[0]
                .signal_id,
            "two"
        );
        assert!(matches!(
            insert_in_tx(
                &mut db,
                &"run".into(),
                "large",
                "event",
                &json!("x".repeat(16 * 1024))
            )
            .await,
            Err(Error::Invalid(_))
        ));
    }
}
