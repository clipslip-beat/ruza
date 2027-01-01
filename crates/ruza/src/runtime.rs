#[cfg(feature = "code-mode")]
mod script_reconciliation;

use crate::{
    Approval, ApprovalStatus, Decision, Error, ErrorBody, Event, EventPage, Message, Registry,
    Resolution, Result, Run, RunStatus, StartRun, TargetKind, Thread, ToolContext,
};
use futures::{FutureExt, TryStreamExt};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sqlx::{
    Connection, Row, Sqlite, Transaction,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions},
};
use std::{collections::HashSet, path::Path, sync::Arc};
use tokio::sync::{Mutex, broadcast};

/// Persistent object kinds; each prefix is the unique type code in the protocol table, and new kinds must be registered there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IdKind {
    Thread,
    Run,
    Node,
    Attempt,
    Approval,
    Message,
    Wait,
    Suspension,
    Task,
    Experiment,
    Call,
    Request,
}

impl IdKind {
    pub(crate) const fn prefix(self) -> &'static str {
        match self {
            Self::Thread => "thr",
            Self::Run => "run",
            Self::Node => "nod",
            Self::Attempt => "att",
            Self::Approval => "apv",
            Self::Message => "msg",
            Self::Wait => "wai",
            Self::Suspension => "sus",
            Self::Task => "tsk",
            Self::Experiment => "exp",
            Self::Call => "cal",
            Self::Request => "req",
        }
    }
}

pub(crate) const DIRECT_TOOL_TARGET_PREFIX: &str = "__ruza_tool:";

/// Durable usage snapshot for a shared parent-child run budget.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct BudgetUsage {
    pub root_run_id: crate::RunId,
    pub spec: crate::options::BudgetSpec,
    pub model_dispatches: u64,
    pub tool_attempts: u64,
    pub child_runs: u64,
    pub total_tokens: u64,
    pub unknown_tokens: u64,
}

/// Stored versions are immutable: unfinished and past runs refer to them.
fn changed_version(kind: &str, id: &str, version: &str) -> Error {
    Error::Conflict(format!(
        "{kind} `{id}` version `{version}` is stored in this database with different content; register the change under a new version"
    ))
}

pub(crate) fn validate_budget_spec(spec: &crate::options::BudgetSpec) -> Result<()> {
    spec.validate()?;
    for limit in [
        spec.max_model_dispatches,
        spec.max_tool_attempts,
        spec.max_child_runs,
        spec.max_total_tokens,
        spec.max_cost_micro_usd,
    ]
    .into_iter()
    .flatten()
    {
        i64::try_from(limit).map_err(|_| Error::Invalid("budget limit out of range".into()))?;
    }
    Ok(())
}

/// Lets a new run spend from its parent's budget; `false` when the parent has none.
async fn join_budget_in_tx(
    db: &mut sqlx::SqliteConnection,
    run_id: &crate::RunId,
    parent_run_id: &crate::RunId,
) -> Result<bool> {
    let joined = sqlx::query("INSERT INTO run_budget_members(run_id,root_run_id) SELECT ?,root_run_id FROM run_budget_members WHERE run_id=?")
        .bind(run_id)
        .bind(parent_run_id)
        .execute(db)
        .await?;
    Ok(joined.rows_affected() > 0)
}

/// Atomically reserves or records shared budget usage inside the caller's write transaction.
pub(crate) async fn reserve_budget_in_tx(
    db: &mut sqlx::SqliteConnection,
    run_id: &crate::RunId,
    model_dispatches: u64,
    tool_attempts: u64,
    child_runs: u64,
    tokens: Option<u64>,
) -> Result<()> {
    let row = sqlx::query(
        "SELECT b.root_run_id,b.spec,b.model_dispatches,b.tool_attempts,b.child_runs,b.total_tokens,b.unknown_tokens FROM run_budget_members m JOIN run_budgets b ON b.root_run_id=m.root_run_id WHERE m.run_id=?",
    )
    .bind(run_id)
    .fetch_optional(&mut *db)
    .await?;
    let Some(row) = row else {
        return Ok(());
    };
    let root_run_id: crate::RunId = row.get(0);
    let spec: crate::options::BudgetSpec = decode(row.get(1))?;
    let cur_model = u64::try_from(row.get::<i64, _>(2))
        .map_err(|_| Error::Internal("invalid budget counter".into()))?;
    let cur_tools = u64::try_from(row.get::<i64, _>(3))
        .map_err(|_| Error::Internal("invalid budget counter".into()))?;
    let cur_children = u64::try_from(row.get::<i64, _>(4))
        .map_err(|_| Error::Internal("invalid budget counter".into()))?;
    let cur_tokens = u64::try_from(row.get::<i64, _>(5))
        .map_err(|_| Error::Internal("invalid budget counter".into()))?;
    let cur_unknown = u64::try_from(row.get::<i64, _>(6))
        .map_err(|_| Error::Internal("invalid budget counter".into()))?;

    let unreported_model_finish =
        tokens.is_none() && model_dispatches == 0 && tool_attempts == 0 && child_runs == 0;

    let next_model = cur_model
        .checked_add(model_dispatches)
        .ok_or_else(|| Error::Conflict("model dispatch budget counter overflow".into()))?;
    let next_tools = cur_tools
        .checked_add(tool_attempts)
        .ok_or_else(|| Error::Conflict("tool attempt budget counter overflow".into()))?;
    let next_children = cur_children
        .checked_add(child_runs)
        .ok_or_else(|| Error::Conflict("child run budget counter overflow".into()))?;
    let next_tokens = cur_tokens
        .checked_add(tokens.unwrap_or(0))
        .ok_or_else(|| Error::Conflict("token budget counter overflow".into()))?;
    let next_unknown = cur_unknown
        .checked_add(u64::from(unreported_model_finish))
        .ok_or_else(|| Error::Conflict("unknown token counter overflow".into()))?;

    if let Some(limit) = spec.max_model_dispatches
        && next_model > limit
    {
        return Err(Error::Conflict(format!(
            "run budget exceeded max_model_dispatches ({limit})"
        )));
    }
    if let Some(limit) = spec.max_tool_attempts
        && next_tools > limit
    {
        return Err(Error::Conflict(format!(
            "run budget exceeded max_tool_attempts ({limit})"
        )));
    }
    if let Some(limit) = spec.max_child_runs
        && next_children > limit
    {
        return Err(Error::Conflict(format!(
            "run budget exceeded max_child_runs ({limit})"
        )));
    }
    if let Some(limit) = spec.max_total_tokens {
        if next_tokens > limit {
            return Err(Error::Conflict(format!(
                "run budget exceeded max_total_tokens ({limit})"
            )));
        }
        if next_unknown > 0 {
            return Err(Error::Conflict(
                "run token budget cannot be verified because model token usage was not reported"
                    .into(),
            ));
        }
    }
    // Only before a model call: a reply that is already paid for is never thrown away.
    if let Some(limit) = spec.max_cost_micro_usd
        && model_dispatches > 0
    {
        let (spent_usd, unpriced) = crate::usage::budget_cost(db, &root_run_id).await?;
        if spent_usd * 1_000_000.0 >= limit as f64 {
            return Err(Error::Conflict(format!(
                "run budget exceeded max_cost_micro_usd ({limit})"
            )));
        }
        if unpriced > 0 {
            return Err(Error::Conflict(
                "run cost budget cannot be verified because a model call has no complete price"
                    .into(),
            ));
        }
    }

    sqlx::query(
        "UPDATE run_budgets SET model_dispatches=?,tool_attempts=?,child_runs=?,total_tokens=?,unknown_tokens=?,updated_at=? WHERE root_run_id=?",
    )
    .bind(i64::try_from(next_model).map_err(|_| Error::Conflict("budget counter overflow".into()))?)
    .bind(i64::try_from(next_tools).map_err(|_| Error::Conflict("budget counter overflow".into()))?)
    .bind(
        i64::try_from(next_children)
            .map_err(|_| Error::Conflict("budget counter overflow".into()))?,
    )
    .bind(
        i64::try_from(next_tokens)
            .map_err(|_| Error::Conflict("budget counter overflow".into()))?,
    )
    .bind(
        i64::try_from(next_unknown)
            .map_err(|_| Error::Conflict("budget counter overflow".into()))?,
    )
    .bind(now())
    .bind(&root_run_id)
    .execute(&mut *db)
    .await?;
    Ok(())
}

/// Largest agent input, encoded: a string or an array of text and image parts.
pub const MAX_AGENT_INPUT_BYTES: usize = 4 * 1024 * 1024;

fn is_valid_image_media_type(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "image/png"
            | "png"
            | "image/jpeg"
            | "image/jpg"
            | "jpeg"
            | "jpg"
            | "image/gif"
            | "gif"
            | "image/webp"
            | "webp"
            | "image/heic"
            | "heic"
            | "image/heif"
            | "heif"
            | "image/svg+xml"
            | "svg"
    )
}

pub(crate) fn validate_agent_input(input: &Value) -> Result<()> {
    match input {
        Value::String(text) => {
            if text.len() > MAX_AGENT_INPUT_BYTES {
                return Err(Error::Invalid("agent input exceeds 4 MiB limit".into()));
            }
            Ok(())
        }
        Value::Array(parts) => {
            if parts.is_empty() {
                return Err(Error::Invalid(
                    "agent multimodal input must be a non-empty array".into(),
                ));
            }
            for part in parts {
                let Some(map) = part.as_object() else {
                    return Err(Error::Invalid(
                        "agent content part must be a JSON object".into(),
                    ));
                };
                match map.get("type").and_then(Value::as_str) {
                    Some("text") => {
                        if map.len() != 2 || !map.get("text").is_some_and(Value::is_string) {
                            return Err(Error::Invalid(
                                "text content part requires only string field 'text'".into(),
                            ));
                        }
                    }
                    Some("image") => {
                        if map.keys().any(|key| {
                            !matches!(
                                key.as_str(),
                                "type"
                                    | "data"
                                    | "base64"
                                    | "url"
                                    | "file_id"
                                    | "media_type"
                                    | "mime_type"
                                    | "detail"
                            )
                        }) {
                            return Err(Error::Invalid(
                                "image content part contains unsupported fields".into(),
                            ));
                        }
                        if let Some(detail) = map.get("detail") {
                            let Some(detail_str) = detail.as_str() else {
                                return Err(Error::Invalid("image detail must be a string".into()));
                            };
                            if !matches!(
                                detail_str.trim().to_ascii_lowercase().as_str(),
                                "low" | "high" | "auto"
                            ) {
                                return Err(Error::Invalid(
                                    "unsupported image detail setting".into(),
                                ));
                            }
                        }
                        let explicit_media = map.get("media_type").or_else(|| map.get("mime_type"));
                        if let Some(media_val) = explicit_media {
                            let Some(media_str) = media_val.as_str() else {
                                return Err(Error::Invalid(
                                    "image media_type must be a string".into(),
                                ));
                            };
                            if !is_valid_image_media_type(media_str) {
                                return Err(Error::Invalid("unsupported image media_type".into()));
                            }
                        }
                        let raw_data = map
                            .get("data")
                            .or_else(|| map.get("base64"))
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty());
                        let url_or_file = map
                            .get("url")
                            .or_else(|| map.get("file_id"))
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty());
                        if let Some(raw_data) = raw_data {
                            if let Some(rest) = raw_data.strip_prefix("data:")
                                && let Some((mime, encoded)) = rest.split_once(";base64,")
                            {
                                if encoded.is_empty()
                                    || (explicit_media.is_none()
                                        && !is_valid_image_media_type(mime))
                                {
                                    return Err(Error::Invalid(
                                        "invalid data URI in image content part".into(),
                                    ));
                                }
                            } else if explicit_media.is_none() {
                                return Err(Error::Invalid(
                                    "image content part with raw data requires 'media_type'".into(),
                                ));
                            }
                        } else if url_or_file.is_none() {
                            return Err(Error::Invalid(
                                "image content part requires non-empty 'data', 'url', or 'file_id'"
                                    .into(),
                            ));
                        }
                    }
                    _ => {
                        return Err(Error::Invalid("unsupported agent content part type".into()));
                    }
                }
            }
            if serde_json::to_vec(input)?.len() > MAX_AGENT_INPUT_BYTES {
                return Err(Error::Invalid("agent input exceeds 4 MiB limit".into()));
            }
            Ok(())
        }
        _ => Err(Error::Invalid(
            "agent input must be a string or a non-empty array of content parts".into(),
        )),
    }
}

/// New object ID: `<prefix>_<32 hex digits of UUIDv7>`. Time ordering improves index locality;
/// externally it stays an opaque string that clients must not parse, and legacy bare UUIDs remain valid.
pub(crate) fn typed_id(kind: IdKind) -> String {
    format!("{}_{}", kind.prefix(), uuid::Uuid::now_v7().simple())
}

/// Random suffix for non-object uses (such as backup file names); carries no identity semantics.
pub(crate) fn token() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}
pub(crate) fn now() -> String {
    chrono::Utc::now().to_rfc3339()
}
pub(crate) async fn insert_thread(
    db: impl sqlx::SqliteExecutor<'_>,
    title: Option<String>,
    resource_id: Option<String>,
) -> Result<Thread> {
    let resource_id = resource_id.unwrap_or_else(|| "local".into());
    if resource_id.starts_with("obsjob:") {
        return Err(Error::Invalid("reserved resource scope".into()));
    }
    let time = now();
    let thread = Thread {
        id: typed_id(IdKind::Thread).into(),
        title: title.unwrap_or_default(),
        archived: false,
        resource_id,
        created_at: time.clone(),
        updated_at: time,
    };
    sqlx::query("INSERT INTO threads VALUES (?,?)")
        .bind(&thread.id)
        .bind(encode(&thread)?)
        .execute(db)
        .await?;
    Ok(thread)
}
pub(crate) fn encode<T: Serialize>(value: &T) -> Result<String> {
    Ok(serde_json::to_string(value)?)
}
pub(crate) fn normalize_definition_snapshot(mut value: Value) -> Result<Value> {
    fn normalize(value: &mut Value) -> Result<()> {
        crate::options::normalize_workflow_snapshot_fields(value)?;
        if value.get("model").is_some()
            && value.get("instructions").is_some()
            && (value.get("max_turns").is_some() || value.get("max_steps").is_some())
        {
            crate::options::normalize_agent_snapshot_fields(value)?;
            if let Some(object) = value.as_object_mut() {
                // Defaults are equivalent to fields missing from old snapshots; model text, tool schemas and user data are not traversed.
                if object.get("max_processor_retries").and_then(Value::as_u64) == Some(0) {
                    object.remove("max_processor_retries");
                }
                object
                    .entry("input_processors")
                    .or_insert_with(|| json!([]));
                object
                    .entry("output_processors")
                    .or_insert_with(|| json!([]));
            }
        }
        // Normalize permission keys only at explicit Tool positions of frozen definitions; user schemas are not recursed into.
        if value.get("input_schema").is_some()
            && value.get("output_schema").is_some()
            && value.get("id").is_some()
            && value.get("version").is_some()
        {
            crate::options::normalize_tool_snapshot_fields(value)?;
        }
        if let Some(tools) = value.get_mut("tools").and_then(Value::as_array_mut) {
            for tool in tools {
                crate::options::normalize_tool_snapshot_fields(tool)?;
            }
        }
        if let Some(dependencies) = value.get_mut("dependencies").and_then(Value::as_object_mut) {
            for dependency in dependencies.values_mut() {
                normalize(dependency)?;
            }
        }
        Ok(())
    }
    normalize(&mut value)?;
    Ok(value)
}

/// All current-Run reads and writes are projected within the caller's single database snapshot.
/// The condition of the index `runs_open`, which only a query with the same condition can use.
const OPEN_RUN: &str = "json_extract(r.data,'$.status') NOT IN ('success','completed','failed','canceled','cancelled','tripwire')";
/// Lists the runs that have not ended.
pub(crate) const OPEN_RUNS_V25_DDL: &str = "CREATE INDEX runs_open ON runs(id) WHERE json_extract(data,'$.status') NOT IN ('success','completed','failed','canceled','cancelled','tripwire')";

/// Whether a run that has not ended belongs to one of `threads`, a condition on `r.thread_id` with
/// one parameter.
pub(crate) async fn has_open_run(
    db: &mut sqlx::SqliteConnection,
    threads: &str,
    bound: &str,
) -> Result<bool> {
    let query = format!(
        "SELECT EXISTS(SELECT 1 FROM runs r INDEXED BY runs_open WHERE {OPEN_RUN} AND {threads})"
    );
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(query))
        .bind(bound)
        .fetch_one(db)
        .await?)
}
/// The threads that a listing covers, as a condition on `r.thread_id` with `?1` for the thread and
/// `?2` for the resource. Each case is spelled out, so that SQLite can use its index.
fn listed_threads(thread: bool, resource: bool) -> &'static str {
    match (thread, resource) {
        (true, true) => {
            "r.thread_id=?1 AND r.thread_id IN (SELECT id FROM threads WHERE json_extract(data,'$.resource_id')=?2)"
        }
        (true, false) => "r.thread_id=?1 AND ?2 IS NULL",
        (false, true) => {
            "?1 IS NULL AND r.thread_id IN (SELECT id FROM threads WHERE json_extract(data,'$.resource_id')=?2)"
        }
        (false, false) => "?1 IS NULL AND ?2 IS NULL",
    }
}
pub(crate) async fn project_run(db: &mut sqlx::SqliteConnection, run: &mut Run) -> Result<()> {
    crate::suspension::project_run_suspensions(db, run).await?;
    project_finish_reason(run);
    Ok(())
}
fn project_finish_reason(run: &mut Run) {
    run.finish_reason = match run.status {
        _ if run.target.kind != TargetKind::Agent => None,
        RunStatus::Suspended => Some(crate::FinishReason::Suspended),
        RunStatus::Tripwire => Some(crate::FinishReason::Tripwire),
        RunStatus::Failed => Some(crate::FinishReason::Error),
        RunStatus::Success => run.finish_reason.take(),
        _ => None,
    };
}
pub(crate) fn decode<T: DeserializeOwned>(value: &str) -> Result<T> {
    Ok(serde_json::from_str(value)?)
}

#[derive(Clone, Copy)]
pub(crate) enum AdmissionOrigin<'a> {
    Delegation {
        peer: &'a str,
        request: &'a crate::delegation::SubmitRequest,
    },
    Direct,
    Inbox {
        inbox_id: &'a str,
    },
    /// A hidden model run that serves another run and spends from its budget.
    Helper {
        parent_run_id: &'a crate::RunId,
    },
    ObservationJob,
    DirectTool {
        tool_id: &'a str,
    },
    Preview {
        agent_id: &'a str,
        request: &'a crate::config::AgentPreviewRequest,
    },
    ExperimentCase {
        experiment_id: &'a str,
        case_id: &'a str,
    },
    Task {
        task_id: &'a str,
    },
    Judge {
        experiment_id: &'a str,
        case_id: &'a str,
        scorer_index: usize,
    },
}

fn validate_decline_reason(reason: Option<&str>) -> Result<()> {
    if reason.is_some_and(|value| value.len() > 4096) {
        return Err(Error::Invalid("rejection reason exceeds 4096 bytes".into()));
    }
    Ok(())
}

/// Write transactions always take the write lock up front: a deferred transaction upgrading after a read
/// would fail with SQLITE_BUSY_SNAPSHOT on concurrent commits (busy_timeout does not help).
pub(crate) const BEGIN_WRITE: &str = "BEGIN IMMEDIATE";

/// Registers the vector extension with every SQLite connection this process opens.
fn register_sqlite_extensions() {
    static REGISTER: std::sync::Once = std::sync::Once::new();
    REGISTER.call_once(|| {
        // SAFETY: `sqlite3_vec_init` is the extension entry point compiled into this binary
        // against the same SQLite library sqlx links; auto-extension registration only stores
        // the function pointer, which SQLite calls with the documented signature.
        let code = unsafe {
            libsqlite3_sys::sqlite3_auto_extension(Some(std::mem::transmute::<
                *const (),
                unsafe extern "C" fn(
                    *mut libsqlite3_sys::sqlite3,
                    *mut *mut std::os::raw::c_char,
                    *const libsqlite3_sys::sqlite3_api_routines,
                ) -> std::os::raw::c_int,
            >(
                sqlite_vec::sqlite3_vec_init as *const (),
            )))
        };
        if code != libsqlite3_sys::SQLITE_OK {
            tracing::warn!(code, "cannot register the SQLite vector extension");
        }
    });
}

/// A caller canceled in the middle of BEGIN must not hand an open transaction to the next one. SQLx
/// rolls such a transaction back; as a second line of defense, a connection that still reports one
/// when it returns to the pool is closed instead of reused.
///
/// Statements keep the plan they were prepared with. By default SQLite prepares many of them again
/// whenever a parameter gets a new value, which took a fifth of the time spent in the database.
fn sqlite_pool_options(queues: Arc<crate::queues::QueueChanges>) -> SqlitePoolOptions {
    register_sqlite_extensions();
    SqlitePoolOptions::new()
        .max_connections(3)
        // A connection to a local file does not go away between two uses, and asking it every time
        // costs as much as a small query.
        .test_before_acquire(false)
        .after_connect(move |connection, _| {
            let queues = queues.clone();
            Box::pin(async move {
                let mut handle = connection.lock_handle().await?;
                handle.set_update_hook(move |change| queues.table_changed(change.table));
                // SAFETY: the handle is locked, so the connection is open and not in use, and this
                // option takes an int and an optional output pointer.
                let code = unsafe {
                    libsqlite3_sys::sqlite3_db_config(
                        handle.as_raw_handle().as_ptr(),
                        libsqlite3_sys::SQLITE_DBCONFIG_ENABLE_QPSG,
                        1 as std::os::raw::c_int,
                        std::ptr::null_mut::<std::os::raw::c_int>(),
                    )
                };
                if code != libsqlite3_sys::SQLITE_OK {
                    tracing::warn!(code, "cannot keep SQLite from preparing statements again");
                }
                Ok(())
            })
        })
        .after_release(|connection, _| {
            Box::pin(async move {
                if !connection.is_in_transaction() {
                    return Ok(true);
                }
                // A normal Transaction::drop has queued a rollback; flush it before deciding so healthy connections are not closed.
                connection.ping().await?;
                Ok(!connection.is_in_transaction())
            })
        })
}

pub(crate) struct Inner {
    /// For reading. Single statements may write through it as well.
    pub(crate) pool: sqlx::SqlitePool,
    /// What background workers have to do, and the one connection for every write transaction; see
    /// [`Runtime::begin_write`].
    pub(crate) queues: crate::queues::Queues,
    pub(crate) delegation_transport:
        std::sync::RwLock<Option<Arc<dyn crate::delegation::DelegationTransport>>>,
    pub(crate) registry: Registry,
    /// Only appends exact model versions; the static registry and bound runs are never replaced.
    models:
        std::sync::RwLock<std::collections::HashMap<crate::ModelRef, (String, crate::AgentModel)>>,
    _workspace_files: crate::workspace_files::WorkspaceFiles,
    pub(crate) gate: Mutex<()>,
    notify: broadcast::Sender<()>,
    pub(crate) hub: Arc<crate::notify::EventHub>,
    pub(crate) progress: crate::progress::ProgressHub,
    /// Scheduler wakeup: a single permit coalesces bursts of commits without losing the last one.
    pub(crate) sched: Arc<tokio::sync::Notify>,
    cancellations: std::sync::Mutex<
        std::collections::HashMap<String, (Option<String>, tokio_util::sync::CancellationToken)>,
    >,
    pub(crate) shutdown: tokio_util::sync::CancellationToken,
    pub(crate) tasks: tokio_util::task::TaskTracker,
    scheduled: std::sync::Mutex<std::collections::HashMap<crate::RunId, bool>>,
    verified_runs: std::sync::Mutex<std::collections::HashSet<crate::RunId>>,
    pub(crate) has_budgets: std::sync::atomic::AtomicBool,
    pub(crate) has_schedules: std::sync::atomic::AtomicBool,
    pub(crate) has_tasks: std::sync::atomic::AtomicBool,
    pub(crate) has_background: std::sync::atomic::AtomicBool,
    pub(crate) has_inbox: std::sync::atomic::AtomicBool,
    pub(crate) has_timers: std::sync::atomic::AtomicBool,
}
/// Durable runtime. Clones share the database, active tasks and the exclusive workspace lock.
/// The lock is released only after all clones and tasks exit; shutdown does not release it while clones are still held.
#[derive(Clone)]
pub struct Runtime {
    pub(crate) inner: Arc<Inner>,
}
pub(crate) struct WriteTxn<'a> {
    tx: sqlx::Transaction<'a, sqlx::Sqlite>,
    _guard: tokio::sync::MutexGuard<'a, ()>,
    runtime: &'a Runtime,
    watermarks: Vec<(crate::RunId, u64)>,
    wake_sched: bool,
}

fn notify_committed(runtime: &Runtime, watermarks: &[(crate::RunId, u64)], wake_sched: bool) {
    if watermarks.is_empty() {
        runtime.inner.hub.mark_dirty();
    } else {
        runtime.inner.hub.publish(watermarks);
    }
    let _ = runtime.inner.notify.send(());
    if wake_sched {
        runtime.inner.sched.notify_one();
    }
}

impl<'a> WriteTxn<'a> {
    pub(crate) fn mark_scheduler_dirty(&mut self) {
        self.wake_sched = true;
    }
    pub(crate) fn mark_timer_dirty(&mut self) {
        self.runtime
            .inner
            .has_timers
            .store(true, std::sync::atomic::Ordering::Release);
        self.wake_sched = true;
    }
    pub(crate) fn transaction(&mut self) -> &mut Transaction<'a, Sqlite> {
        &mut self.tx
    }
    pub(crate) async fn get_run(&mut self, run_id: &crate::RunId) -> Result<Run> {
        let row = sqlx::query("SELECT data FROM runs WHERE id=?")
            .bind(run_id)
            .fetch_optional(&mut *self.tx)
            .await?
            .ok_or_else(|| Error::NotFound("run does not exist".into()))?;
        let mut run = decode(row.get(0))?;
        project_run(&mut self.tx, &mut run).await?;
        Ok(run)
    }
    pub(crate) async fn list_nodes(
        &mut self,
        run_id: &crate::RunId,
    ) -> Result<Vec<crate::NodeInstance>> {
        let rows = sqlx::query("SELECT id,kind,status,revision,input,output,error,created_at,updated_at,run_id,node_path,iteration_path FROM node_instances WHERE run_id=? ORDER BY rowid").bind(run_id).fetch_all(&mut *self.tx).await?;
        rows.iter()
            .map(|row| {
                let key = crate::NodeKey {
                    run_id: row.get(9),
                    node_path: decode(row.get(10))?,
                    iteration_path: decode(row.get(11))?,
                };
                node_from_row(key, row)
            })
            .collect()
    }
    pub(crate) async fn get_stop(
        &mut self,
        run_id: &crate::RunId,
    ) -> Result<Option<crate::StopIntent>> {
        let row =
            sqlx::query("SELECT stop_kind,error,requested_at FROM run_controls WHERE run_id=?")
                .bind(run_id)
                .fetch_optional(&mut *self.tx)
                .await?;
        row.map(|row| {
            Ok(crate::StopIntent {
                kind: decode(row.get(0))?,
                error: row
                    .get::<Option<String>, _>(1)
                    .map(|v| decode(&v))
                    .transpose()?,
                requested_at: row.get(2),
            })
        })
        .transpose()
    }
    pub(crate) fn db(&mut self) -> &mut sqlx::SqliteConnection {
        &mut self.tx
    }
    pub(crate) async fn append_event(
        &mut self,
        run: &mut Run,
        kind: crate::EventKind,
        data: Value,
    ) -> Result<()> {
        Runtime::save(&mut self.tx, run, kind, data).await?;
        self.watermarks.push((run.id.clone(), run.last_seq));
        if matches!(
            kind,
            crate::EventKind::WorkflowStepWaiting
                | crate::EventKind::RuzaWaitResumed
                | crate::EventKind::RuzaWaitCanceled
        ) || (matches!(kind, crate::EventKind::RuzaRunStatus)
            && matches!(
                run.status,
                RunStatus::Success | RunStatus::Failed | RunStatus::Canceled | RunStatus::Tripwire
            )
            && (self
                .runtime
                .inner
                .has_inbox
                .load(std::sync::atomic::Ordering::Acquire)
                || self
                    .runtime
                    .inner
                    .has_background
                    .load(std::sync::atomic::Ordering::Acquire)))
        {
            self.wake_sched = true;
        }
        Ok(())
    }
    pub(crate) async fn ensure_node(
        &mut self,
        key: &crate::NodeKey,
        kind: crate::NodeKind,
        input: &Value,
    ) -> Result<crate::NodeInstance> {
        let node_path = encode(&key.node_path)?;
        let iteration_path = encode(&key.iteration_path)?;
        let time = now();
        sqlx::query("INSERT OR IGNORE INTO node_instances(id,run_id,node_path,iteration_path,kind,status,revision,input,output,error,created_at,updated_at) VALUES (?,?,?,?,?,?,0,?,NULL,NULL,?,?)")
            .bind(typed_id(IdKind::Node)).bind(&key.run_id).bind(&node_path).bind(&iteration_path).bind(encode(&kind)?).bind(encode(&crate::NodeStatus::Pending)?).bind(encode(input)?).bind(&time).bind(&time).execute(&mut *self.tx).await?;
        let row = sqlx::query("SELECT id,kind,status,revision,input,output,error,created_at,updated_at FROM node_instances WHERE run_id=? AND node_path=? AND iteration_path=?")
            .bind(&key.run_id).bind(node_path).bind(iteration_path).fetch_one(&mut *self.tx).await?;
        let node = node_from_row(key.clone(), &row)?;
        if node.kind != kind || node.input != *input {
            return Err(Error::Conflict("node definition or input changed".into()));
        }
        Ok(node)
    }
    pub(crate) async fn transition_node(
        &mut self,
        id: &str,
        expected_revision: u64,
        status: crate::NodeStatus,
        output: Option<Value>,
        error: Option<crate::ErrorBody>,
    ) -> Result<crate::NodeInstance> {
        let result = sqlx::query("UPDATE node_instances SET status=?,output=?,error=?,revision=revision+1,updated_at=? WHERE id=? AND revision=?")
            .bind(encode(&status)?).bind(output.as_ref().map(encode).transpose()?).bind(error.as_ref().map(encode).transpose()?).bind(now()).bind(id).bind(i64::try_from(expected_revision).map_err(|_| Error::Invalid("node version out of range".into()))?).execute(&mut *self.tx).await?;
        if result.rows_affected() != 1 {
            return Err(Error::Conflict(
                "node does not exist or version conflict".into(),
            ));
        }
        let row = sqlx::query("SELECT id,kind,status,revision,input,output,error,created_at,updated_at,run_id,node_path,iteration_path FROM node_instances WHERE id=?").bind(id).fetch_one(&mut *self.tx).await?;
        let key = crate::NodeKey {
            run_id: row.get(9),
            node_path: decode(row.get(10))?,
            iteration_path: decode(row.get(11))?,
        };
        node_from_row(key, &row)
    }
    pub(crate) async fn request_stop(
        &mut self,
        run_id: &crate::RunId,
        intent: &crate::StopIntent,
    ) -> Result<crate::StopIntent> {
        let inserted = sqlx::query("INSERT OR IGNORE INTO run_controls(run_id,stop_kind,error,requested_at) VALUES (?,?,?,?)")
            .bind(run_id).bind(encode(&intent.kind)?).bind(intent.error.as_ref().map(encode).transpose()?).bind(&intent.requested_at).execute(&mut *self.tx).await?;
        let row =
            sqlx::query("SELECT stop_kind,error,requested_at FROM run_controls WHERE run_id=?")
                .bind(run_id)
                .fetch_one(&mut *self.tx)
                .await?;
        let saved = crate::StopIntent {
            kind: decode(row.get(0))?,
            error: row
                .get::<Option<String>, _>(1)
                .map(|e| decode(&e))
                .transpose()?,
            requested_at: row.get(2),
        };
        if inserted.rows_affected() == 1 {
            let row = sqlx::query("SELECT data FROM runs WHERE id=?")
                .bind(run_id)
                .fetch_optional(&mut *self.tx)
                .await?
                .ok_or_else(|| Error::NotFound("run does not exist".into()))?;
            let mut run: Run = decode(row.get(0))?;
            run.pending_approvals.clear();
            self.append_event(
                &mut run,
                crate::EventKind::RuzaStopRequested,
                serde_json::json!({"kind":saved.kind,"error":saved.error}),
            )
            .await?;
            crate::suspension::cancel_pending(self, &mut run).await?;
        }
        Ok(saved)
    }
    pub(crate) async fn commit_tool_result(self) -> Result<()> {
        self.tx.commit().await?;
        #[cfg(feature = "test-hooks")]
        test_commit_barrier().await?;
        notify_committed(self.runtime, &self.watermarks, self.wake_sched);
        Ok(())
    }
    pub(crate) async fn commit_agent_child_result(self) -> Result<()> {
        #[cfg(feature = "test-hooks")]
        crate::delegation::coordinator::test_child_result_barrier("before").await?;
        self.tx.commit().await?;
        #[cfg(feature = "test-hooks")]
        crate::delegation::coordinator::test_child_result_barrier("after").await?;
        notify_committed(self.runtime, &self.watermarks, self.wake_sched);
        Ok(())
    }
    pub(crate) async fn commit(self) -> Result<()> {
        self.tx.commit().await?;
        notify_committed(self.runtime, &self.watermarks, self.wake_sched);
        Ok(())
    }
}
fn node_from_row(
    key: crate::NodeKey,
    row: &sqlx::sqlite::SqliteRow,
) -> Result<crate::NodeInstance> {
    Ok(crate::NodeInstance {
        id: row.get(0),
        key,
        kind: decode(row.get(1))?,
        status: decode(row.get(2))?,
        revision: u64::try_from(row.get::<i64, _>(3))
            .map_err(|_| Error::Internal("invalid node version".into()))?,
        input: decode(row.get(4))?,
        output: row
            .get::<Option<String>, _>(5)
            .map(|v| decode(&v))
            .transpose()?,
        error: row
            .get::<Option<String>, _>(6)
            .map(|v| decode(&v))
            .transpose()?,
        created_at: row.get(7),
        updated_at: row.get(8),
    })
}
impl Runtime {
    /// Opens the SQLite workspace and recovers runs; returns a conflict when another process holds the lock.
    /// Tools found started without a persisted result are marked as outcome unknown.
    pub async fn open(path: impl AsRef<Path>, registry: Registry) -> Result<Self> {
        Self::open_workspace(path.as_ref(), Some(registry)).await
    }

    /// Opens the workspace for keyless inspection and session management.
    /// Recovery identifies unknown effects. This entry point leaves dispatch of
    /// recovered work to a subsequent open with the workspace's execution registry.
    pub async fn open_admin(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_workspace(path.as_ref(), None).await
    }

    async fn open_workspace(path: &Path, registry: Option<Registry>) -> Result<Self> {
        let start_workers = registry.is_some();
        let registry = registry.unwrap_or_default();
        let workspace_files = crate::workspace_files::WorkspaceFiles::open(path)?;
        let path = workspace_files.path.clone();
        registry.prepare_in_background();
        let options = SqliteConnectOptions::new()
            .filename(&path)
            .create_if_missing(false)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            // Clears freed space in pages that are written anyway, so that deleting a thread does
            // not leave pieces of its earlier states behind.
            .pragma("secure_delete", "FAST")
            .foreign_keys(true);
        let queues = Arc::new(crate::queues::QueueChanges::default());
        let pool = sqlite_pool_options(queues.clone())
            .connect_with(options.clone())
            .await?;
        // A commit makes the page caches of all other connections stale, so writes stay on one.
        let writer = sqlite_pool_options(queues.clone())
            .max_connections(1)
            .connect_lazy_with(options);
        workspace_files.check()?;
        crate::migration::migrate(&pool, &path, &registry).await?;
        workspace_files.check()?;
        let (has_budgets, has_schedules, has_tasks, has_inbox, has_timers, has_background): (
            i64,
            i64,
            i64,
            i64,
            i64,
            i64,
        ) = sqlx::query_as(
            "SELECT \
                EXISTS(SELECT 1 FROM run_budgets), \
                EXISTS(SELECT 1 FROM schedules WHERE status='active'), \
                EXISTS(SELECT 1 FROM tasks WHERE enqueue_state='queued'), \
                EXISTS(SELECT 1 FROM thread_inbox WHERE status='queued'), \
                EXISTS(SELECT 1 FROM waits WHERE wake_at_s IS NOT NULL), \
                EXISTS(SELECT 1 FROM background_tasks)",
        )
        .fetch_one(&pool)
        .await?;
        let (notify, _) = broadcast::channel(256);
        let runtime = Self {
            inner: Arc::new(Inner {
                pool,
                queues: crate::queues::Queues {
                    changes: queues,
                    writer,
                },
                delegation_transport: std::sync::RwLock::new(None),
                registry,
                models: std::sync::RwLock::new(std::collections::HashMap::new()),
                _workspace_files: workspace_files,
                gate: Mutex::new(()),
                notify,
                hub: Arc::new(crate::notify::EventHub::default()),
                progress: crate::progress::ProgressHub::default(),
                sched: Arc::new(tokio::sync::Notify::new()),
                cancellations: std::sync::Mutex::new(std::collections::HashMap::new()),
                shutdown: tokio_util::sync::CancellationToken::new(),
                tasks: tokio_util::task::TaskTracker::new(),
                scheduled: std::sync::Mutex::new(std::collections::HashMap::new()),
                verified_runs: std::sync::Mutex::new(std::collections::HashSet::new()),
                has_budgets: std::sync::atomic::AtomicBool::new(has_budgets != 0),
                has_schedules: std::sync::atomic::AtomicBool::new(has_schedules != 0),
                has_tasks: std::sync::atomic::AtomicBool::new(has_tasks != 0),
                has_background: std::sync::atomic::AtomicBool::new(has_background != 0),
                has_inbox: std::sync::atomic::AtomicBool::new(has_inbox != 0),
                has_timers: std::sync::atomic::AtomicBool::new(has_timers != 0),
            }),
        };
        runtime.sync_registered_definitions().await?;
        runtime.recover().await?;
        if !start_workers {
            return Ok(runtime);
        }
        runtime.apply_recovered_stops().await?;
        // The recovery scan must include previews; catalog filtering must not change background execution.
        let active_run_ids: Vec<crate::RunId> = sqlx::query_scalar(
            "SELECT id FROM runs INDEXED BY runs_open WHERE json_extract(data,'$.status') NOT IN ('success','completed','failed','canceled','cancelled','tripwire') AND json_extract(data,'$.status') IN ('waiting','running') ORDER BY rowid",
        )
        .fetch_all(&runtime.inner.pool)
        .await?;
        for run_id in active_run_ids {
            runtime.schedule(run_id);
        }
        runtime.recover_experiments().await?;
        crate::harness::start_dispatcher(&runtime)?;
        crate::notify::start_publisher(&runtime)?;
        crate::delegation::coordinator::start(&runtime)?;
        crate::memory::observations::semantic::start_worker(&runtime)?;
        crate::memory::compaction::start_worker(&runtime)?;
        crate::memory::titles::start_worker(&runtime)?;
        crate::channels::start_workers(&runtime).await?;
        Ok(runtime)
    }
    async fn sync_registered_definitions(&self) -> Result<()> {
        let mut tx = self.begin_write().await?;
        for (reference, model) in self.inner.registry.registered_models() {
            let descriptor = crate::agent::agent_model_snapshot(model);
            if let Some(row) =
                sqlx::query("SELECT descriptor FROM registered_models WHERE id=? AND version=?")
                    .bind(&reference.id)
                    .bind(&reference.version)
                    .fetch_optional(&mut *tx)
                    .await?
            {
                let old: Value = decode(row.get(0))?;
                if old != descriptor {
                    return Err(changed_version(
                        "model source",
                        &reference.id,
                        &reference.version,
                    ));
                }
            } else {
                sqlx::query("INSERT INTO registered_models(id,version,descriptor) VALUES(?,?,?)")
                    .bind(&reference.id)
                    .bind(&reference.version)
                    .bind(encode(&descriptor)?)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        for reference in self.inner.registry.registered_refs() {
            if reference.kind == crate::DefinitionKind::Agent {
                let collision: i64 = sqlx::query_scalar("SELECT (EXISTS(SELECT 1 FROM agent_config_drafts WHERE id=?) OR EXISTS(SELECT 1 FROM agent_config_versions WHERE id=?))").bind(&reference.id).bind(&reference.id).fetch_one(&mut *tx).await?;
                if collision != 0 {
                    return Err(Error::Conflict(
                        "host agent conflicts with stored configuration ID".into(),
                    ));
                }
            }
            let value = match reference.kind {
                crate::DefinitionKind::Tool => self
                    .inner
                    .registry
                    .tool_version(&reference.id, &reference.version)
                    .ok_or_else(|| Error::Conflict("tool version does not exist".into()))?
                    .snapshot()?,
                crate::DefinitionKind::Workflow => {
                    self.workflow_registration_snapshot(&reference.id, &reference.version)?
                }
                crate::DefinitionKind::Agent => {
                    self.agent_definition_snapshot_version(&reference.id, &reference.version)?
                }
                crate::DefinitionKind::Scorer => continue,
            };
            let kind = encode(&reference.kind)?;
            if let Some(row) = sqlx::query(
                "SELECT data FROM registered_definitions WHERE kind=? AND id=? AND version=?",
            )
            .bind(&kind)
            .bind(&reference.id)
            .bind(&reference.version)
            .fetch_optional(&mut *tx)
            .await?
            {
                let old: Value = decode(row.get(0))?;
                if normalize_definition_snapshot(old)? != normalize_definition_snapshot(value)? {
                    let kind = match reference.kind {
                        crate::DefinitionKind::Tool => "tool",
                        crate::DefinitionKind::Agent => "agent",
                        crate::DefinitionKind::Workflow => "workflow",
                        crate::DefinitionKind::Scorer => "scorer",
                    };
                    return Err(changed_version(kind, &reference.id, &reference.version));
                }
            } else {
                sqlx::query("INSERT INTO registered_definitions(kind,id,version,data,created_at) VALUES (?,?,?,?,?)").bind(kind).bind(&reference.id).bind(&reference.version).bind(encode(&value)?).bind(now()).execute(&mut *tx).await?;
            }
        }
        sqlx::query("DELETE FROM current_definitions")
            .execute(&mut *tx)
            .await?;
        for reference in self.inner.registry.current_refs() {
            sqlx::query("INSERT INTO current_definitions(kind,id,version) VALUES (?,?,?)")
                .bind(encode(&reference.kind)?)
                .bind(reference.id)
                .bind(reference.version)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }
    /// Starts a write transaction for a caller that already holds the gate.
    pub(crate) async fn begin_write(&self) -> Result<Transaction<'static, Sqlite>> {
        Ok(self.inner.queues.writer.begin_with(BEGIN_WRITE).await?)
    }
    pub(crate) async fn write_tx(&self) -> Result<WriteTxn<'_>> {
        let guard = self.inner.gate.lock().await;
        let tx = self.begin_write().await?;
        Ok(WriteTxn {
            tx,
            _guard: guard,
            runtime: self,
            watermarks: Vec::new(),
            wake_sched: false,
        })
    }
    pub(crate) async fn list_nodes(
        &self,
        run_id: &crate::RunId,
    ) -> Result<Vec<crate::NodeInstance>> {
        let rows = sqlx::query("SELECT id,kind,status,revision,input,output,error,created_at,updated_at,run_id,node_path,iteration_path FROM node_instances WHERE run_id=? ORDER BY rowid").bind(run_id).fetch_all(&self.inner.pool).await?;
        rows.iter()
            .map(|row| {
                let key = crate::NodeKey {
                    run_id: row.get(9),
                    node_path: decode(row.get(10))?,
                    iteration_path: decode(row.get(11))?,
                };
                node_from_row(key, row)
            })
            .collect()
    }
    /// Lists the persisted nodes of a run, ordered stably by path and loop iteration.
    pub async fn nodes(&self, run_id: &crate::RunId) -> Result<Vec<crate::NodeInstance>> {
        self.get_run(run_id).await?;
        let mut nodes = self.list_nodes(run_id).await?;
        nodes.sort_by(|a, b| {
            (&a.key.node_path, &a.key.iteration_path, &a.id).cmp(&(
                &b.key.node_path,
                &b.key.iteration_path,
                &b.id,
            ))
        });
        Ok(nodes)
    }
    #[cfg(feature = "mcp")]
    pub(crate) fn workflow_requires_interaction(&self, id: &str) -> Result<bool> {
        let workflow = self
            .inner
            .registry
            .workflows
            .get(id)
            .ok_or_else(|| Error::NotFound("workflow does not exist".into()))?;
        self.inner
            .registry
            .requires_interaction(&crate::DefinitionRef {
                kind: crate::DefinitionKind::Workflow,
                id: workflow.id.clone(),
                version: workflow.version.clone(),
            })
    }
    fn configured_agent_catalog(
        &self,
        id: &str,
        version: &str,
        config: &crate::AgentConfig,
    ) -> crate::CatalogDefinition {
        let model_ok = self.model_available(&config.model_ref);
        let mut tools_ok = true;
        let mut require_approval = false;
        for reference in &config.tool_refs {
            match self
                .inner
                .registry
                .tool_version(&reference.id, &reference.version)
            {
                Some(tool) => require_approval |= tool.definition.require_approval,
                None => tools_ok = false,
            }
        }
        crate::CatalogDefinition {
            id: id.into(),
            name: id.into(),
            title: None,
            request_context_schema: None,
            description: String::new(),
            version: version.into(),
            input_schema: json!({"type":"string"}),
            output_schema: config
                .structured_output
                .as_ref()
                .map(|output| output.schema.clone())
                .unwrap_or_else(|| json!({"type":"string"})),
            require_approval: tools_ok.then_some(require_approval),
            unavailable_reason: (!model_ok || !tools_ok)
                .then(|| "model source or tool version is unavailable".into()),
        }
    }
    /// Lists every version of the given definition registered by the host or published by configuration.
    pub async fn list_definition_versions(
        &self,
        kind: crate::DefinitionKind,
        id: &str,
    ) -> Result<Vec<crate::CatalogDefinition>> {
        if kind == crate::DefinitionKind::Agent
            && crate::memory::observations::semantic::is_internal_agent(id)
        {
            return Err(Error::NotFound("definition does not exist".into()));
        }
        let mut versions = self.inner.registry.definition_versions(&kind, id);
        if kind == crate::DefinitionKind::Agent && !self.inner.registry.has_static_agent_id(id) {
            let rows = sqlx::query(
                "SELECT version,config FROM agent_config_versions WHERE id=? ORDER BY version",
            )
            .bind(id)
            .fetch_all(&self.inner.pool)
            .await?;
            for row in rows {
                let version: String = row.get(0);
                let config: crate::AgentConfig = decode(row.get(1))?;
                versions.push(self.configured_agent_catalog(id, &version, &config));
            }
        }
        if kind == crate::DefinitionKind::Workflow {
            for version in &mut versions {
                self.refresh_workflow_catalog(version).await;
            }
        }
        versions.sort_by(|a, b| a.version.cmp(&b.version));
        if versions.is_empty() {
            return Err(Error::NotFound("definition does not exist".into()));
        }
        Ok(versions)
    }
    /// Returns redacted catalog information for an exact version.
    pub async fn get_definition(
        &self,
        reference: &crate::DefinitionRef,
    ) -> Result<crate::CatalogDefinition> {
        self.list_definition_versions(reference.kind.clone(), &reference.id)
            .await?
            .into_iter()
            .find(|value| value.version == reference.version)
            .ok_or_else(|| Error::NotFound("definition version does not exist".into()))
    }
    /// Lists redacted host-registered model sources; available means configured, not health-checked.
    pub fn model_sources(&self) -> Vec<crate::ModelSource> {
        let mut sources = self.inner.registry.model_sources();
        sources.extend(self.inner.models.read().unwrap().iter().map(
            |(reference, (name, model))| Self::model_source(reference.clone(), name.clone(), model),
        ));
        sources.sort_by(|a, b| {
            (&a.reference.id, &a.reference.version).cmp(&(&b.reference.id, &b.reference.version))
        });
        sources
    }
    fn model_source(
        reference: crate::ModelRef,
        name: String,
        model: &crate::AgentModel,
    ) -> crate::ModelSource {
        let (provider, model_name) = model.provider_model();
        crate::ModelSource {
            reference,
            name,
            provider: provider.into(),
            model: if provider == "scripted" {
                "scripted".into()
            } else {
                model_name.into()
            },
            available: model.available(),
        }
    }
    pub(crate) fn model_version(&self, reference: &crate::ModelRef) -> Option<crate::AgentModel> {
        self.inner
            .registry
            .model_version(reference)
            .cloned()
            .or_else(|| {
                self.inner
                    .models
                    .read()
                    .unwrap()
                    .get(reference)
                    .map(|(_, model)| model.clone())
            })
    }
    pub(crate) fn model_available(&self, reference: &crate::ModelRef) -> bool {
        self.inner.registry.model_available(reference)
            || self
                .inner
                .models
                .read()
                .unwrap()
                .get(reference)
                .is_some_and(|(_, model)| model.available())
    }
    /// Appends an immutable model source; the SDK holds credentials only in memory, and hosts rebuild every historical handle before a cold start.
    /// Repeated references within one runtime always conflict; existing handles and `current` are never replaced.
    pub async fn register_model_source(
        &self,
        reference: crate::ModelRef,
        name: impl Into<String>,
        model: crate::AgentModel,
    ) -> Result<crate::ModelSource> {
        if reference.id.is_empty() || reference.version.is_empty() {
            return Err(Error::Invalid(
                "model source reference cannot be empty".into(),
            ));
        }
        model.validate()?;
        let name = name.into();
        // The lock covers both the durable commit and in-memory publication so concurrent same-reference writes cannot overwrite each other after commit.
        let _guard = self.inner.gate.lock().await;
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        if self.model_version(&reference).is_some() {
            return Err(Error::Conflict(
                "model source reference is already registered".into(),
            ));
        }
        let descriptor = crate::agent::agent_model_snapshot(&model);
        let mut tx = self.begin_write().await?;
        let stored: Option<String> =
            sqlx::query_scalar("SELECT descriptor FROM registered_models WHERE id=? AND version=?")
                .bind(&reference.id)
                .bind(&reference.version)
                .fetch_optional(&mut *tx)
                .await?;
        if let Some(stored) = stored {
            if decode::<Value>(&stored)? != descriptor {
                return Err(changed_version(
                    "model source",
                    &reference.id,
                    &reference.version,
                ));
            }
        } else {
            sqlx::query("INSERT INTO registered_models(id,version,descriptor) VALUES(?,?,?)")
                .bind(&reference.id)
                .bind(&reference.version)
                .bind(encode(&descriptor)?)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        let source = Self::model_source(reference.clone(), name.clone(), &model);
        self.inner
            .models
            .write()
            .unwrap()
            .insert(reference, (name, model));
        Ok(source)
    }
    /// Merges the current host and persisted configuration catalog; entries with missing dependencies are shown as unavailable.
    pub async fn catalog(&self) -> Result<crate::Catalog> {
        let mut catalog = self.inner.registry.catalog();
        let mut tx = self.inner.pool.begin().await?;
        let rows = sqlx::query("SELECT c.id,c.version,v.config FROM agent_config_current c JOIN agent_config_versions v ON v.id=c.id AND v.version=c.version ORDER BY c.id").fetch_all(&mut *tx).await?;
        for row in rows {
            let id: String = row.get(0);
            let version: String = row.get(1);
            let config: crate::AgentConfig = decode(row.get(2))?;
            catalog
                .agents
                .push(self.configured_agent_catalog(&id, &version, &config));
        }
        tx.commit().await?;
        for workflow in &mut catalog.workflows {
            self.refresh_workflow_catalog(workflow).await;
        }
        catalog.agents.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(catalog)
    }
    /// Subscribes to global change notifications: commits to any run wake subscribers. Notifications only wake;
    /// query facts with [`Runtime::events`]. Use [`Runtime::watch_run`] when only one run matters
    /// to avoid repeated wakeups from unrelated commits.
    pub fn subscribe(&self) -> broadcast::Receiver<()> {
        self.inner.notify.subscribe()
    }
    /// Subscribes to live tool output of every run; filter by `run_id`. Best-effort and not
    /// persisted: a slow subscriber loses lines and nothing is replayed after reconnecting.
    pub fn tool_progress(&self) -> broadcast::Receiver<crate::progress::ToolProgress> {
        self.inner.progress.subscribe()
    }
    /// Whether an exact version and its bound dependencies require user interaction.
    pub async fn requires_interaction(&self, reference: &crate::DefinitionRef) -> Result<bool> {
        if reference.kind == crate::DefinitionKind::Agent
            && reference.version.starts_with("preview-")
        {
            return Err(Error::Invalid(
                "preview version must be run through preview entry".into(),
            ));
        }
        if reference.kind == crate::DefinitionKind::Workflow {
            return self
                .workflow_ref_requires_interaction(&reference.id, &reference.version)
                .await;
        }
        if reference.kind != crate::DefinitionKind::Agent
            || self.inner.registry.has_static_agent_id(&reference.id)
        {
            return self.inner.registry.requires_interaction(reference);
        }
        self.resolve_agent_definition(reference).await?;
        let bindings = self.published_agent_bindings(reference).await?;
        let mut required = false;
        for (id, version) in bindings {
            required |= self
                .inner
                .registry
                .tool_version(&id, &version)
                .ok_or_else(|| Error::Conflict("tool version is unavailable".into()))?
                .definition
                .require_approval;
        }
        Ok(required)
    }
    pub(crate) async fn resolve_agent_definition(
        &self,
        reference: &crate::DefinitionRef,
    ) -> Result<crate::AgentDefinition> {
        if reference.kind != crate::DefinitionKind::Agent {
            return Err(Error::Invalid("target is not an agent".into()));
        }
        if self.inner.registry.has_static_agent_id(&reference.id) {
            self.inner
                .registry
                .agent_version(&reference.id, &reference.version)
                .cloned()
                .ok_or_else(|| Error::Conflict("agent version is unavailable".into()))
        } else {
            self.materialize_agent_config(reference).await
        }
    }
    /// First preview admission configuration is not yet committed and must be read in the same transaction that creates the run.
    pub(crate) async fn resolve_agent_definition_in_tx(
        &self,
        db: &mut sqlx::SqliteConnection,
        reference: &crate::DefinitionRef,
    ) -> Result<crate::AgentDefinition> {
        if reference.kind != crate::DefinitionKind::Agent {
            return Err(Error::Invalid("target is not an agent".into()));
        }
        if self.inner.registry.has_static_agent_id(&reference.id) {
            self.resolve_agent_definition(reference).await
        } else {
            self.materialize_agent_config_in_tx(db, reference).await
        }
    }
    pub(crate) async fn resolve_agent_bindings(
        &self,
        reference: &crate::DefinitionRef,
    ) -> Result<std::collections::BTreeMap<String, String>> {
        if self.inner.registry.has_static_agent_id(&reference.id) {
            Ok(self
                .inner
                .registry
                .agent_bindings(&reference.id, &reference.version)?
                .clone())
        } else {
            self.published_agent_bindings(reference).await
        }
    }
    pub(crate) async fn resolve_agent_snapshot(
        &self,
        reference: &crate::DefinitionRef,
    ) -> Result<Value> {
        if self.inner.registry.has_static_agent_id(&reference.id) {
            self.agent_definition_snapshot_version(&reference.id, &reference.version)
        } else {
            self.published_agent_snapshot(reference).await
        }
    }
    fn direct_tool_definition_snapshot(&self, target_id: &str, version: &str) -> Result<Value> {
        let tool_id = target_id
            .strip_prefix(DIRECT_TOOL_TARGET_PREFIX)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| Error::Conflict("invalid direct tool target".into()))?;
        let tool = self
            .inner
            .registry
            .tool_version(tool_id, version)
            .ok_or_else(|| Error::Conflict("tool version is unavailable".into()))?;
        let synthetic = crate::Workflow::new(
            target_id.to_owned(),
            version.to_owned(),
            crate::WorkflowNode::tool("root", tool_id),
        );
        Ok(json!({
            "workflow": synthetic,
            "tools": [tool.snapshot()?],
            "dependencies": {},
        }))
    }
    pub(crate) async fn check_definition(&self, run: &Run) -> Result<()> {
        let version = run
            .target
            .version
            .as_deref()
            .ok_or_else(|| Error::Conflict("run is missing definition version".into()))?;
        if self.inner.verified_runs.lock().unwrap().contains(&run.id) {
            return Ok(());
        }
        let row = sqlx::query("SELECT data FROM definitions WHERE run_id=?")
            .bind(&run.id)
            .fetch_one(&self.inner.pool)
            .await?;
        let expected = match run.target.kind {
            TargetKind::Workflow if run.target.id.starts_with(DIRECT_TOOL_TARGET_PREFIX) => {
                self.direct_tool_definition_snapshot(&run.target.id, version)?
            }
            TargetKind::Workflow => {
                self.workflow_definition_snapshot(&run.target.id, version)
                    .await?
            }
            TargetKind::Agent => {
                self.resolve_agent_snapshot(&crate::DefinitionRef {
                    kind: crate::DefinitionKind::Agent,
                    id: run.target.id.clone(),
                    version: version.into(),
                })
                .await?
            }
        };
        if normalize_definition_snapshot(expected)?
            != normalize_definition_snapshot(decode::<Value>(row.get(0))?)?
        {
            return Err(Error::Conflict(
                "workflow or tool definition changed".into(),
            ));
        }
        let mut verified = self.inner.verified_runs.lock().unwrap();
        if verified.len() >= 4096 {
            verified.clear();
        }
        verified.insert(run.id.clone());
        Ok(())
    }
    /// Model calls only need the cancellation signal; no tool-author context without execution ownership is built.
    pub(crate) fn begin_model(&self, key: &str) -> tokio_util::sync::CancellationToken {
        let cancelled = self.inner.shutdown.child_token();
        self.inner
            .cancellations
            .lock()
            .unwrap()
            .insert(key.to_owned(), (None, cancelled.clone()));
        cancelled
    }
    pub(crate) async fn begin_tool_context(
        &self,
        db: &mut sqlx::SqliteConnection,
        run_id: &crate::RunId,
        call_id: &crate::CallId,
        attempt_id: &str,
    ) -> Result<ToolContext> {
        let row = sqlx::query("SELECT r.request,t.data,r.data,d.data,n.id,n.kind,n.node_path,n.iteration_path,c.tool_id FROM calls c JOIN runs r ON r.id=c.run_id JOIN threads t ON t.id=r.thread_id JOIN node_instances n ON n.id=c.node_instance_id AND n.run_id=c.run_id JOIN definitions d ON d.run_id=r.id WHERE c.id=? AND c.run_id=? AND c.status='started' AND c.current_attempt_id=?")
            .bind(call_id).bind(run_id).bind(attempt_id).fetch_optional(&mut *db).await?
            .ok_or_else(|| Error::Conflict("tool call, execution node, or attempt mismatch".into()))?;
        let request: StartRun = decode(row.get(0))?;
        let thread: Thread = decode(row.get(1))?;
        let run: Run = decode(row.get(2))?;
        let snapshot: Value = decode(row.get(3))?;
        let node_id: String = row.get(4);
        let kind: crate::NodeKind = decode(row.get(5))?;
        let key = crate::NodeKey {
            run_id: run_id.into(),
            node_path: decode(row.get(6))?,
            iteration_path: decode(row.get(7))?,
        };
        let tool_id: String = row.get(8);
        if run.id != run_id
            || run.thread_id != thread.id
            || request.thread_id != thread.id
            || request.target.kind != run.target.kind
            || request.target.id != run.target.id
            || !request.request_context.is_object()
        {
            return Err(Error::Conflict("invalid frozen run context".into()));
        }
        let owner = crate::workflow::tool_owner(&snapshot, &run.target, &key, &kind, &tool_id)?;
        if let Some(agent) = &owner.agent {
            let stored: Option<(String, String)> = sqlx::query_as("SELECT agent_id,agent_version FROM agent_snapshots WHERE node_instance_id=? AND run_id=?")
                .bind(&node_id).bind(run_id).fetch_optional(&mut *db).await?;
            if stored.as_ref() != Some(&(agent.id.clone(), agent.version.clone())) {
                return Err(Error::Conflict(
                    "agent execution ownership does not match frozen node".into(),
                ));
            }
        }
        let workflow_state =
            crate::workflow::state_access_for_context(db, run_id, owner.state_scope.as_ref())
                .await?;
        let cancelled = self.inner.shutdown.child_token();
        self.inner.cancellations.lock().unwrap().insert(
            call_id.to_string(),
            (Some(attempt_id.to_owned()), cancelled.clone()),
        );
        Ok(ToolContext {
            tool_call_id: call_id.into(),
            agent_id: owner.agent.map(|reference| reference.id),
            workflow_id: owner
                .workflow
                .map(|reference| reference.id)
                .filter(|id| !id.starts_with(DIRECT_TOOL_TARGET_PREFIX)),
            run_id: run_id.into(),
            thread_id: thread.id,
            resource_id: thread.resource_id,
            request_context: request.request_context,
            cancelled,
            workflow_state,
            progress: Some(self.inner.progress.clone()),
        })
    }
    pub(crate) fn finish_tool_attempt(&self, call_id: &crate::CallId, attempt_id: &str) {
        let removed = {
            let mut tokens = self.inner.cancellations.lock().unwrap();
            if tokens
                .get(call_id.as_str())
                .is_some_and(|(owner, _)| owner.as_deref() == Some(attempt_id))
            {
                tokens.remove(call_id.as_str())
            } else {
                None
            }
        };
        if let Some((_, token)) = removed {
            token.cancel();
        }
    }
    #[cfg(test)]
    pub(crate) fn has_active_token(&self, key: &str) -> bool {
        self.inner.cancellations.lock().unwrap().contains_key(key)
    }
    pub(crate) fn cancel_tool(&self, key: &str) {
        if let Some((_, token)) = self.inner.cancellations.lock().unwrap().get(key) {
            token.cancel();
        }
    }
    pub(crate) fn finish_tool(&self, key: &str) {
        let removed = self.inner.cancellations.lock().unwrap().remove(key);
        if let Some((_, token)) = removed {
            token.cancel();
        }
    }
    pub(crate) fn wake_scheduler(&self) {
        self.inner.sched.notify_one();
    }
    /// Announces a commit that touched no run but `run`, whose observers need no query then.
    pub(crate) fn wake_run(&self, run: &Run) {
        notify_committed(self, &[(run.id.clone(), run.last_seq)], true);
    }
    pub(crate) fn wake(&self) {
        let _ = self.inner.notify.send(());
        self.inner.hub.mark_dirty();
        self.inner.sched.notify_one();
    }
    pub async fn create_thread(
        &self,
        title: Option<String>,
        resource_id: Option<String>,
    ) -> Result<Thread> {
        insert_thread(&self.inner.pool, title, resource_id).await
    }
    pub async fn list_threads(&self) -> Result<Vec<Thread>> {
        self.list_threads_filtered(None).await
    }
    /// Lists regular threads filtered by archive state; None returns all, and preview threads are excluded.
    pub async fn list_threads_filtered(&self, archived: Option<bool>) -> Result<Vec<Thread>> {
        sqlx::query("SELECT data FROM threads WHERE (? IS NULL OR COALESCE(json_extract(data,'$.archived'),0)=?) AND json_extract(data,'$.resource_id') NOT GLOB 'obsjob:*' AND NOT EXISTS (SELECT 1 FROM agent_previews p WHERE p.thread_id=threads.id) ORDER BY rowid")
            .bind(archived).bind(archived).fetch_all(&self.inner.pool).await?
            .iter().map(|row| decode(row.get(0))).collect()
    }
    /// The regular threads of one resource, often a user, filtered by archive state.
    pub async fn list_threads_of(
        &self,
        resource_id: &str,
        archived: Option<bool>,
    ) -> Result<Vec<Thread>> {
        sqlx::query("SELECT data FROM threads WHERE json_extract(data,'$.resource_id')=? AND (? IS NULL OR COALESCE(json_extract(data,'$.archived'),0)=?) AND json_extract(data,'$.resource_id') NOT GLOB 'obsjob:*' AND NOT EXISTS (SELECT 1 FROM agent_previews p WHERE p.thread_id=threads.id) ORDER BY rowid")
            .bind(resource_id).bind(archived).bind(archived).fetch_all(&self.inner.pool).await?
            .iter().map(|row| decode(row.get(0))).collect()
    }
    /// The resource, often a user, that the thread of a run belongs to.
    pub async fn resource_of_run(&self, id: &crate::RunId) -> Result<String> {
        sqlx::query_scalar("SELECT json_extract(t.data,'$.resource_id') FROM runs r JOIN threads t ON t.id=r.thread_id WHERE r.id=? AND json_extract(t.data,'$.resource_id') NOT GLOB 'obsjob:*'")
            .bind(id)
            .fetch_optional(&self.inner.pool)
            .await?
            .ok_or_else(|| Error::NotFound("run does not exist".into()))
    }
    /// Reads a thread exactly, including archived and preview threads, for recovery and scope checks.
    pub async fn get_thread(&self, id: &crate::ThreadId) -> Result<Thread> {
        let row = sqlx::query("SELECT data FROM threads WHERE id=?")
            .bind(id)
            .fetch_optional(&self.inner.pool)
            .await?
            .ok_or_else(|| Error::NotFound("thread does not exist".into()))?;
        let thread: Thread = decode(row.get(0))?;
        if thread.resource_id.starts_with("obsjob:") {
            return Err(Error::NotFound("thread does not exist".into()));
        }
        Ok(thread)
    }
    /// Atomically updates thread metadata; does not cancel runs, delete messages or change the tool ledger.
    pub async fn update_thread(
        &self,
        id: &crate::ThreadId,
        title: Option<String>,
        archived: Option<bool>,
    ) -> Result<Thread> {
        if title.is_none() && archived.is_none() {
            return Err(Error::Invalid("thread update cannot be empty".into()));
        }
        let title = title.map(|value| value.trim().to_owned());
        if title
            .as_ref()
            .is_some_and(|value| value.is_empty() || value.chars().count() > 200)
        {
            return Err(Error::Invalid(
                "thread title must be 1 to 200 characters".into(),
            ));
        }
        let mut tx = self.write_tx().await?;
        let row = sqlx::query("SELECT data FROM threads WHERE id=?")
            .bind(id)
            .fetch_optional(tx.db())
            .await?
            .ok_or_else(|| Error::NotFound("thread does not exist".into()))?;
        let mut thread: Thread = decode(row.get(0))?;
        if thread.resource_id.starts_with("obsjob:") {
            return Err(Error::NotFound("thread does not exist".into()));
        }
        if let Some(title) = title {
            thread.title = title;
        }
        if let Some(archived) = archived {
            thread.archived = archived;
        }
        thread.updated_at = now();
        sqlx::query("UPDATE threads SET data=? WHERE id=?")
            .bind(encode(&thread)?)
            .bind(id)
            .execute(tx.db())
            .await?;
        tx.commit().await?;
        Ok(thread)
    }
    pub async fn list_runs(&self, thread_id: Option<&crate::ThreadId>) -> Result<Vec<Run>> {
        self.read_runs(thread_id, None, false).await
    }
    /// The runs on all threads of one resource, often a user, in the order they started.
    pub async fn list_runs_of(&self, resource_id: &str) -> Result<Vec<Run>> {
        self.read_runs(None, Some(resource_id), false).await
    }
    async fn read_runs(
        &self,
        thread_id: Option<&crate::ThreadId>,
        resource_id: Option<&str>,
        include_previews: bool,
    ) -> Result<Vec<Run>> {
        let mut tx = self.inner.pool.begin().await?;
        let threads = listed_threads(thread_id.is_some(), resource_id.is_some());
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!("SELECT r.data FROM runs r WHERE {threads} AND NOT EXISTS (SELECT 1 FROM threads t WHERE t.id=r.thread_id AND json_extract(t.data,'$.resource_id') GLOB 'obsjob:*') AND (?3 OR ?1 IS NOT NULL OR NOT EXISTS (SELECT 1 FROM agent_previews p WHERE p.thread_id=r.thread_id)) ORDER BY r.rowid")))
            .bind(thread_id).bind(resource_id).bind(include_previews)
            .fetch_all(&mut *tx).await?;
        let mut runs = Vec::with_capacity(rows.len());
        for row in rows {
            let mut run = decode(row.get(0))?;
            project_run(&mut tx, &mut run).await?;
            runs.push(run);
        }
        tx.commit().await?;
        Ok(runs)
    }
    /// Finds runs needing manual attention within one read snapshot, including those with other nodes running or outcomes unknown.
    pub async fn list_suspended_runs(
        &self,
        thread_id: Option<&crate::ThreadId>,
        resource_id: Option<&str>,
    ) -> Result<Vec<Run>> {
        let mut tx = self.inner.pool.begin().await?;
        let threads = listed_threads(thread_id.is_some(), resource_id.is_some());
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!("SELECT r.data FROM runs r INDEXED BY runs_open WHERE {OPEN_RUN} AND {threads} AND NOT EXISTS (SELECT 1 FROM threads t WHERE t.id=r.thread_id AND json_extract(t.data,'$.resource_id') GLOB 'obsjob:*') ORDER BY r.rowid")))
            .bind(thread_id).bind(resource_id).fetch_all(&mut *tx).await?;
        let mut runs = Vec::new();
        for row in rows {
            let mut run: Run = decode(row.get(0))?;
            project_run(&mut tx, &mut run).await?;
            if !run.suspended.is_empty() {
                runs.push(run);
            }
        }
        tx.commit().await?;
        Ok(runs)
    }

    pub async fn messages(&self, thread_id: &crate::ThreadId) -> Result<Vec<Message>> {
        if thread_id.starts_with("obsjob:") {
            return Err(Error::NotFound("thread does not exist".into()));
        }
        sqlx::query("SELECT data FROM messages WHERE thread_id=? ORDER BY rowid")
            .bind(thread_id)
            .fetch_all(&self.inner.pool)
            .await?
            .iter()
            .map(|r| decode(r.get(0)))
            .collect()
    }
    /// Reads thread messages page by page; `before` and `after` cannot be combined.
    pub async fn message_page(
        &self,
        thread_id: &crate::ThreadId,
        limit: u32,
        before: Option<&str>,
        after: Option<&str>,
    ) -> Result<crate::MessagePage> {
        if thread_id.starts_with("obsjob:") {
            return Err(Error::NotFound("thread does not exist".into()));
        }
        if !(1..=200).contains(&limit) || (before.is_some() && after.is_some()) {
            return Err(Error::Invalid("invalid pagination parameters".into()));
        }
        if sqlx::query("SELECT id FROM threads WHERE id=?")
            .bind(thread_id)
            .fetch_optional(&self.inner.pool)
            .await?
            .is_none()
        {
            return Err(Error::NotFound("thread does not exist".into()));
        }
        let cursor = before.or(after);
        let boundary = if let Some(cursor) = cursor {
            Some(
                sqlx::query_scalar::<_, i64>(
                    "SELECT rowid FROM messages WHERE thread_id=? AND id=?",
                )
                .bind(thread_id)
                .bind(cursor)
                .fetch_optional(&self.inner.pool)
                .await?
                .ok_or_else(|| Error::Invalid("invalid message cursor".into()))?,
            )
        } else {
            None
        };
        let rows = if after.is_some() {
            sqlx::query("SELECT data FROM messages WHERE thread_id=? AND rowid>? ORDER BY rowid ASC LIMIT ?").bind(thread_id).bind(boundary.unwrap()).bind(i64::from(limit)+1).fetch_all(&self.inner.pool).await?
        } else {
            sqlx::query("SELECT data FROM messages WHERE thread_id=? AND (? IS NULL OR rowid<?) ORDER BY rowid DESC LIMIT ?").bind(thread_id).bind(boundary).bind(boundary).bind(i64::from(limit)+1).fetch_all(&self.inner.pool).await?
        };
        let has_more = rows.len() > limit as usize;
        let mut messages: Vec<Message> = rows
            .iter()
            .take(limit as usize)
            .map(|row| decode(row.get(0)))
            .collect::<Result<_>>()?;
        if after.is_none() {
            messages.reverse();
        }
        let next_cursor = if after.is_some() {
            messages
                .last()
                .map(|m| m.id.clone())
                .or_else(|| after.map(str::to_owned))
        } else {
            messages.first().map(|m| m.id.clone())
        };
        Ok(crate::MessagePage {
            messages,
            next_cursor,
            has_more,
        })
    }
    pub async fn get_run(&self, run_id: &crate::RunId) -> Result<Run> {
        Ok(self.get_run_and_stop(run_id).await?.0)
    }
    /// A run, and whether it is being stopped.
    pub(crate) async fn get_run_and_stop(&self, run_id: &crate::RunId) -> Result<(Run, bool)> {
        // Most runs wait for nothing, and one statement is enough to know that.
        let row = sqlx::query(crate::suspension::RUN_AND_WHETHER_IT_WAITS)
            .bind(run_id)
            .fetch_optional(&self.inner.pool)
            .await?
            .ok_or_else(|| Error::NotFound("run does not exist".into()))?;
        let mut run: Run = decode(row.get(0))?;
        let stopping = row.get::<i64, _>(2) != 0;
        if crate::delegation::terminal(&run.status) || row.get::<i64, _>(1) == 0 {
            run.suspended.clear();
            run.suspend_payload = None;
            run.unknown_calls.clear();
            run.pending_approvals.clear();
            project_finish_reason(&mut run);
            return Ok((run, stopping));
        }
        let mut tx = self.inner.pool.begin().await?;
        let row = sqlx::query("SELECT data FROM runs WHERE id=?")
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| Error::NotFound("run does not exist".into()))?;
        let mut run = decode(row.get(0))?;
        project_run(&mut tx, &mut run).await?;
        tx.commit().await?;
        Ok((run, stopping))
    }
    /// Queries persisted events after the exclusive cursor `after`; `limit` ranges from 1 to 1000.
    /// Queries a run's approval records, optionally filtered by status.
    pub async fn list_approvals(
        &self,
        run_id: &crate::RunId,
        status: Option<crate::ApprovalStatus>,
    ) -> Result<Vec<crate::Approval>> {
        let run = self.get_run(run_id).await?;
        if status == Some(crate::ApprovalStatus::Pending) {
            return Ok(run.pending_approvals);
        }
        let rows = sqlx::query("SELECT data FROM approvals WHERE run_id=? ORDER BY rowid")
            .bind(run_id)
            .fetch_all(&self.inner.pool)
            .await?;
        let approvals: Vec<crate::Approval> = rows
            .iter()
            .map(|row| decode(row.get(0)))
            .collect::<Result<_>>()?;
        Ok(approvals
            .into_iter()
            .filter(|approval| {
                status
                    .as_ref()
                    .is_none_or(|value| approval.status == *value)
            })
            .collect())
    }
    /// The status of a run and the number of its last event, without reading the rest of it.
    async fn run_position(&self, run_id: &crate::RunId) -> Result<(RunStatus, u64)> {
        let row = sqlx::query("SELECT data->'$.status',data->>'$.last_seq' FROM runs WHERE id=?")
            .bind(run_id)
            .fetch_optional(&self.inner.pool)
            .await?
            .ok_or_else(|| Error::NotFound("run does not exist".into()))?;
        Ok((decode(row.get(0))?, row.get::<i64, _>(1) as u64))
    }
    /// The status of a run. Cheaper than [`Runtime::get_run`] for callers that need nothing else.
    pub async fn run_status(&self, run_id: &crate::RunId) -> Result<RunStatus> {
        Ok(self.run_position(run_id).await?.0)
    }
    pub async fn events(&self, run_id: &crate::RunId, after: u64, limit: u32) -> Result<EventPage> {
        if after > i64::MAX as u64 {
            return Err(Error::Invalid("cursor out of range".into()));
        }
        if !(1..=1000).contains(&limit) {
            return Err(Error::Invalid("limit must be between 1 and 1000".into()));
        }
        let (status, last_seq) = self.run_position(run_id).await?;
        if after > last_seq {
            return Err(Error::Invalid(
                "cursor exceeds existing event sequence number".into(),
            ));
        }
        let stale_attempts = if status == RunStatus::OutcomeUnknown {
            let marker_rows = sqlx::query(
                "SELECT data FROM events WHERE run_id=? AND json_extract(data,'$.type')=?",
            )
            .bind(run_id)
            .bind(crate::EventKind::RuzaRunStatus.as_str())
            .fetch_all(&self.inner.pool)
            .await?;
            let mut attempts = HashSet::new();
            for row in marker_rows {
                let event: Event = decode(row.get(0))?;
                if let Some(values) = event
                    .payload
                    .get("model_attempts")
                    .and_then(Value::as_array)
                {
                    attempts.extend(values.iter().filter_map(Value::as_str).map(str::to_owned));
                }
            }
            attempts
        } else {
            HashSet::new()
        };
        let rows =
            sqlx::query("SELECT data FROM events WHERE run_id=? AND seq>? ORDER BY seq LIMIT ?")
                .bind(run_id)
                .bind(after as i64)
                .bind(i64::from(limit) + 1)
                .fetch_all(&self.inner.pool)
                .await?;
        let has_more = rows.len() > limit as usize;
        let mut events: Vec<Event> = rows
            .iter()
            .take(limit as usize)
            .map(|r| decode(r.get(0)))
            .collect::<Result<_>>()?;
        if !stale_attempts.is_empty() {
            for event in &mut events {
                if event.event_type != crate::EventKind::TextDelta.as_str() {
                    continue;
                }
                let Some(attempt_id) = event.payload.get("attempt_id").and_then(Value::as_str)
                else {
                    continue;
                };
                if stale_attempts.contains(attempt_id)
                    && let Some(payload) = event.payload.as_object_mut()
                {
                    payload.insert("stale".into(), Value::Bool(true));
                    payload.insert(
                        "stale_reason".into(),
                        Value::String("model_attempt_outcome_unknown".into()),
                    );
                }
            }
        }
        let next_seq = events.last().map_or(after, |e| e.seq);
        Ok(EventPage {
            events,
            next_seq,
            has_more,
        })
    }
    pub(crate) async fn save(
        tx: &mut Transaction<'_, Sqlite>,
        run: &mut Run,
        kind: crate::EventKind,
        data: Value,
    ) -> Result<()> {
        if kind == crate::EventKind::RuzaRunStatus {
            project_run(tx, run).await?;
        }
        let previous_seq = run.last_seq as i64;
        run.last_seq += 1;
        run.updated_at = now();
        let mut data = data;
        if kind == crate::EventKind::Start {
            data["run"] = serde_json::to_value(&*run)?;
        } else if kind == crate::EventKind::RuzaRunStatus {
            data["finish_reason"] = serde_json::to_value(&run.finish_reason)?;
            data["suspended"] = serde_json::to_value(&run.suspended)?;
            data["suspend_payload"] = serde_json::to_value(&run.suspend_payload)?;
        }
        let requested_approval = (kind == crate::EventKind::ToolCallApproval)
            .then(|| data["approval"]["id"].as_str().map(str::to_owned))
            .flatten();
        let (event_type, from, payload) = crate::events::encode_public(
            kind,
            data,
            run.target.kind == crate::TargetKind::Workflow,
        );
        let event = Event {
            id: crate::events::event_id(&run.id, run.last_seq),
            run_id: run.id.clone(),
            seq: run.last_seq,
            created_at: run.updated_at.clone(),
            event_type,
            from: from.into(),
            payload,
        };
        let updated =
            sqlx::query("UPDATE runs SET data=? WHERE id=? AND json_extract(data,'$.last_seq')=?")
                .bind(encode(run)?)
                .bind(&run.id)
                .bind(previous_seq)
                .execute(&mut **tx)
                .await?;
        if updated.rows_affected() != 1 {
            let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM runs WHERE id=?)")
                .bind(&run.id)
                .fetch_one(&mut **tx)
                .await?;
            return Err(if exists {
                Error::Conflict("run state was concurrently updated".into())
            } else {
                Error::NotFound("run does not exist".into())
            });
        }
        sqlx::query("INSERT INTO events VALUES (?,?,?)")
            .bind(&run.id)
            .bind(run.last_seq as i64)
            .bind(encode(&event)?)
            .execute(&mut **tx)
            .await?;
        if let Some(approval_id) = requested_approval {
            crate::channels::queue_approval_in_tx(tx, run, &approval_id).await?;
        } else if kind == crate::EventKind::RuzaRunStatus
            && crate::delegation::terminal(&run.status)
        {
            crate::agent::activity::store_unfinished_in_tx(tx, run).await?;
            crate::channels::queue_reply_in_tx(tx, run).await?;
        }
        Ok(())
    }
    /// Durably accepts a run and schedules execution. The same request ID and content returns the original run;
    /// the same ID with different content, or an unfinished run on the same thread, returns a conflict.
    pub async fn start(&self, request: StartRun) -> Result<Run> {
        self.start_internal(request, AdmissionOrigin::Direct).await
    }
    /// Atomically accepts a run with its shared parent-child budget before scheduling execution.
    /// Replaying a request requires the same budget, including whether a budget was supplied.
    pub async fn start_with_budget(
        &self,
        request: StartRun,
        spec: crate::BudgetSpec,
    ) -> Result<Run> {
        self.start_internal_with_budget(request, AdmissionOrigin::Direct, Some(spec))
            .await
    }
    /// Directly invokes a registered tool through the durable run and call ledger, waiting until a terminal or suspension boundary.
    pub async fn invoke_tool(
        &self,
        request_id: &str,
        thread_id: &crate::ThreadId,
        tool_id: &str,
        input: Value,
    ) -> Result<Run> {
        if tool_id.is_empty() {
            return Err(Error::Invalid("tool_id cannot be empty".into()));
        }
        let target = crate::Target::new(
            TargetKind::Workflow,
            format!("{DIRECT_TOOL_TARGET_PREFIX}{tool_id}"),
        );
        let request = StartRun::new(request_id, thread_id, target, input);
        let started = self
            .start_internal(request, AdmissionOrigin::DirectTool { tool_id })
            .await?;
        let mut notify = self.watch_run(&started.id);
        loop {
            let run = self.get_run(&started.id).await?;
            if matches!(
                run.status,
                RunStatus::Suspended
                    | RunStatus::OutcomeUnknown
                    | RunStatus::Success
                    | RunStatus::Tripwire
                    | RunStatus::Failed
                    | RunStatus::Canceled
            ) {
                return Ok(run);
            }
            tokio::select! {
                _ = self.inner.shutdown.cancelled() => return Err(Error::Conflict("runtime is shut down".into())),
                open = notify.changed() => if !open {
                    return Err(Error::Internal("run event subscription closed".into()));
                }
            }
        }
    }
    /// Attaches a shared parent-child execution budget to a root run; identical replays are idempotent.
    /// Only subsequent dispatches are counted. Use `start_with_budget` to enforce limits from admission.
    pub async fn attach_budget(
        &self,
        root_run_id: &crate::RunId,
        spec: crate::options::BudgetSpec,
    ) -> Result<()> {
        validate_budget_spec(&spec)?;
        let mut tx = self.write_tx().await?;
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        tx.get_run(root_run_id).await?;
        let existing_root: Option<crate::RunId> =
            sqlx::query_scalar("SELECT root_run_id FROM run_budget_members WHERE run_id=?")
                .bind(root_run_id)
                .fetch_optional(tx.db())
                .await?;
        if let Some(existing_root) = existing_root {
            if existing_root != *root_run_id {
                return Err(Error::Conflict(
                    "run already belongs to a parent budget".into(),
                ));
            }
            let saved_spec: String =
                sqlx::query_scalar("SELECT spec FROM run_budgets WHERE root_run_id=?")
                    .bind(root_run_id)
                    .fetch_one(tx.db())
                    .await?;
            let saved: crate::options::BudgetSpec = decode(&saved_spec)?;
            if saved != spec {
                return Err(Error::Conflict(
                    "run budget already attached with different limits".into(),
                ));
            }
            return Ok(());
        }
        sqlx::query(
            "INSERT INTO run_budgets(root_run_id,spec,model_dispatches,tool_attempts,child_runs,total_tokens,unknown_tokens,updated_at) VALUES (?,?,0,0,0,0,0,?)",
        )
        .bind(root_run_id)
        .bind(encode(&spec)?)
        .bind(now())
        .execute(tx.db())
        .await?;
        sqlx::query("INSERT INTO run_budget_members(run_id,root_run_id) VALUES (?,?)")
            .bind(root_run_id)
            .bind(root_run_id)
            .execute(tx.db())
            .await?;
        self.inner
            .has_budgets
            .store(true, std::sync::atomic::Ordering::Release);
        tx.commit().await?;
        Ok(())
    }
    /// Reads the shared budget usage for a root or delegated member run, if attached.
    pub async fn get_budget_usage(&self, run_id: &crate::RunId) -> Result<Option<BudgetUsage>> {
        if sqlx::query("SELECT id FROM runs WHERE id=?")
            .bind(run_id)
            .fetch_optional(&self.inner.pool)
            .await?
            .is_none()
        {
            return Err(Error::NotFound("run does not exist".into()));
        }
        let row = sqlx::query(
            "SELECT b.root_run_id,b.spec,b.model_dispatches,b.tool_attempts,b.child_runs,b.total_tokens,b.unknown_tokens FROM run_budget_members m JOIN run_budgets b ON b.root_run_id=m.root_run_id WHERE m.run_id=?",
        )
        .bind(run_id)
        .fetch_optional(&self.inner.pool)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        Ok(Some(BudgetUsage {
            root_run_id: row.get(0),
            spec: decode(row.get(1))?,
            model_dispatches: u64::try_from(row.get::<i64, _>(2))
                .map_err(|_| Error::Internal("invalid budget counter".into()))?,
            tool_attempts: u64::try_from(row.get::<i64, _>(3))
                .map_err(|_| Error::Internal("invalid budget counter".into()))?,
            child_runs: u64::try_from(row.get::<i64, _>(4))
                .map_err(|_| Error::Internal("invalid budget counter".into()))?,
            total_tokens: u64::try_from(row.get::<i64, _>(5))
                .map_err(|_| Error::Internal("invalid budget counter".into()))?,
            unknown_tokens: u64::try_from(row.get::<i64, _>(6))
                .map_err(|_| Error::Internal("invalid budget counter".into()))?,
        }))
    }
    pub(crate) async fn reserve_budget_in_tx(
        &self,
        db: &mut sqlx::SqliteConnection,
        run_id: &crate::RunId,
        model_dispatches: u64,
        tool_attempts: u64,
        child_runs: u64,
        tokens: Option<u64>,
    ) -> Result<()> {
        if !self
            .inner
            .has_budgets
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Ok(());
        }
        reserve_budget_in_tx(
            db,
            run_id,
            model_dispatches,
            tool_attempts,
            child_runs,
            tokens,
        )
        .await
    }
    /// Previews reuse normal admission and the Agent driver, adding only an isolated identity and an immutable draft original.
    pub(crate) async fn start_preview(
        &self,
        agent_id: &str,
        request: crate::config::AgentPreviewRequest,
    ) -> Result<crate::config::AgentPreview> {
        let start = StartRun::new(
            request.request_id.clone(),
            typed_id(IdKind::Thread),
            crate::Target::new(TargetKind::Agent, agent_id)
                .with_version(format!("preview-{}", uuid::Uuid::now_v7())),
            json!(request.input),
        )
        .with_request_context(request.request_context.clone());
        let run = self
            .start_internal(
                start,
                AdmissionOrigin::Preview {
                    agent_id,
                    request: &request,
                },
            )
            .await?;
        let row = sqlx::query("SELECT data FROM threads WHERE id=?")
            .bind(&run.thread_id)
            .fetch_one(&self.inner.pool)
            .await?;
        Ok(crate::config::AgentPreview {
            source_revision: request.expected_revision,
            thread: decode(row.get(0))?,
            run,
        })
    }
    pub(crate) async fn start_experiment_case(
        &self,
        experiment_id: &str,
        case_id: &str,
        request: StartRun,
    ) -> Result<Run> {
        self.start_internal(
            request,
            AdmissionOrigin::ExperimentCase {
                experiment_id,
                case_id,
            },
        )
        .await
    }
    pub(crate) async fn start_judge_if_active(
        &self,
        experiment_id: &str,
        case_id: &str,
        scorer_index: usize,
        request: StartRun,
    ) -> Result<Run> {
        self.start_internal(
            request,
            AdmissionOrigin::Judge {
                experiment_id,
                case_id,
                scorer_index,
            },
        )
        .await
    }
    pub(crate) async fn start_observation_job(&self, request: StartRun) -> Result<Run> {
        self.start_internal(request, AdmissionOrigin::ObservationJob)
            .await
    }
    pub(crate) async fn start_task(&self, task_id: &str) -> Result<Run> {
        let mut db = self.inner.pool.acquire().await?;
        let task = crate::harness::get(&mut db, task_id)
            .await?
            .ok_or_else(|| Error::NotFound("task does not exist".into()))?;
        drop(db);
        if let Some(run_id) = task.run_id {
            return self.get_run(&run_id).await;
        }
        let kind = match task.spec.target.kind {
            crate::DefinitionKind::Agent => TargetKind::Agent,
            crate::DefinitionKind::Workflow => TargetKind::Workflow,
            _ => return Err(Error::Invalid("invalid task target type".into())),
        };
        let target =
            crate::Target::new(kind, task.spec.target.id).with_version(task.spec.target.version);
        let request = StartRun::new(
            task.spec.request_id,
            typed_id(IdKind::Thread),
            target,
            task.spec.input,
        );
        self.start_internal(request, AdmissionOrigin::Task { task_id })
            .await
    }
    pub(crate) async fn start_delegated(
        &self,
        peer: &str,
        child: &crate::delegation::SubmitRequest,
    ) -> Result<Run> {
        child.validate()?;
        let scope = crate::delegation::store::scope(peer, &child.key)?;
        let mut request = StartRun::new(
            format!("child:{scope}"),
            typed_id(IdKind::Thread),
            crate::Target::new(TargetKind::Agent, &child.key.agent.id)
                .with_version(&child.key.agent.version),
            json!(child.input),
        );
        request.context_window = crate::memory::ContextWindow {
            last_messages: 0,
            max_chars: 0,
        };
        self.start_internal(
            request,
            AdmissionOrigin::Delegation {
                peer,
                request: child,
            },
        )
        .await
    }
    pub(crate) async fn start_inbox(&self, item: &crate::harness::ThreadInboxItem) -> Result<Run> {
        self.start_internal(
            item.request.clone(),
            AdmissionOrigin::Inbox { inbox_id: &item.id },
        )
        .await
    }

    pub(crate) async fn start_internal(
        &self,
        request: StartRun,
        origin: AdmissionOrigin<'_>,
    ) -> Result<Run> {
        self.start_internal_with_budget(request, origin, None).await
    }

    async fn start_internal_with_budget(
        &self,
        request: StartRun,
        origin: AdmissionOrigin<'_>,
        budget: Option<crate::BudgetSpec>,
    ) -> Result<Run> {
        if let Some(spec) = &budget {
            validate_budget_spec(spec)?;
        }
        // Keep admission-only options in the durable request without changing StartRun's Rust fields.
        let mut durable_request = serde_json::to_value(&request)?;
        let internal_observation = matches!(
            origin,
            AdmissionOrigin::ObservationJob | AdmissionOrigin::Helper { .. }
        );
        if internal_observation
            != (request.target.kind == TargetKind::Agent
                && crate::memory::observations::semantic::is_internal_agent(&request.target.id))
        {
            return Err(Error::NotFound("target does not exist".into()));
        }
        if let Some(spec) = &budget {
            durable_request["budget"] = serde_json::to_value(spec)?;
        }
        let mut prepared_recall = None;
        loop {
            let delegation = match &origin {
                AdmissionOrigin::Delegation { peer, request } => Some((*peer, *request)),
                _ => None,
            };
            let direct_tool = match origin {
                AdmissionOrigin::DirectTool { tool_id } => Some(tool_id),
                _ => None,
            };
            let (experiment_case, task_id, judge, preview) = match origin {
                AdmissionOrigin::Delegation { .. }
                | AdmissionOrigin::Direct
                | AdmissionOrigin::Inbox { .. }
                | AdmissionOrigin::Helper { .. }
                | AdmissionOrigin::ObservationJob
                | AdmissionOrigin::DirectTool { .. } => (None, None, None, None),
                AdmissionOrigin::Preview { agent_id, request } => {
                    (None, None, None, Some((agent_id, request)))
                }
                AdmissionOrigin::ExperimentCase {
                    experiment_id,
                    case_id,
                } => (Some((experiment_id, case_id)), None, None, None),
                AdmissionOrigin::Task { task_id } => (None, Some(task_id), None, None),
                AdmissionOrigin::Judge {
                    experiment_id,
                    case_id,
                    scorer_index,
                } => (
                    None,
                    None,
                    Some((experiment_id, case_id, scorer_index)),
                    None,
                ),
            };
            let _guard = self.inner.gate.lock().await;
            if self.inner.shutdown.is_cancelled() {
                return Err(Error::ShuttingDown);
            }
            if request.request_id.is_empty() {
                return Err(Error::Invalid("request_id cannot be empty".into()));
            }
            if !request.request_context.is_object()
                || serde_json::to_vec(&request.request_context)?.len() > 16 * 1024
            {
                return Err(Error::Invalid(
                    "request context must be a JSON object no larger than 16 KiB".into(),
                ));
            }
            // The gate also protects inbox cancellation and enqueueing throughout admission.
            let inbox_id = match origin {
                AdmissionOrigin::Inbox { inbox_id } => Some(inbox_id),
                _ => None,
            };
            let inbox =
                sqlx::query("SELECT id,status,data,run_id FROM thread_inbox WHERE request_id=?")
                    .bind(&request.request_id)
                    .fetch_optional(&self.inner.pool)
                    .await?;
            let mut inbox_replay_run = None;
            match (inbox_id, inbox) {
                (Some(expected), Some(row)) => {
                    if row.get::<String, _>(0) != expected
                        || row.get::<String, _>(1) != "queued"
                        || decode::<StartRun>(row.get(2))? != request
                    {
                        return Err(Error::Conflict(
                            "inbox request is no longer queued or has changed".into(),
                        ));
                    }
                    let head: Option<String> = sqlx::query_scalar("SELECT id FROM thread_inbox WHERE thread_id=? AND status='queued' ORDER BY seq LIMIT 1")
                        .bind(&request.thread_id).fetch_optional(&self.inner.pool).await?;
                    if head.as_deref() != Some(expected) {
                        return Err(Error::Conflict(
                            "inbox request is not the queued head".into(),
                        ));
                    }
                }
                (None, Some(row))
                    if matches!(origin, AdmissionOrigin::Direct)
                        && row.get::<String, _>(1) == "dispatched"
                        && decode::<StartRun>(row.get(2))? == request =>
                {
                    inbox_replay_run = Some(row.get::<Option<String>, _>(3).ok_or_else(|| {
                        Error::Conflict("dispatched inbox has no bound run".into())
                    })?);
                }
                (None, None) => {}
                _ => {
                    return Err(Error::Conflict(
                        "request_id is reserved by a thread inbox".into(),
                    ));
                }
            }
            // Background reservations exist before either the child or completion is admitted.
            // Only the durable task/inbox owner may consume them.
            let background = if (task_id.is_some()
                || request.request_id.starts_with("background-result:")
                || request.request_id.starts_with("background:"))
                && self
                    .inner
                    .has_background
                    .load(std::sync::atomic::Ordering::Acquire)
            {
                sqlx::query("SELECT task_id,parent_run_id,parent_thread_id,completion_request,cancel_requested,inbox_id,target_snapshot FROM background_tasks WHERE task_id=? OR parent_call_id=?")
                .bind(task_id.unwrap_or(""))
                .bind(request.request_id.strip_prefix("background-result:")
                    .or_else(|| request.request_id.strip_prefix("background:")).unwrap_or(""))
                .fetch_optional(&self.inner.pool)
                .await?
            } else {
                None
            };
            if background.is_none()
                && (request.request_id.starts_with("background:")
                    || request.request_id.starts_with("background-result:"))
            {
                // Pre-existing ordinary requests retain their original admission owner.
                // A persisted queue/task may finish admission, but an external caller can
                // only replay an existing run; a reserved prefix can never create one.
                let legacy_owner = if let Some(task_id) = task_id {
                    sqlx::query_scalar::<_, i64>("SELECT 1 FROM tasks WHERE id=? AND request_id=?")
                        .bind(task_id)
                        .bind(&request.request_id)
                        .fetch_optional(&self.inner.pool)
                        .await?
                        .is_some()
                } else if inbox_id.is_some() {
                    true // The exact queued inbox request and FIFO head were verified above.
                } else {
                    sqlx::query_scalar::<_, i64>("SELECT 1 FROM runs WHERE request_id=?")
                        .bind(&request.request_id)
                        .fetch_optional(&self.inner.pool)
                        .await?
                        .is_some()
                };
                if !legacy_owner {
                    return Err(Error::Conflict(
                        "request_id is reserved for background execution".into(),
                    ));
                }
            }
            let mut background_parent = None;
            let mut background_snapshot: Option<Value> = None;
            let mut completion_parent = None;
            if let Some(row) = background {
                let parent_id: crate::RunId = row.get(1);
                if task_id == Some(row.get::<String, _>(0).as_str()) {
                    if row.get::<i64, _>(4) != 0 {
                        return Err(Error::Conflict("background task is canceled".into()));
                    }
                    background_snapshot = Some(decode(row.get(6))?);
                } else if inbox_id.is_some()
                    && inbox_id == row.get::<Option<String>, _>(5).as_deref()
                    && decode::<StartRun>(row.get(3))? == request
                    && row.get::<String, _>(2) == request.thread_id
                {
                    let parent = self.get_run(&parent_id).await?;
                    if parent.target != request.target || parent.thread_id != request.thread_id {
                        return Err(Error::Conflict(
                            "background completion scope changed".into(),
                        ));
                    }
                    completion_parent = Some(parent_id.clone());
                    background_snapshot = Some(decode(
                        &sqlx::query_scalar::<_, String>(
                            "SELECT data FROM definitions WHERE run_id=?",
                        )
                        .bind(&parent_id)
                        .fetch_one(&self.inner.pool)
                        .await?,
                    )?);
                } else {
                    return Err(Error::Conflict(
                        "request_id is reserved by a background task".into(),
                    ));
                }
                background_parent = Some(parent_id);
            }
            if request.target.kind == TargetKind::Workflow
                && crate::registry::is_background_agent_workflow(&request.target.id)
                && !(task_id.is_some()
                    && background_parent.is_some()
                    && completion_parent.is_none())
            {
                return Err(Error::NotFound("target does not exist".into()));
            }
            if let Some((peer, child_request)) = delegation {
                let mut db = self.inner.pool.acquire().await?;
                if let Some(prior) =
                    crate::delegation::store::inbound(&mut db, peer, &child_request.key).await?
                {
                    if prior.request_hash != child_request.request_hash()? {
                        return Err(Error::Conflict(
                            "delegation request payload mismatch".into(),
                        ));
                    }
                    if let Some(receipt) = prior.receipt {
                        drop(db);
                        return self.get_run(&receipt.child_run_id).await;
                    }
                    return Err(Error::Conflict(
                        "delegation was canceled before admission".into(),
                    ));
                }
                let count:i64=sqlx::query_scalar("SELECT COUNT(*) FROM inbound_invocations i JOIN runs r ON r.id=i.run_id WHERE i.peer=? AND json_extract(r.data,'$.status') NOT IN ('success','failed','canceled','tripwire')")
                .bind(peer).fetch_one(&mut *db).await?;
                let caller = &child_request.key.caller;
                let limit = if *caller == child_request.key.target
                    && peer == crate::delegation::local_peer(caller)
                {
                    self.inner.registry.max_concurrent_local_children()
                } else {
                    crate::delegation::DEFAULT_CONCURRENT_CHILDREN
                };
                if usize::try_from(count).unwrap_or(usize::MAX) >= limit {
                    return Err(Error::DelegationBusy);
                }
                drop(db);
                let description = self.describe_agent(&child_request.key.agent).await?;
                if description.workspace != child_request.key.target
                    || description.definition_hash != child_request.binding.definition_hash
                    || description.max_steps > child_request.binding.max_steps
                {
                    return Err(Error::Conflict(
                        "delegation frozen definition or execution limit mismatch".into(),
                    ));
                }
            }
            // Idempotency takes precedence over reading the current draft; the same request returns the frozen original across edits and restarts.
            let preview_config = if let Some((agent_id, preview_request)) = preview {
                if agent_id.is_empty() || self.inner.registry.has_static_agent_id(agent_id) {
                    return Err(Error::Conflict(
                        "host-registered agent cannot be previewed".into(),
                    ));
                }
                let existing = sqlx::query("SELECT p.id,p.request,r.id FROM agent_previews p JOIN runs r ON r.request_id=p.request_id WHERE p.request_id=?")
                .bind(&preview_request.request_id).fetch_optional(&self.inner.pool).await?;
                if let Some(row) = existing {
                    if row.get::<String, _>(0) != agent_id
                        || decode::<crate::config::AgentPreviewRequest>(row.get(1))?
                            != *preview_request
                    {
                        return Err(Error::Conflict(
                            "request_id already used for a different preview request".into(),
                        ));
                    }
                    return self.get_run(&row.get(2)).await;
                }
                let mut db = self.inner.pool.acquire().await?;
                let draft = crate::config::get_draft(&mut db, agent_id)
                    .await?
                    .ok_or_else(|| Error::NotFound("draft does not exist".into()))?;
                if draft.revision != preview_request.expected_revision {
                    return Err(Error::Conflict("draft revision conflict".into()));
                }
                Some(draft.config)
            } else {
                None
            };
            let reservations = sqlx::query("SELECT request_id,thread_id,experiment_id,case_id,scorer_index FROM judge_reservations WHERE request_id=? OR thread_id=?")
            .bind(&request.request_id).bind(&request.thread_id).fetch_all(&self.inner.pool).await?;
            match judge {
                None if !reservations.is_empty() => {
                    return Err(Error::Conflict(
                        "request or thread is already reserved by an experiment judge".into(),
                    ));
                }
                Some((experiment_id, case_id, scorer_index)) => {
                    if reservations.len() != 1 {
                        return Err(Error::Conflict(
                            "judge reservation identity mismatch".into(),
                        ));
                    }
                    let row = &reservations[0];
                    if row.get::<String, _>(0) != request.request_id
                        || row.get::<String, _>(1) != request.thread_id
                        || row.get::<String, _>(2) != experiment_id
                        || row.get::<String, _>(3) != case_id
                        || usize::try_from(row.get::<i64, _>(4)).ok() != Some(scorer_index)
                    {
                        return Err(Error::Conflict(
                            "judge reservation identity mismatch".into(),
                        ));
                    }
                }
                _ => {}
            }
            let task_row = sqlx::query("SELECT id FROM tasks WHERE request_id=?")
                .bind(&request.request_id)
                .fetch_optional(&self.inner.pool)
                .await?;
            match (task_id, task_row) {
                (None, Some(_)) => {
                    return Err(Error::Conflict("request_id already used for a task".into()));
                }
                (Some(expected), Some(row)) if row.get::<String, _>(0) == expected => {
                    let mut db = self.inner.pool.acquire().await?;
                    let task = crate::harness::get(&mut db, expected)
                        .await?
                        .ok_or_else(|| Error::NotFound("task does not exist".into()))?;
                    drop(db);
                    if let Some(run_id) = task.run_id {
                        return self.get_run(&run_id).await;
                    }
                    if task.enqueue_state != Some(crate::harness::EnqueueState::Queued)
                        || task.spec.due_at > chrono::Utc::now()
                    {
                        return Err(Error::Conflict(
                            "task is not due yet or cannot be admitted".into(),
                        ));
                    }
                    let expected_kind = match task.spec.target.kind {
                        crate::DefinitionKind::Agent => TargetKind::Agent,
                        crate::DefinitionKind::Workflow => TargetKind::Workflow,
                        _ => return Err(Error::Invalid("invalid task target type".into())),
                    };
                    if request.target.kind != expected_kind
                        || request.target.id != task.spec.target.id
                        || request.target.version.as_ref() != Some(&task.spec.target.version)
                        || request.input != task.spec.input
                    {
                        return Err(Error::Conflict("task original request mismatch".into()));
                    }
                }
                (Some(_), _) => {
                    return Err(Error::Conflict("task request identity mismatch".into()));
                }
                (None, None) => {}
            }
            let mut case_data = if let Some((experiment_id, case_id)) = experiment_case {
                if request.request_id != format!("eval:{experiment_id}:{case_id}") {
                    return Err(Error::Conflict(
                        "experiment request identity mismatch".into(),
                    ));
                }
                let row = sqlx::query("SELECT data FROM eval_experiments WHERE id=?")
                    .bind(experiment_id)
                    .fetch_optional(&self.inner.pool)
                    .await?
                    .ok_or_else(|| Error::NotFound("experiment does not exist".into()))?;
                let experiment: Value = decode(row.get(0))?;
                if experiment["status"] != "running" {
                    return Err(Error::Conflict("experiment is stopped".into()));
                }
                let row =
                    sqlx::query("SELECT data FROM eval_cases WHERE experiment_id=? AND case_id=?")
                        .bind(experiment_id)
                        .bind(case_id)
                        .fetch_optional(&self.inner.pool)
                        .await?
                        .ok_or_else(|| Error::NotFound("experiment case does not exist".into()))?;
                let case: Value = decode(row.get(0))?;
                if case["thread_id"] != request.thread_id
                    || case["input"] != request.input
                    || !matches!(case["status"].as_str(), Some("pending" | "running"))
                {
                    return Err(Error::Conflict(
                        "experiment case state or input mismatch".into(),
                    ));
                }
                Some(case)
            } else {
                None
            };
            let mut judge_case = if let Some((experiment_id, case_id, scorer_index)) = judge {
                let row = sqlx::query("SELECT data FROM eval_experiments WHERE id=?")
                    .bind(experiment_id)
                    .fetch_optional(&self.inner.pool)
                    .await?
                    .ok_or_else(|| Error::NotFound("experiment does not exist".into()))?;
                let experiment: crate::eval::Experiment = decode(row.get(0))?;
                if experiment.status != crate::eval::ExperimentStatus::Running {
                    return Err(Error::Conflict("experiment is stopped".into()));
                }
                let scorer = experiment
                    .spec
                    .scorers
                    .get(scorer_index)
                    .ok_or_else(|| Error::Conflict("judge scorer does not exist".into()))?;
                let crate::eval::ScorerKind::Judge { agent, .. } = &scorer.kind else {
                    return Err(Error::Conflict("scorer is not a judge".into()));
                };
                let row =
                    sqlx::query("SELECT data FROM eval_cases WHERE experiment_id=? AND case_id=?")
                        .bind(experiment_id)
                        .bind(case_id)
                        .fetch_optional(&self.inner.pool)
                        .await?
                        .ok_or_else(|| Error::NotFound("experiment case does not exist".into()))?;
                let case: crate::eval::ExperimentCase = decode(row.get(0))?;
                if case.status != crate::eval::CaseStatus::Running {
                    return Err(Error::Conflict("experiment case is not running".into()));
                }
                let mapping = case
                    .judge_runs
                    .iter()
                    .find(|item| item.scorer_index == scorer_index)
                    .ok_or_else(|| Error::Conflict("judge mapping does not exist".into()))?;
                if mapping.scorer_id != scorer.id
                    || mapping.scorer_version != scorer.version
                    || mapping.agent != *agent
                    || mapping.thread_id != request.thread_id
                    || mapping.request_id != request.request_id
                    || request.target.kind != TargetKind::Agent
                    || request.target.id != agent.id
                    || request.target.version.as_ref() != Some(&agent.version)
                    || !request.retrieval_refs.is_empty()
                    || request.context_window.last_messages != 0
                    || request.context_window.max_chars != 0
                    || request.request_context != json!({})
                {
                    return Err(Error::Conflict(
                        "judge request does not match frozen mapping".into(),
                    ));
                }
                let target_id = case.run_id.as_ref().ok_or_else(|| {
                    Error::Conflict("experiment target run does not exist".into())
                })?;
                let target = self.get_run(target_id).await?;
                if target.thread_id != case.thread_id
                    || target.completed_output().as_ref()
                        != Some(&case.output.clone().unwrap_or(Value::Null))
                {
                    return Err(Error::Conflict(
                        "experiment target result is not complete or does not match".into(),
                    ));
                }
                if request.input != crate::eval::judge_input(scorer, &case)? {
                    return Err(Error::Conflict("judge input mismatch".into()));
                }
                Some(case)
            } else {
                None
            };
            if let Some(row) = sqlx::query("SELECT request,data FROM runs WHERE request_id=?")
                .bind(&request.request_id)
                .fetch_optional(&self.inner.pool)
                .await?
            {
                let old: StartRun = decode(row.get(0))?;
                let old_value: Value = decode(row.get(0))?;
                let old_budget: Option<crate::BudgetSpec> = old_value
                    .get("budget")
                    .map(|value| serde_json::from_value(value.clone()))
                    .transpose()?;
                if old != request || old_budget != budget {
                    return Err(Error::Conflict(
                        "request_id already used for a different request".into(),
                    ));
                }
                let saved: Run = decode(row.get(1))?;
                if inbox_replay_run.as_ref().is_some_and(|id| id != &saved.id) {
                    return Err(Error::Conflict("inbox is bound to a different run".into()));
                }
                if let Some(inbox_id) = inbox_id {
                    // Reconcile legacy databases where run admission and inbox dispatch were separate commits.
                    let mut tx = self.begin_write().await?;
                    sqlx::query("UPDATE thread_inbox SET status='dispatched',run_id=? WHERE id=? AND status='queued'")
                        .bind(&saved.id).bind(inbox_id).execute(&mut *tx).await?;
                    tx.commit().await?;
                }
                return self.get_run(&saved.id).await;
            }
            if inbox_replay_run.is_some() {
                return Err(Error::Conflict("dispatched inbox run is missing".into()));
            }
            let preloaded_thread: Option<Thread> =
                if task_id.is_none() && delegation.is_none() && preview.is_none() {
                    let row = sqlx::query("SELECT data FROM threads WHERE id=?")
                        .bind(&request.thread_id)
                        .fetch_optional(&self.inner.pool)
                        .await?
                        .ok_or_else(|| Error::NotFound("thread does not exist".into()))?;
                    let thread: Thread = decode(row.get(0))?;
                    if thread.resource_id.starts_with("obsjob:") != internal_observation {
                        return Err(Error::NotFound("thread does not exist".into()));
                    }
                    Some(thread)
                } else {
                    None
                };
            let kind = match request.target.kind {
                TargetKind::Workflow => crate::DefinitionKind::Workflow,
                TargetKind::Agent => crate::DefinitionKind::Agent,
            };
            let stored_agent = kind == crate::DefinitionKind::Agent
                && !self.inner.registry.has_static_agent_id(&request.target.id);
            if preview.is_none()
                && request.target.kind == TargetKind::Agent
                && request
                    .target
                    .version
                    .as_deref()
                    .is_some_and(|version| version.starts_with("preview-"))
            {
                return Err(Error::Invalid(
                    "preview version must be run through preview entry".into(),
                ));
            }
            if direct_tool.is_none() && request.target.id.starts_with(DIRECT_TOOL_TARGET_PREFIX) {
                return Err(Error::Invalid(
                    "direct tool target must be invoked through invoke_tool".into(),
                ));
            }
            let bound_version = if let Some(tool_id) = direct_tool {
                let tool = match self.inner.registry.tools.get(tool_id) {
                    Some(tool) => tool,
                    None if self
                        .inner
                        .registry
                        .has_any_version(&crate::DefinitionKind::Tool, tool_id) =>
                    {
                        return Err(Error::Conflict(
                            "tool has multiple versions and no current version is set".into(),
                        ));
                    }
                    None => return Err(Error::NotFound("tool does not exist".into())),
                };
                #[cfg(feature = "code-mode")]
                if tool.execution == crate::registry::ToolExecution::CodeMode {
                    return Err(Error::Invalid(
                        "code mode requires an Agent tool scope".into(),
                    ));
                }
                if tool.background_workflow.is_some() {
                    return Err(Error::Invalid(
                        "background workflows require a top-level Agent".into(),
                    ));
                }
                tool.validate_input(&request.input)?;
                tool.validate_request_context(&request.request_context)?;
                tool.definition.version.clone()
            } else if let Some(version) = &request.target.version {
                let reference = crate::DefinitionRef {
                    kind: kind.clone(),
                    id: request.target.id.clone(),
                    version: version.clone(),
                };
                if let Some(config) = &preview_config {
                    self.agent_config_definition(&reference, config)?;
                } else if stored_agent {
                    self.resolve_agent_definition(&reference).await?;
                } else if !self.inner.registry.has_version(&reference) {
                    return Err(Error::NotFound("target version is not registered".into()));
                }
                version.clone()
            } else if stored_agent {
                self.current_agent_config_ref(&request.target.id)
                    .await?
                    .ok_or_else(|| Error::NotFound("published agent does not exist".into()))?
                    .version
            } else {
                let current = match request.target.kind {
                    TargetKind::Workflow => self
                        .inner
                        .registry
                        .workflows
                        .get(&request.target.id)
                        .map(|value| value.version.clone()),
                    TargetKind::Agent => self
                        .inner
                        .registry
                        .agents
                        .get(&request.target.id)
                        .map(|value| value.version.clone()),
                };
                match current {
                    Some(version) => version,
                    None if self
                        .inner
                        .registry
                        .has_any_version(&kind, &request.target.id) =>
                    {
                        return Err(Error::Conflict(
                            "target has multiple versions and no current version is set".into(),
                        ));
                    }
                    None => return Err(Error::NotFound("target does not exist".into())),
                }
            };
            if direct_tool.is_none() && request.target.kind == TargetKind::Workflow {
                self.inner.registry.validate_initial_workflow_input(
                    &request.target.id,
                    &bound_version,
                    &request.input,
                )?;
            }
            if request.target.kind == TargetKind::Agent {
                validate_agent_input(&request.input)?;
            }
            let active_run: Option<i64> = sqlx::query_scalar(
                "SELECT 1 FROM runs WHERE thread_id = ? AND json_extract(data, '$.status') IN ('waiting','running','suspended','outcome_unknown','queued','waiting_approval') LIMIT 1",
            )
            .bind(&request.thread_id)
            .fetch_optional(&self.inner.pool)
            .await?;
            if active_run.is_some() {
                return Err(Error::ThreadBusy);
            }
            let mut bound_target = request.target.clone();
            bound_target.version = Some(bound_version);
            let time = now();
            let mut run = Run {
                id: typed_id(IdKind::Run).into(),
                thread_id: request.thread_id.clone(),
                target: bound_target,
                status: RunStatus::Waiting,
                last_seq: 0,
                input: request.input.clone(),
                output: None,
                error: None,
                pending_approvals: Vec::new(),
                unknown_calls: Vec::new(),
                finish_reason: None,
                suspended: Vec::new(),
                suspend_payload: None,
                created_at: time.clone(),
                updated_at: time,
            };
            let reference =
                crate::DefinitionRef {
                    kind: kind.clone(),
                    id: run.target.id.clone(),
                    version: run.target.version.clone().ok_or_else(|| {
                        Error::Conflict("run is missing definition version".into())
                    })?,
                };
            let definition_snapshot = match run.target.kind {
                TargetKind::Workflow if direct_tool.is_some() => {
                    self.direct_tool_definition_snapshot(&reference.id, &reference.version)?
                }
                TargetKind::Workflow => {
                    self.workflow_definition_snapshot(&reference.id, &reference.version)
                        .await?
                }
                TargetKind::Agent => match &preview_config {
                    Some(config) => self.agent_config_snapshot(&reference, config)?,
                    None => self.resolve_agent_snapshot(&reference).await?,
                },
            };
            let definition_snapshot = if let Some(frozen) = background_snapshot {
                if normalize_definition_snapshot(frozen.clone())?
                    != normalize_definition_snapshot(definition_snapshot)?
                {
                    return Err(if completion_parent.is_some() {
                        Error::Invalid("background definition changed since launch".into())
                    } else {
                        Error::Conflict("background definition changed since launch".into())
                    });
                }
                frozen
            } else {
                definition_snapshot
            };
            let existing_thread = match preloaded_thread {
                Some(thread) => Some(thread),
                None => sqlx::query("SELECT data FROM threads WHERE id=?")
                    .bind(&request.thread_id)
                    .fetch_optional(&self.inner.pool)
                    .await?
                    .map(|row| decode::<Thread>(row.get(0)))
                    .transpose()?,
            };
            if let Some(thread) = existing_thread
                && thread.archived
            {
                return Err(Error::Conflict(
                    "thread is archived; unarchive it first".into(),
                ));
            }
            let window = request.context_window;
            if (window.last_messages == 0) != (window.max_chars == 0)
                || i64::try_from(window.last_messages).is_err()
                || i64::try_from(window.max_chars).is_err()
            {
                return Err(Error::Invalid("invalid message window parameters".into()));
            }
            let automatic_recall = !matches!(
                origin,
                AdmissionOrigin::Judge { .. }
                    | AdmissionOrigin::ExperimentCase { .. }
                    | AdmissionOrigin::Helper { .. }
                    | AdmissionOrigin::ObservationJob
                    | AdmissionOrigin::DirectTool { .. }
            ) && (self.inner.registry.semantic_recall().is_some()
                || self.inner.registry.message_recall().is_some());
            if automatic_recall && prepared_recall.is_none() {
                // Pass the original admission checks before releasing the lock to embed; the loop rechecks everything on return in case state changed while waiting.
                drop(_guard);
                prepared_recall = Some(tokio::select! {
                    _ = self.inner.shutdown.cancelled() => return Err(Error::ShuttingDown),
                    prepared = crate::memory::prepare_run_recall(self,&request) => prepared?,
                });
                continue;
            }
            let mut tx = self.begin_write().await?;
            if task_id.is_some() || preview.is_some() || delegation.is_some() {
                let time = now();
                let thread = Thread {
                    id: request.thread_id.clone(),
                    title: String::new(),
                    archived: false,
                    resource_id: if let Some((peer, child_request)) = delegation {
                        format!(
                            "child:{}",
                            crate::delegation::store::scope(peer, &child_request.key)?
                        )
                    } else if preview.is_some() {
                        format!("preview:{}", request.thread_id)
                    } else {
                        "local".into()
                    },
                    created_at: time.clone(),
                    updated_at: time,
                };
                sqlx::query("INSERT INTO threads VALUES (?,?)")
                    .bind(&thread.id)
                    .bind(encode(&thread)?)
                    .execute(&mut *tx)
                    .await?;
            }
            if let (Some((agent_id, preview_request)), Some(config)) = (preview, &preview_config) {
                let revision = i64::try_from(preview_request.expected_revision)
                    .map_err(|_| Error::Invalid("config revision overflow".into()))?;
                sqlx::query("INSERT INTO agent_previews(id,version,source_revision,request_id,thread_id,config,request,created_at) VALUES (?,?,?,?,?,?,?,?)")
                .bind(agent_id).bind(&reference.version).bind(revision)
                .bind(&request.request_id).bind(&request.thread_id).bind(encode(config)?)
                .bind(encode(preview_request)?).bind(now()).execute(&mut *tx).await?;
            }
            sqlx::query("INSERT INTO runs VALUES (?,?,?,?,?)")
                .bind(&run.id)
                .bind(&request.request_id)
                .bind(encode(&durable_request)?)
                .bind(&run.thread_id)
                .bind(encode(&run)?)
                .execute(&mut *tx)
                .await?;
            if let Some(spec) = &budget {
                sqlx::query("INSERT INTO run_budgets(root_run_id,spec,model_dispatches,tool_attempts,child_runs,total_tokens,unknown_tokens,updated_at) VALUES (?,?,0,0,0,0,0,?)")
                    .bind(&run.id)
                    .bind(encode(spec)?)
                    .bind(now())
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("INSERT INTO run_budget_members(run_id,root_run_id) VALUES (?,?)")
                    .bind(&run.id)
                    .bind(&run.id)
                    .execute(&mut *tx)
                    .await?;
            }
            if let Some((_, child_request)) = delegation
                && child_request.key.caller == child_request.key.target
                && self
                    .inner
                    .has_budgets
                    .load(std::sync::atomic::Ordering::Acquire)
                && join_budget_in_tx(&mut tx, &run.id, &child_request.parent_run_id).await?
            {
                self.reserve_budget_in_tx(&mut tx, &run.id, 0, 0, 1, Some(0))
                    .await?;
            }
            if let Some(parent_id) = &background_parent
                && join_budget_in_tx(&mut tx, &run.id, parent_id).await?
            {
                reserve_budget_in_tx(&mut tx, &run.id, 0, 0, 1, Some(0))
                    .await
                    .map_err(|error| match error {
                        Error::Conflict(message) if completion_parent.is_some() => {
                            Error::Invalid(message)
                        }
                        other => other,
                    })?;
            }
            if let AdmissionOrigin::Helper { parent_run_id } = origin {
                join_budget_in_tx(&mut tx, &run.id, parent_run_id).await?;
            }
            if let Some(task_id) = task_id {
                crate::harness::bind_in_tx(&mut tx, task_id, &run.id).await?;
            }
            sqlx::query("INSERT INTO definitions VALUES (?,?)")
                .bind(&run.id)
                .bind(encode(&definition_snapshot)?)
                .execute(&mut *tx)
                .await?;
            let thread_row = sqlx::query("SELECT data FROM threads WHERE id=?")
                .bind(&run.thread_id)
                .fetch_one(&mut *tx)
                .await?;
            let thread: Thread = decode(thread_row.get(0))?;
            if thread.archived {
                return Err(Error::Conflict(
                    "thread is archived; unarchive it first".into(),
                ));
            }
            let window = request.context_window;
            let max_messages = i64::try_from(window.last_messages)
                .map_err(|_| Error::Invalid("message window budget overflow".into()))?;
            i64::try_from(window.max_chars)
                .map_err(|_| Error::Invalid("message window budget overflow".into()))?;
            if (window.last_messages == 0) != (window.max_chars == 0) {
                return Err(Error::Invalid("invalid message window parameters".into()));
            }
            let mut history = Vec::<Message>::new();
            let mut admitted = crate::memory::WindowBudget::new(window.max_chars);
            // The newest summary stands in for every message it covers; only later ones are read.
            let summary = if window.last_messages == 0 {
                None
            } else {
                crate::memory::compaction::latest_summary_in_tx(&mut tx, &run.thread_id).await?
            };
            if let Some(summary) = &summary {
                admitted.chars = summary.message.content.to_string().chars().count();
            }
            {
                let mut rows = sqlx::query(
                    "SELECT data FROM messages WHERE thread_id=? AND rowid>? AND json_extract(data,'$.role')!=? AND json_extract(data,'$.withheld') IS NULL ORDER BY rowid DESC LIMIT ?",
                )
                .bind(&run.thread_id)
                .bind(summary.as_ref().map_or(0, |summary| summary.through_rowid))
                .bind(crate::memory::compaction::SUMMARY_ROLE)
                .bind(max_messages)
                .fetch(&mut *tx);
                while let Some(row) = rows.try_next().await? {
                    let message: Message = decode(row.get(0))?;
                    if !admitted.admit(&message.content)? {
                        if history.is_empty() {
                            return Err(Error::ContextBudgetExceeded);
                        }
                        break;
                    }
                    history.push(message);
                }
            }
            if let Some(summary) = summary
                && admitted.chars <= window.max_chars
            {
                history.push(summary.message);
            }
            history.reverse();
            let mut memory =
                crate::memory::snapshot_in_tx(&mut tx, &thread, &self.inner.registry).await?;
            let mut retrieval =
                crate::retrieval::snapshot_in_tx(&mut tx, &thread, &request.retrieval_refs).await?;
            let recall_snapshot = if let Some(prepared) = &prepared_recall {
                let used = encode(&memory)?.len() + encode(&retrieval)?.len();
                let (hits, audit) = crate::memory::freeze_run_recall(
                    &mut tx,
                    &thread,
                    prepared,
                    &history,
                    crate::memory::MAX_PRIVATE_CONTEXT_BYTES.saturating_sub(used),
                )
                .await?;
                retrieval.extend(hits);
                Some(encode(&audit)?)
            } else {
                None
            };
            let retrieval_json = encode(&retrieval)?;
            if run.target.kind == TargetKind::Agent
                && matches!(
                    origin,
                    AdmissionOrigin::Direct | AdmissionOrigin::Inbox { .. }
                )
            {
                crate::memory::freeze_observation_memory(
                    &mut tx,
                    &thread,
                    &self.inner.registry,
                    &mut memory,
                    crate::memory::MAX_PRIVATE_CONTEXT_BYTES.saturating_sub(retrieval_json.len()),
                )
                .await?;
            }
            let memory_json = encode(&memory)?;
            if memory_json
                .len()
                .checked_add(retrieval_json.len())
                .is_none_or(|size| size > crate::memory::MAX_PRIVATE_CONTEXT_BYTES)
            {
                return Err(Error::ContextBudgetExceeded);
            }
            let agent_selection = if let Some(parent_id) = &completion_parent {
                sqlx::query_scalar::<_, Option<String>>(
                    "SELECT agent_selection FROM run_contexts WHERE run_id=?",
                )
                .bind(parent_id)
                .fetch_one(&mut *tx)
                .await?
            } else if run.target.kind == TargetKind::Agent
                && matches!(
                    origin,
                    AdmissionOrigin::Direct | AdmissionOrigin::Inbox { .. }
                )
            {
                self.inner
                    .registry
                    .select_agent_execution(&reference, &request.request_context)?
                    .as_ref()
                    .map(encode)
                    .transpose()?
            } else {
                None
            };
            sqlx::query("INSERT INTO run_contexts(run_id,history,memory_snapshot,retrieval_snapshot,recall_snapshot,agent_selection) VALUES (?,?,?,?,?,?)").bind(&run.id).bind(encode(&history)?).bind(memory_json).bind(retrieval_json).bind(recall_snapshot).bind(agent_selection).execute(&mut *tx).await?;
            if let Some(inbox_id) = inbox_id {
                sqlx::query("UPDATE thread_inbox SET status='dispatched',run_id=? WHERE id=? AND status='queued'")
                    .bind(&run.id).bind(inbox_id).execute(&mut *tx).await?;
            }
            let message = Message {
                id: typed_id(IdKind::Message),
                thread_id: run.thread_id.clone(),
                run_id: run.id.clone(),
                role: if completion_parent.is_some() {
                    "background_result".into()
                } else {
                    "user".into()
                },
                content: run.input.clone(),
                created_at: now(),
            };
            sqlx::query("INSERT INTO messages VALUES (?,?,?)")
                .bind(&message.id)
                .bind(&message.thread_id)
                .bind(encode(&message)?)
                .execute(&mut *tx)
                .await?;
            let mut input_abort = None;
            if direct_tool.is_some() {
                sqlx::query("INSERT INTO node_instances VALUES (?,?,?,?,?,?,0,?,NULL,NULL,?,?)")
                    .bind(typed_id(IdKind::Node))
                    .bind(&run.id)
                    .bind(encode(&vec!["root"])?)
                    .bind("[]")
                    .bind(encode(&crate::NodeKind::Tool)?)
                    .bind(encode(&crate::NodeStatus::Pending)?)
                    .bind(encode(&run.input)?)
                    .bind(&run.created_at)
                    .bind(&run.updated_at)
                    .execute(&mut *tx)
                    .await?;
            } else if run.target.kind == TargetKind::Agent {
                let node = crate::NodeInstance {
                    id: typed_id(IdKind::Node),
                    key: crate::NodeKey {
                        run_id: run.id.clone(),
                        node_path: vec!["root".into()],
                        iteration_path: vec![],
                    },
                    kind: crate::NodeKind::Agent,
                    status: crate::NodeStatus::Pending,
                    revision: 0,
                    input: run.input.clone(),
                    output: None,
                    error: None,
                    created_at: run.created_at.clone(),
                    updated_at: run.updated_at.clone(),
                };
                sqlx::query("INSERT INTO node_instances VALUES (?,?,?,?,?,?,0,?,NULL,NULL,?,?)")
                    .bind(&node.id)
                    .bind(&run.id)
                    .bind(encode(&node.key.node_path)?)
                    .bind(encode(&node.key.iteration_path)?)
                    .bind(encode(&node.kind)?)
                    .bind(encode(&node.status)?)
                    .bind(encode(&node.input)?)
                    .bind(&node.created_at)
                    .bind(&node.updated_at)
                    .execute(&mut *tx)
                    .await?;
                let agent_version = run
                    .target
                    .version
                    .clone()
                    .ok_or_else(|| Error::Conflict("run is missing agent version".into()))?;
                if let Err(error) = self
                    .init_agent_scope(
                        &mut tx,
                        &run,
                        &node,
                        &run.target.id,
                        &agent_version,
                        &run.input,
                    )
                    .await
                {
                    if let Some(body) = error.processor_abort_body() {
                        input_abort = Some((node.id, body));
                    } else {
                        return Err(error);
                    }
                }
            }
            if let (Some((experiment_id, case_id, scorer_index)), Some(case)) =
                (judge, judge_case.as_mut())
            {
                let mapping = case
                    .judge_runs
                    .iter_mut()
                    .find(|item| item.scorer_index == scorer_index)
                    .ok_or_else(|| Error::Conflict("judge mapping does not exist".into()))?;
                if mapping.run_id.as_ref().is_some_and(|id| id != &run.id) {
                    return Err(Error::Conflict(
                        "judge is already bound to another run".into(),
                    ));
                }
                mapping.run_id = Some(run.id.clone());
                sqlx::query("UPDATE eval_cases SET data=? WHERE experiment_id=? AND case_id=?")
                    .bind(encode(case)?)
                    .bind(experiment_id)
                    .bind(case_id)
                    .execute(&mut *tx)
                    .await?;
            }
            if let (Some((experiment_id, case_id)), Some(case)) =
                (experiment_case, case_data.as_mut())
            {
                if !case["run_id"].is_null() && case["run_id"] != run.id {
                    return Err(Error::Conflict(
                        "experiment case is already bound to another run".into(),
                    ));
                }
                case["run_id"] = json!(run.id);
                case["status"] = json!("running");
                sqlx::query("UPDATE eval_cases SET data=? WHERE experiment_id=? AND case_id=?")
                    .bind(encode(case)?)
                    .bind(experiment_id)
                    .bind(case_id)
                    .execute(&mut *tx)
                    .await?;
            }
            let mut initial = run.clone();
            initial.last_seq = 1;
            let data = json!({"run":initial});
            Self::save(&mut tx, &mut run, crate::EventKind::Start, data).await?;
            if let Some((node_id, error)) = input_abort {
                sqlx::query("UPDATE node_instances SET status=?,error=?,revision=revision+1,updated_at=? WHERE id=?")
                .bind(encode(&crate::NodeStatus::Failed)?)
                .bind(encode(&error)?)
                .bind(now())
                .bind(&node_id)
                .execute(&mut *tx)
                .await?;
                run.status = RunStatus::Tripwire;
                run.error = Some(error.clone());
                Self::save(
                    &mut tx,
                    &mut run,
                    crate::EventKind::RuzaRunStatus,
                    json!({"status":"tripwire","output":null,"error":error}),
                )
                .await?;
            }
            if let Some((peer, child_request)) = delegation {
                let receipt = crate::delegation::AcceptanceReceipt {
                    key: child_request.key.clone(),
                    child_run_id: run.id.clone(),
                    child_thread_id: run.thread_id.clone(),
                    definition_hash: child_request.binding.definition_hash.clone(),
                    accepted_seq: run.last_seq,
                };
                crate::delegation::store::save_inbound(
                    &mut tx,
                    peer,
                    &crate::delegation::store::Inbound {
                        key: child_request.key.clone(),
                        request_hash: child_request.request_hash()?,
                        request: Some(child_request.clone()),
                        receipt: Some(receipt),
                        canceled: false,
                    },
                )
                .await?;
            }
            tx.commit().await?;
            if budget.is_some() {
                self.inner
                    .has_budgets
                    .store(true, std::sync::atomic::Ordering::Release);
            }
            {
                let mut verified = self.inner.verified_runs.lock().unwrap();
                if verified.len() >= 4096 {
                    verified.clear();
                }
                verified.insert(run.id.clone());
            }
            #[cfg(feature = "test-hooks")]
            if task_id.is_some() && background_parent.is_some() {
                crate::harness::background::test_barrier("child_after").await?;
            }
            #[cfg(feature = "test-hooks")]
            if task_id.is_some() || delegation.is_some() {
                test_commit_barrier().await?;
            }
            self.inner.hub.publish_watermark(&run.id, run.last_seq);
            let _ = self.inner.notify.send(());
            if task_id.is_some() {
                self.inner.sched.notify_one();
            }
            if run.status != RunStatus::Tripwire {
                self.schedule(run.id.clone());
            }
            return Ok(run);
        }
    }
    /// Dispatches claimed child tasks inside a tracked parent task; new dispatches are rejected after shutdown.
    pub(crate) fn spawn_tracked<F>(&self, future: F) -> Result<tokio::task::JoinHandle<F::Output>>
    where
        F: std::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        Ok(self.inner.tasks.spawn(future))
    }
    pub(crate) fn schedule(&self, run_id: crate::RunId) {
        if self.inner.shutdown.is_cancelled() {
            return;
        }
        {
            let mut scheduled = self.inner.scheduled.lock().unwrap();
            if let Some(dirty) = scheduled.get_mut(&run_id) {
                *dirty = true;
                return;
            }
            scheduled.insert(run_id.clone(), false);
        }
        let runtime = self.clone();
        self.inner.tasks.spawn(async move {
            let result = std::panic::AssertUnwindSafe(runtime.drive(&run_id))
                .catch_unwind()
                .await;
            let panicked = result.is_err();
            let error = match result {
                Ok(Ok(())) => None,
                Ok(Err(error)) => Some(error),
                Err(_) => Some(Error::Internal("run task terminated abnormally".into())),
            };
            let mut retry_after_error = false;
            if let Some(error) = error {
                let _guard = runtime.inner.gate.lock().await;
                if panicked
                    && let Err(cleanup_error) = runtime.cleanup_panicked_root_agent(&run_id).await
                {
                    tracing::error!(
                        run_id = %run_id,
                        error = %cleanup_error,
                        "failed to clean up a panicked root agent"
                    );
                    retry_after_error = true;
                }
                if let Err(handle_error) = runtime.handle_drive_error(&run_id, &error).await {
                    tracing::error!(
                        run_id = %run_id,
                        error = %handle_error,
                        drive_error = %error,
                        "failed to persist a run drive error"
                    );
                    retry_after_error = true;
                }
            }
            // Raw drive-error commits also need to wake durable background completion delivery.
            if runtime
                .inner
                .has_background
                .load(std::sync::atomic::Ordering::Acquire)
            {
                runtime.inner.sched.notify_one();
            }
            let dirty = runtime
                .inner
                .scheduled
                .lock()
                .unwrap()
                .remove(&run_id)
                .unwrap_or(false);
            if retry_after_error && !runtime.inner.shutdown.is_cancelled() {
                let retry_runtime = runtime.clone();
                let retry_run_id = run_id.clone();
                runtime.inner.tasks.spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    retry_runtime.schedule(retry_run_id);
                });
            } else if dirty {
                runtime.schedule(run_id);
            }
        });
    }
    async fn cleanup_panicked_root_agent(&self, run_id: &crate::RunId) -> Result<()> {
        let calls = sqlx::query_scalar::<_, String>("SELECT id FROM calls WHERE run_id=?")
            .bind(run_id)
            .fetch_all(&self.inner.pool)
            .await?;
        for call_id in calls {
            self.cancel_tool(&call_id);
            self.finish_tool(&call_id);
        }
        let nodes = sqlx::query_scalar::<_, String>(
            "SELECT id FROM node_instances WHERE run_id=? AND kind=?",
        )
        .bind(run_id)
        .bind(encode(&crate::NodeKind::Agent)?)
        .fetch_all(&self.inner.pool)
        .await?;
        for node_id in nodes {
            let key = format!("model:{node_id}");
            self.cancel_tool(&key);
            self.finish_tool(&key);
        }
        sqlx::query("DELETE FROM agent_attempts WHERE run_id=?")
            .bind(run_id)
            .execute(&self.inner.pool)
            .await?;
        Ok(())
    }
    async fn handle_drive_error(&self, run_id: &crate::RunId, error: &Error) -> Result<()> {
        // Stopping the process is not a run failure: the run stays as committed and resumes on
        // the next open.
        if matches!(error, Error::ShuttingDown) {
            return Ok(());
        }
        let mut run = self.get_run(run_id).await?;
        if !matches!(
            run.status,
            RunStatus::Waiting
                | RunStatus::Running
                | RunStatus::Suspended
                | RunStatus::OutcomeUnknown
        ) {
            return Ok(());
        }
        if let Some(body) = error.processor_abort_body() {
            return self.stop_processor(&mut run, body).await;
        }
        if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
            return Ok(());
        }
        if !self.mark_started_unknown(&mut run).await? {
            if !run.unknown_calls.is_empty() {
                run.status = RunStatus::OutcomeUnknown;
                let mut tx = self.begin_write().await?;
                Self::save(
                    &mut tx,
                    &mut run,
                    crate::EventKind::RuzaRunStatus,
                    json!({"status":"outcome_unknown","output":null,"error":null}),
                )
                .await?;
                tx.commit().await?;
                self.inner.hub.publish_watermark(&run.id, run.last_seq);
                let _ = self.inner.notify.send(());
                return Ok(());
            }
            match error {
                Error::Conflict(message) => {
                    self.fail(&mut run, &crate::ErrorCode::Conflict, message)
                        .await?
                }
                Error::Provider { code, message } => self.fail(&mut run, code, message).await?,
                _ => {
                    self.fail(
                        &mut run,
                        &crate::ErrorCode::ExecutionError,
                        &error.to_string(),
                    )
                    .await?
                }
            }
        }
        Ok(())
    }
    pub(crate) async fn sync_attempt(
        tx: &mut Transaction<'_, Sqlite>,
        call_id: &crate::CallId,
        status: &str,
        error: Option<&ErrorBody>,
    ) -> Result<()> {
        sqlx::query("UPDATE tool_attempts SET status=?,error=? WHERE call_id=? AND attempt_id=(SELECT current_attempt_id FROM calls WHERE id=?) AND status IN ('started','unknown')")
            .bind(status).bind(error.map(encode).transpose()?).bind(call_id).bind(call_id).execute(&mut **tx).await?;
        Ok(())
    }
    pub(crate) async fn sync_call_node(
        tx: &mut Transaction<'_, Sqlite>,
        call_id: &crate::CallId,
        status: crate::NodeStatus,
        output: Option<&Value>,
        error: Option<&ErrorBody>,
    ) -> Result<()> {
        let row = sqlx::query("SELECT n.id,n.kind,n.run_id FROM node_instances n JOIN calls c ON c.node_instance_id=n.id WHERE c.id=?").bind(call_id).fetch_optional(&mut **tx).await?;
        let Some(row) = row else {
            return Ok(());
        };
        let node_id: String = row.get(0);
        let kind: crate::NodeKind = decode(row.get(1))?;
        if kind == crate::NodeKind::Agent {
            let run_id: crate::RunId = row.get(2);
            Self::reconcile_agent_scope(tx, &run_id, &node_id).await?;
        } else {
            sqlx::query("UPDATE node_instances SET status=?,output=?,error=?,revision=revision+1,updated_at=? WHERE id=?")
                .bind(encode(&status)?).bind(output.map(encode).transpose()?).bind(error.map(encode).transpose()?).bind(now()).bind(node_id).execute(&mut **tx).await?;
        }
        Ok(())
    }
    /// Settles a read-only call that was running when its run was stopped. It changed nothing, so
    /// nobody has to check its outcome.
    pub(crate) async fn cancel_read_in_tx(
        tx: &mut Transaction<'_, Sqlite>,
        run: &mut Run,
        call_id: &crate::CallId,
    ) -> Result<()> {
        sqlx::query("UPDATE calls SET status='cancelled' WHERE id=? AND status='started'")
            .bind(call_id)
            .execute(&mut **tx)
            .await?;
        let error = ErrorBody {
            code: crate::ErrorCode::custom("canceled"),
            message: "the run was stopped while this read-only tool was running".into(),
        };
        Self::sync_attempt(tx, call_id, "cancelled", Some(&error)).await?;
        let payload = json!({"call_id":call_id,"output":null,"error":error});
        Self::save(tx, run, crate::EventKind::ToolResult, payload).await
    }
    async fn mark_started_unknown(&self, run: &mut Run) -> Result<bool> {
        let calls =
            sqlx::query("SELECT id,tool_id,input FROM calls WHERE run_id=? AND status='started'")
                .bind(&run.id)
                .fetch_all(&self.inner.pool)
                .await?;
        if calls.is_empty() {
            return Ok(false);
        }
        let mut tx = self.begin_write().await?;
        for call in calls {
            let call_id: crate::CallId = call.get(0);
            let tool_id: String = call.get(1);
            let input: Value = decode(call.get(2))?;
            sqlx::query("UPDATE calls SET status='unknown' WHERE id=? AND status='started'")
                .bind(&call_id)
                .execute(&mut *tx)
                .await?;
            sqlx::query("UPDATE code_mode_calls SET status='outcome_unknown',updated_at=? WHERE outer_call_id=? AND status='started'")
                .bind(now()).bind(&call_id).execute(&mut *tx).await?;
            Self::sync_attempt(&mut tx, &call_id, "unknown", None).await?;
            Self::sync_call_node(
                &mut tx,
                &call_id,
                crate::NodeStatus::OutcomeUnknown,
                None,
                None,
            )
            .await?;
            run.status = RunStatus::OutcomeUnknown;
            Self::save(
                &mut tx,
                run,
                crate::EventKind::RuzaToolOutcomeUnknown,
                json!({"call_id":call_id,"tool_id":tool_id,"input":input}),
            )
            .await?;
        }
        tx.commit().await?;
        self.inner.hub.publish_watermark(&run.id, run.last_seq);
        let _ = self.inner.notify.send(());
        Ok(true)
    }
    async fn apply_recovered_stops(&self) -> Result<()> {
        let rows = sqlx::query(
            "SELECT run_id,stop_kind,error FROM run_controls WHERE stop_kind IS NOT NULL",
        )
        .fetch_all(&self.inner.pool)
        .await?;
        for row in rows {
            let run_id: crate::RunId = row.get(0);
            let kind: crate::StopKind = decode(row.get(1))?;
            let mut run = self.get_run(&run_id).await?;
            if !matches!(
                run.status,
                RunStatus::Waiting | RunStatus::Running | RunStatus::Suspended
            ) {
                continue;
            }
            match kind {
                crate::StopKind::Canceled => {
                    self.cancel(&run_id).await?;
                }
                crate::StopKind::Failed | crate::StopKind::Tripwire => {
                    let error = row
                        .get::<Option<String>, _>(2)
                        .map(|v| decode::<ErrorBody>(&v))
                        .transpose()?
                        .ok_or_else(|| {
                            Error::Conflict("failure stop intent is missing error".into())
                        })?;
                    if kind == crate::StopKind::Tripwire {
                        self.stop_processor(&mut run, error).await?;
                    } else {
                        // The first stop reason is already persisted; recovery must still wait for unknown effects and child calls to settle.
                        let mut tx = self.begin_write().await?;
                        Self::reconcile_stop(&mut tx, &mut run).await?;
                        tx.commit().await?;
                        self.wake();
                    }
                }
            }
        }
        Ok(())
    }
    async fn recover(&self) -> Result<()> {
        sqlx::query("UPDATE code_mode_calls SET status='outcome_unknown',updated_at=? WHERE status='started'")
            .bind(now()).execute(&self.inner.pool).await?;
        // Only scripts with durable approval history may replay their verified host journal.
        let mut tx = self.begin_write().await?;
        let recovered = sqlx::query("UPDATE calls SET status=CASE WHEN EXISTS(SELECT 1 FROM code_mode_calls cm WHERE cm.outer_call_id=calls.id AND cm.status='pending') THEN 'script_waiting' ELSE 'script_ready' END WHERE status='started' AND EXISTS(SELECT 1 FROM code_mode_executions e WHERE e.outer_call_id=calls.id) AND EXISTS(SELECT 1 FROM code_mode_calls cm JOIN approvals a ON json_extract(a.data,'$.call_id')=cm.id AND a.run_id=cm.run_id WHERE cm.outer_call_id=calls.id) AND NOT EXISTS(SELECT 1 FROM code_mode_calls cm WHERE cm.outer_call_id=calls.id AND cm.status IN ('started','outcome_unknown')) RETURNING id,run_id,status")
            .fetch_all(&mut *tx).await?;
        for row in recovered {
            if row.get::<String, _>(2) == "script_waiting" {
                let run_id: crate::RunId = row.get(1);
                let data: String = sqlx::query_scalar("SELECT data FROM runs WHERE id=?")
                    .bind(&run_id)
                    .fetch_one(&mut *tx)
                    .await?;
                let mut run: Run = decode(&data)?;
                Self::publish_code_mode_approvals(&mut tx, &mut run, row.get(0)).await?;
            }
        }
        // Unknown nested effects invalidate every resumable outer state.
        sqlx::query("UPDATE calls SET status='started' WHERE status IN ('script_waiting','script_ready') AND EXISTS(SELECT 1 FROM code_mode_calls cm WHERE cm.outer_call_id=calls.id AND cm.status IN ('started','outcome_unknown'))")
            .execute(&mut *tx).await?;
        tx.commit().await?;
        self.recover_agent_attempts().await?;
        let rows = sqlx::query("SELECT DISTINCT run_id FROM calls WHERE status='started'")
            .fetch_all(&self.inner.pool)
            .await?;
        for row in rows {
            let mut run = self.get_run(&row.get(0)).await?;
            self.mark_started_unknown(&mut run).await?;
        }
        let mut tx = self.begin_write().await?;
        let orphaned =
            sqlx::query("SELECT run_id,id FROM node_instances WHERE kind=? AND status=?")
                .bind(encode(&crate::NodeKind::Agent)?)
                .bind(encode(&crate::NodeStatus::Running)?)
                .fetch_all(&mut *tx)
                .await?;
        for row in orphaned {
            let run_id: crate::RunId = row.get(0);
            let node_id: String = row.get(1);
            Self::reconcile_agent_scope(&mut tx, &run_id, &node_id).await?;
        }
        let scripts = sqlx::query("SELECT DISTINCT run_id,node_instance_id FROM calls WHERE status IN ('script_waiting','script_ready')")
            .fetch_all(&mut *tx).await?;
        for row in scripts {
            let run_id: crate::RunId = row.get(0);
            let node_id: String = row.get(1);
            Self::reconcile_agent_scope(&mut tx, &run_id, &node_id).await?;
            let data: String = sqlx::query_scalar("SELECT data FROM runs WHERE id=?")
                .bind(&run_id)
                .fetch_one(&mut *tx)
                .await?;
            let mut run: Run = decode(&data)?;
            Self::activate_ready_script_in_tx(&mut tx, &mut run).await?;
        }
        // Stopped runs may have no live worker; fill in known candidate usage for all of them, including unknown and terminal ones.
        Self::recover_stopped_agent_candidates_in_tx(&mut tx).await?;
        tx.commit().await?;
        Ok(())
    }

    /// A durable model claim means the process may have stopped after the provider accepted the request.
    /// Recovery preserves that uncertainty instead of deleting the claim and replaying the request.
    async fn recover_agent_attempts(&self) -> Result<()> {
        use std::collections::HashMap;

        let rows = sqlx::query(
            "SELECT a.node_instance_id,a.run_id,a.attempt_id,a.message_id,
                    CASE
                      WHEN json_extract(s.snapshot,'$.format_version') IN (3,4)
                       AND json_extract(s.snapshot,'$.guardrail.phase.kind')='reviewing'
                       AND json_extract(s.snapshot,'$.guardrail.phase.data.message_id')=a.message_id
                      THEN 1
                      WHEN json_extract(s.snapshot,'$.format_version') IN (3,4)
                       AND json_extract(s.snapshot,'$.guardrail.phase.kind')='stopped'
                       AND EXISTS(SELECT 1 FROM run_controls c WHERE c.run_id=a.run_id)
                       AND EXISTS(SELECT 1 FROM events e WHERE e.run_id=a.run_id
                         AND json_extract(e.data,'$.type')='step-finish'
                         AND json_extract(e.data,'$.payload.node_instance_id')=a.node_instance_id
                         AND json_extract(e.data,'$.payload.message_id')=a.message_id
                         AND json_extract(e.data,'$.payload.decision')='stopped')
                      THEN 1 ELSE 0 END
             FROM agent_attempts a
             LEFT JOIN agent_snapshots s
               ON s.node_instance_id=a.node_instance_id AND s.run_id=a.run_id
             ORDER BY a.rowid",
        )
        .fetch_all(&self.inner.pool)
        .await?;
        if rows.is_empty() {
            return Ok(());
        }
        let mut by_run: HashMap<String, Vec<(String, String, String, bool)>> = HashMap::new();
        for row in rows {
            by_run.entry(row.get(1)).or_default().push((
                row.get(0),
                row.get(2),
                row.get(3),
                row.get::<i64, _>(4) != 0,
            ));
        }

        let mut tx = self.begin_write().await?;
        for (run_id, attempts) in by_run {
            let Some(row) = sqlx::query("SELECT data FROM runs WHERE id=?")
                .bind(&run_id)
                .fetch_optional(&mut *tx)
                .await?
            else {
                // An orphaned claim cannot be resumed and must not block a future node.
                sqlx::query("DELETE FROM agent_attempts WHERE run_id=?")
                    .bind(&run_id)
                    .execute(&mut *tx)
                    .await?;
                continue;
            };
            let mut run: Run = decode(row.get(0))?;
            // Review claims belong to the dead worker, not to a new provider request.
            // A review retry has a new attempt ID but retains its original message identity.
            for (node_id, attempt_id, _, _) in attempts.iter().filter(|attempt| attempt.3) {
                sqlx::query("DELETE FROM agent_attempts WHERE node_instance_id=? AND run_id=? AND attempt_id=?")
                    .bind(node_id)
                    .bind(&run_id)
                    .bind(attempt_id)
                    .execute(&mut *tx)
                    .await?;
            }
            let recoverable: Vec<_> = attempts.iter().filter(|attempt| !attempt.3).collect();
            if recoverable.is_empty() {
                // The normal review/stop path resumes the durable candidate without model replay.
                continue;
            }
            let model_attempts: Vec<String> = recoverable
                .iter()
                .map(|(_, attempt_id, _, _)| attempt_id.clone())
                .collect();
            let mark_unknown = matches!(
                run.status,
                RunStatus::Waiting
                    | RunStatus::Running
                    | RunStatus::Suspended
                    | RunStatus::OutcomeUnknown
            );
            if mark_unknown {
                run.status = RunStatus::OutcomeUnknown;
                run.finish_reason = Some(crate::FinishReason::Unknown);
                if run.error.is_none() {
                    run.error = Some(ErrorBody {
                        code: crate::ErrorCode::ExecutionError,
                        message: "model attempt outcome is unknown after recovery".into(),
                    });
                }
            }
            let status = if mark_unknown {
                Value::String("outcome_unknown".into())
            } else {
                serde_json::to_value(&run.status)?
            };
            let error = run.error.clone();
            if mark_unknown {
                for (node_id, attempt_id, message_id, _) in &recoverable {
                    Self::save(
                        &mut tx,
                        &mut run,
                        crate::EventKind::StepFinish,
                        json!({
                            "attempt_id": attempt_id,
                            "message_id": message_id,
                            "usage": null,
                            "finish_reason": "unknown",
                            "interrupted": true,
                            "node_instance_id": node_id,
                        }),
                    )
                    .await?;
                }
            }
            Self::save(
                &mut tx,
                &mut run,
                crate::EventKind::RuzaRunStatus,
                json!({
                    "status": status,
                    "output": null,
                    "error": error,
                    "reason": "model_attempt_outcome_unknown",
                    "model_attempts": model_attempts,
                }),
            )
            .await?;
            for (node_id, _, _, _) in recoverable {
                if !mark_unknown {
                    continue;
                }
                sqlx::query("UPDATE node_instances SET status=?,revision=revision+1,updated_at=? WHERE id=? AND run_id=? AND kind=?")
                    .bind(encode(&crate::NodeStatus::OutcomeUnknown)?)
                    .bind(now())
                    .bind(node_id)
                    .bind(&run_id)
                    .bind(encode(&crate::NodeKind::Agent)?)
                    .execute(&mut *tx)
                    .await?;
            }
            for (node_id, attempt_id, _, known_candidate) in attempts {
                if known_candidate {
                    continue;
                }
                sqlx::query(
                    "DELETE FROM agent_attempts WHERE node_instance_id=? AND run_id=? AND attempt_id=?",
                )
                .bind(node_id)
                .bind(&run_id)
                .bind(attempt_id)
                .execute(&mut *tx)
                .await?;
            }
        }
        tx.commit().await?;
        Ok(())
    }
    async fn drive(&self, run_id: &crate::RunId) -> Result<()> {
        if self.inner.shutdown.is_cancelled() {
            return Ok(());
        }
        let target = {
            let _guard = self.inner.gate.lock().await;
            let mut run = self.get_run(run_id).await?;
            self.check_definition(&run).await?;
            // A resolution committed while the previous driver was unwinding sets
            // this run dirty. Its new driver can now claim the durable checkpoint.
            if run.status == RunStatus::OutcomeUnknown && run.unknown_calls.is_empty() {
                let seq = run.last_seq;
                let mut tx = self.begin_write().await?;
                Self::activate_ready_script_in_tx(&mut tx, &mut run).await?;
                tx.commit().await?;
                if run.last_seq != seq {
                    self.inner.hub.publish_watermark(run_id, run.last_seq);
                    let _ = self.inner.notify.send(());
                }
            }
            if run
                .error
                .as_ref()
                .is_some_and(|error| error.code == crate::ErrorCode::DefinitionOrStateConflict)
            {
                run.error = None;
                let mut tx = self.begin_write().await?;
                let status = run.status.clone();
                let output = run.output.clone();
                Self::save(
                    &mut tx,
                    &mut run,
                    crate::EventKind::RuzaRunStatus,
                    json!({"status":status,"output":output,"error":null}),
                )
                .await?;
                tx.commit().await?;
                self.inner.hub.publish_watermark(&run.id, run.last_seq);
                let _ = self.inner.notify.send(());
            }
            run.target
        };
        match target.kind {
            TargetKind::Agent => self.drive_agent(run_id).await,
            TargetKind::Workflow if target.id.starts_with(DIRECT_TOOL_TARGET_PREFIX) => {
                self.drive_direct_tool(run_id).await
            }
            TargetKind::Workflow => self.drive_workflow(run_id).await,
        }
    }

    async fn drive_direct_tool(&self, run_id: &crate::RunId) -> Result<()> {
        if self.inner.shutdown.is_cancelled() {
            return Ok(());
        }
        let (call_id, attempt_id, tool_id, node_input, tool, context) = {
            let mut tx = self.write_tx().await?;
            let mut run = tx.get_run(run_id).await?;
            if tx.get_stop(run_id).await?.is_some() {
                let started: Vec<String> =
                    sqlx::query_scalar("SELECT id FROM calls WHERE run_id=? AND status='started'")
                        .bind(run_id)
                        .fetch_all(tx.db())
                        .await?;
                for call_id in started {
                    self.cancel_tool(&call_id);
                }
                Self::reconcile_stop(tx.transaction(), &mut run).await?;
                tx.commit().await?;
                return Ok(());
            }
            let key = crate::NodeKey {
                run_id: run_id.to_owned(),
                node_path: vec!["root".into()],
                iteration_path: vec![],
            };
            let node = tx
                .ensure_node(&key, crate::NodeKind::Tool, &run.input)
                .await?;
            if run.status == RunStatus::OutcomeUnknown
                || node.status == crate::NodeStatus::OutcomeUnknown
            {
                if run.status != RunStatus::OutcomeUnknown {
                    run.status = RunStatus::OutcomeUnknown;
                    tx.append_event(
                        &mut run,
                        crate::EventKind::RuzaRunStatus,
                        json!({"status":"outcome_unknown","output":null,"error":null}),
                    )
                    .await?;
                }
                tx.commit().await?;
                return Ok(());
            }
            if !matches!(
                run.status,
                RunStatus::Waiting | RunStatus::Running | RunStatus::Suspended
            ) {
                return Ok(());
            }
            if node.status == crate::NodeStatus::Success {
                let output = node.completed_output().ok_or_else(|| {
                    Error::Conflict("completed direct tool node is missing output".into())
                })?;
                run.status = RunStatus::Success;
                run.output = Some(output.clone());
                let message = Message {
                    id: typed_id(IdKind::Message),
                    thread_id: run.thread_id.clone(),
                    run_id: run.id.clone(),
                    role: "assistant".into(),
                    content: output.clone(),
                    created_at: now(),
                };
                sqlx::query("INSERT INTO messages VALUES (?,?,?)")
                    .bind(&message.id)
                    .bind(&message.thread_id)
                    .bind(encode(&message)?)
                    .execute(tx.db())
                    .await?;
                tx.append_event(
                    &mut run,
                    crate::EventKind::TextEnd,
                    json!({"message":message,"attempt_id":typed_id(IdKind::Attempt)}),
                )
                .await?;
                tx.append_event(
                    &mut run,
                    crate::EventKind::RuzaRunStatus,
                    json!({"status":"success","output":output,"error":null}),
                )
                .await?;
                tx.commit().await?;
                return Ok(());
            }
            if node.status == crate::NodeStatus::Suspended {
                if run.status != RunStatus::Suspended {
                    run.status = RunStatus::Suspended;
                    tx.append_event(
                        &mut run,
                        crate::EventKind::RuzaRunStatus,
                        json!({"status":"suspended","output":null,"error":null}),
                    )
                    .await?;
                    tx.commit().await?;
                }
                return Ok(());
            }
            if node.status != crate::NodeStatus::Pending {
                return Ok(());
            }
            let tool_id = run
                .target
                .id
                .strip_prefix(DIRECT_TOOL_TARGET_PREFIX)
                .filter(|id| !id.is_empty())
                .ok_or_else(|| Error::Conflict("invalid direct tool target".into()))?
                .to_owned();
            let version = run
                .target
                .version
                .as_deref()
                .ok_or_else(|| Error::Conflict("run is missing tool version".into()))?;
            let tool = self
                .inner
                .registry
                .tool_version(&tool_id, version)
                .ok_or_else(|| Error::Conflict("tool definition does not exist".into()))?
                .clone();
            let existing = sqlx::query(
                "SELECT id,status,version,input FROM calls WHERE node_instance_id=? AND turn_id=0 AND call_index=0",
            )
            .bind(&node.id)
            .fetch_optional(tx.db())
            .await?;
            let call_id = if let Some(row) = existing {
                let status: String = row.get(1);
                let saved_version: String = row.get(2);
                let saved_input: Value = decode(row.get(3))?;
                if saved_version != tool.definition.version || saved_input != node.input {
                    return Err(Error::Conflict("tool version or input changed".into()));
                }
                if status != "approved" {
                    return Ok(());
                }
                row.get::<crate::CallId, _>(0)
            } else {
                let call_id = crate::CallId::from(typed_id(IdKind::Call));
                sqlx::query("INSERT INTO calls (id,run_id,step_index,tool_id,version,input,status,output,node_instance_id,turn_id,call_index) VALUES (?,?,0,?,?,?,?,NULL,?,0,0)")
                    .bind(&call_id)
                    .bind(&run.id)
                    .bind(&tool_id)
                    .bind(&tool.definition.version)
                    .bind(encode(&node.input)?)
                    .bind(if tool.definition.require_approval {
                        "pending"
                    } else {
                        "approved"
                    })
                    .bind(&node.id)
                    .execute(tx.db())
                    .await?;
                tx.append_event(
                    &mut run,
                    crate::EventKind::WorkflowStepStart,
                    json!({"node_instance_id":node.id,"step_id":"root","name":tool_id,"input":node.input}),
                )
                .await?;
                if tool.definition.require_approval {
                    let approval = Approval {
                        id: typed_id(IdKind::Approval),
                        run_id: run.id.clone(),
                        call_id: call_id.clone(),
                        tool_id: tool_id.clone(),
                        input: node.input.clone(),
                        definition_version: tool.definition.version.clone(),
                        status: ApprovalStatus::Pending,
                        reason: None,
                    };
                    sqlx::query("INSERT INTO approvals VALUES (?,?,?)")
                        .bind(&approval.id)
                        .bind(&run.id)
                        .bind(encode(&approval)?)
                        .execute(tx.db())
                        .await?;
                    tx.transition_node(
                        &node.id,
                        node.revision,
                        crate::NodeStatus::Suspended,
                        None,
                        None,
                    )
                    .await?;
                    run.status = RunStatus::Suspended;
                    run.pending_approvals.push(approval.clone());
                    tx.append_event(
                        &mut run,
                        crate::EventKind::ToolCallApproval,
                        json!({"approval":approval}),
                    )
                    .await?;
                    tx.append_event(
                        &mut run,
                        crate::EventKind::RuzaRunStatus,
                        json!({"status":"suspended","output":null,"error":null}),
                    )
                    .await?;
                    tx.commit().await?;
                    return Ok(());
                }
                call_id
            };
            self.reserve_budget_in_tx(tx.db(), &run.id, 0, 1, 0, Some(0))
                .await?;
            if let crate::registry::ToolExecution::WorkingMemoryUpdate { target } = tool.execution {
                let input: crate::memory::MemoryUpdateInput =
                    serde_json::from_value(node.input.clone())
                        .map_err(|_| Error::Invalid("invalid working memory tool input".into()))?;
                let thread_row = sqlx::query("SELECT data FROM threads WHERE id=?")
                    .bind(&run.thread_id)
                    .fetch_one(tx.db())
                    .await?;
                let thread: Thread = decode(thread_row.get(0))?;
                let scope = crate::memory::MemoryScope {
                    resource_id: thread.resource_id.clone(),
                    thread_id: match target {
                        crate::memory::WorkingMemoryTarget::Thread => Some(thread.id.clone()),
                        crate::memory::WorkingMemoryTarget::Resource => None,
                    },
                };
                let result = crate::memory::update_for_run_in_tx(
                    tx.db(),
                    &run.id,
                    Some(&thread),
                    &scope,
                    input.expected_revision,
                    &input.content,
                )
                .await;
                let attempt_id = typed_id(IdKind::Attempt);
                let changed = sqlx::query("UPDATE calls SET attempt_no=attempt_no+1,current_attempt_id=?,status=? WHERE id=? AND status='approved'")
                    .bind(&attempt_id)
                    .bind(if result.is_ok() { "completed" } else { "failed" })
                    .bind(&call_id)
                    .execute(tx.db())
                    .await?;
                if changed.rows_affected() != 1 {
                    return Err(Error::Conflict("memory tool call status changed".into()));
                }
                let attempt_no: i64 = sqlx::query_scalar("SELECT attempt_no FROM calls WHERE id=?")
                    .bind(&call_id)
                    .fetch_one(tx.db())
                    .await?;
                match result {
                    Ok(memory) => {
                        let output = serde_json::to_value(memory)?;
                        crate::schema::validate(&tool.definition.output_schema, &output)?;
                        sqlx::query("UPDATE calls SET output=? WHERE id=?")
                            .bind(encode(&output)?)
                            .bind(&call_id)
                            .execute(tx.db())
                            .await?;
                        sqlx::query("INSERT INTO tool_attempts(call_id,attempt_id,attempt_no,status,error,next_retry_at) VALUES (?,?,?,'completed',NULL,NULL)")
                            .bind(&call_id)
                            .bind(&attempt_id)
                            .bind(attempt_no)
                            .execute(tx.db())
                            .await?;
                        tx.transition_node(
                            &node.id,
                            node.revision,
                            crate::NodeStatus::Success,
                            Some(output.clone()),
                            None,
                        )
                        .await?;
                        let message = Message {
                            id: typed_id(IdKind::Message),
                            thread_id: run.thread_id.clone(),
                            run_id: run.id.clone(),
                            role: "assistant".into(),
                            content: output.clone(),
                            created_at: now(),
                        };
                        sqlx::query("INSERT INTO messages VALUES (?,?,?)")
                            .bind(&message.id)
                            .bind(&message.thread_id)
                            .bind(encode(&message)?)
                            .execute(tx.db())
                            .await?;
                        run.status = RunStatus::Success;
                        run.output = Some(output.clone());
                        tx.append_event(
                            &mut run,
                            crate::EventKind::ToolCall,
                            json!({"call_id":call_id,"node_instance_id":node.id,"step_id":"root","tool_id":tool_id,"input":node.input,"attempt":attempt_no,"attempt_id":attempt_id}),
                        )
                        .await?;
                        tx.append_event(
                            &mut run,
                            crate::EventKind::ToolResult,
                            json!({"call_id":call_id,"output":output,"error":null}),
                        )
                        .await?;
                        tx.append_event(
                            &mut run,
                            crate::EventKind::WorkflowStepResult,
                            json!({"node_instance_id":node.id,"step_id":"root","output":output}),
                        )
                        .await?;
                        tx.append_event(
                            &mut run,
                            crate::EventKind::TextEnd,
                            json!({"message":message,"attempt_id":attempt_id}),
                        )
                        .await?;
                        tx.append_event(
                            &mut run,
                            crate::EventKind::RuzaRunStatus,
                            json!({"status":"success","output":output,"error":null}),
                        )
                        .await?;
                        return tx.commit_tool_result().await;
                    }
                    Err(error @ (Error::Conflict(_) | Error::Invalid(_) | Error::NotFound(_))) => {
                        let error = ErrorBody {
                            code: crate::ErrorCode::MemoryUpdateFailed,
                            message: error.to_string(),
                        };
                        sqlx::query("INSERT INTO tool_attempts(call_id,attempt_id,attempt_no,status,error,next_retry_at) VALUES (?,?,?,'failed',?,NULL)")
                            .bind(&call_id)
                            .bind(&attempt_id)
                            .bind(attempt_no)
                            .bind(encode(&error)?)
                            .execute(tx.db())
                            .await?;
                        tx.transition_node(
                            &node.id,
                            node.revision,
                            crate::NodeStatus::Failed,
                            None,
                            Some(error.clone()),
                        )
                        .await?;
                        tx.append_event(
                            &mut run,
                            crate::EventKind::ToolResult,
                            json!({"call_id":call_id,"output":null,"error":error}),
                        )
                        .await?;
                        tx.request_stop(
                            &run.id,
                            &crate::StopIntent {
                                kind: crate::StopKind::Failed,
                                error: Some(error),
                                requested_at: now(),
                            },
                        )
                        .await?;
                        let run_id_copy = run.id.clone();
                        run = tx.get_run(&run_id_copy).await?;
                        Self::reconcile_stop(tx.transaction(), &mut run).await?;
                        return tx.commit().await;
                    }
                    Err(error) => return Err(error),
                }
            }
            let attempt_id = typed_id(IdKind::Attempt);
            let changed = sqlx::query("UPDATE calls SET status='started',attempt_no=attempt_no+1,current_attempt_id=?,next_retry_at=NULL WHERE id=? AND status='approved'")
                .bind(&attempt_id)
                .bind(&call_id)
                .execute(tx.db())
                .await?;
            if changed.rows_affected() != 1 {
                return Err(Error::Conflict("call status changed".into()));
            }
            sqlx::query("INSERT INTO tool_attempts(call_id,attempt_id,attempt_no,status,error,next_retry_at) SELECT id,?,attempt_no,'started',NULL,NULL FROM calls WHERE id=?")
                .bind(&attempt_id)
                .bind(&call_id)
                .execute(tx.db())
                .await?;
            let attempt_no: i64 = sqlx::query_scalar("SELECT attempt_no FROM calls WHERE id=?")
                .bind(&call_id)
                .fetch_one(tx.db())
                .await?;
            let attempt_no = u32::try_from(attempt_no)
                .map_err(|_| Error::Conflict("invalid call attempt count".into()))?;
            tx.transition_node(
                &node.id,
                node.revision,
                crate::NodeStatus::Running,
                None,
                None,
            )
            .await?;
            run.status = RunStatus::Running;
            tx.append_event(
                &mut run,
                crate::EventKind::ToolCall,
                json!({"call_id":call_id,"node_instance_id":node.id,"step_id":"root","tool_id":tool_id,"input":node.input,"attempt":attempt_no,"attempt_id":attempt_id}),
            )
            .await?;
            let context = self
                .begin_tool_context(tx.db(), &run.id, &call_id, &attempt_id)
                .await?;
            if let Err(error) = tx.commit().await {
                self.finish_tool_attempt(&call_id, &attempt_id);
                return Err(error);
            }
            (call_id, attempt_id, tool_id, node.input, tool, context)
        };

        if context.is_cancelled() {
            self.finish_tool_attempt(&call_id, &attempt_id);
            let mut tx = self.write_tx().await?;
            let mut run = tx.get_run(run_id).await?;
            let nodes = tx.list_nodes(run_id).await?;
            let node = nodes
                .iter()
                .find(|item| item.key.node_path == vec!["root"])
                .ok_or_else(|| Error::Conflict("direct tool node does not exist".into()))?;
            let changed = sqlx::query("UPDATE calls SET status='cancelled' WHERE id=? AND status='started' AND current_attempt_id=?")
                .bind(&call_id)
                .bind(&attempt_id)
                .execute(tx.db())
                .await?;
            if changed.rows_affected() == 1 {
                sqlx::query("UPDATE tool_attempts SET status='cancelled' WHERE call_id=? AND attempt_id=? AND status='started'")
                    .bind(&call_id)
                    .bind(&attempt_id)
                    .execute(tx.db())
                    .await?;
                tx.transition_node(
                    &node.id,
                    node.revision,
                    crate::NodeStatus::Canceled,
                    None,
                    None,
                )
                .await?;
                tx.append_event(
                    &mut run,
                    crate::EventKind::ToolResult,
                    json!({"call_id":call_id,"output":null,"error":{"code":crate::ErrorCode::CanceledBeforeDispatch,"message":"tool was canceled before dispatch"}}),
                )
                .await?;
                Self::reconcile_stop(tx.transaction(), &mut run).await?;
                tx.commit().await?;
            }
            return Ok(());
        }

        let result = tool.run(context, node_input.clone()).await;
        self.finish_tool_attempt(&call_id, &attempt_id);

        let mut tx = self.write_tx().await?;
        let mut run = tx.get_run(run_id).await?;
        let current: Option<String> = sqlx::query_scalar(
            "SELECT current_attempt_id FROM calls WHERE id=? AND status='started'",
        )
        .bind(&call_id)
        .fetch_optional(tx.db())
        .await?
        .flatten();
        if current.as_deref() != Some(attempt_id.as_str()) {
            return Ok(());
        }
        let nodes = tx.list_nodes(run_id).await?;
        let node = nodes
            .iter()
            .find(|item| item.key.node_path == vec!["root"])
            .ok_or_else(|| Error::Conflict("direct tool node does not exist".into()))?;

        match result {
            Ok(output) => {
                if crate::schema::validate(&tool.definition.output_schema, &output).is_ok() {
                    sqlx::query("UPDATE calls SET status='completed',output=? WHERE id=?")
                        .bind(encode(&output)?)
                        .bind(&call_id)
                        .execute(tx.db())
                        .await?;
                    sqlx::query("UPDATE tool_attempts SET status='completed' WHERE call_id=? AND attempt_id=? AND status='started'")
                        .bind(&call_id)
                        .bind(&attempt_id)
                        .execute(tx.db())
                        .await?;
                    tx.transition_node(
                        &node.id,
                        node.revision,
                        crate::NodeStatus::Success,
                        Some(output.clone()),
                        None,
                    )
                    .await?;
                    tx.append_event(
                        &mut run,
                        crate::EventKind::ToolResult,
                        json!({"call_id":call_id,"output":output,"error":null}),
                    )
                    .await?;
                    tx.append_event(
                        &mut run,
                        crate::EventKind::WorkflowStepResult,
                        json!({"node_instance_id":node.id,"step_id":"root","output":output}),
                    )
                    .await?;
                    if !Self::reconcile_stop(tx.transaction(), &mut run).await? {
                        let message = Message {
                            id: typed_id(IdKind::Message),
                            thread_id: run.thread_id.clone(),
                            run_id: run.id.clone(),
                            role: "assistant".into(),
                            content: output.clone(),
                            created_at: now(),
                        };
                        sqlx::query("INSERT INTO messages VALUES (?,?,?)")
                            .bind(&message.id)
                            .bind(&message.thread_id)
                            .bind(encode(&message)?)
                            .execute(tx.db())
                            .await?;
                        run.status = RunStatus::Success;
                        run.output = Some(output.clone());
                        tx.append_event(
                            &mut run,
                            crate::EventKind::TextEnd,
                            json!({"message":message,"attempt_id":attempt_id}),
                        )
                        .await?;
                        tx.append_event(
                            &mut run,
                            crate::EventKind::RuzaRunStatus,
                            json!({"status":"success","output":output,"error":null}),
                        )
                        .await?;
                    }
                    return tx.commit_tool_result().await;
                }
                sqlx::query("UPDATE calls SET status='unknown' WHERE id=?")
                    .bind(&call_id)
                    .execute(tx.db())
                    .await?;
                sqlx::query("UPDATE tool_attempts SET status='unknown' WHERE call_id=? AND attempt_id=? AND status='started'")
                    .bind(&call_id)
                    .bind(&attempt_id)
                    .execute(tx.db())
                    .await?;
                tx.transition_node(
                    &node.id,
                    node.revision,
                    crate::NodeStatus::OutcomeUnknown,
                    None,
                    None,
                )
                .await?;
                run.status = RunStatus::OutcomeUnknown;
                tx.append_event(
                    &mut run,
                    crate::EventKind::RuzaToolOutcomeUnknown,
                    json!({"call_id":call_id,"tool_id":tool_id,"input":node_input}),
                )
                .await?;
                tx.append_event(
                    &mut run,
                    crate::EventKind::RuzaRunStatus,
                    json!({"status":"outcome_unknown","output":null,"error":null}),
                )
                .await?;
                tx.commit().await
            }
            Err(Error::KnownToolFailure { code, message, .. }) => {
                let error = ErrorBody { code, message };
                sqlx::query("UPDATE calls SET status='failed' WHERE id=?")
                    .bind(&call_id)
                    .execute(tx.db())
                    .await?;
                sqlx::query("UPDATE tool_attempts SET status='failed',error=? WHERE call_id=? AND attempt_id=? AND status='started'")
                    .bind(encode(&error)?)
                    .bind(&call_id)
                    .bind(&attempt_id)
                    .execute(tx.db())
                    .await?;
                tx.transition_node(
                    &node.id,
                    node.revision,
                    crate::NodeStatus::Failed,
                    None,
                    Some(error.clone()),
                )
                .await?;
                tx.append_event(
                    &mut run,
                    crate::EventKind::ToolResult,
                    json!({"call_id":call_id,"output":null,"error":error}),
                )
                .await?;
                tx.request_stop(
                    run_id,
                    &crate::StopIntent {
                        kind: crate::StopKind::Failed,
                        error: Some(error),
                        requested_at: now(),
                    },
                )
                .await?;
                run = tx.get_run(run_id).await?;
                Self::reconcile_stop(tx.transaction(), &mut run).await?;
                tx.commit().await
            }
            Err(_) => {
                sqlx::query("UPDATE calls SET status='unknown' WHERE id=?")
                    .bind(&call_id)
                    .execute(tx.db())
                    .await?;
                sqlx::query("UPDATE tool_attempts SET status='unknown' WHERE call_id=? AND attempt_id=? AND status='started'")
                    .bind(&call_id)
                    .bind(&attempt_id)
                    .execute(tx.db())
                    .await?;
                tx.transition_node(
                    &node.id,
                    node.revision,
                    crate::NodeStatus::OutcomeUnknown,
                    None,
                    None,
                )
                .await?;
                run.status = RunStatus::OutcomeUnknown;
                tx.append_event(
                    &mut run,
                    crate::EventKind::RuzaToolOutcomeUnknown,
                    json!({"call_id":call_id,"tool_id":tool_id,"input":node_input}),
                )
                .await?;
                tx.append_event(
                    &mut run,
                    crate::EventKind::RuzaRunStatus,
                    json!({"status":"outcome_unknown","output":null,"error":null}),
                )
                .await?;
                tx.commit().await
            }
        }
    }
    /// Review termination shares a transaction with the candidate checkpoint; only the first stop reason is frozen here, in-flight work is not settled.
    /// Settle a known failed model request together with removal of its owned claim.
    pub(crate) async fn record_model_error_in_tx(
        tx: &mut Transaction<'_, Sqlite>,
        run: &mut Run,
        node_id: &str,
        attempt_id: &str,
        message_id: &str,
        failure: &Error,
    ) -> Result<()> {
        let (kind, error) = if let Some(body) = failure.processor_abort_body() {
            (crate::StopKind::Tripwire, body)
        } else {
            let body = if run.target.kind == TargetKind::Workflow {
                ErrorBody {
                    code: crate::ErrorCode::WorkflowNodeError,
                    message: "workflow node execution failed abnormally".into(),
                }
            } else {
                match failure {
                    Error::Provider { code, message } => ErrorBody {
                        code: code.clone(),
                        message: (*message).into(),
                    },
                    Error::Conflict(message) => ErrorBody {
                        code: crate::ErrorCode::Conflict,
                        message: message.clone(),
                    },
                    Error::ContextBudgetExceeded => ErrorBody {
                        code: crate::ErrorCode::ContextBudgetExceeded,
                        message: failure.to_string(),
                    },
                    _ => ErrorBody {
                        code: crate::ErrorCode::ExecutionError,
                        message: failure.to_string(),
                    },
                }
            };
            (crate::StopKind::Failed, body)
        };
        let inserted = sqlx::query("INSERT OR IGNORE INTO run_controls(run_id,stop_kind,error,requested_at) VALUES (?,?,?,?)")
            .bind(&run.id).bind(encode(&kind)?).bind(encode(&error)?).bind(now())
            .execute(&mut **tx).await?;
        if inserted.rows_affected() == 1 {
            run.pending_approvals.clear();
            Self::save(
                tx,
                run,
                crate::EventKind::RuzaStopRequested,
                json!({"kind":kind,"error":error}),
            )
            .await?;
        }
        Self::save(
            tx,
            run,
            crate::EventKind::StepFinish,
            json!({"node_instance_id":node_id,"attempt_id":attempt_id,
                "message_id":message_id,"usage":null,"finish_reason":"error"}),
        )
        .await?;
        crate::suspension::cancel_pending_raw(tx, run).await
    }

    pub(crate) async fn record_guardrail_stop_in_tx(
        tx: &mut Transaction<'_, Sqlite>,
        run: &mut Run,
        processor_id: &str,
        failed: bool,
    ) -> Result<()> {
        let (kind, error) = if failed {
            (
                crate::StopKind::Failed,
                ErrorBody {
                    code: crate::ErrorCode::ExecutionError,
                    message: format!("processor {processor_id} candidate review execution failed"),
                },
            )
        } else {
            (
                crate::StopKind::Tripwire,
                ErrorBody {
                    code: crate::ErrorCode::ProcessorAborted,
                    message: format!("processor {processor_id} aborted"),
                },
            )
        };
        let inserted = sqlx::query("INSERT OR IGNORE INTO run_controls(run_id,stop_kind,error,requested_at) VALUES (?,?,?,?)")
            .bind(&run.id).bind(encode(&kind)?).bind(encode(&error)?).bind(now())
            .execute(&mut **tx).await?;
        if inserted.rows_affected() == 1 {
            run.pending_approvals.clear();
            Self::save(
                tx,
                run,
                crate::EventKind::RuzaStopRequested,
                json!({"kind":kind,"error":error}),
            )
            .await?;
        }
        crate::suspension::cancel_pending_raw(tx, run).await
    }

    /// Persist the stop reason first, then reconcile unknown effects; both recovery and draining keep the Tripwire reason.
    async fn stop_processor(&self, run: &mut Run, error: ErrorBody) -> Result<()> {
        let mut tx = self.begin_write().await?;
        let inserted = sqlx::query("INSERT OR IGNORE INTO run_controls(run_id,stop_kind,error,requested_at) VALUES (?,?,?,?)")
            .bind(&run.id).bind(encode(&crate::StopKind::Tripwire)?)
            .bind(encode(&error)?).bind(now()).execute(&mut *tx).await?;
        if inserted.rows_affected() == 1 {
            run.pending_approvals.clear();
            Self::save(
                &mut tx,
                run,
                crate::EventKind::RuzaStopRequested,
                json!({"kind":"tripwire","error":error}),
            )
            .await?;
        }
        crate::suspension::cancel_pending_raw(&mut tx, run).await?;
        tx.commit().await?;
        self.mark_started_unknown(run).await?;
        let mut tx = self.begin_write().await?;
        if run.target.kind == TargetKind::Agent {
            sqlx::query("UPDATE node_instances SET status=?,error=?,revision=revision+1,updated_at=? WHERE run_id=? AND kind=? AND status!=?")
                .bind(encode(&crate::NodeStatus::Failed)?).bind(encode(&error)?).bind(now())
                .bind(&run.id).bind(encode(&crate::NodeKind::Agent)?)
                .bind(encode(&crate::NodeStatus::OutcomeUnknown)?)
                .execute(&mut *tx).await?;
        }
        Self::reconcile_stop(&mut tx, run).await?;
        tx.commit().await?;
        self.inner.hub.publish_watermark(&run.id, run.last_seq);
        self.wake();
        Ok(())
    }
    pub(crate) async fn fail(
        &self,
        run: &mut Run,
        code: &crate::ErrorCode,
        message: &str,
    ) -> Result<()> {
        let error = ErrorBody {
            code: code.clone(),
            message: message.into(),
        };
        run.status = RunStatus::Failed;
        run.finish_reason = Some(crate::FinishReason::Error);
        run.error = Some(error.clone());
        run.pending_approvals.clear();
        let mut tx = self.begin_write().await?;
        if run.target.kind == TargetKind::Agent {
            sqlx::query("UPDATE node_instances SET status=?,error=?,revision=revision+1,updated_at=? WHERE run_id=? AND node_path=? AND iteration_path=? AND kind=?")
                .bind(encode(&crate::NodeStatus::Failed)?).bind(encode(&error)?).bind(now()).bind(&run.id).bind(encode(&vec!["root"])?).bind("[]").bind(encode(&crate::NodeKind::Agent)?).execute(&mut *tx).await?;
        } else {
            sqlx::query("UPDATE node_instances SET status=?,error=?,revision=revision+1,updated_at=? WHERE run_id=? AND kind=? AND status=?")
                .bind(encode(&crate::NodeStatus::Failed)?)
                .bind(encode(&error)?)
                .bind(now())
                .bind(&run.id)
                .bind(encode(&crate::NodeKind::Agent)?)
                .bind(encode(&crate::NodeStatus::Running)?)
                .execute(&mut *tx)
                .await?;
        }
        Self::save(
            &mut tx,
            run,
            crate::EventKind::RuzaRunStatus,
            json!({"status":"failed","output":null,"error":error}),
        )
        .await?;
        tx.commit().await?;
        self.inner.hub.publish_watermark(&run.id, run.last_seq);
        let _ = self.inner.notify.send(());
        Ok(())
    }
    /// Approves a logical tool call in the given run; resubmitting the same decision returns the persisted original.
    pub async fn approve_tool_call(
        &self,
        run_id: &crate::RunId,
        tool_call_id: &crate::CallId,
    ) -> Result<Approval> {
        self.decide_tool_call(run_id, tool_call_id, Decision::Approve, None, None)
            .await
    }

    /// Decides for a person on a channel, who is recorded with the decision.
    pub(crate) async fn decide_tool_call_as(
        &self,
        run_id: &crate::RunId,
        tool_call_id: &crate::CallId,
        approve: bool,
        reason: Option<String>,
        sender_id: &str,
    ) -> Result<Approval> {
        let decision = if approve {
            Decision::Approve
        } else {
            Decision::Reject
        };
        // An approval carries no reason, so repeating the same decision stays a repeat.
        let reason = reason.filter(|_| !approve);
        validate_decline_reason(reason.as_deref())?;
        self.decide_tool_call(run_id, tool_call_id, decision, reason, Some(sender_id))
            .await
    }

    /// Rejects a tool call; the reason is public and fed back to the Agent model, and the rejected tool is not executed.
    pub async fn decline_tool_call(
        &self,
        run_id: &crate::RunId,
        tool_call_id: &crate::CallId,
        reason: Option<String>,
    ) -> Result<Approval> {
        validate_decline_reason(reason.as_deref())?;
        self.decide_tool_call(run_id, tool_call_id, Decision::Reject, reason, None)
            .await
    }

    async fn decide_tool_call(
        &self,
        run_id: &crate::RunId,
        tool_call_id: &crate::CallId,
        decision: Decision,
        reason: Option<String>,
        sender_id: Option<&str>,
    ) -> Result<Approval> {
        let _guard = self.inner.gate.lock().await;
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        let mut tx = self.begin_write().await?;
        if sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM code_mode_calls WHERE id=? AND run_id=?",
        )
        .bind(tool_call_id)
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await?
            != 0
        {
            return self
                .decide_code_mode_call(tx, run_id, tool_call_id, decision, reason, sender_id)
                .await;
        }
        let row = sqlx::query("SELECT a.data,c.node_instance_id,n.kind,c.input,c.version,c.tool_id,c.status,c.kind FROM approvals a JOIN calls c ON c.id=json_extract(a.data,'$.call_id') AND c.run_id=a.run_id JOIN node_instances n ON n.id=c.node_instance_id WHERE a.run_id=? AND c.id=?")
            .bind(run_id).bind(tool_call_id).fetch_optional(&mut *tx).await?
            .ok_or_else(|| Error::NotFound("approval does not exist".into()))?;
        let mut approval: Approval = decode(row.get(0))?;
        let approval_id = approval.id.clone();
        if crate::agent::CallKind::parse(row.get::<&str, _>(7))? != crate::agent::CallKind::Tool {
            return Err(Error::Conflict(
                "delegation call cannot be handled through regular approval".into(),
            ));
        }
        let node_id: String = row.get(1);
        let node_kind: crate::NodeKind = decode(row.get(2))?;
        let wanted = match decision {
            Decision::Approve => ApprovalStatus::Approved,
            Decision::Reject => ApprovalStatus::Rejected,
        };
        if approval.status == wanted && approval.reason == reason {
            return Ok(approval);
        }
        if approval.status != ApprovalStatus::Pending {
            return Err(Error::Conflict("approval decision conflict".into()));
        }
        self.inner
            .registry
            .tool_version(&approval.tool_id, &approval.definition_version)
            .ok_or_else(|| Error::Conflict("tool version does not exist".into()))?;
        if row.get::<String, _>(6) != "pending"
            || decode::<Value>(row.get(3))? != approval.input
            || row.get::<String, _>(4) != approval.definition_version
            || row.get::<String, _>(5) != approval.tool_id
        {
            return Err(Error::Conflict(
                "approval record does not match tool call".into(),
            ));
        }
        let run_row = sqlx::query("SELECT data FROM runs WHERE id=?")
            .bind(run_id)
            .fetch_one(&mut *tx)
            .await?;
        let mut run: Run = decode(run_row.get(0))?;
        project_run(&mut tx, &mut run).await?;
        self.check_definition(&run).await?;
        if !matches!(
            run.status,
            RunStatus::Suspended | RunStatus::OutcomeUnknown | RunStatus::Running
        ) || !run
            .pending_approvals
            .iter()
            .any(|item| item.id == approval_id)
        {
            return Err(Error::Conflict("run is not waiting for approval".into()));
        }
        if sqlx::query("SELECT run_id FROM run_controls WHERE run_id=?")
            .bind(&run.id)
            .fetch_optional(&mut *tx)
            .await?
            .is_some()
        {
            return Err(Error::Conflict(
                "run stop has already been requested".into(),
            ));
        }
        if wanted == ApprovalStatus::Rejected && node_kind == crate::NodeKind::Agent {
            Self::decline_agent_call_in_tx(
                &mut tx,
                &run.id,
                &node_id,
                &approval,
                reason.as_deref(),
            )
            .await?;
        }
        approval.status = wanted.clone();
        approval.reason = reason;
        run.pending_approvals.retain(|item| item.id != approval_id);
        sqlx::query("UPDATE approvals SET data=? WHERE id=?")
            .bind(encode(&approval)?)
            .bind(&approval_id)
            .execute(&mut *tx)
            .await?;
        if let Some(sender_id) = sender_id {
            crate::channels::record_decision_in_tx(&mut tx, &approval.id, sender_id).await?;
        }
        let changed =
            sqlx::query("UPDATE calls SET status=? WHERE id=? AND run_id=? AND status='pending'")
                .bind(if wanted == ApprovalStatus::Approved {
                    "approved"
                } else {
                    "rejected"
                })
                .bind(&approval.call_id)
                .bind(&run.id)
                .execute(&mut *tx)
                .await?;
        if changed.rows_affected() != 1 {
            return Err(Error::Conflict("tool call was concurrently updated".into()));
        }
        Self::sync_call_node(
            &mut tx,
            &approval.call_id,
            if wanted == ApprovalStatus::Approved {
                crate::NodeStatus::Pending
            } else {
                crate::NodeStatus::Failed
            },
            None,
            None,
        )
        .await?;
        Self::save(
            &mut tx,
            &mut run,
            crate::EventKind::RuzaApprovalDecided,
            json!({"approval":approval}),
        )
        .await?;
        if wanted == ApprovalStatus::Rejected {
            Self::save(&mut tx, &mut run, crate::EventKind::ToolOutputDenied, json!({"call_id":approval.call_id,"tool_id":approval.tool_id,"approval":{"id":approval.id,"approved":false,"reason":approval.reason}})).await?;
        }
        if wanted == ApprovalStatus::Rejected && node_kind != crate::NodeKind::Agent {
            run.pending_approvals.clear();
            let error = ErrorBody {
                code: crate::ErrorCode::ApprovalRejected,
                message: "approval rejected".into(),
            };
            let inserted = sqlx::query("INSERT OR IGNORE INTO run_controls(run_id,stop_kind,error,requested_at) VALUES (?,?,?,?)").bind(&run.id).bind(encode(&crate::StopKind::Failed)?).bind(encode(&error)?).bind(now()).execute(&mut *tx).await?;
            if inserted.rows_affected() == 1 {
                Self::save(
                    &mut tx,
                    &mut run,
                    crate::EventKind::RuzaStopRequested,
                    json!({"kind":"failed","error":error}),
                )
                .await?;
                crate::suspension::cancel_pending_raw(&mut tx, &mut run).await?;
            }
            let agents =
                sqlx::query("SELECT id FROM node_instances WHERE run_id=? AND kind=? AND status=?")
                    .bind(&run.id)
                    .bind(encode(&crate::NodeKind::Agent)?)
                    .bind(encode(&crate::NodeStatus::Running)?)
                    .fetch_all(&mut *tx)
                    .await?;
            for agent in agents {
                self.cancel_tool(&format!("model:{}", agent.get::<String, _>(0)));
            }
            let started = sqlx::query("SELECT id FROM calls WHERE run_id=? AND status='started'")
                .bind(&run.id)
                .fetch_all(&mut *tx)
                .await?;
            for row in started {
                let call_id: crate::CallId = row.get(0);
                if let Some((_, token)) = self
                    .inner
                    .cancellations
                    .lock()
                    .unwrap()
                    .get(call_id.as_str())
                {
                    token.cancel();
                }
            }
        }
        let held = Self::reconcile_stop(&mut tx, &mut run).await?;
        if !held {
            run.status = RunStatus::Running;
            Self::save(
                &mut tx,
                &mut run,
                crate::EventKind::RuzaRunStatus,
                json!({"status":"running","output":null,"error":null}),
            )
            .await?;
        }
        tx.commit().await?;
        #[cfg(feature = "test-hooks")]
        if wanted == ApprovalStatus::Rejected && node_kind == crate::NodeKind::Agent {
            test_commit_barrier().await?;
        }
        self.inner.hub.publish_watermark(&run.id, run.last_seq);
        let _ = self.inner.notify.send(());
        if wanted == ApprovalStatus::Rejected && node_kind != crate::NodeKind::Agent {
            self.inner.sched.notify_one();
        }
        if !held && (wanted == ApprovalStatus::Approved || node_kind == crate::NodeKind::Agent) {
            self.schedule(run.id.clone());
        }
        Ok(approval)
    }
    pub(crate) async fn publish_code_mode_approvals(
        tx: &mut Transaction<'_, Sqlite>,
        run: &mut Run,
        outer_id: &str,
    ) -> Result<()> {
        project_run(tx, run).await?;
        let approvals = sqlx::query_scalar::<_, String>("SELECT a.data FROM approvals a JOIN code_mode_calls c ON c.id=json_extract(a.data,'$.call_id') AND c.run_id=a.run_id WHERE c.outer_call_id=? AND c.status='pending' AND json_extract(a.data,'$.status')='pending' AND NOT EXISTS(SELECT 1 FROM run_controls WHERE run_id=a.run_id)")
            .bind(outer_id).fetch_all(&mut **tx).await?;
        for data in approvals {
            let approval: Approval = decode(&data)?;
            Self::save(
                tx,
                run,
                crate::EventKind::ToolCallApproval,
                json!({"approval":approval}),
            )
            .await?;
        }
        Ok(())
    }

    async fn decide_code_mode_call(
        &self,
        mut tx: Transaction<'_, Sqlite>,
        run_id: &crate::RunId,
        call_id: &crate::CallId,
        decision: Decision,
        reason: Option<String>,
        sender_id: Option<&str>,
    ) -> Result<Approval> {
        let row = sqlx::query("SELECT a.data,cm.status,cm.input,cm.version,cm.tool_id,c.id,c.status,c.input,e.source,e.tools,c.node_instance_id FROM code_mode_calls cm JOIN approvals a ON json_extract(a.data,'$.call_id')=cm.id AND a.run_id=cm.run_id JOIN calls c ON c.id=cm.outer_call_id AND c.run_id=cm.run_id JOIN code_mode_executions e ON e.outer_call_id=c.id WHERE cm.id=? AND cm.run_id=?")
            .bind(call_id).bind(run_id).fetch_optional(&mut *tx).await?
            .ok_or_else(|| Error::NotFound("script approval does not exist".into()))?;
        let mut approval: Approval = decode(row.get(0))?;
        let wanted = match decision {
            Decision::Approve => ApprovalStatus::Approved,
            Decision::Reject => ApprovalStatus::Rejected,
        };
        if approval.status == wanted && approval.reason == reason {
            return Ok(approval);
        }
        if approval.status != ApprovalStatus::Pending {
            return Err(Error::Conflict("approval decision conflict".into()));
        }
        let outer_id: crate::CallId = row.get(5);
        let source: String = row.get(8);
        let outer_input: Value = decode(row.get(7))?;
        let tools: Vec<crate::DefinitionRef> = decode(row.get(9))?;
        if row.get::<String, _>(1) != "pending"
            || row.get::<String, _>(6) != "script_waiting"
            || decode::<Value>(row.get(2))? != approval.input
            || row.get::<Option<String>, _>(3).as_deref()
                != Some(approval.definition_version.as_str())
            || row.get::<String, _>(4) != approval.tool_id
            || approval.call_id != call_id
            || approval.run_id != run_id
            || outer_input.get("code").and_then(Value::as_str) != Some(source.as_str())
            || !tools.iter().any(|tool| {
                tool.id == approval.tool_id
                    && tool.version == approval.definition_version
                    && tool.kind == crate::DefinitionKind::Tool
            })
        {
            return Err(Error::Conflict(
                "script approval does not match its durable invocation".into(),
            ));
        }
        self.inner
            .registry
            .tool_version(&approval.tool_id, &approval.definition_version)
            .ok_or_else(|| Error::Conflict("tool version does not exist".into()))?;
        let run_data: String = sqlx::query_scalar("SELECT data FROM runs WHERE id=?")
            .bind(run_id)
            .fetch_one(&mut *tx)
            .await?;
        let mut run: Run = decode(&run_data)?;
        project_run(&mut tx, &mut run).await?;
        self.check_definition(&run).await?;
        if !matches!(run.status, RunStatus::Suspended | RunStatus::Running)
            || !run.pending_approvals.iter().any(|item| item.id == approval.id)
            || sqlx::query_scalar::<_, i64>("SELECT EXISTS(SELECT 1 FROM run_controls WHERE run_id=?) OR EXISTS(SELECT 1 FROM code_mode_calls WHERE outer_call_id=? AND status IN ('started','outcome_unknown'))")
                .bind(run_id).bind(&outer_id).fetch_one(&mut *tx).await? != 0
        {
            return Err(Error::Conflict("script is not waiting for approval".into()));
        }
        if wanted == ApprovalStatus::Approved {
            self.reserve_budget_in_tx(&mut tx, run_id, 0, 0, 0, Some(0))
                .await?;
        }
        approval.status = wanted;
        approval.reason = reason;
        sqlx::query("UPDATE approvals SET data=? WHERE id=?")
            .bind(encode(&approval)?)
            .bind(&approval.id)
            .execute(&mut *tx)
            .await?;
        if let Some(sender_id) = sender_id {
            crate::channels::record_decision_in_tx(&mut tx, &approval.id, sender_id).await?;
        }
        let changed = sqlx::query(
            "UPDATE code_mode_calls SET status=?,updated_at=? WHERE id=? AND status='pending'",
        )
        .bind(if approval.status == ApprovalStatus::Approved {
            "approved"
        } else {
            "denied"
        })
        .bind(now())
        .bind(call_id)
        .execute(&mut *tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(Error::Conflict(
                "script invocation was concurrently updated".into(),
            ));
        }
        let changed = sqlx::query(
            "UPDATE calls SET status='script_ready' WHERE id=? AND status='script_waiting'",
        )
        .bind(&outer_id)
        .execute(&mut *tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(Error::Conflict("script was concurrently updated".into()));
        }
        Self::sync_call_node(&mut tx, &outer_id, crate::NodeStatus::Pending, None, None).await?;
        run.status = RunStatus::Running;
        project_run(&mut tx, &mut run).await?;
        Self::save(
            &mut tx,
            &mut run,
            crate::EventKind::RuzaApprovalDecided,
            json!({"approval":approval}),
        )
        .await?;
        if approval.status == ApprovalStatus::Rejected {
            Self::save(&mut tx, &mut run, crate::EventKind::ToolOutputDenied, json!({"call_id":call_id,"tool_id":approval.tool_id,"approval":{"id":approval.id,"approved":false,"reason":approval.reason}})).await?;
        }
        tx.commit().await?;
        #[cfg(all(feature = "test-hooks", feature = "code-mode"))]
        crate::code_mode::test_barrier("approval_committed").await?;
        self.inner.hub.publish_watermark(run_id, run.last_seq);
        let _ = self.inner.notify.send(());
        self.schedule(run.id);
        Ok(approval)
    }
    /// Stops accepting new runs, signals active tasks to cancel and waits for them to exit.
    ///
    /// Tools running with uncertain results stay outcome unknown; a timeout means tasks are still running,
    /// not that external effects were reverted, and a workspace lock that is still held is not forcibly released.
    pub async fn shutdown(&self, timeout: std::time::Duration) -> Result<()> {
        self.inner.shutdown.cancel();
        let stage = std::sync::atomic::AtomicU8::new(0);
        let shutdown = async {
            {
                let _guard = self.inner.gate.lock().await;
                stage.store(1, std::sync::atomic::Ordering::Relaxed);
                let rows = sqlx::query("SELECT DISTINCT run_id FROM calls WHERE status='started'")
                    .fetch_all(&self.inner.pool)
                    .await?;
                for row in rows {
                    let mut run = self.get_run(&row.get(0)).await?;
                    self.mark_started_unknown(&mut run).await?;
                }
                self.inner.tasks.close();
            }
            stage.store(2, std::sync::atomic::Ordering::Relaxed);
            self.inner.tasks.wait().await;
            Ok(())
        };
        tokio::time::timeout(timeout, shutdown).await.map_err(|_| {
            let phase = match stage.load(std::sync::atomic::Ordering::Relaxed) {
                0 => "waiting for write transaction to finish",
                1 => "saving recovery state",
                _ => "waiting for execution tasks to exit",
            };
            let scheduled = self.inner.scheduled.lock().unwrap().len();
            Error::Internal(format!(
                "runtime shutdown timed out ({phase}; tasks {}, runs {scheduled})",
                self.inner.tasks.len()
            ))
        })?
    }
    /// Runs an equality score on a completed run and durably commits a `score.completed` event.
    pub async fn score_exact(
        &self,
        run_id: &crate::RunId,
        scorer_id: &str,
        expected: Value,
    ) -> Result<crate::Score> {
        if scorer_id.is_empty() {
            return Err(Error::Invalid("scorer_id cannot be empty".into()));
        }
        let _guard = self.inner.gate.lock().await;
        let mut run = self.get_run(run_id).await?;
        if run.status != RunStatus::Success {
            return Err(Error::Conflict("can only evaluate completed runs".into()));
        }
        let output = run
            .completed_output()
            .ok_or_else(|| Error::Conflict("run is not completed yet".into()))?;
        let value = crate::score_exact(&output, &expected);
        let score = crate::Score {
            scorer_id: scorer_id.into(),
            value,
            reason: if value == 1.0 {
                "output matches expected"
            } else {
                "output does not match expected"
            }
            .into(),
        };
        let mut tx = self.begin_write().await?;
        Self::save(
            &mut tx,
            &mut run,
            crate::EventKind::RuzaScore,
            serde_json::to_value(&score)?,
        )
        .await?;
        tx.commit().await?;
        self.inner.hub.publish_watermark(&run.id, run.last_seq);
        let _ = self.inner.notify.send(());
        Ok(score)
    }
    /// Requests cooperative cancellation; tools that started with unknown results move to outcome unknown.
    pub async fn cancel(&self, run_id: &crate::RunId) -> Result<Run> {
        let _guard = self.inner.gate.lock().await;
        let mut run = self.get_run(run_id).await?;
        if run.status == RunStatus::Canceled {
            return self.get_run(&run.id).await;
        }
        if !matches!(
            run.status,
            RunStatus::Waiting
                | RunStatus::Running
                | RunStatus::Suspended
                | RunStatus::OutcomeUnknown
        ) {
            return Err(Error::Conflict("current run cannot be cancelled".into()));
        }
        let mut tx = self.begin_write().await?;
        let requested_at = now();
        let inserted = sqlx::query("INSERT OR IGNORE INTO run_controls(run_id,stop_kind,error,requested_at) VALUES (?, ?, NULL, ?)").bind(run_id).bind(encode(&crate::StopKind::Canceled)?).bind(&requested_at).execute(&mut *tx).await?;
        if inserted.rows_affected() == 1 {
            run.pending_approvals.clear();
            Self::save(
                &mut tx,
                &mut run,
                crate::EventKind::RuzaStopRequested,
                json!({"kind":"canceled","error":null}),
            )
            .await?;
            crate::suspension::cancel_pending_raw(&mut tx, &mut run).await?;
        }
        let agents =
            sqlx::query("SELECT id FROM node_instances WHERE run_id=? AND kind=? AND status=?")
                .bind(run_id)
                .bind(encode(&crate::NodeKind::Agent)?)
                .bind(encode(&crate::NodeStatus::Running)?)
                .fetch_all(&mut *tx)
                .await?;
        for agent in agents {
            self.cancel_tool(&format!("model:{}", agent.get::<String, _>(0)));
        }
        let calls = sqlx::query(
            "SELECT id,tool_id,input,version FROM calls WHERE run_id=? AND status='started'",
        )
        .bind(run_id)
        .fetch_all(&mut *tx)
        .await?;
        for call in calls {
            let call_id: crate::CallId = call.get(0);
            let tool_id: String = call.get(1);
            let input: Value = decode(call.get(2))?;
            if let Some((_, token)) = self
                .inner
                .cancellations
                .lock()
                .unwrap()
                .get(call_id.as_str())
            {
                token.cancel();
            }
            let version: String = call.get(3);
            let tool = self.inner.registry.tool_version(&tool_id, &version);
            if tool.is_some_and(|tool| tool.definition.read_only) {
                Self::cancel_read_in_tx(&mut tx, &mut run, &call_id).await?;
                let canceled = crate::NodeStatus::Canceled;
                Self::sync_call_node(&mut tx, &call_id, canceled, None, None).await?;
                continue;
            }
            sqlx::query("UPDATE calls SET status='unknown' WHERE id=? AND status='started'")
                .bind(&call_id)
                .execute(&mut *tx)
                .await?;
            Self::sync_attempt(&mut tx, &call_id, "unknown", None).await?;
            Self::sync_call_node(
                &mut tx,
                &call_id,
                crate::NodeStatus::OutcomeUnknown,
                None,
                None,
            )
            .await?;
            run.status = RunStatus::OutcomeUnknown;
            Self::save(
                &mut tx,
                &mut run,
                crate::EventKind::RuzaToolOutcomeUnknown,
                json!({"call_id":call_id,"tool_id":tool_id,"input":input}),
            )
            .await?;
        }
        // Explicit cancellation can abandon a recovered model request, but cannot
        // reconcile unknown external tool effects or unfinished delegated children.
        sqlx::query(
            "UPDATE node_instances AS n SET status=?,error=NULL,revision=revision+1,updated_at=?
             WHERE n.run_id=? AND n.kind=? AND n.status=?
               AND NOT EXISTS(SELECT 1 FROM agent_attempts a WHERE a.node_instance_id=n.id)
               AND NOT EXISTS(SELECT 1 FROM calls c WHERE c.node_instance_id=n.id AND c.status IN ('started','unknown'))
               AND NOT EXISTS(SELECT 1 FROM child_invocations c WHERE c.parent_node_id=n.id AND c.applied=0)
               AND EXISTS(
                 SELECT 1 FROM events f JOIN events r ON r.run_id=f.run_id
                 JOIN json_each(r.data,'$.payload.model_attempts') a
                 WHERE f.run_id=n.run_id
                   AND json_extract(f.data,'$.type')='step-finish'
                   AND json_extract(f.data,'$.payload.node_instance_id')=n.id
                   AND json_extract(f.data,'$.payload.interrupted')=1
                   AND json_extract(f.data,'$.payload.attempt_id')=a.value
                   AND json_extract(r.data,'$.type')='ruza-run-status'
                   AND json_extract(r.data,'$.payload.reason')='model_attempt_outcome_unknown'
               )",
        )
        .bind(encode(&crate::NodeStatus::Canceled)?)
        .bind(now())
        .bind(run_id)
        .bind(encode(&crate::NodeKind::Agent)?)
        .bind(encode(&crate::NodeStatus::OutcomeUnknown)?)
        .execute(&mut *tx)
        .await?;
        let unknown: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM calls WHERE run_id=? AND status='unknown'")
                .bind(run_id)
                .fetch_one(&mut *tx)
                .await?;
        crate::delegation::coordinator::mark_cancel(&mut tx, run_id).await?;
        crate::harness::background::cancel_parent_in_tx(&mut tx, run_id).await?;
        if unknown == 0 {
            Self::reconcile_stop(&mut tx, &mut run).await?;
        } else {
            // This branch skips reconcile_stop, but a durable cancel must still settle usage of other known candidates.
            Self::settle_stopped_agent_candidates_in_tx(&mut tx, &mut run).await?;
            run.status = RunStatus::OutcomeUnknown;
        }
        tx.commit().await?;
        self.inner.hub.publish_watermark(&run.id, run.last_seq);
        self.wake();
        self.get_run(&run.id).await
    }
    pub(crate) async fn reconcile_stop(
        tx: &mut Transaction<'_, Sqlite>,
        run: &mut Run,
    ) -> Result<bool> {
        let row = sqlx::query("SELECT stop_kind,error FROM run_controls WHERE run_id=?")
            .bind(&run.id)
            .fetch_optional(&mut **tx)
            .await?;
        if row.is_some() {
            Self::settle_stopped_agent_candidates_in_tx(tx, run).await?;
        }
        let unknown: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM calls WHERE run_id=? AND status='unknown'")
                .bind(&run.id)
                .fetch_one(&mut **tx)
                .await?;
        let started: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM calls WHERE run_id=? AND status='started'")
                .bind(&run.id)
                .fetch_one(&mut **tx)
                .await?;
        let active_agents: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM node_instances WHERE run_id=? AND kind=? AND status=?",
        )
        .bind(&run.id)
        .bind(encode(&crate::NodeKind::Agent)?)
        .bind(encode(&crate::NodeStatus::Running)?)
        .fetch_one(&mut **tx)
        .await?;
        let unknown_agents: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM node_instances WHERE run_id=? AND kind=? AND status=?",
        )
        .bind(&run.id)
        .bind(encode(&crate::NodeKind::Agent)?)
        .bind(encode(&crate::NodeStatus::OutcomeUnknown)?)
        .fetch_one(&mut **tx)
        .await?;
        let model_attempts: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM agent_attempts WHERE run_id=?")
                .bind(&run.id)
                .fetch_one(&mut **tx)
                .await?;
        if row.is_some() {
            crate::delegation::coordinator::mark_cancel(tx, &run.id).await?;
        }
        let child_unknown:i64=sqlx::query_scalar("SELECT COUNT(*) FROM child_invocations c WHERE c.parent_run_id=? AND c.applied=0 AND (json_extract(c.data,'$.history_lost')=1 OR json_extract(c.data,'$.snapshot.status')='outcome_unknown')")
            .bind(&run.id).fetch_one(&mut **tx).await?;
        if unknown > 0 || child_unknown > 0 || unknown_agents > 0 {
            if run.status != RunStatus::OutcomeUnknown {
                run.status = RunStatus::OutcomeUnknown;
                Self::save(
                    tx,
                    run,
                    crate::EventKind::RuzaRunStatus,
                    json!({"status":"outcome_unknown","output":null,"error":null}),
                )
                .await?;
            }
            return Ok(true);
        }
        let Some(row) = row else {
            return Ok(false);
        };
        crate::delegation::coordinator::mark_cancel(tx, &run.id).await?;
        let child_pending = crate::delegation::coordinator::unsettled(tx, &run.id).await?;
        if started > 0 || active_agents > 0 || model_attempts > 0 || child_pending {
            if run.status != RunStatus::Running {
                run.status = RunStatus::Running;
                Self::save(
                    tx,
                    run,
                    crate::EventKind::RuzaRunStatus,
                    json!({"status":"running","output":null,"error":null}),
                )
                .await?;
            }
            return Ok(true);
        }
        let kind: crate::StopKind = decode(row.get(0))?;
        match kind {
            crate::StopKind::Canceled => {
                run.status = RunStatus::Canceled;
                run.pending_approvals.clear();
            }
            crate::StopKind::Failed | crate::StopKind::Tripwire => {
                run.status = if kind == crate::StopKind::Tripwire {
                    RunStatus::Tripwire
                } else {
                    RunStatus::Failed
                };
                run.error = row
                    .get::<Option<String>, _>(1)
                    .map(|e| decode(&e))
                    .transpose()?;
            }
        }
        let status = run.status.clone();
        let error = run.error.clone();
        Self::save(
            tx,
            run,
            crate::EventKind::RuzaRunStatus,
            json!({"status":status,"output":null,"error":error}),
        )
        .await?;
        Ok(true)
    }
    /// Whether a durable stop was requested: such a run settles what it started and runs nothing more.
    pub(crate) async fn stop_requested(
        db: &mut sqlx::SqliteConnection,
        run_id: &crate::RunId,
    ) -> Result<bool> {
        Ok(
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM run_controls WHERE run_id=?)")
                .bind(run_id)
                .fetch_one(db)
                .await?,
        )
    }

    /// Output schema a tool was frozen with when the run started, for runs that outlive their registry.
    async fn frozen_output_schema(
        &self,
        run_id: &crate::RunId,
        tool_id: &str,
        version: &str,
    ) -> Result<Option<Value>> {
        fn find<'a>(value: &'a Value, tool_id: &str, version: &str) -> Option<&'a Value> {
            if value["id"] == tool_id
                && value["version"] == version
                && value.get("input_schema").is_some()
                && let Some(schema) = value.get("output_schema")
            {
                return Some(schema);
            }
            match value {
                Value::Array(items) => items.iter().find_map(|item| find(item, tool_id, version)),
                Value::Object(fields) => fields
                    .values()
                    .find_map(|item| find(item, tool_id, version)),
                _ => None,
            }
        }
        let data: String = sqlx::query_scalar("SELECT data FROM definitions WHERE run_id=?")
            .bind(run_id)
            .fetch_one(&self.inner.pool)
            .await?;
        Ok(find(&decode(&data)?, tool_id, version).cloned())
    }

    /// Checks a reconciled output. A run that continues has its exact definition registered; one
    /// that is ending may not, so its output is checked against the schema it was started with.
    pub(crate) async fn validate_resolved_output(
        &self,
        run_id: &crate::RunId,
        tool_id: &str,
        version: &str,
        ending: bool,
        output: &Value,
    ) -> Result<()> {
        if ending && let Some(schema) = self.frozen_output_schema(run_id, tool_id, version).await? {
            return crate::schema::validate(&schema, output);
        }
        let tool = self
            .inner
            .registry
            .tool_version(tool_id, version)
            .ok_or_else(|| Error::Conflict("tool version does not exist".into()))?;
        crate::schema::validate(&tool.definition.output_schema, output)
    }

    /// Records the externally reconciled result of an outcome-unknown call; the tool is never blindly retried.
    ///
    /// Recording a completed call continues the run, so its exact definition must be registered.
    /// Recording a failure ends the run, and so does either result once [`Self::cancel`] was
    /// requested; both work even when the definition changed or is no longer registered.
    pub async fn resolve(
        &self,
        run_id: &crate::RunId,
        call_id: &crate::CallId,
        resolution: Resolution,
    ) -> Result<Run> {
        let _guard = self.inner.gate.lock().await;
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        {
            let mut tx = self.begin_write().await?;
            if let Some(replayed) = self
                .code_mode_resolution_replay(&mut tx, run_id, call_id, &resolution)
                .await?
            {
                if replayed {
                    drop(tx);
                    return self.get_run(run_id).await;
                }
                #[cfg(feature = "code-mode")]
                return self
                    .resolve_code_mode_child(tx, run_id, call_id, resolution)
                    .await;
                #[cfg(not(feature = "code-mode"))]
                return Err(Error::Conflict(
                    "resume this script with Code Mode enabled".into(),
                ));
            }
        }
        let mut run = self.get_run(run_id).await?;
        if run.status != RunStatus::OutcomeUnknown {
            return Err(Error::Conflict("run has no unknown outcome".into()));
        }
        let nested_unknown: i64 = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM code_mode_calls cm JOIN approvals a ON a.run_id=cm.run_id AND json_extract(a.data,'$.call_id')=cm.id WHERE cm.run_id=? AND cm.outer_call_id=? AND cm.status='outcome_unknown' AND json_extract(a.data,'$.status')='approved')")
            .bind(run_id).bind(call_id).fetch_one(&self.inner.pool).await?;
        if nested_unknown != 0 {
            return Err(Error::Conflict(
                "resolve the approved script child call instead of its outer call".into(),
            ));
        }
        let ending = matches!(resolution, Resolution::Failed { .. })
            || Self::stop_requested(&mut *self.inner.pool.acquire().await?, run_id).await?;
        if !ending {
            self.check_definition(&run).await?;
        }
        let row = sqlx::query(
            "SELECT c.tool_id,c.version,c.status,c.step_index,n.kind,c.kind FROM calls c LEFT JOIN node_instances n ON n.id=c.node_instance_id WHERE c.id=? AND c.run_id=?",
        )
        .bind(call_id)
        .bind(run_id)
        .fetch_optional(&self.inner.pool)
        .await?
        .ok_or_else(|| Error::NotFound("call does not exist".into()))?;
        if crate::agent::CallKind::parse(row.get::<&str, _>(5))? != crate::agent::CallKind::Tool {
            return Err(Error::Conflict(
                "delegation unknown outcome must be resolved via child call".into(),
            ));
        }
        let tool_id: String = row.get(0);
        let version: String = row.get(1);
        let status: String = row.get(2);
        let step_index: i64 = row.get(3);
        let node_kind: Option<String> = row.get(4);
        let is_agent_scope = node_kind
            .as_deref()
            .map(decode::<crate::NodeKind>)
            .transpose()?
            == Some(crate::NodeKind::Agent);
        if status != "unknown" {
            return Err(Error::Conflict(
                "call state or definition version mismatch".into(),
            ));
        }
        if is_agent_scope {
            let stopped = self
                .resolve_agent(&mut run, call_id, resolution, ending)
                .await?;
            self.wake_pending_deliveries();
            if !stopped && run.status == RunStatus::Running {
                self.schedule(run.id.clone());
            }
            return self.get_run(&run.id).await;
        }
        if matches!(resolution, Resolution::Completed { .. }) {
            let source = sqlx::query("SELECT d.data,n.node_path,n.iteration_path,n.kind FROM calls c JOIN node_instances n ON n.id=c.node_instance_id JOIN definitions d ON d.run_id=c.run_id WHERE c.id=? AND c.run_id=?")
                .bind(call_id).bind(run_id).fetch_one(&self.inner.pool).await?;
            let snapshot: Value = decode(source.get(0))?;
            let key = crate::NodeKey {
                run_id: run_id.into(),
                node_path: decode(source.get(1))?,
                iteration_path: decode(source.get(2))?,
            };
            let kind: crate::NodeKind = decode(source.get(3))?;
            let owner = crate::workflow::tool_owner(&snapshot, &run.target, &key, &kind, &tool_id)?;
            if owner.state_scope.is_some() {
                return Err(Error::Conflict(
                    "uncommitted state of stateful step cannot be recovered from tool output; settle as failed and do not rerun side effects".into(),
                ));
            }
        }
        match resolution {
            Resolution::Failed { error } => {
                let mut tx = self.begin_write().await?;
                sqlx::query("UPDATE calls SET status='failed' WHERE id=?")
                    .bind(call_id)
                    .execute(&mut *tx)
                    .await?;
                Self::sync_attempt(&mut tx, call_id, "failed", Some(&error)).await?;
                Self::sync_call_node(
                    &mut tx,
                    call_id,
                    crate::NodeStatus::Failed,
                    None,
                    Some(&error),
                )
                .await?;
                Self::save(
                    &mut tx,
                    &mut run,
                    crate::EventKind::ToolResult,
                    json!({"call_id":call_id,"output":null,"error":error}),
                )
                .await?;
                let inserted = sqlx::query("INSERT OR IGNORE INTO run_controls(run_id,stop_kind,error,requested_at) VALUES (?,?,?,?)").bind(run_id).bind(encode(&crate::StopKind::Failed)?).bind(encode(&error)?).bind(now()).execute(&mut *tx).await?;
                if inserted.rows_affected() == 1 {
                    run.pending_approvals.clear();
                    Self::save(
                        &mut tx,
                        &mut run,
                        crate::EventKind::RuzaStopRequested,
                        json!({"kind":"failed","error":error}),
                    )
                    .await?;
                    crate::suspension::cancel_pending_raw(&mut tx, &mut run).await?;
                }
                if !Self::reconcile_stop(&mut tx, &mut run).await? {
                    run.status = RunStatus::Failed;
                    run.error = Some(error.clone());
                    Self::save(
                        &mut tx,
                        &mut run,
                        crate::EventKind::RuzaRunStatus,
                        json!({"status":"failed","output":null,"error":error}),
                    )
                    .await?;
                }
                tx.commit().await?;
                self.inner.hub.publish_watermark(&run.id, run.last_seq);
                self.wake();
            }
            Resolution::Completed { output } => {
                self.validate_resolved_output(run_id, &tool_id, &version, ending, &output)
                    .await?;
                let mut tx = self.begin_write().await?;
                sqlx::query("UPDATE calls SET status='completed',output=? WHERE id=?")
                    .bind(encode(&output)?)
                    .bind(call_id)
                    .execute(&mut *tx)
                    .await?;
                Self::sync_attempt(&mut tx, call_id, "completed", None).await?;
                Self::sync_call_node(
                    &mut tx,
                    call_id,
                    crate::NodeStatus::Success,
                    Some(&output),
                    None,
                )
                .await?;
                run.status = RunStatus::Running;
                Self::save(
                    &mut tx,
                    &mut run,
                    crate::EventKind::ToolResult,
                    json!({"call_id":call_id,"output":output,"error":null}),
                )
                .await?;
                let row = sqlx::query("SELECT node_path FROM node_instances WHERE id=(SELECT node_instance_id FROM calls WHERE id=?)").bind(call_id).fetch_optional(&mut *tx).await?;
                if let Some(row) = row {
                    let path: Vec<String> = decode(row.get(0))?;
                    Self::save(
                        &mut tx,
                        &mut run,
                        crate::EventKind::WorkflowStepResult,
                        json!({"step_id":path.last(),"index":step_index,"output":output}),
                    )
                    .await?;
                }
                let stopped = Self::reconcile_stop(&mut tx, &mut run).await?;
                tx.commit().await?;
                self.inner.hub.publish_watermark(&run.id, run.last_seq);
                let _ = self.inner.notify.send(());
                if !stopped {
                    self.schedule(run.id.clone());
                }
            }
        }
        self.wake_pending_deliveries();
        self.get_run(&run.id).await
    }

    async fn activate_ready_script_in_tx(
        tx: &mut Transaction<'_, Sqlite>,
        run: &mut Run,
    ) -> Result<()> {
        if !matches!(run.status, RunStatus::OutcomeUnknown | RunStatus::Suspended) {
            return Ok(());
        }
        let ready: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM calls WHERE run_id=? AND status='script_ready')",
        )
        .bind(&run.id)
        .fetch_one(&mut **tx)
        .await?;
        if ready && !Self::reconcile_stop(tx, run).await? {
            run.status = RunStatus::Running;
            Self::save(
                tx,
                run,
                crate::EventKind::RuzaRunStatus,
                json!({"status":"running","output":null,"error":null}),
            )
            .await?;
        }
        Ok(())
    }

    fn wake_pending_deliveries(&self) {
        if self
            .inner
            .has_background
            .load(std::sync::atomic::Ordering::Acquire)
            || self
                .inner
                .has_inbox
                .load(std::sync::atomic::Ordering::Acquire)
        {
            self.inner.sched.notify_one();
        }
    }
}

#[cfg(feature = "test-hooks")]
pub(crate) async fn test_model_error_barrier(stage: &str) -> Result<()> {
    let Some(dir) = std::env::var_os("RUZA_TEST_MODEL_ERROR_BARRIER") else {
        return Ok(());
    };
    if std::env::var("RUZA_TEST_MODEL_ERROR_STAGE").as_deref() != Ok(stage) {
        return Ok(());
    }
    let dir = std::path::PathBuf::from(dir);
    std::fs::write(dir.join("model-error-ready"), stage)?;
    while !dir.join("model-error-release").exists() {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    Ok(())
}

#[cfg(feature = "test-hooks")]
pub(crate) async fn test_commit_barrier() -> Result<()> {
    let Some(dir) = std::env::var_os("RUZA_TEST_COMMIT_BARRIER") else {
        return Ok(());
    };
    let dir = std::path::PathBuf::from(dir);
    std::fs::write(dir.join("commit-ready"), b"committed")?;
    while !dir.join("commit-release").exists() {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    Ok(())
}

#[cfg(test)]
mod compatibility_tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn model_failure_stop_preserves_an_unknown_agent_node() {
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
        let runtime = Runtime::open(dir.path().join("unknown.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let completed = runtime
            .generate_agent(StartRun::new(
                "unknown-node",
                thread.id,
                crate::Target::new(TargetKind::Agent, "agent"),
                json!("go"),
            ))
            .await
            .unwrap();
        let mut tx = runtime.write_tx().await.unwrap();
        let mut run = tx.get_run(&completed.id).await.unwrap();
        let node = tx.list_nodes(&run.id).await.unwrap().remove(0);
        // Model uncertainty may exist without any external tool call in the ledger.
        sqlx::query("UPDATE node_instances SET status=? WHERE id=?")
            .bind(encode(&crate::NodeStatus::OutcomeUnknown).unwrap())
            .bind(&node.id)
            .execute(tx.db())
            .await
            .unwrap();
        run.status = RunStatus::OutcomeUnknown;
        Runtime::save(
            tx.transaction(),
            &mut run,
            crate::EventKind::RuzaRunStatus,
            json!({"status":"outcome_unknown"}),
        )
        .await
        .unwrap();
        Runtime::record_model_error_in_tx(
            tx.transaction(),
            &mut run,
            "failed-sibling",
            "attempt",
            "message",
            &Error::Internal("sibling failed".into()),
        )
        .await
        .unwrap();
        Runtime::reconcile_stop(tx.transaction(), &mut run)
            .await
            .unwrap();
        assert_eq!(run.status, RunStatus::OutcomeUnknown);
        tx.commit().await.unwrap();
        assert_eq!(
            runtime.get_run(&run.id).await.unwrap().status,
            RunStatus::OutcomeUnknown
        );
        assert_eq!(
            runtime.cancel(&run.id).await.unwrap().status,
            RunStatus::OutcomeUnknown,
            "an unmarked unknown node cannot be implicitly reconciled"
        );
        runtime
            .shutdown(std::time::Duration::from_secs(5))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn cold_recovery_settles_only_stopped_candidates_once_including_terminal_runs() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        for (stopped, final_status) in [
            (false, RunStatus::OutcomeUnknown),
            (true, RunStatus::OutcomeUnknown),
            (true, RunStatus::Canceled),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("review.sqlite");
            let entered = Arc::new(tokio::sync::Semaphore::new(0));
            let calls = Arc::new(AtomicUsize::new(0));
            let mut registry = Registry::new();
            let (signal, reviews) = (entered.clone(), calls.clone());
            registry
                .processors_mut()
                .register_output_step("review", "1", json!({}), move |_, _, _| {
                    let (signal, reviews) = (signal.clone(), reviews.clone());
                    async move {
                        reviews.fetch_add(1, Ordering::SeqCst);
                        signal.add_permits(1);
                        std::future::pending::<Result<crate::OutputStepDecision>>().await
                    }
                })
                .unwrap();
            registry
                .register_agent(
                    crate::AgentDefinition::new(
                        "reviewed",
                        "1",
                        crate::AgentModel::Scripted {
                            turns: vec![crate::ScriptedTurn::text("private-candidate-sentinel")],
                        },
                    )
                    .with_output_processors(vec![
                        crate::processors::ProcessorRef::new("review", "1", json!({})),
                    ]),
                )
                .unwrap();
            let runtime = Runtime::open(&path, registry.clone()).await.unwrap();
            let thread = runtime.create_thread(None, None).await.unwrap();
            let run = runtime
                .start(StartRun::new(
                    "review",
                    thread.id,
                    crate::Target::new(TargetKind::Agent, "reviewed"),
                    json!("task"),
                ))
                .await
                .unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(3), entered.acquire())
                .await
                .unwrap()
                .unwrap()
                .forget();
            runtime
                .shutdown(std::time::Duration::from_secs(3))
                .await
                .unwrap();
            let original: String =
                sqlx::query_scalar("SELECT snapshot FROM agent_snapshots WHERE run_id=?")
                    .bind(&run.id)
                    .fetch_one(&runtime.inner.pool)
                    .await
                    .unwrap();
            let original: Value = decode(&original).unwrap();
            assert_eq!(original["guardrail"]["phase"]["kind"], "reviewing");
            assert!(
                runtime
                    .events(&run.id, 0, 100)
                    .await
                    .unwrap()
                    .events
                    .iter()
                    .all(|event| event.event_type != crate::EventKind::StepFinish.as_str())
            );
            {
                // Build the recovery window where the stop is persisted but candidates are not yet recorded; also covers legacy terminal records.
                let mut tx = runtime.write_tx().await.unwrap();
                if stopped {
                    tx.request_stop(
                        &run.id,
                        &crate::StopIntent {
                            kind: crate::StopKind::Canceled,
                            error: None,
                            requested_at: now(),
                        },
                    )
                    .await
                    .unwrap();
                }
                let mut saved = tx.get_run(&run.id).await.unwrap();
                saved.status = final_status.clone();
                tx.append_event(
                    &mut saved,
                    crate::EventKind::RuzaRunStatus,
                    json!({"status":final_status,"output":null,"error":null}),
                )
                .await
                .unwrap();
                tx.commit().await.unwrap();
            }
            drop(runtime);
            for _ in 0..2 {
                crate::workspace_files::wait_for_release(&path).await;
                let runtime = Runtime::open(&path, registry.clone()).await.unwrap();
                assert_eq!(runtime.get_run(&run.id).await.unwrap().status, final_status);
                let snapshot: String =
                    sqlx::query_scalar("SELECT snapshot FROM agent_snapshots WHERE run_id=?")
                        .bind(&run.id)
                        .fetch_one(&runtime.inner.pool)
                        .await
                        .unwrap();
                let value: Value = decode(&snapshot).unwrap();
                assert_eq!(
                    value["guardrail"]["phase"]["kind"],
                    if stopped { "stopped" } else { "reviewing" }
                );
                let events = runtime.events(&run.id, 0, 100).await.unwrap();
                let usage: Vec<_> = events
                    .events
                    .iter()
                    .filter(|event| event.event_type == crate::EventKind::StepFinish.as_str())
                    .collect();
                assert_eq!(usage.len(), usize::from(stopped));
                if stopped {
                    let candidate = &original["guardrail"]["phase"]["data"];
                    assert_eq!(usage[0].payload["decision"], "stopped");
                    assert_eq!(usage[0].payload["attempt_id"], candidate["attempt_id"]);
                    assert_eq!(usage[0].payload["message_id"], candidate["message_id"]);
                    assert_eq!(usage[0].payload["usage"], candidate["candidate"]["usage"]);
                    assert!(!snapshot.contains("private-candidate-sentinel"));
                }
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                runtime
                    .shutdown(std::time::Duration::from_secs(3))
                    .await
                    .unwrap();
            }
        }
    }

    #[tokio::test]
    async fn guardrail_stop_is_atomic_and_keeps_first_processor_reason_before_cancel() {
        for failed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut registry = Registry::new();
            registry
                .register_workflow(crate::Workflow::new(
                    "wait",
                    "1",
                    crate::WorkflowNode::wait_input::<String>("input", "input"),
                ))
                .unwrap();
            let runtime = Runtime::open(dir.path().join("db"), registry)
                .await
                .unwrap();
            let thread = runtime.create_thread(None, None).await.unwrap();
            let created = runtime
                .start(StartRun::new(
                    "guardrail",
                    thread.id,
                    crate::Target::new(TargetKind::Workflow, "wait"),
                    json!("task"),
                ))
                .await
                .unwrap();
            let before = tokio::time::timeout(std::time::Duration::from_secs(3), async {
                loop {
                    let run = runtime.get_run(&created.id).await.unwrap();
                    if run.status == RunStatus::Suspended {
                        break run;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            {
                let _guard = runtime.inner.gate.lock().await;
                let mut run = runtime.get_run(&created.id).await.unwrap();
                let mut tx = runtime.begin_write().await.unwrap();
                Runtime::record_guardrail_stop_in_tx(&mut tx, &mut run, "rolled-back", failed)
                    .await
                    .unwrap();
                assert_eq!(run.status, RunStatus::Suspended);
                tx.rollback().await.unwrap();
            }
            assert_eq!(runtime.get_run(&created.id).await.unwrap(), before);
            let stop_count: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM run_controls WHERE run_id=?")
                    .bind(&created.id)
                    .fetch_one(&runtime.inner.pool)
                    .await
                    .unwrap();
            assert_eq!(stop_count, 0);
            {
                let _guard = runtime.inner.gate.lock().await;
                let mut run = runtime.get_run(&created.id).await.unwrap();
                let mut tx = runtime.begin_write().await.unwrap();
                Runtime::record_guardrail_stop_in_tx(&mut tx, &mut run, "first-review", failed)
                    .await
                    .unwrap();
                let seq = run.last_seq;
                Runtime::record_guardrail_stop_in_tx(&mut tx, &mut run, "later-review", !failed)
                    .await
                    .unwrap();
                assert_eq!(run.last_seq, seq);
                assert_eq!(run.status, RunStatus::Suspended);
                let pending: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM waits WHERE run_id=? AND status='\"pending\"'",
                )
                .bind(&created.id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
                assert_eq!(pending, 0);
                tx.commit().await.unwrap();
            }
            let stopped = runtime.cancel(&created.id).await.unwrap();
            assert_eq!(
                stopped.status,
                if failed {
                    RunStatus::Failed
                } else {
                    RunStatus::Tripwire
                }
            );
            let error = stopped.error.unwrap();
            assert_eq!(
                error.code,
                if failed {
                    crate::ErrorCode::ExecutionError
                } else {
                    crate::ErrorCode::ProcessorAborted
                }
            );
            assert!(error.message.contains("first-review"));
            assert!(!error.message.contains("later-review"));
            let events = runtime.events(&created.id, 0, 100).await.unwrap();
            assert_eq!(
                events
                    .events
                    .iter()
                    .filter(
                        |event| event.event_type == crate::EventKind::RuzaStopRequested.as_str()
                    )
                    .count(),
                1
            );
            runtime
                .shutdown(std::time::Duration::from_secs(3))
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn recovered_failed_stop_waits_for_unsettled_delegated_child() {
        use crate::delegation::{AgentAddress, DelegateBinding};
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_tool::<Value, Value, _>("confirm", "1", true, |_, input| Ok(input))
            .unwrap();
        registry
            .register_agent(
                crate::AgentDefinition::new(
                    "child",
                    "1",
                    crate::AgentModel::Scripted {
                        turns: vec![
                            crate::ScriptedTurn::tool_call("confirm", "confirm", json!({})),
                            crate::ScriptedTurn::text("done"),
                        ],
                    },
                )
                .with_tools(["confirm"]),
            )
            .unwrap();
        let agent = crate::DefinitionRef {
            kind: crate::DefinitionKind::Agent,
            id: "child".into(),
            version: "1".into(),
        };
        let descriptor = Runtime::open(dir.path().join("descriptor"), registry.clone())
            .await
            .unwrap();
        let description = descriptor.describe_agent(&agent).await.unwrap();
        descriptor
            .shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
        drop(descriptor);
        registry
            .register_workflow(crate::Workflow::new(
                "parent",
                "1",
                crate::WorkflowNode::delegate(
                    "child",
                    DelegateBinding {
                        alias: "child".into(),
                        address: AgentAddress::Local { agent },
                        definition_hash: description.definition_hash,
                        max_steps: description.max_steps,
                    },
                ),
            ))
            .unwrap();
        let path = dir.path().join("workspace");
        let runtime = Runtime::open(&path, registry.clone()).await.unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let parent = runtime
            .start(StartRun::new(
                "parent",
                thread.id,
                crate::Target::new(TargetKind::Workflow, "parent"),
                json!("task"),
            ))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                let children = runtime.child_invocations(&parent.id).await.unwrap();
                if let Some(receipt) = children
                    .first()
                    .and_then(|child| child.snapshot.as_ref())
                    .and_then(|snapshot| snapshot.receipt.as_ref())
                    && runtime.get_run(&receipt.child_run_id).await.unwrap().status
                        == RunStatus::Suspended
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        {
            let _guard = runtime.inner.gate.lock().await;
            let mut run = runtime.get_run(&parent.id).await.unwrap();
            let mut tx = runtime.begin_write().await.unwrap();
            Runtime::record_guardrail_stop_in_tx(&mut tx, &mut run, "review-failed", true)
                .await
                .unwrap();
            tx.commit().await.unwrap();
            // Pin the cold-recovery window after the stop intent is committed but before the coordinator handles cancellation.
            runtime.inner.shutdown.cancel();
        }
        runtime
            .shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
        assert!(!runtime.child_invocations(&parent.id).await.unwrap()[0].applied);
        drop(runtime);
        crate::workspace_files::wait_for_release(&path).await;
        let runtime = Runtime::open(&path, registry).await.unwrap();
        {
            let _guard = runtime.inner.gate.lock().await;
            let recovered = runtime.get_run(&parent.id).await.unwrap();
            assert!(matches!(
                recovered.status,
                RunStatus::Running | RunStatus::Waiting
            ));
            let children = runtime.child_invocations(&parent.id).await.unwrap();
            assert!(!children[0].applied);
            assert!(children[0].cancel_requested);
            let error: String = sqlx::query_scalar("SELECT error FROM run_controls WHERE run_id=?")
                .bind(&parent.id)
                .fetch_one(&runtime.inner.pool)
                .await
                .unwrap();
            assert!(
                decode::<ErrorBody>(&error)
                    .unwrap()
                    .message
                    .contains("review-failed")
            );
            runtime.inner.shutdown.cancel();
        }
        runtime
            .shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn tool_context_rejects_foreign_nodes_and_agent_identity_before_registering_token() {
        let mut registry = Registry::new();
        registry
            .register_tool::<Value, Value, _>("guarded", "1", true, |_, input| Ok(input))
            .unwrap();
        registry
            .register_agent(
                crate::AgentDefinition::new(
                    "owner",
                    "1",
                    crate::AgentModel::Scripted {
                        turns: vec![crate::ScriptedTurn::tool_call("wire", "guarded", json!({}))],
                    },
                )
                .with_tools(["guarded"]),
            )
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let mut runs = Vec::new();
        for index in 0..2 {
            let thread = runtime.create_thread(None, None).await.unwrap();
            let run = runtime
                .start(
                    StartRun::new(
                        format!("context-{index}"),
                        thread.id,
                        crate::Target {
                            kind: TargetKind::Agent,
                            id: "owner".into(),
                            version: None,
                        },
                        json!("hello"),
                    )
                    .with_request_context(json!({"agent_id":"forged", "workflow_id":"forged"})),
                )
                .await
                .unwrap();
            let run = tokio::time::timeout(std::time::Duration::from_secs(3), async {
                loop {
                    let current = runtime.get_run(&run.id).await.unwrap();
                    if current.status == RunStatus::Suspended {
                        break current;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            runs.push(run);
        }
        let call_id = &runs[0].pending_approvals[0].call_id;
        let own_node = runtime.nodes(&runs[0].id).await.unwrap().remove(0).id;
        let foreign_node = runtime.nodes(&runs[1].id).await.unwrap().remove(0).id;
        let mut tx = runtime.write_tx().await.unwrap();
        sqlx::query("UPDATE calls SET status='started',current_attempt_id='attempt' WHERE id=?")
            .bind(call_id)
            .execute(tx.db())
            .await
            .unwrap();
        let context = runtime
            .begin_tool_context(tx.db(), &runs[0].id, call_id, "attempt")
            .await
            .unwrap();
        assert_eq!(context.tool_call_id(), call_id);
        assert_eq!(context.agent_id(), Some("owner"));
        assert_eq!(context.workflow_id(), None);
        assert_eq!(context.request_context()["agent_id"], "forged");
        runtime.finish_tool_attempt(call_id, "attempt");
        assert!(!runtime.has_active_token(call_id));
        assert!(matches!(
            runtime
                .begin_tool_context(tx.db(), &runs[0].id, call_id, "wrong-attempt")
                .await,
            Err(Error::Conflict(_))
        ));
        assert!(!runtime.has_active_token(call_id));
        sqlx::query("UPDATE agent_snapshots SET agent_id='forged' WHERE node_instance_id=?")
            .bind(&own_node)
            .execute(tx.db())
            .await
            .unwrap();
        assert!(matches!(
            runtime
                .begin_tool_context(tx.db(), &runs[0].id, call_id, "attempt")
                .await,
            Err(Error::Conflict(_))
        ));
        assert!(!runtime.has_active_token(call_id));
        sqlx::query("UPDATE agent_snapshots SET agent_id='owner' WHERE node_instance_id=?")
            .bind(&own_node)
            .execute(tx.db())
            .await
            .unwrap();
        // The external node already has a call at index=0; the fixture uses a separate index so the cross-run check actually triggers.
        sqlx::query("UPDATE calls SET node_instance_id=?,call_index=99 WHERE id=?")
            .bind(&foreign_node)
            .bind(call_id)
            .execute(tx.db())
            .await
            .unwrap();
        assert!(matches!(
            runtime
                .begin_tool_context(tx.db(), &runs[0].id, call_id, "attempt")
                .await,
            Err(Error::Conflict(_))
        ));
        assert!(!runtime.has_active_token(call_id));
    }

    #[test]
    fn missing_processor_fields_mean_empty_without_erasing_bindings() {
        let legacy = json!({"id":"agent","version":"1","model":{"provider":"scripted"},"max_turns":2,"instructions":"x","tools":[]});
        let current = json!({"id":"agent","version":"1","model":{"provider":"scripted"},"max_turns":2,"instructions":"x","tools":[],"input_processors":[],"output_processors":[]});
        assert_eq!(
            normalize_definition_snapshot(legacy.clone()).unwrap(),
            normalize_definition_snapshot(current).unwrap()
        );
        let changed = json!({"id":"agent","version":"1","model":{"provider":"scripted"},"max_turns":2,"instructions":"x","tools":[],"input_processors":[{"reference":{"id":"p"}}],"output_processors":[]});
        assert_ne!(
            normalize_definition_snapshot(legacy).unwrap(),
            normalize_definition_snapshot(changed).unwrap()
        );
    }

    #[test]
    fn default_processor_retry_normalization_preserves_versions_and_private_data() {
        let legacy = json!({
            "id":"agent","version":"1","max_steps":3,"instructions":"x",
            "model":{"provider":"scripted","max_processor_retries":0},
            "tools":[{"id":"tool","version":"1","require_approval":false,
                "input_schema":{"max_processor_retries":0},"output_schema":{},
                "max_processor_retries":0}]
        });
        let mut current = legacy.clone();
        current["max_processor_retries"] = json!(0);
        assert_eq!(
            normalize_definition_snapshot(legacy.clone()).unwrap(),
            normalize_definition_snapshot(current.clone()).unwrap()
        );
        let nested =
            normalize_definition_snapshot(json!({"dependencies":{"agent":current}})).unwrap();
        assert!(
            nested["dependencies"]["agent"]
                .get("max_processor_retries")
                .is_none()
        );
        assert_eq!(
            nested["dependencies"]["agent"]["model"]["max_processor_retries"],
            json!(0)
        );
        assert_eq!(
            nested["dependencies"]["agent"]["tools"][0]["input_schema"]["max_processor_retries"],
            json!(0)
        );
        assert_eq!(
            nested["dependencies"]["agent"]["tools"][0]["max_processor_retries"],
            json!(0)
        );
        for changed in [json!(1), json!("0")] {
            let mut current = legacy.clone();
            current["max_processor_retries"] = changed;
            assert_ne!(
                normalize_definition_snapshot(legacy.clone()).unwrap(),
                normalize_definition_snapshot(current).unwrap()
            );
        }
    }

    #[tokio::test]
    async fn legacy_request_context_replay_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = crate::Registry::new();
        registry
            .register_tool::<String, String, _>("echo", "1", true, |_, input| Ok(input))
            .unwrap();
        registry
            .register_workflow(crate::Workflow::new(
                "flow",
                "1",
                crate::WorkflowNode::tool("step", "echo"),
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let request = StartRun::new(
            "request",
            thread.id,
            crate::Target::new(TargetKind::Workflow, "flow"),
            json!("input"),
        );
        let run = runtime.start(request.clone()).await.unwrap();
        {
            let _guard = runtime.inner.gate.lock().await;
            let row = sqlx::query("SELECT request FROM runs WHERE id=?")
                .bind(&run.id)
                .fetch_one(&runtime.inner.pool)
                .await
                .unwrap();
            let mut old: Value = decode(row.get(0)).unwrap();
            old.as_object_mut().unwrap().remove("request_context");
            sqlx::query("UPDATE runs SET request=? WHERE id=?")
                .bind(encode(&old).unwrap())
                .bind(&run.id)
                .execute(&runtime.inner.pool)
                .await
                .unwrap();
        }
        assert_eq!(runtime.start(request.clone()).await.unwrap().id, run.id);
        assert!(matches!(
            runtime
                .start(request.with_request_context(json!({"tenant":"other"})))
                .await,
            Err(Error::Conflict(_))
        ));
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
    }
}

#[cfg(test)]
mod sqlite_pool_tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn canceled_custom_begin_cannot_poison_the_next_pool_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let options = SqliteConnectOptions::new()
            .filename(dir.path().join("cancel.db"))
            .create_if_missing(true);
        let pool = sqlite_pool_options(Default::default())
            .max_connections(1)
            .connect_with(options.clone().busy_timeout(Duration::from_secs(10)))
            .await
            .unwrap();
        // While this connection holds the write lock, BEGIN cannot finish, so every round is
        // canceled at a known point no matter how threads are scheduled.
        let mut holder =
            sqlx::SqliteConnection::connect_with(&options.busy_timeout(Duration::ZERO))
                .await
                .unwrap();
        for round in 0..16 {
            let cancel_after_begin = round % 2 == 1;
            let mut connection = pool.acquire().await.unwrap();
            sqlx::query(BEGIN_WRITE).execute(&mut holder).await.unwrap();
            {
                let mut begin = Box::pin(connection.begin_with(BEGIN_WRITE));
                assert!(futures::poll!(begin.as_mut()).is_pending());
                if cancel_after_begin {
                    sqlx::query("ROLLBACK").execute(&mut holder).await.unwrap();
                    // The lock is taken again once BEGIN ran; its caller has not seen the result.
                    tokio::time::timeout(Duration::from_secs(10), async {
                        while sqlx::query(BEGIN_WRITE).execute(&mut holder).await.is_ok() {
                            sqlx::query("ROLLBACK").execute(&mut holder).await.unwrap();
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    })
                    .await
                    .unwrap();
                }
            }
            if !cancel_after_begin {
                sqlx::query("ROLLBACK").execute(&mut holder).await.unwrap();
            }
            connection.ping().await.unwrap();
            assert!(!connection.is_in_transaction(), "round {round}");
            drop(connection);
            let tx = tokio::time::timeout(Duration::from_secs(10), pool.begin_with(BEGIN_WRITE))
                .await
                .unwrap()
                .unwrap();
            tx.commit().await.unwrap();
        }
        pool.close().await;
    }

    #[tokio::test]
    async fn normal_commit_and_deferred_drop_rollback_reuse_the_same_connection() {
        let pool = sqlite_pool_options(Default::default())
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        // TEMP tables belong to the current connection only; if a normal commit or rollback wrongly discarded the connection, later queries must fail.
        sqlx::query("CREATE TEMP TABLE connection_marker(value INTEGER)")
            .execute(&mut *connection)
            .await
            .unwrap();
        let mut tx = connection.begin_with(BEGIN_WRITE).await.unwrap();
        sqlx::query("INSERT INTO connection_marker VALUES(1)")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        drop(connection);
        let mut connection = pool.acquire().await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM connection_marker")
                .fetch_one(&mut *connection)
                .await
                .unwrap(),
            1
        );
        let mut tx = connection.begin().await.unwrap();
        sqlx::query("INSERT INTO connection_marker VALUES(2)")
            .execute(&mut *tx)
            .await
            .unwrap();
        drop(tx);
        drop(connection);
        let mut connection = pool.acquire().await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT SUM(value) FROM connection_marker")
                .fetch_one(&mut *connection)
                .await
                .unwrap(),
            1
        );
        drop(connection);
        pool.close().await;
    }
}

#[cfg(test)]
mod runtime_extension_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn multimodal_agent_input_validation_accepts_text_and_images_and_rejects_invalid_shapes() {
        assert!(validate_agent_input(&json!("plain prompt")).is_ok());
        assert!(
            validate_agent_input(&json!([
                {"type": "text", "text": "describe this"},
                {"type": "image", "data": "aGVsbG8=", "media_type": "image/png"}
            ]))
            .is_ok()
        );
        for invalid in [
            json!(null),
            json!(true),
            json!(42),
            json!({"type": "text", "text": "not an array"}),
            json!([]),
            json!(["raw string in array"]),
            json!([{"type": "text"}]),
            json!([{"type": "text", "text": 123}]),
            json!([{"type": "text", "text": "ok", "extra": true}]),
            json!([{"type": "image", "data": "", "media_type": "image/png"}]),
            json!([{"type": "image", "data": "aGVsbG8=", "media_type": " "}]),
            json!([{"type": "audio", "data": "aGVsbG8="}]),
        ] {
            assert!(
                validate_agent_input(&invalid).is_err(),
                "expected invalid input to be rejected: {invalid}"
            );
        }
    }

    #[tokio::test]
    async fn finish_tool_and_attempt_cancel_tokens_immediately() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("tokens.sqlite"), Registry::new())
            .await
            .unwrap();
        let model_token = runtime.begin_model("model:node_1");
        assert!(!model_token.is_cancelled());
        runtime.finish_tool("model:node_1");
        assert!(model_token.is_cancelled());

        let child = runtime.inner.shutdown.child_token();
        runtime
            .inner
            .cancellations
            .lock()
            .unwrap()
            .insert("call_1".into(), (Some("att_1".into()), child.clone()));
        runtime.finish_tool_attempt(&"call_1".into(), "wrong_attempt");
        assert!(!child.is_cancelled());
        runtime.finish_tool_attempt(&"call_1".into(), "att_1");
        assert!(child.is_cancelled());
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn conflict_drive_error_fails_run_and_unlocks_thread_unless_unknown_exists() {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_agent(crate::AgentDefinition::new(
                "agent",
                "1",
                crate::AgentModel::Scripted {
                    turns: vec![crate::ScriptedTurn::text("ok")],
                },
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("conflict.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let first = runtime
            .generate_agent(StartRun::new(
                "req-1",
                &thread.id,
                crate::Target::new(TargetKind::Agent, "agent"),
                json!("hi"),
            ))
            .await
            .unwrap();
        assert_eq!(first.status, RunStatus::Success);

        {
            let mut tx = runtime.write_tx().await.unwrap();
            let mut reopened = tx.get_run(&first.id).await.unwrap();
            reopened.status = RunStatus::Running;
            reopened.output = None;
            tx.append_event(
                &mut reopened,
                crate::EventKind::RuzaRunStatus,
                json!({"status": "running", "output": null, "error": null}),
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
        }
        {
            let _guard = runtime.inner.gate.lock().await;
            runtime
                .handle_drive_error(&first.id, &Error::Conflict("state diverged".into()))
                .await
                .unwrap();
        }
        let failed = runtime.get_run(&first.id).await.unwrap();
        assert_eq!(failed.status, RunStatus::Failed);
        assert_eq!(failed.finish_reason, Some(crate::FinishReason::Error));
        assert_eq!(
            failed.error,
            Some(ErrorBody {
                code: crate::ErrorCode::Conflict,
                message: "state diverged".into(),
            })
        );

        let second = runtime
            .generate_agent(StartRun::new(
                "req-2",
                &thread.id,
                crate::Target::new(TargetKind::Agent, "agent"),
                json!("after conflict"),
            ))
            .await
            .unwrap();
        assert_eq!(second.status, RunStatus::Success);
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn invoke_tool_supports_approval_and_unknown_resolution() {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_tool::<String, String, _>("guarded_echo", "1", true, |_, s| {
                Ok(format!("ok:{s}"))
            })
            .unwrap();
        registry
            .register_tool::<String, String, _>("uncertain", "1", false, |_, _| {
                Err(Error::Internal("network dropped after send".into()))
            })
            .unwrap();
        let runtime = Runtime::open(dir.path().join("invoke.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();

        let suspended = runtime
            .invoke_tool("inv-1", &thread.id, "guarded_echo", json!("hello"))
            .await
            .unwrap();
        assert_eq!(suspended.status, RunStatus::Suspended);
        assert_eq!(suspended.pending_approvals.len(), 1);
        runtime
            .approve_tool_call(&suspended.id, &suspended.pending_approvals[0].call_id)
            .await
            .unwrap();
        let completed = runtime
            .invoke_tool("inv-1", &thread.id, "guarded_echo", json!("hello"))
            .await
            .unwrap();
        assert_eq!(completed.id, suspended.id);
        assert_eq!(completed.status, RunStatus::Success);
        assert_eq!(completed.output, Some(json!("ok:hello")));

        let unknown = runtime
            .invoke_tool("inv-2", &thread.id, "uncertain", json!("payload"))
            .await
            .unwrap();
        assert_eq!(unknown.status, RunStatus::OutcomeUnknown);
        assert_eq!(unknown.unknown_calls.len(), 1);
        runtime
            .resolve(
                &unknown.id,
                &unknown.unknown_calls[0].call_id,
                Resolution::Completed {
                    output: json!("reconciled"),
                },
            )
            .await
            .unwrap();
        let reconciled = runtime
            .invoke_tool("inv-2", &thread.id, "uncertain", json!("payload"))
            .await
            .unwrap();
        assert_eq!(reconciled.status, RunStatus::Success);
        assert_eq!(reconciled.output, Some(json!("reconciled")));
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn direct_background_tool_is_rejected_before_any_run_or_call() {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_workflow(crate::Workflow::new(
                "background",
                "1",
                crate::WorkflowNode::wait_input::<String>("gate", "enter task"),
            ))
            .unwrap();
        registry
            .register_background_workflow(
                "launch",
                "1",
                crate::DefinitionRef {
                    kind: crate::DefinitionKind::Workflow,
                    id: "background".into(),
                    version: "1".into(),
                },
            )
            .unwrap();
        let runtime = Runtime::open(dir.path().join("direct.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        assert!(
            matches!(runtime.invoke_tool("direct-background", &thread.id, "launch", json!("input")).await,
            Err(Error::Invalid(message)) if message.contains("top-level Agent"))
        );
        for reserved in ["background:future-call", "background-result:future-call"] {
            assert!(matches!(runtime.start(StartRun::new(
                reserved, &thread.id, crate::Target::new(TargetKind::Workflow, "background"), json!("input"),
            )).await, Err(Error::Conflict(message)) if message.contains("reserved")));
        }
        for table in ["runs", "calls", "tasks", "background_tasks"] {
            let count: i64 =
                sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
                    .fetch_one(&runtime.inner.pool)
                    .await
                    .unwrap();
            assert_eq!(count, 0, "unexpected rows in {table}");
        }
        runtime
            .shutdown(std::time::Duration::from_secs(5))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn legacy_reserved_request_replays_only_its_original_run() {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_workflow(crate::Workflow::new(
                "legacy",
                "1",
                crate::WorkflowNode::wait_input::<String>("gate", "enter task"),
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("legacy.sqlite"), registry)
            .await
            .unwrap();
        for (index, prefix) in ["background:", "background-result:"]
            .into_iter()
            .enumerate()
        {
            let thread = runtime.create_thread(None, None).await.unwrap();
            let mut request = StartRun::new(
                format!("legacy-{index}"),
                &thread.id,
                crate::Target::new(TargetKind::Workflow, "legacy"),
                json!("input"),
            );
            let original = runtime.start(request.clone()).await.unwrap();
            request.request_id = format!("{prefix}old-{index}");
            // Reconstruct an ordinary request persisted before these prefixes were reserved.
            let _guard = runtime.inner.gate.lock().await;
            sqlx::query("UPDATE runs SET request_id=?,request=? WHERE id=?")
                .bind(&request.request_id)
                .bind(encode(&request).unwrap())
                .bind(&original.id)
                .execute(&runtime.inner.pool)
                .await
                .unwrap();
            drop(_guard);
            let replay = runtime.start(request.clone()).await.unwrap();
            assert_eq!(replay.id, original.id);
            request.input = json!("changed");
            assert!(matches!(
                runtime.start(request).await,
                Err(Error::Conflict(_))
            ));
        }
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM runs")
            .fetch_one(&runtime.inner.pool)
            .await
            .unwrap();
        assert_eq!(count, 2);
        runtime
            .shutdown(std::time::Duration::from_secs(5))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn shared_budget_tracks_usage_conservatively_and_links_delegated_children() {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_agent(crate::AgentDefinition::new(
                "child",
                "1",
                crate::AgentModel::Scripted {
                    turns: vec![crate::ScriptedTurn::text("child-done")],
                },
            ))
            .unwrap();
        let binding = registry
            .local_delegate_binding(
                "child",
                &crate::DefinitionRef {
                    kind: crate::DefinitionKind::Agent,
                    id: "child".into(),
                    version: "1".into(),
                },
            )
            .unwrap();
        registry
            .register_workflow(crate::Workflow::new(
                "parent",
                "1",
                crate::WorkflowNode::sequence(
                    "root",
                    vec![
                        crate::WorkflowNode::wait_input::<String>("gate", "enter task"),
                        crate::WorkflowNode::delegate("sub", binding.clone()),
                    ],
                ),
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("budget.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "budget-parent",
                &thread.id,
                crate::Target::new(TargetKind::Workflow, "parent"),
                json!("init"),
            ))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                if runtime.get_run(&run.id).await.unwrap().status == RunStatus::Suspended {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        let spec = crate::options::BudgetSpec {
            max_model_dispatches: Some(5),
            max_tool_attempts: Some(2),
            max_child_runs: Some(1),
            max_total_tokens: None,
            max_cost_micro_usd: None,
        };
        runtime.attach_budget(&run.id, spec.clone()).await.unwrap();
        runtime.attach_budget(&run.id, spec.clone()).await.unwrap();

        {
            let mut tx = runtime.write_tx().await.unwrap();
            reserve_budget_in_tx(tx.db(), &run.id, 0, 0, 0, None)
                .await
                .unwrap();
            reserve_budget_in_tx(tx.db(), &run.id, 1, 1, 0, Some(50))
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }
        let usage = runtime.get_budget_usage(&run.id).await.unwrap().unwrap();
        assert_eq!(usage.unknown_tokens, 1);
        assert_eq!(usage.total_tokens, 50);
        assert_eq!(usage.model_dispatches, 1);
        assert_eq!(usage.tool_attempts, 1);

        let wait = runtime.waits(&run.id, true).await.unwrap().remove(0);
        runtime
            .resume(
                &run.id,
                crate::ResumeRequest::new("go", json!("subtask"))
                    .with_node_instance_id(&wait.node_instance_id),
            )
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                if runtime.get_run(&run.id).await.unwrap().status == RunStatus::Success {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        let children = runtime.child_invocations(&run.id).await.unwrap();
        let child_run_id = &children[0]
            .snapshot
            .as_ref()
            .unwrap()
            .receipt
            .as_ref()
            .unwrap()
            .child_run_id;
        let child_usage = runtime
            .get_budget_usage(child_run_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(child_usage.root_run_id, run.id);
        assert_eq!(child_usage.child_runs, 1);

        let identity = runtime.workspace_identity().await.unwrap();
        let peer = format!("local:{}:{}", identity.workspace_id, identity.incarnation);
        let second_child = crate::delegation::SubmitRequest {
            key: crate::delegation::InvocationKey {
                caller: identity.clone(),
                invocation_id: "chi_extra".into(),
                target: identity,
                agent: binding.address.agent().clone(),
            },
            parent_run_id: run.id.clone(),
            parent_node_id: "nod_extra".into(),
            binding,
            input: "extra".into(),
        };
        assert!(matches!(
            runtime.start_delegated(&peer, &second_child).await,
            Err(Error::Conflict(_))
        ));

        let thread2 = runtime.create_thread(None, None).await.unwrap();
        let token_run = runtime
            .start(StartRun::new(
                "strict-token-budget",
                &thread2.id,
                crate::Target::new(TargetKind::Workflow, "parent"),
                json!("init"),
            ))
            .await
            .unwrap();
        runtime
            .attach_budget(
                &token_run.id,
                crate::options::BudgetSpec {
                    max_model_dispatches: None,
                    max_tool_attempts: None,
                    max_child_runs: None,
                    max_total_tokens: Some(100),
                    max_cost_micro_usd: None,
                },
            )
            .await
            .unwrap();
        {
            let mut tx = runtime.write_tx().await.unwrap();
            assert!(matches!(
                reserve_budget_in_tx(tx.db(), &token_run.id, 0, 0, 0, None).await,
                Err(Error::Conflict(_))
            ));
        }
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
    }
}
