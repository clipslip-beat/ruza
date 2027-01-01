//! Workflow input suspension tickets and transactional resumption.

use crate::runtime::{IdKind, WriteTxn, decode, encode, now, typed_id};
use crate::{
    Approval, ApprovalStatus, DefinitionRef, Error, ErrorCode, EventKind, NodeInstance, NodeKind,
    NodeStatus, Result, Run, RunStatus, Runtime,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::Row;

pub(crate) const RESUME_SCHEMA: &[&str] = &[
    "CREATE TABLE resume_requests(run_id TEXT NOT NULL REFERENCES runs(id),request_id TEXT NOT NULL,wait_id TEXT NOT NULL REFERENCES waits(id),request TEXT NOT NULL,PRIMARY KEY(run_id,request_id))",
];

/// Resumes input by run and step; `request_id` binds network retries to the initially selected ticket.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ResumeRequest {
    pub request_id: String,
    pub step: Option<Vec<String>>,
    pub resume_data: Value,
    pub ruza_node_instance_id: Option<String>,
}

impl ResumeRequest {
    pub fn new(request_id: impl Into<String>, resume_data: Value) -> Self {
        Self {
            request_id: request_id.into(),
            step: None,
            resume_data,
            ruza_node_instance_id: None,
        }
    }

    /// Typed data is serialized only at construction; the runtime still validates against the persisted schema.
    pub fn from_data<T: Serialize>(request_id: impl Into<String>, resume_data: T) -> Result<Self> {
        Ok(Self::new(request_id, serde_json::to_value(resume_data)?))
    }

    pub fn with_step<I, S>(mut self, step: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.step = Some(step.into_iter().map(Into::into).collect());
        self
    }

    pub fn with_node_instance_id(mut self, node_instance_id: impl Into<String>) -> Self {
        self.ruza_node_instance_id = Some(node_instance_id.into());
        self
    }

    fn validate(&self) -> Result<()> {
        if self.request_id.is_empty() || self.request_id.len() > 256 {
            return Err(Error::Invalid(
                "resume request ID must be 1 to 256 bytes".into(),
            ));
        }
        if serde_json::to_vec(&self.resume_data)?.len() > 16 * 1024 {
            return Err(Error::Invalid("resume input cannot exceed 16 KiB".into()));
        }
        Ok(())
    }
}

/// Durable input, signal, and timed wait conditions.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WaitCondition {
    Input { schema: Value },
    Signal { name: String, schema: Value },
    Timer { wake_at: String },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum WaitStatus {
    Pending,
    Resumed,
    Cancelled,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct WaitRecord {
    pub id: String,
    pub run_id: crate::RunId,
    pub node_instance_id: String,
    pub definition_ref: DefinitionRef,
    pub condition: WaitCondition,
    pub prompt: String,
    pub status: WaitStatus,
    pub payload: Option<Value>,
    pub created_at: String,
    pub resumed_at: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ToolSuspensionStatus {
    Pending,
    Resumed,
    Cancelled,
}

/// Durable record of a tool-level typed input suspension.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ToolSuspension {
    pub id: String,
    pub run_id: crate::RunId,
    pub node_instance_id: String,
    pub call_id: crate::CallId,
    pub tool_id: String,
    pub prompt: String,
    pub resume_schema: Value,
    pub suspend_data: Value,
    pub status: ToolSuspensionStatus,
    pub resume_payload: Option<Value>,
    pub created_at: String,
    pub resumed_at: Option<String>,
}

const TOOL_RESUME_ENVELOPE_KEY: &str = "_ruza_tool_resume_v1";

fn encode_tool_resume_payload(request_id: &str, payload: &Value) -> Result<String> {
    encode(&json!({
        TOOL_RESUME_ENVELOPE_KEY: true,
        "request_id": request_id,
        "payload": payload,
    }))
}

fn decode_tool_resume_payload(raw: &str) -> Result<(Option<String>, Value)> {
    let value: Value = decode(raw)?;
    if let Some(obj) = value.as_object()
        && obj.get(TOOL_RESUME_ENVELOPE_KEY) == Some(&Value::Bool(true))
        && let Some(request_id) = obj.get("request_id").and_then(Value::as_str)
        && let Some(payload) = obj.get("payload")
    {
        return Ok((Some(request_id.to_owned()), payload.clone()));
    }
    Ok((None, value))
}

fn parse_tool_suspension_status(raw: &str) -> Result<ToolSuspensionStatus> {
    match raw {
        "pending" => Ok(ToolSuspensionStatus::Pending),
        "resumed" => Ok(ToolSuspensionStatus::Resumed),
        "cancelled" => Ok(ToolSuspensionStatus::Cancelled),
        _ => Err(Error::Internal("invalid tool suspension status".into())),
    }
}

fn tool_suspension_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<ToolSuspension> {
    let resume_payload = match row.get::<Option<String>, _>("resume_payload") {
        Some(raw) => Some(decode_tool_resume_payload(&raw)?.1),
        None => None,
    };
    Ok(ToolSuspension {
        id: row.get("id"),
        run_id: row.get("run_id"),
        node_instance_id: row.get("node_instance_id"),
        call_id: row.get("call_id"),
        tool_id: row.get("tool_id"),
        prompt: row.get("prompt"),
        resume_schema: decode(row.get("resume_schema"))?,
        suspend_data: decode(row.get("suspend_data"))?,
        status: parse_tool_suspension_status(row.get("status"))?,
        resume_payload,
        created_at: row.get("created_at"),
        resumed_at: row.get("resumed_at"),
    })
}

/// Details of unresolved approvals, inputs, and signal suspensions in a run.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct SuspendPayload {
    pub suspensions: Vec<Suspension>,
}

/// Single pending suspension preserving node instance and loop identity.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Suspension {
    pub node_instance_id: String,
    pub node_path: Vec<String>,
    pub iteration_path: Vec<u32>,
    #[serde(flatten)]
    pub reason: SuspensionReason,
}

/// Contains only the public ticket record and resumption constraints, excluding submitted resume payloads.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum SuspensionReason {
    Approval {
        approval: Approval,
    },
    Input {
        wait_id: String,
        prompt: String,
        resume_schema: Value,
    },
    Signal {
        wait_id: String,
        prompt: String,
        resume_schema: Value,
        name: String,
    },
    ToolInput {
        suspension_id: String,
        call_id: crate::CallId,
        tool_id: String,
        prompt: String,
        resume_schema: Value,
        suspend_data: Value,
    },
}

/// Projects suspensions using the caller's transaction snapshot so command results and read APIs observe the same tickets.
/// A run, whether [`project_run_suspensions`] would find anything to add to it, and whether it is
/// being stopped.
pub(crate) const RUN_AND_WHETHER_IT_WAITS: &str = "SELECT data, \
    EXISTS(SELECT 1 FROM calls WHERE run_id=?1 AND status='unknown') \
    OR (NOT EXISTS(SELECT 1 FROM run_controls WHERE run_id=?1) AND ( \
        EXISTS(SELECT 1 FROM approvals WHERE run_id=?1) \
        OR EXISTS(SELECT 1 FROM waits WHERE run_id=?1 AND status='\"pending\"') \
        OR EXISTS(SELECT 1 FROM tool_suspensions WHERE run_id=?1 AND status='pending'))), \
    EXISTS(SELECT 1 FROM run_controls WHERE run_id=?1) \
    FROM runs WHERE id=?1";

pub(crate) async fn project_run_suspensions(
    db: &mut sqlx::SqliteConnection,
    run: &mut Run,
) -> Result<()> {
    run.suspended.clear();
    run.suspend_payload = None;
    run.unknown_calls.clear();
    run.pending_approvals.clear();
    if !matches!(
        run.status,
        RunStatus::Waiting | RunStatus::Running | RunStatus::Suspended | RunStatus::OutcomeUnknown
    ) {
        return Ok(());
    }
    let pending_wait = encode(&WaitStatus::Pending)?;
    let (has_unknown, stopped, has_approvals, has_waits, has_tool_susp): (i64, i64, i64, i64, i64) =
        sqlx::query_as(
            "SELECT \
                EXISTS(SELECT 1 FROM calls WHERE run_id=? AND status='unknown'), \
                EXISTS(SELECT 1 FROM run_controls WHERE run_id=?), \
                EXISTS(SELECT 1 FROM approvals WHERE run_id=?), \
                EXISTS(SELECT 1 FROM waits WHERE run_id=? AND status=?), \
                EXISTS(SELECT 1 FROM tool_suspensions WHERE run_id=? AND status='pending')",
        )
        .bind(&run.id)
        .bind(&run.id)
        .bind(&run.id)
        .bind(&run.id)
        .bind(&pending_wait)
        .bind(&run.id)
        .fetch_one(&mut *db)
        .await?;
    if has_unknown != 0 {
        let unknown_rows = sqlx::query(
            "SELECT c.id,c.tool_id,c.version,c.input,c.kind FROM calls c WHERE c.run_id=? AND c.status='unknown' AND NOT EXISTS(SELECT 1 FROM code_mode_calls cm JOIN approvals a ON a.run_id=cm.run_id AND json_extract(a.data,'$.call_id')=cm.id WHERE cm.outer_call_id=c.id AND cm.status='outcome_unknown' AND json_extract(a.data,'$.status')='approved') UNION ALL SELECT cm.id,cm.tool_id,cm.version,cm.input,'tool' FROM code_mode_calls cm JOIN calls c ON c.id=cm.outer_call_id JOIN approvals a ON a.run_id=cm.run_id AND json_extract(a.data,'$.call_id')=cm.id WHERE c.run_id=? AND c.status='unknown' AND cm.status='outcome_unknown' AND json_extract(a.data,'$.status')='approved' ORDER BY 1",
        )
        .bind(&run.id)
        .bind(&run.id)
        .fetch_all(&mut *db)
        .await?;
        for row in unknown_rows {
            run.unknown_calls.push(crate::UnknownToolCall {
                call_id: row.get(0),
                tool_id: row.get(1),
                definition_version: row.get(2),
                input: decode(row.get(3))?,
                kind: row.get(4),
            });
        }
    }
    if stopped != 0 || (has_approvals == 0 && has_waits == 0 && has_tool_susp == 0) {
        return Ok(());
    }
    let mut suspensions = Vec::new();
    if has_approvals != 0 {
        let approvals = sqlx::query("SELECT a.data,n.id,n.node_path,n.iteration_path FROM approvals a LEFT JOIN code_mode_calls cm ON cm.id=json_extract(a.data,'$.call_id') AND cm.run_id=a.run_id JOIN calls c ON c.id=COALESCE(cm.outer_call_id,json_extract(a.data,'$.call_id')) AND c.run_id=a.run_id JOIN node_instances n ON n.id=c.node_instance_id AND n.run_id=a.run_id WHERE a.run_id=? AND (cm.id IS NULL OR (cm.status='pending' AND c.status='script_waiting')) ORDER BY a.rowid")
            .bind(&run.id)
            .fetch_all(&mut *db)
            .await?;
        for row in approvals {
            let approval: Approval = decode(row.get(0))?;
            if approval.status == ApprovalStatus::Pending {
                run.pending_approvals.push(approval.clone());
                suspensions.push(Suspension {
                    node_instance_id: row.get(1),
                    node_path: decode(row.get(2))?,
                    iteration_path: decode(row.get(3))?,
                    reason: SuspensionReason::Approval { approval },
                });
            }
        }
    }
    if has_waits != 0 {
        let waits = sqlx::query("SELECT w.id,w.condition,w.prompt,n.id,n.node_path,n.iteration_path FROM waits w JOIN node_instances n ON n.id=w.node_instance_id AND n.run_id=w.run_id WHERE w.run_id=? AND w.status=? ORDER BY w.created_seq,w.rowid")
            .bind(&run.id)
            .bind(&pending_wait)
            .fetch_all(&mut *db)
            .await?;
        for row in waits {
            let condition: WaitCondition = decode(row.get(1))?;
            let reason = match condition {
                WaitCondition::Input { schema } => SuspensionReason::Input {
                    wait_id: row.get(0),
                    prompt: row.get(2),
                    resume_schema: schema,
                },
                WaitCondition::Signal { name, schema } => SuspensionReason::Signal {
                    wait_id: row.get(0),
                    prompt: row.get(2),
                    resume_schema: schema,
                    name,
                },
                WaitCondition::Timer { .. } => continue,
            };
            suspensions.push(Suspension {
                node_instance_id: row.get(3),
                node_path: decode(row.get(4))?,
                iteration_path: decode(row.get(5))?,
                reason,
            });
        }
    }
    if has_tool_susp != 0 {
        let tool_suspensions = sqlx::query("SELECT ts.id,ts.call_id,c.tool_id,ts.prompt,ts.resume_schema,ts.suspend_data,n.id,n.node_path,n.iteration_path FROM tool_suspensions ts JOIN calls c ON c.id=ts.call_id AND c.run_id=ts.run_id JOIN node_instances n ON n.id=ts.node_instance_id AND n.run_id=ts.run_id WHERE ts.run_id=? AND ts.status='pending' ORDER BY ts.rowid")
            .bind(&run.id)
            .fetch_all(&mut *db)
            .await?;
        for row in tool_suspensions {
            suspensions.push(Suspension {
                node_instance_id: row.get(6),
                node_path: decode(row.get(7))?,
                iteration_path: decode(row.get(8))?,
                reason: SuspensionReason::ToolInput {
                    suspension_id: row.get(0),
                    call_id: row.get(1),
                    tool_id: row.get(2),
                    prompt: row.get(3),
                    resume_schema: decode(row.get(4))?,
                    suspend_data: decode(row.get(5))?,
                },
            });
        }
    }
    for suspension in &suspensions {
        if !run.suspended.contains(&suspension.node_path) {
            run.suspended.push(suspension.node_path.clone());
        }
    }
    if !suspensions.is_empty() {
        run.suspend_payload = Some(SuspendPayload { suspensions });
    }
    Ok(())
}

fn from_row(row: &sqlx::sqlite::SqliteRow) -> Result<WaitRecord> {
    Ok(WaitRecord {
        id: row.get("id"),
        run_id: row.get("run_id"),
        node_instance_id: row.get("node_instance_id"),
        definition_ref: decode(row.get("definition_ref"))?,
        condition: decode(row.get("condition"))?,
        prompt: row.get("prompt"),
        status: decode(row.get("status"))?,
        payload: row
            .get::<Option<String>, _>("payload")
            .map(|s| decode(&s))
            .transpose()?,
        created_at: row.get("created_at"),
        resumed_at: row.get("resumed_at"),
    })
}

/// Validates the wait definition; schemas are not allowed to access external resources.
pub(crate) fn validate_condition(condition: &WaitCondition) -> Result<()> {
    match condition {
        WaitCondition::Input { schema } => {
            crate::schema::compile(schema)?;
        }
        WaitCondition::Signal { name, schema } => {
            if name.trim().is_empty() {
                return Err(Error::Invalid("signal name cannot be empty".into()));
            }
            crate::schema::compile(schema)?;
        }
        WaitCondition::Timer { wake_at } => {
            chrono::DateTime::parse_from_rfc3339(wake_at)
                .map_err(|_| Error::Invalid("invalid timer wait duration".into()))?;
        }
    }
    Ok(())
}

/// Converts an RFC 3339 deadline into UTC seconds and nanoseconds for numeric comparison and indexing.
pub(crate) fn timer_deadline(wake_at: &str) -> Result<(i64, i64)> {
    let due = chrono::DateTime::parse_from_rfc3339(wake_at)
        .map_err(|_| Error::Invalid("invalid timer wait duration".into()))?
        .with_timezone(&chrono::Utc);
    Ok((due.timestamp(), i64::from(due.timestamp_subsec_nanos())))
}

fn wait_requested_kind(condition: &WaitCondition) -> EventKind {
    match condition {
        WaitCondition::Timer { .. } => EventKind::WorkflowStepWaiting,
        WaitCondition::Input { .. } | WaitCondition::Signal { .. } => {
            EventKind::WorkflowStepSuspended
        }
    }
}

fn wait_node_status(condition: &WaitCondition) -> NodeStatus {
    match condition {
        WaitCondition::Timer { .. } => NodeStatus::Waiting,
        WaitCondition::Input { .. } | WaitCondition::Signal { .. } => NodeStatus::Suspended,
    }
}

async fn consume_in_tx(
    tx: &mut WriteTxn<'_>,
    run: &mut Run,
    wait: &WaitRecord,
    payload: Value,
) -> Result<()> {
    if wait.status != WaitStatus::Pending
        || !matches!(
            run.status,
            RunStatus::Waiting
                | RunStatus::Running
                | RunStatus::Suspended
                | RunStatus::OutcomeUnknown
        )
        || tx.get_stop(&run.id).await?.is_some()
    {
        return Err(Error::Conflict("wait ticket cannot be consumed".into()));
    }
    if let WaitCondition::Timer { wake_at } = &wait.condition {
        let due = chrono::DateTime::parse_from_rfc3339(wake_at)
            .map_err(|_| Error::Conflict("invalid durable timer wait duration".into()))?;
        if due > chrono::Utc::now() {
            return Err(Error::Conflict("timer wait has not expired yet".into()));
        }
    }
    let node = tx
        .list_nodes(&run.id)
        .await?
        .into_iter()
        .find(|node| node.id == wait.node_instance_id)
        .ok_or_else(|| Error::Conflict("wait node does not exist".into()))?;
    if node.kind != NodeKind::Wait || node.status != wait_node_status(&wait.condition) {
        return Err(Error::Conflict("invalid wait node status".into()));
    }
    let payload = if matches!(wait.condition, WaitCondition::Timer { .. }) {
        node.input.clone()
    } else {
        payload
    };
    let changed =
        sqlx::query("UPDATE waits SET status=?,payload=?,resumed_at=? WHERE id=? AND status=?")
            .bind(encode(&WaitStatus::Resumed)?)
            .bind(encode(&payload)?)
            .bind(now())
            .bind(&wait.id)
            .bind(encode(&WaitStatus::Pending)?)
            .execute(tx.db())
            .await?;
    if changed.rows_affected() != 1 {
        return Err(Error::Conflict(
            "wait ticket has already been consumed".into(),
        ));
    }
    tx.transition_node(
        &node.id,
        node.revision,
        NodeStatus::Success,
        Some(payload),
        None,
    )
    .await?;
    if run.status != RunStatus::OutcomeUnknown {
        run.status = RunStatus::Running;
    }
    crate::runtime::project_run(tx.db(), run).await?;
    tx.append_event(
        run,
        EventKind::RuzaWaitResumed,
        json!({"wait_id":wait.id,"node_instance_id":node.id}),
    )
    .await?;
    Ok(())
}

pub(crate) async fn create_wait(
    tx: &mut WriteTxn<'_>,
    run: &mut Run,
    node: &NodeInstance,
    definition_ref: &DefinitionRef,
    condition: &WaitCondition,
    prompt: &str,
) -> Result<WaitRecord> {
    validate_condition(condition)?;
    if node.key.run_id != run.id
        || node.kind != NodeKind::Wait
        || node.status != NodeStatus::Pending
    {
        return Err(Error::Conflict("invalid wait node status".into()));
    }
    if tx.get_stop(&run.id).await?.is_some() {
        return Err(Error::Conflict(
            "run stop has already been requested".into(),
        ));
    }
    let existing = sqlx::query("SELECT * FROM waits WHERE node_instance_id=?")
        .bind(&node.id)
        .fetch_optional(tx.db())
        .await?;
    if let Some(row) = existing {
        let wait = from_row(&row)?;
        if wait.run_id != run.id
            || wait.definition_ref != *definition_ref
            || wait.condition != *condition
            || wait.prompt != prompt
        {
            return Err(Error::Conflict("wait ticket definition changed".into()));
        }
        return Ok(wait);
    }
    let mut wait = WaitRecord {
        id: typed_id(IdKind::Wait),
        run_id: run.id.clone(),
        node_instance_id: node.id.clone(),
        definition_ref: definition_ref.clone(),
        condition: condition.clone(),
        prompt: prompt.into(),
        status: WaitStatus::Pending,
        payload: None,
        created_at: now(),
        resumed_at: None,
    };
    let deadline = match condition {
        WaitCondition::Timer { wake_at } => Some(timer_deadline(wake_at)?),
        _ => None,
    };
    sqlx::query("INSERT INTO waits(id,run_id,node_instance_id,definition_ref,condition,prompt,status,payload,created_at,resumed_at,wake_at_s,wake_at_ns) VALUES(?,?,?,?,?,?,?,NULL,?,NULL,?,?)")
        .bind(&wait.id).bind(&wait.run_id).bind(&wait.node_instance_id).bind(encode(&wait.definition_ref)?).bind(encode(&wait.condition)?).bind(&wait.prompt).bind(encode(&wait.status)?).bind(&wait.created_at).bind(deadline.map(|d| d.0)).bind(deadline.map(|d| d.1)).execute(tx.db()).await?;
    tx.transition_node(
        &node.id,
        node.revision,
        wait_node_status(condition),
        None,
        None,
    )
    .await?;
    if run.status == RunStatus::Waiting {
        run.status = RunStatus::Running;
    }
    if matches!(condition, WaitCondition::Timer { .. }) {
        tx.mark_timer_dirty();
    }
    tx.append_event(run, wait_requested_kind(condition), json!({"wait":wait}))
        .await?;
    // Creation order is the durable `seq` of the wait-creation event; Signal FIFO orders by it.
    let created_seq = i64::try_from(run.last_seq)
        .map_err(|_| Error::Internal("event sequence number overflow".into()))?;
    sqlx::query("UPDATE waits SET created_seq=? WHERE id=?")
        .bind(created_seq)
        .bind(&wait.id)
        .execute(tx.db())
        .await?;
    if let WaitCondition::Signal { name, schema } = condition {
        drain_early_signals(tx, run, &mut wait, name, schema).await?;
    }
    Ok(wait)
}

/// Freezes the relative sleep deadline upon initial creation; never resets the timer when resuming an existing ticket.
pub(crate) async fn create_sleep_in_tx(
    tx: &mut WriteTxn<'_>,
    run: &mut Run,
    node: &NodeInstance,
    definition_ref: &DefinitionRef,
    duration_ms: u64,
) -> Result<WaitRecord> {
    if node.key.run_id != run.id || node.kind != NodeKind::Wait {
        return Err(Error::Conflict("invalid wait node status".into()));
    }
    if let Some(row) = sqlx::query("SELECT * FROM waits WHERE node_instance_id=?")
        .bind(&node.id)
        .fetch_optional(tx.db())
        .await?
    {
        let wait = from_row(&row)?;
        if wait.run_id != run.id
            || wait.definition_ref != *definition_ref
            || !matches!(wait.condition, WaitCondition::Timer { .. })
            || !wait.prompt.is_empty()
        {
            return Err(Error::Conflict("wait ticket definition changed".into()));
        }
        return Ok(wait);
    }
    let milliseconds = i64::try_from(duration_ms)
        .map_err(|_| Error::Invalid("sleep duration out of range".into()))?;
    let duration = chrono::TimeDelta::try_milliseconds(milliseconds)
        .ok_or_else(|| Error::Invalid("sleep duration out of range".into()))?;
    let deadline = chrono::Utc::now()
        .checked_add_signed(duration)
        .ok_or_else(|| Error::Invalid("sleep deadline out of range".into()))?;
    create_wait(
        tx,
        run,
        node,
        definition_ref,
        &WaitCondition::Timer {
            wake_at: deadline.to_rfc3339(),
        },
        "",
    )
    .await
}

async fn record_resume_request(
    tx: &mut WriteTxn<'_>,
    run_id: &crate::RunId,
    wait_id: &str,
    request: &ResumeRequest,
) -> Result<()> {
    sqlx::query("INSERT INTO resume_requests(run_id,request_id,wait_id,request) VALUES(?,?,?,?)")
        .bind(run_id)
        .bind(&request.request_id)
        .bind(wait_id)
        .bind(encode(request)?)
        .execute(tx.db())
        .await?;
    Ok(())
}

/// New Signal Waits match early-arriving signals in `seq` FIFO order: mismatched ones are marked rejected and skipped,
/// stopping after the first valid signal is consumed. Reads in batches and continues to the next batch if an entire batch is rejected.
async fn drain_early_signals(
    tx: &mut WriteTxn<'_>,
    run: &mut Run,
    wait: &mut WaitRecord,
    name: &str,
    schema: &Value,
) -> Result<()> {
    use crate::harness::signal::{
        SignalStatus, event_data, get_in_tx, pending_in_tx, set_status_in_tx,
    };
    let mut after = 0;
    loop {
        let batch = pending_in_tx(tx.db(), &run.id, name, after).await?;
        let Some(last) = batch.last() else {
            return Ok(());
        };
        after = last.seq;
        for signal in batch {
            if crate::schema::validate(schema, &signal.payload).is_err() {
                set_status_in_tx(
                    tx.db(),
                    &run.id,
                    &signal.signal_id,
                    SignalStatus::Rejected,
                    Some(&wait.id),
                    Some(&crate::ErrorBody {
                        code: ErrorCode::InvalidPayload,
                        message: "signal payload does not match wait condition".into(),
                    }),
                )
                .await?;
                let record = get_in_tx(tx.db(), &run.id, &signal.signal_id)
                    .await?
                    .ok_or_else(|| Error::Internal("signal does not exist".into()))?;
                tx.append_event(run, EventKind::RuzaSignalRejected, event_data(&record))
                    .await?;
                continue;
            }
            consume_in_tx(tx, run, wait, signal.payload.clone()).await?;
            set_status_in_tx(
                tx.db(),
                &run.id,
                &signal.signal_id,
                SignalStatus::Consumed,
                Some(&wait.id),
                None,
            )
            .await?;
            let record = get_in_tx(tx.db(), &run.id, &signal.signal_id)
                .await?
                .ok_or_else(|| Error::Internal("signal does not exist".into()))?;
            tx.append_event(run, EventKind::RuzaSignalConsumed, event_data(&record))
                .await?;
            wait.status = WaitStatus::Resumed;
            wait.payload = Some(signal.payload);
            wait.resumed_at = record.consumed_at.clone();
            return Ok(());
        }
    }
}

impl Runtime {
    /// Queries pending input wait tickets for a run.
    pub async fn waits(
        &self,
        run_id: &crate::RunId,
        pending_only: bool,
    ) -> Result<Vec<WaitRecord>> {
        self.get_run(run_id).await?;
        let rows = if pending_only {
            sqlx::query("SELECT * FROM waits WHERE run_id=? AND status=? ORDER BY created_seq")
                .bind(run_id)
                .bind(encode(&WaitStatus::Pending)?)
                .fetch_all(&self.inner.pool)
                .await?
        } else {
            sqlx::query("SELECT * FROM waits WHERE run_id=? ORDER BY rowid")
                .bind(run_id)
                .fetch_all(&self.inner.pool)
                .await?
        };
        rows.iter().map(from_row).collect()
    }

    /// Submits input by run and step; receipt, consumption result, and events commit in the same transaction.
    pub async fn resume(&self, run_id: &crate::RunId, request: ResumeRequest) -> Result<Run> {
        request.validate()?;
        let mut tx = self.write_tx().await?;
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        let mut run = tx.get_run(run_id).await?;
        if let Some(row) =
            sqlx::query("SELECT request FROM resume_requests WHERE run_id=? AND request_id=?")
                .bind(run_id)
                .bind(&request.request_id)
                .fetch_optional(tx.db())
                .await?
        {
            let saved: ResumeRequest = decode(row.get(0))?;
            return if saved == request {
                Ok(run)
            } else {
                Err(Error::Conflict(
                    "request_id already used for a different resume request".into(),
                ))
            };
        }
        let step = request.step.as_ref().map(encode).transpose()?;
        let instance_id = request.ruza_node_instance_id.as_deref();
        let rows = sqlx::query("SELECT w.* FROM waits w JOIN node_instances n ON n.id=w.node_instance_id AND n.run_id=w.run_id WHERE w.run_id=? AND json_extract(w.condition,'$.kind')='input' AND (? IS NULL OR n.id=?) AND (? IS NULL OR n.node_path=?) AND (w.status=? OR (? AND w.status=?)) ORDER BY w.created_seq,w.rowid")
            .bind(run_id)
            .bind(instance_id)
            .bind(instance_id)
            .bind(step.as_deref())
            .bind(step.as_deref())
            .bind(encode(&WaitStatus::Pending)?)
            .bind(instance_id.is_some())
            .bind(encode(&WaitStatus::Resumed)?)
            .fetch_all(tx.db())
            .await?;
        if rows.len() != 1 {
            return Err(Error::Conflict(if rows.is_empty() {
                "no matching input wait".into()
            } else {
                "multiple input waits exist; specify the exact node instance".into()
            }));
        }
        let wait = from_row(&rows[0])?;
        if wait.status == WaitStatus::Resumed {
            if wait.payload.as_ref() != Some(&request.resume_data) {
                return Err(Error::Conflict(
                    "wait ticket was already consumed by different input".into(),
                ));
            }
            record_resume_request(&mut tx, run_id, &wait.id, &request).await?;
            tx.commit().await?;
            return Ok(run);
        }
        if tx.get_stop(run_id).await?.is_some()
            || !matches!(
                run.status,
                RunStatus::Waiting
                    | RunStatus::Suspended
                    | RunStatus::Running
                    | RunStatus::OutcomeUnknown
            )
        {
            return Err(Error::Conflict("run is not in a resumable state".into()));
        }
        let WaitCondition::Input { schema } = &wait.condition else {
            return Err(Error::Invalid(
                "only input waits can be resumed through this interface".into(),
            ));
        };
        crate::schema::validate(schema, &request.resume_data)?;
        self.check_definition(&run).await?;
        let should_schedule = run.status != RunStatus::OutcomeUnknown;
        consume_in_tx(&mut tx, &mut run, &wait, request.resume_data.clone()).await?;
        record_resume_request(&mut tx, run_id, &wait.id, &request).await?;
        tx.commit().await?;
        #[cfg(feature = "test-hooks")]
        crate::runtime::test_commit_barrier().await?;
        if should_schedule {
            self.schedule(run.id.clone());
        }
        Ok(run)
    }
    /// Admits a durable signal; a single signal consumes at most the earliest wait with the same name, returning the record itself.
    pub async fn ruza_signal(
        &self,
        run_id: &crate::RunId,
        signal_id: &str,
        name: &str,
        payload: Value,
    ) -> Result<crate::harness::signal::SignalRecord> {
        let request = crate::harness::signal::SignalRequest {
            signal_id: signal_id.into(),
            name: name.into(),
            payload,
        };
        Ok(self.ruza_submit_signal(run_id, request).await?.record)
    }

    /// Admits a durable signal and indicates whether this was the initial admission.
    ///
    /// When a pending Wait with the same name exists, validates synchronously against the earliest Wait's schema: mismatches return
    /// [`Error::Invalid`] without consuming `signal_id`. Without a Wait, persists as pending for a future
    /// Wait to match in `seq` FIFO order. Same `signal_id` with identical record is idempotent; differing records conflict.
    pub async fn ruza_submit_signal(
        &self,
        run_id: &crate::RunId,
        request: crate::harness::signal::SignalRequest,
    ) -> Result<crate::harness::signal::SignalAck> {
        use crate::harness::signal::{
            SignalAck, SignalStatus, event_data, get_in_tx, insert_in_tx, set_status_in_tx,
        };
        let crate::harness::signal::SignalRequest {
            signal_id,
            name,
            payload,
        } = request;
        let mut tx = self.write_tx().await?;
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        let mut run = tx.get_run(run_id).await?;
        if name.trim().is_empty() || signal_id.is_empty() {
            return Err(Error::Invalid("signal ID and name cannot be empty".into()));
        }
        if let Some(existing) = get_in_tx(tx.db(), run_id, &signal_id).await? {
            if existing.name != name || existing.payload != payload {
                return Err(Error::Conflict(
                    "signal_id is already used for a different signal".into(),
                ));
            }
            return Ok(SignalAck {
                record: existing,
                created: false,
            });
        }
        if tx.get_stop(run_id).await?.is_some()
            || !matches!(
                run.status,
                RunStatus::Waiting
                    | RunStatus::Running
                    | RunStatus::Suspended
                    | RunStatus::OutcomeUnknown
            )
        {
            return Err(Error::Conflict("run cannot receive signals".into()));
        }
        let rows =
            sqlx::query("SELECT * FROM waits WHERE run_id=? AND status=? ORDER BY created_seq")
                .bind(run_id)
                .bind(encode(&WaitStatus::Pending)?)
                .fetch_all(tx.db())
                .await?;
        let mut matching = None;
        for row in rows {
            let wait = from_row(&row)?;
            if let WaitCondition::Signal {
                name: wait_name,
                schema,
            } = &wait.condition
                && *wait_name == name
            {
                crate::schema::validate(schema, &payload)?;
                matching = Some(wait);
                break;
            }
        }
        if matching.is_some() {
            self.check_definition(&run).await?;
        }
        let mut signal = insert_in_tx(tx.db(), run_id, &signal_id, &name, &payload).await?;
        tx.append_event(&mut run, EventKind::RuzaSignalAccepted, event_data(&signal))
            .await?;
        let should_schedule = matching.is_some() && run.status != RunStatus::OutcomeUnknown;
        if let Some(wait) = matching {
            consume_in_tx(&mut tx, &mut run, &wait, payload).await?;
            set_status_in_tx(
                tx.db(),
                run_id,
                &signal_id,
                SignalStatus::Consumed,
                Some(&wait.id),
                None,
            )
            .await?;
            signal = get_in_tx(tx.db(), run_id, &signal_id)
                .await?
                .ok_or_else(|| Error::Internal("signal does not exist".into()))?;
            tx.append_event(&mut run, EventKind::RuzaSignalConsumed, event_data(&signal))
                .await?;
        }
        tx.commit().await?;
        #[cfg(feature = "test-hooks")]
        if should_schedule {
            crate::runtime::test_commit_barrier().await?;
        }
        if should_schedule {
            self.schedule(run.id);
        }
        Ok(SignalAck {
            record: signal,
            created: true,
        })
    }

    /// Lists all signals for a run in admission order.
    pub async fn ruza_signals(
        &self,
        run_id: &crate::RunId,
    ) -> Result<Vec<crate::harness::signal::SignalRecord>> {
        self.get_run(run_id).await?;
        let mut db = self.inner.pool.acquire().await?;
        crate::harness::signal::list_in_tx(&mut db, run_id).await
    }

    /// Called by the durable timer scheduler; deadline, stop intent, and node state are all re-verified inside the transaction.
    pub(crate) async fn consume_timer(&self, wait_id: &str) -> Result<()> {
        let mut tx = self.write_tx().await?;
        if self.inner.shutdown.is_cancelled() {
            return Ok(());
        }
        let row = sqlx::query("SELECT * FROM waits WHERE id=?")
            .bind(wait_id)
            .fetch_optional(tx.db())
            .await?;
        let Some(row) = row else {
            return Ok(());
        };
        let wait = from_row(&row)?;
        let WaitCondition::Timer { wake_at } = &wait.condition else {
            return Ok(());
        };
        let due = chrono::DateTime::parse_from_rfc3339(wake_at)
            .map_err(|_| Error::Conflict("invalid durable timer wait duration".into()))?;
        if wait.status != WaitStatus::Pending
            || due > chrono::Utc::now()
            || tx.get_stop(&wait.run_id).await?.is_some()
        {
            return Ok(());
        }
        let mut run = tx.get_run(&wait.run_id).await?;
        if !matches!(
            run.status,
            RunStatus::Waiting
                | RunStatus::Running
                | RunStatus::Suspended
                | RunStatus::OutcomeUnknown
        ) {
            return Ok(());
        }
        self.check_definition(&run).await?;
        let should_schedule = run.status != RunStatus::OutcomeUnknown;
        consume_in_tx(&mut tx, &mut run, &wait, Value::Null).await?;
        tx.commit().await?;
        if should_schedule {
            self.schedule(run.id);
        }
        Ok(())
    }

    /// Reads the durable tool-level suspension record for a specific call, if any.
    pub async fn get_tool_suspension(
        &self,
        run_id: &crate::RunId,
        call_id: &crate::CallId,
    ) -> Result<Option<ToolSuspension>> {
        self.get_run(run_id).await?;
        let row = sqlx::query("SELECT ts.id,ts.run_id,ts.node_instance_id,ts.call_id,c.tool_id,ts.prompt,ts.resume_schema,ts.suspend_data,ts.status,ts.resume_payload,ts.created_at,ts.resumed_at FROM tool_suspensions ts JOIN calls c ON c.id=ts.call_id AND c.run_id=ts.run_id WHERE ts.run_id=? AND ts.call_id=?")
            .bind(run_id)
            .bind(call_id)
            .fetch_optional(&self.inner.pool)
            .await?;
        row.as_ref().map(tool_suspension_from_row).transpose()
    }

    /// Durably suspends an active tool call awaiting typed user input, or returns the resumed record on replay.
    pub async fn suspend_tool_call(
        &self,
        run_id: &crate::RunId,
        call_id: &crate::CallId,
        prompt: impl Into<String>,
        resume_schema: Value,
        suspend_data: Value,
    ) -> Result<ToolSuspension> {
        let prompt = prompt.into();
        if prompt.len() > 16 * 1024 {
            return Err(Error::Invalid(
                "tool suspension prompt cannot exceed 16 KiB".into(),
            ));
        }
        if serde_json::to_vec(&suspend_data)?.len() > 64 * 1024 {
            return Err(Error::Invalid(
                "tool suspension state cannot exceed 64 KiB".into(),
            ));
        }
        crate::schema::compile(&resume_schema)?;
        let mut tx = self.write_tx().await?;
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        if let Some(row) = sqlx::query("SELECT ts.id,ts.run_id,ts.node_instance_id,ts.call_id,c.tool_id,ts.prompt,ts.resume_schema,ts.suspend_data,ts.status,ts.resume_payload,ts.created_at,ts.resumed_at FROM tool_suspensions ts JOIN calls c ON c.id=ts.call_id AND c.run_id=ts.run_id WHERE ts.call_id=?")
            .bind(call_id)
            .fetch_optional(tx.db())
            .await?
        {
            let existing = tool_suspension_from_row(&row)?;
            if existing.run_id != run_id
                || existing.prompt != prompt
                || existing.resume_schema != resume_schema
                || existing.suspend_data != suspend_data
            {
                return Err(Error::Conflict("tool suspension definition changed".into()));
            }
            return Ok(existing);
        }
        if tx.get_stop(run_id).await?.is_some() {
            return Err(Error::Conflict(
                "run stop has already been requested".into(),
            ));
        }
        let mut run = tx.get_run(run_id).await?;
        if !matches!(
            run.status,
            RunStatus::Waiting
                | RunStatus::Running
                | RunStatus::Suspended
                | RunStatus::OutcomeUnknown
        ) {
            return Err(Error::Conflict("run cannot suspend tool calls".into()));
        }
        let call_row = sqlx::query("SELECT c.node_instance_id,c.tool_id,c.status,c.kind,c.current_attempt_id,n.kind,n.revision FROM calls c JOIN node_instances n ON n.id=c.node_instance_id AND n.run_id=c.run_id WHERE c.id=? AND c.run_id=?")
            .bind(call_id)
            .bind(run_id)
            .fetch_optional(tx.db())
            .await?
            .ok_or_else(|| Error::NotFound("tool call does not exist".into()))?;
        if crate::agent::CallKind::parse(call_row.get::<&str, _>(3))?
            != crate::agent::CallKind::Tool
        {
            return Err(Error::Conflict(
                "delegation call cannot use tool suspension".into(),
            ));
        }
        let call_status: String = call_row.get(2);
        if call_status != "started" {
            return Err(Error::Conflict("tool call is not currently running".into()));
        }
        let node_instance_id: String = call_row.get(0);
        let tool_id: String = call_row.get(1);
        let current_attempt_id: Option<String> = call_row.get(4);
        let node_kind: NodeKind = decode(call_row.get(5))?;
        let node_revision = u64::try_from(call_row.get::<i64, _>(6))
            .map_err(|_| Error::Internal("invalid node revision".into()))?;
        let suspension = ToolSuspension {
            id: typed_id(IdKind::Suspension),
            run_id: run_id.to_owned(),
            node_instance_id: node_instance_id.clone(),
            call_id: call_id.to_owned(),
            tool_id: tool_id.clone(),
            prompt,
            resume_schema,
            suspend_data,
            status: ToolSuspensionStatus::Pending,
            resume_payload: None,
            created_at: now(),
            resumed_at: None,
        };
        sqlx::query("INSERT INTO tool_suspensions(id,run_id,node_instance_id,call_id,prompt,resume_schema,suspend_data,status,resume_payload,created_at,resumed_at) VALUES (?,?,?,?,?,?,?,'pending',NULL,?,NULL)")
            .bind(&suspension.id)
            .bind(&suspension.run_id)
            .bind(&suspension.node_instance_id)
            .bind(&suspension.call_id)
            .bind(&suspension.prompt)
            .bind(encode(&suspension.resume_schema)?)
            .bind(encode(&suspension.suspend_data)?)
            .bind(&suspension.created_at)
            .execute(tx.db())
            .await?;
        let changed = sqlx::query("UPDATE calls SET status='pending',current_attempt_id=NULL WHERE id=? AND run_id=? AND status='started'")
            .bind(call_id)
            .bind(run_id)
            .execute(tx.db())
            .await?;
        if changed.rows_affected() != 1 {
            return Err(Error::Conflict("tool call was concurrently updated".into()));
        }
        if let Some(attempt_id) = &current_attempt_id {
            sqlx::query("UPDATE tool_attempts SET status='cancelled' WHERE call_id=? AND attempt_id=? AND status='started'")
                .bind(call_id)
                .bind(attempt_id)
                .execute(tx.db())
                .await?;
        }
        if node_kind == NodeKind::Agent {
            Runtime::reconcile_agent_scope(tx.transaction(), run_id, &node_instance_id).await?;
        } else {
            tx.transition_node(
                &node_instance_id,
                node_revision,
                NodeStatus::Suspended,
                None,
                None,
            )
            .await?;
        }
        let unknown: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM calls WHERE run_id=? AND status='unknown'")
                .bind(run_id)
                .fetch_one(tx.db())
                .await?;
        let running: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM node_instances WHERE run_id=? AND status=? AND kind IN (?,?)",
        )
        .bind(run_id)
        .bind(encode(&NodeStatus::Running)?)
        .bind(encode(&NodeKind::Agent)?)
        .bind(encode(&NodeKind::Tool)?)
        .fetch_one(tx.db())
        .await?;
        let next_status = if unknown > 0 {
            RunStatus::OutcomeUnknown
        } else if running > 0 {
            RunStatus::Running
        } else {
            RunStatus::Suspended
        };
        let status_changed = run.status != next_status;
        run.status = next_status;
        tx.append_event(
            &mut run,
            EventKind::WorkflowStepSuspended,
            json!({
                "suspension_id": suspension.id,
                "call_id": suspension.call_id,
                "node_instance_id": suspension.node_instance_id,
                "tool_id": suspension.tool_id,
                "prompt": suspension.prompt,
                "resume_schema": suspension.resume_schema,
                "suspend_data": suspension.suspend_data,
            }),
        )
        .await?;
        if status_changed || run.status == RunStatus::Suspended {
            let status = run.status.clone();
            tx.append_event(
                &mut run,
                EventKind::RuzaRunStatus,
                json!({"status": status, "output": null, "error": null}),
            )
            .await?;
        }
        tx.commit().await?;
        if let Some(attempt_id) = current_attempt_id {
            self.finish_tool_attempt(call_id, &attempt_id);
        }
        Ok(suspension)
    }

    /// Validates and consumes a pending tool-level suspension ticket, scheduling tool re-entry.
    pub async fn resume_tool_call(
        &self,
        run_id: &crate::RunId,
        call_id: &crate::CallId,
        request_id: &str,
        payload: Value,
    ) -> Result<Run> {
        if request_id.is_empty() || request_id.len() > 256 {
            return Err(Error::Invalid(
                "resume request ID must be 1 to 256 bytes".into(),
            ));
        }
        if serde_json::to_vec(&payload)?.len() > 64 * 1024 {
            return Err(Error::Invalid(
                "tool resume payload cannot exceed 64 KiB".into(),
            ));
        }
        let mut tx = self.write_tx().await?;
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        let mut run = tx.get_run(run_id).await?;
        let resumed_rows = sqlx::query(
            "SELECT call_id,resume_payload FROM tool_suspensions WHERE run_id=? AND resume_payload IS NOT NULL",
        )
        .bind(run_id)
        .fetch_all(tx.db())
        .await?;
        for row in resumed_rows {
            let saved_call_id: crate::CallId = row.get(0);
            let raw: String = row.get(1);
            let (saved_request_id, saved_payload) = decode_tool_resume_payload(&raw)?;
            if saved_request_id.as_deref() == Some(request_id) {
                return if saved_call_id == call_id && saved_payload == payload {
                    Ok(run)
                } else {
                    Err(Error::Conflict(
                        "request_id already used for a different tool resume request".into(),
                    ))
                };
            }
        }
        let row = sqlx::query("SELECT ts.id,ts.run_id,ts.node_instance_id,ts.call_id,c.tool_id,ts.prompt,ts.resume_schema,ts.suspend_data,ts.status,ts.resume_payload,ts.created_at,ts.resumed_at FROM tool_suspensions ts JOIN calls c ON c.id=ts.call_id AND c.run_id=ts.run_id WHERE ts.run_id=? AND ts.call_id=?")
            .bind(run_id)
            .bind(call_id)
            .fetch_optional(tx.db())
            .await?
            .ok_or_else(|| Error::NotFound("tool suspension does not exist".into()))?;
        let suspension = tool_suspension_from_row(&row)?;
        if suspension.status == ToolSuspensionStatus::Resumed {
            return Err(Error::Conflict(
                "tool suspension has already been resumed".into(),
            ));
        }
        if suspension.status != ToolSuspensionStatus::Pending
            || tx.get_stop(run_id).await?.is_some()
            || !matches!(
                run.status,
                RunStatus::Waiting
                    | RunStatus::Running
                    | RunStatus::Suspended
                    | RunStatus::OutcomeUnknown
            )
        {
            return Err(Error::Conflict(
                "run or tool call is not in a resumable state".into(),
            ));
        }
        crate::schema::validate(&suspension.resume_schema, &payload)?;
        self.check_definition(&run).await?;
        let resumed_at = now();
        let encoded_payload = encode_tool_resume_payload(request_id, &payload)?;
        let updated_suspension = sqlx::query("UPDATE tool_suspensions SET status='resumed',resume_payload=?,resumed_at=? WHERE id=? AND status='pending'")
            .bind(encoded_payload)
            .bind(&resumed_at)
            .bind(&suspension.id)
            .execute(tx.db())
            .await?;
        if updated_suspension.rows_affected() != 1 {
            return Err(Error::Conflict(
                "tool suspension has already been consumed".into(),
            ));
        }
        let updated_call = sqlx::query(
            "UPDATE calls SET status='approved' WHERE id=? AND run_id=? AND status='pending'",
        )
        .bind(call_id)
        .bind(run_id)
        .execute(tx.db())
        .await?;
        if updated_call.rows_affected() != 1 {
            return Err(Error::Conflict("tool call state changed".into()));
        }
        Runtime::sync_call_node(tx.transaction(), call_id, NodeStatus::Pending, None, None).await?;
        let should_schedule = run.status != RunStatus::OutcomeUnknown;
        if should_schedule {
            run.status = RunStatus::Running;
        }
        tx.append_event(
            &mut run,
            EventKind::RuzaWaitResumed,
            json!({
                "suspension_id": suspension.id,
                "call_id": call_id,
                "node_instance_id": suspension.node_instance_id,
            }),
        )
        .await?;
        if should_schedule {
            tx.append_event(
                &mut run,
                EventKind::RuzaRunStatus,
                json!({"status": "running", "output": null, "error": null}),
            )
            .await?;
        } else {
            crate::runtime::project_run(tx.db(), &mut run).await?;
            sqlx::query("UPDATE runs SET data=? WHERE id=?")
                .bind(encode(&run)?)
                .bind(&run.id)
                .execute(tx.db())
                .await?;
        }
        tx.commit().await?;
        #[cfg(feature = "test-hooks")]
        crate::runtime::test_commit_barrier().await?;
        if should_schedule {
            self.schedule(run.id.clone());
        }
        Ok(run)
    }
}

async fn cancel_rows(
    db: &mut sqlx::SqliteConnection,
    run_id: &crate::RunId,
) -> Result<Vec<String>> {
    // Quiesced scripts have no in-flight side effects and must never be dispatched after a stop.
    sqlx::query("UPDATE code_mode_calls SET status='rejected',error='run stopped before dispatch',updated_at=? WHERE run_id=? AND status IN ('pending','approved')")
        .bind(crate::runtime::now()).bind(run_id).execute(&mut *db).await?;
    sqlx::query("UPDATE tool_attempts SET status='cancelled' WHERE status='started' AND call_id IN (SELECT id FROM calls WHERE run_id=? AND status IN ('script_waiting','script_ready'))")
        .bind(run_id).execute(&mut *db).await?;
    sqlx::query("UPDATE calls SET status='cancelled' WHERE run_id=? AND status IN ('script_waiting','script_ready')")
        .bind(run_id).execute(&mut *db).await?;
    let rows = sqlx::query(
        "SELECT id,node_instance_id,condition FROM waits WHERE run_id=? AND status=? ORDER BY rowid",
    )
    .bind(run_id)
    .bind(encode(&WaitStatus::Pending)?)
    .fetch_all(&mut *db)
    .await?;
    let mut ids = Vec::new();
    for row in rows {
        let wait_id: String = row.get(0);
        let node_id: String = row.get(1);
        let condition: WaitCondition = decode(row.get(2))?;
        sqlx::query("UPDATE waits SET status=? WHERE id=? AND status=?")
            .bind(encode(&WaitStatus::Cancelled)?)
            .bind(&wait_id)
            .bind(encode(&WaitStatus::Pending)?)
            .execute(&mut *db)
            .await?;
        let updated = sqlx::query("UPDATE node_instances SET status=?,revision=revision+1,updated_at=? WHERE id=? AND run_id=? AND status=?")
            .bind(encode(&NodeStatus::Canceled)?).bind(now()).bind(&node_id).bind(run_id).bind(encode(&wait_node_status(&condition))?).execute(&mut *db).await?;
        if updated.rows_affected() != 1 {
            return Err(Error::Conflict("invalid wait node status".into()));
        }
        ids.push(wait_id);
    }
    let tool_rows = sqlx::query(
        "SELECT ts.id,ts.node_instance_id,ts.call_id,n.kind FROM tool_suspensions ts JOIN node_instances n ON n.id=ts.node_instance_id AND n.run_id=ts.run_id WHERE ts.run_id=? AND ts.status='pending' ORDER BY ts.rowid",
    )
    .bind(run_id)
    .fetch_all(&mut *db)
    .await?;
    for row in tool_rows {
        let suspension_id: String = row.get(0);
        let node_id: String = row.get(1);
        let call_id: crate::CallId = row.get(2);
        let node_kind: NodeKind = decode(row.get(3))?;
        sqlx::query(
            "UPDATE tool_suspensions SET status='cancelled' WHERE id=? AND status='pending'",
        )
        .bind(&suspension_id)
        .execute(&mut *db)
        .await?;
        sqlx::query(
            "UPDATE calls SET status='cancelled' WHERE id=? AND run_id=? AND status='pending'",
        )
        .bind(&call_id)
        .bind(run_id)
        .execute(&mut *db)
        .await?;
        if node_kind == NodeKind::Tool {
            sqlx::query("UPDATE node_instances SET status=?,revision=revision+1,updated_at=? WHERE id=? AND run_id=? AND status=?")
                .bind(encode(&NodeStatus::Canceled)?)
                .bind(now())
                .bind(&node_id)
                .bind(run_id)
                .bind(encode(&NodeStatus::Suspended)?)
                .execute(&mut *db)
                .await?;
        }
        ids.push(suspension_id);
    }
    Ok(ids)
}

pub(crate) async fn cancel_pending(tx: &mut WriteTxn<'_>, run: &mut Run) -> Result<()> {
    for signal in crate::harness::signal::cancel_in_tx(tx.db(), &run.id).await? {
        tx.append_event(
            run,
            EventKind::RuzaSignalCanceled,
            crate::harness::signal::event_data(&signal),
        )
        .await?;
    }
    for wait_id in cancel_rows(tx.db(), &run.id).await? {
        tx.append_event(run, EventKind::RuzaWaitCanceled, json!({"wait_id":wait_id}))
            .await?;
    }
    Ok(())
}

pub(crate) async fn cancel_pending_raw(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    run: &mut Run,
) -> Result<()> {
    for signal in crate::harness::signal::cancel_in_tx(tx, &run.id).await? {
        Runtime::save(
            tx,
            run,
            EventKind::RuzaSignalCanceled,
            crate::harness::signal::event_data(&signal),
        )
        .await?;
    }
    for wait_id in cancel_rows(tx, &run.id).await? {
        Runtime::save(
            tx,
            run,
            EventKind::RuzaWaitCanceled,
            json!({"wait_id":wait_id}),
        )
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod resume_request_tests {
    use super::*;

    #[test]
    fn wait_condition_selects_event_kind_before_encoding() {
        assert_eq!(
            wait_requested_kind(&WaitCondition::Timer {
                wake_at: "2026-11-08T00:00:00Z".into(),
            }),
            EventKind::WorkflowStepWaiting
        );
        assert_eq!(
            wait_requested_kind(&WaitCondition::Input { schema: json!({}) }),
            EventKind::WorkflowStepSuspended
        );
        assert_eq!(
            wait_requested_kind(&WaitCondition::Signal {
                name: "ready".into(),
                schema: json!({}),
            }),
            EventKind::WorkflowStepSuspended
        );
    }

    #[test]
    fn request_roundtrip_preserves_exact_selectors_and_data() {
        let request = ResumeRequest::from_data("retry", json!({"answer": [true, null]}))
            .unwrap()
            .with_step(["root", "loop", "input"])
            .with_node_instance_id("node_iteration_2");
        let restored: ResumeRequest = serde_json::from_str(&encode(&request).unwrap()).unwrap();
        assert_eq!(request, restored);
        assert_eq!(
            restored.step,
            Some(vec!["root".into(), "loop".into(), "input".into()])
        );
        let omitted: ResumeRequest = serde_json::from_value(json!({
            "request_id": "no-selector", "resume_data": null
        }))
        .unwrap();
        assert_eq!(omitted, ResumeRequest::new("no-selector", Value::Null));
        assert!(
            serde_json::from_value::<ResumeRequest>(json!({
                "request_id": "unknown", "resume_data": null, "payload": true
            }))
            .is_err()
        );
    }

    #[test]
    fn limits_count_utf8_identifier_and_compact_json_bytes() {
        assert!(ResumeRequest::new("", Value::Null).validate().is_err());
        assert!(
            ResumeRequest::new("界".repeat(85), Value::Null)
                .validate()
                .is_ok()
        );
        assert!(
            ResumeRequest::new("界".repeat(86), Value::Null)
                .validate()
                .is_err()
        );
        assert!(
            ResumeRequest::new("a".repeat(256), Value::Null)
                .validate()
                .is_ok()
        );
        assert!(
            ResumeRequest::new("a".repeat(257), Value::Null)
                .validate()
                .is_err()
        );
        assert!(
            ResumeRequest::new("fit", json!("a".repeat(16 * 1024 - 2)))
                .validate()
                .is_ok()
        );
        assert!(
            ResumeRequest::new("over", json!("a".repeat(16 * 1024 - 1)))
                .validate()
                .is_err()
        );
    }

    #[test]
    fn tool_input_suspension_wire_shape_and_resume_envelope_roundtrip() {
        let suspension = Suspension {
            node_instance_id: "nod_1".into(),
            node_path: vec!["root".into()],
            iteration_path: vec![],
            reason: SuspensionReason::ToolInput {
                suspension_id: "sus_1".into(),
                call_id: "cal_1".into(),
                tool_id: "deploy".into(),
                prompt: "Confirm target".into(),
                resume_schema: json!({"type": "object", "properties": {"confirmed": {"type": "boolean"}}}),
                suspend_data: json!({"stage": "precheck"}),
            },
        };
        let encoded = serde_json::to_value(&suspension).unwrap();
        assert_eq!(encoded["kind"], "tool_input");
        assert_eq!(encoded["suspension_id"], "sus_1");
        assert_eq!(encoded["call_id"], "cal_1");
        assert_eq!(encoded["tool_id"], "deploy");
        assert_eq!(encoded["suspend_data"], json!({"stage": "precheck"}));
        let decoded: Suspension = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, suspension);

        for payload in [
            Value::Null,
            json!(true),
            json!({"request_id": "nested", "payload": [1, 2]}),
        ] {
            let raw = encode_tool_resume_payload("req-42", &payload).unwrap();
            let (req_id, restored) = decode_tool_resume_payload(&raw).unwrap();
            assert_eq!(req_id.as_deref(), Some("req-42"));
            assert_eq!(restored, payload);
        }
    }

    #[tokio::test]
    async fn tool_level_suspend_and_resume_survive_reopen_with_idempotent_receipt() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tool-suspend.sqlite");
        let slot: std::sync::Arc<std::sync::Mutex<Option<Runtime>>> =
            std::sync::Arc::new(std::sync::Mutex::new(None));

        let build_registry = |handle: std::sync::Arc<std::sync::Mutex<Option<Runtime>>>| {
            let mut registry = crate::Registry::new();
            registry
                .register_dynamic_tool(
                    crate::ToolDefinition {
                        id: "otp_gate".into(),
                        version: "1".into(),
                        description: "Requires OTP confirmation".into(),
                        title: None,
                        request_context_schema: None,
                        input_schema: json!({"type": "object", "properties": {"action": {"type": "string"}}, "required": ["action"]}),
                        output_schema: json!({"type": "object", "properties": {"action": {"type": "string"}, "code": {"type": "string"}}, "required": ["action", "code"]}),
                        require_approval: false,
                        read_only: false,
                        strict: false,
                    },
                    move |ctx, input| {
                        let handle = handle.clone();
                        async move {
                            let rt = handle
                                .lock()
                                .unwrap()
                                .clone()
                                .ok_or_else(|| Error::Internal("missing runtime handle".into()))?;
                            let ticket = rt
                                .suspend_tool_call(
                                    ctx.run_id(),
                                    ctx.tool_call_id(),
                                    "Enter OTP code",
                                    json!({"type": "object", "properties": {"code": {"type": "string"}}, "required": ["code"]}),
                                    json!({"step": 1}),
                                )
                                .await?;
                            let Some(resumed) = ticket.resume_payload else {
                                return Ok(json!({"action": "", "code": ""}));
                            };
                            Ok(json!({
                                "action": input["action"],
                                "code": resumed["code"],
                            }))
                        }
                    },
                )
                .unwrap();
            registry
        };

        let runtime = Runtime::open(&path, build_registry(slot.clone()))
            .await
            .unwrap();
        *slot.lock().unwrap() = Some(runtime.clone());
        let thread = runtime.create_thread(None, None).await.unwrap();
        let suspended = runtime
            .invoke_tool(
                "invoke-suspend",
                &thread.id,
                "otp_gate",
                json!({"action": "deploy"}),
            )
            .await
            .unwrap();
        assert_eq!(suspended.status, RunStatus::Suspended);
        let payload = suspended.suspend_payload.as_ref().unwrap();
        assert_eq!(payload.suspensions.len(), 1);
        let call_id = match &payload.suspensions[0].reason {
            SuspensionReason::ToolInput {
                call_id,
                tool_id,
                prompt,
                suspend_data,
                ..
            } => {
                assert_eq!(tool_id, "otp_gate");
                assert_eq!(prompt, "Enter OTP code");
                assert_eq!(suspend_data, &json!({"step": 1}));
                call_id.clone()
            }
            other => panic!("unexpected suspension reason: {other:?}"),
        };
        assert!(
            runtime
                .resume_tool_call(&suspended.id, &call_id, "bad-schema", json!({"code": 123}))
                .await
                .is_err()
        );
        runtime
            .shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
        *slot.lock().unwrap() = None;
        drop(runtime);
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }

        let slot2: std::sync::Arc<std::sync::Mutex<Option<Runtime>>> =
            std::sync::Arc::new(std::sync::Mutex::new(None));
        let runtime = Runtime::open(&path, build_registry(slot2.clone()))
            .await
            .unwrap();
        *slot2.lock().unwrap() = Some(runtime.clone());
        let resumed = runtime
            .resume_tool_call(
                &suspended.id,
                &call_id,
                "resume-1",
                json!({"code": "999999"}),
            )
            .await
            .unwrap();
        let replay = runtime
            .resume_tool_call(
                &suspended.id,
                &call_id,
                "resume-1",
                json!({"code": "999999"}),
            )
            .await
            .unwrap();
        assert_eq!(resumed.id, replay.id);
        assert!(matches!(
            runtime
                .resume_tool_call(
                    &suspended.id,
                    &call_id,
                    "resume-1",
                    json!({"code": "000000"})
                )
                .await,
            Err(Error::Conflict(_))
        ));
        let done = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                let current = runtime.get_run(&suspended.id).await.unwrap();
                if current.status == RunStatus::Success {
                    break current;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            done.output,
            Some(json!({"action": "deploy", "code": "999999"}))
        );
        runtime
            .shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
        *slot2.lock().unwrap() = None;
    }
}
