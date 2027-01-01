//! Ruza provides a durable runtime for agents and workflows embedded in Rust applications: register typed
//! tools, agents and workflows, then use the same runtime to read events, handle approvals, and reconcile unknown
//! outcomes. Every state change commits to SQLite before it is published, so a restarted process continues from
//! the last commit.
//!
//! | Capability | Where to start |
//! |---|---|
//! | Threads, runs, events, approvals, recovery | [`Runtime`], [`Registry`], [`StartRun`], [`Resolution`] |
//! | Tools, including tools that pause for input | [`Registry::register_tool`], [`Registry::register_async_tool`], [`suspension`] |
//! | Agents, models, structured output, review | [`AgentDefinition`], [`AgentModel`], [`processors`] |
//! | Workflows | [`Workflow`], [`WorkflowNode`], [`TypedChain`], [`WorkflowState`] |
//! | Token budgets, conversation compaction | [`context`], [`ContextBudget`], [`memory::ConversationCompactionConfig`] |
//! | Built-in input and output processors | [`processors::builtin`] |
//! | Input moderation | [`InputModeration`], [`processors::ProcessorRegistry::register_input_review`] |
//! | Tool search for large tool sets | [`ToolSearch`], [`tool_search`] |
//! | Thread titles | [`memory::ThreadTitleConfig`] |
//! | Working memory, observation notes, recall | [`memory`] |
//! | Document indexing and hybrid search | [`retrieval`] |
//! | Schedules, tasks, thread inbox, background work | [`harness`] |
//! | Datasets, experiments, scorers | [`eval`] |
//! | Delegation to child agents | [`delegation`]; `network` (feature `iroh`) for other machines |
//! | MCP client and server | `mcp` (feature `mcp`) |
//! | JavaScript Code Mode | [`code_mode`] (feature `code-mode`) |
//! | WebAssembly plugin tools | `wasm_tools` (feature `wasm`) |
//! | Run traces | [`observability`] (OpenTelemetry export with feature `otel`) |
//! | Token usage and cost | [`Runtime::get_run_usage`] |
//! | Reuse of replies to identical requests | [`ResponseCache`] |
//!
//! The repository README has a guide to each capability, and the crate's `examples/` directory has an
//! offline, runnable example for most of them.
//!
//! The following example creates a temporary SQLite workspace, runs a tool requiring approval, and waits for the result:
//!
//! ```
//! use std::time::Duration;
//! use ruza::{Registry, RunStatus, Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode};
//! use schemars::JsonSchema;
//! use serde::{Deserialize, Serialize};
//! use serde_json::json;
//!
//! #[derive(Deserialize, JsonSchema)]
//! struct Input { text: String }
//! #[derive(Serialize, JsonSchema)]
//! struct Output { text: String }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let dir = tempfile::tempdir()?;
//!     let mut registry = Registry::new();
//!     registry.register_tool::<Input, Output, _>("upper", "1", true, |_, input| {
//!         Ok(Output { text: input.text.to_uppercase() })
//!     })?;
//!     registry.register_workflow(Workflow {
//!         id: "example".into(), version: "1".into(), state: None,
//!         root: WorkflowNode::Sequence { id: "root".into(), steps: vec![WorkflowNode::tool("upper-step", "upper")] },
//!     })?;
//!     let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry).await?;
//!     let thread = runtime.create_thread(None, None).await?;
//!     let mut notifications = runtime.subscribe();
//!     let run = runtime.start(StartRun {
//!         request_id: "example-request".into(), thread_id: thread.id,
//!         target: Target { kind: TargetKind::Workflow, id: "example".into(), version: None },
//!         input: json!({"text": "hello"}), retrieval_refs: vec![], context_window: Default::default(), request_context: json!({}),
//!     }).await?;
//!     let output = tokio::time::timeout(Duration::from_secs(5), async {
//!         loop {
//!             let current = runtime.get_run(&run.id).await?;
//!             match current.status {
//!                 RunStatus::Suspended => {
//!                     runtime.approve_tool_call(&current.id, &current.pending_approvals[0].call_id).await?;
//!                 }
//!                 RunStatus::Success => break Ok::<_, ruza::Error>(current.output),
//!                 RunStatus::Failed | RunStatus::Canceled | RunStatus::OutcomeUnknown => {
//!                     return Err(ruza::Error::Conflict("example run did not complete".into()));
//!                 }
//!                 _ => { let _ = notifications.recv().await; }
//!             }
//!         }
//!     }).await??;
//!     assert_eq!(output, Some(json!({"text": "HELLO"})));
//!     runtime.shutdown(Duration::from_secs(5)).await?;
//!     Ok(())
//! }
//! ```
//!
//! Approvals use the persisted raw arguments and definition version; resubmitting the same decision returns the existing result.
//! When an external tool has started but its outcome is unconfirmed, the run enters [`RunStatus::OutcomeUnknown`];
//! you must verify external effects and call [`Runtime::resolve`] rather than assuming the tool did not execute.
//! Errors returned by a tool may also occur after side effects, so they are conservatively treated as outcome-unknown as well.
//!
//! Clones of [`Runtime`] share running tasks and the workspace lock. Calling [`Runtime::shutdown`] stops accepting
//! new runs and waits for active tasks to exit; it does not itself release locks still held by clones. Only after all clones are dropped
//! and active tasks exit can the workspace be reopened; a timeout does not mean external effects were rolled back.

#![cfg_attr(docsrs, feature(doc_cfg))]
mod agent;
pub use agent::input_review::InputModeration;
pub use agent::response_cache::ResponseCache;
pub use agent::selection::AgentSelection;
pub mod channels;
pub mod code_mode;
pub mod config;
pub mod context;
mod definitions;
pub mod delegation;
mod deletion;
mod digest;
pub mod error_codes;
pub mod eval;
mod events;
mod generation;
pub mod harness;
mod ids;
#[cfg(feature = "mcp")]
pub mod mcp;
pub mod memory;
mod migration;
#[cfg(feature = "iroh")]
pub mod network;
mod notify;
pub mod observability;
pub mod options;
pub mod processors;
pub mod progress;
mod queues;
mod registry;
pub mod retrieval;
mod run_query;
mod runtime;
mod schema;
pub mod suspension;
pub mod tool_search;
mod transfer;
mod usage;
#[cfg(feature = "wasm")]
pub mod wasm_tools;
pub mod workflow;
mod workspace_files;

pub use agent::{
    AgentDefinition, AgentModel, LanguageModel, MAX_AGENT_STEPS, MAX_CONCURRENT_TOOLS,
    ModelRouterConfig, ScriptedToolCall, ScriptedTurn,
};
pub use config::{
    AgentConfig, AgentDraft, AgentPreview, AgentPreviewRequest, ModelRef, ModelSource,
    PublishedAgentConfig,
};
pub use context::{ContextBudget, count_tokens};
pub use delegation::MAX_CONCURRENT_LOCAL_CHILDREN;
pub use error_codes::{CustomErrorCode, ErrorCode};
pub use events::EventKind;
pub use ids::{CallId, RunId, ThreadId};
pub use memory::{MemoryUpdateInput, MemoryUpdateOutput, WorkingMemoryTarget};
pub use notify::RunWatch;
pub use options::{BudgetSpec, ModelSettings, ModelTimeoutSettings, StructuredOutput};
pub use processors::{
    InputReviewDecision, OutputStepContext, OutputStepDecision, OutputStepResponse,
    OutputStepToolCall,
};
pub use registry::{Catalog, CatalogDefinition, Registry, ToolContext, ToolDefinition};
pub use run_query::{RunFilter, RunPage};
pub use runtime::{BudgetUsage, MAX_AGENT_INPUT_BYTES, Runtime};
/// The schema derive used by typed tools and workflow steps; derive with this version.
pub use schemars;
pub use suspension::{
    ResumeRequest, SuspendPayload, Suspension, SuspensionReason, ToolSuspension,
    ToolSuspensionStatus,
};
pub use tool_search::ToolSearch;
pub use transfer::{ExportedRun, ThreadExport};
pub use usage::{ModelUsage, RunUsage, RunUsageEntry, UsageTotals};
pub use workflow::{RetryPolicy, TypedChain, TypedStep, Workflow, WorkflowNode};
pub use workflow::{StepContext, WorkflowState, WorkflowStateDefinition};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Unified result type for SDK operations.
pub type Result<T> = std::result::Result<T, Error>;

/// Error categories for callers to map protocol responses; whether tool side effects occurred cannot be inferred from error text.
///
/// Match on the typed variants (or on [`Error::code`]) rather than on message text; messages are
/// for people and may change.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Node admission quota is temporarily full; callers should keep the original request and retry later.
    #[error("node admission quota is temporarily full")]
    DelegationBusy,
    /// Requested resource does not exist.
    #[error("{0}")]
    NotFound(String),
    /// Arguments or schema did not meet requirements.
    #[error("{0}")]
    Invalid(String),
    /// Conflict in run state, definition version, or idempotent request.
    #[error("{0}")]
    Conflict(String),
    /// The caller is known but may not do this.
    #[error("{0}")]
    Forbidden(String),
    /// Storage or other internal operation failed.
    #[error("{0}")]
    Internal(String),
    /// Safety classification returned by the model provider; messages never include raw upstream responses.
    #[error("{message}")]
    Provider {
        code: ErrorCode,
        message: &'static str,
    },
    /// Processor actively rejected the call; identity is bound by the processor registry, and errors never carry private input.
    #[error("processor aborted")]
    ProcessorAbort { processor_id: String },
    /// Failure explicitly confirmed by the tool author to have produced no unknown external effects.
    /// The model reads the message and the run goes on; any other error from a tool leaves its
    /// outcome unknown and stops the run until someone settles it. See [`Error::tool_failure`].
    #[error("{message}")]
    KnownToolFailure {
        code: ErrorCode,
        message: String,
        retryable: bool,
    },
    /// The admitted history or a model request does not fit the context budget, even after
    /// eliding and leaving out everything that may be removed.
    #[error("context_budget_exceeded")]
    ContextBudgetExceeded,
    /// Another run is active on this thread; runs on one thread are admitted one at a time.
    #[error("thread already has an active run")]
    ThreadBusy,
    /// The runtime is shutting down and accepts no new work.
    #[error("runtime is shutting down")]
    ShuttingDown,
}
impl Error {
    /// A failure for the model to read and act on, returned by a tool that knows it changed nothing
    /// or how things stand now: `Err(Error::tool_failure("no order with this number"))`. Use
    /// [`Error::KnownToolFailure`] to choose the code or to mark the failure retryable.
    pub fn tool_failure(message: impl Into<String>) -> Self {
        Self::KnownToolFailure {
            code: ErrorCode::ToolFailure,
            message: message.into(),
            retryable: false,
        }
    }

    /// Stable machine-readable code for this error, as used on the wire.
    pub fn code(&self) -> ErrorCode {
        match self {
            Self::DelegationBusy => ErrorCode::custom("delegation_busy"),
            Self::NotFound(_) => ErrorCode::NotFound,
            Self::Invalid(_) => ErrorCode::Invalid,
            Self::Conflict(_) => ErrorCode::Conflict,
            Self::Forbidden(_) => ErrorCode::Forbidden,
            Self::Internal(_) => ErrorCode::Internal,
            Self::Provider { code, .. } | Self::KnownToolFailure { code, .. } => code.clone(),
            Self::ProcessorAbort { .. } => ErrorCode::ProcessorAborted,
            Self::ContextBudgetExceeded => ErrorCode::ContextBudgetExceeded,
            Self::ThreadBusy => ErrorCode::ThreadBusy,
            Self::ShuttingDown => ErrorCode::ShuttingDown,
        }
    }

    /// Safe public explanation for an active rejection; ordinary errors and panics are not tripwires.
    pub fn processor_abort_body(&self) -> Option<ErrorBody> {
        match self {
            Self::ProcessorAbort { processor_id } => Some(ErrorBody {
                code: ErrorCode::ProcessorAborted,
                message: format!("processor {processor_id} aborted"),
            }),
            _ => None,
        }
    }
}
impl From<sqlx::Error> for Error {
    /// Raw storage errors go to logs only and never enter `Run.error`, events, or HTTP responses.
    fn from(e: sqlx::Error) -> Self {
        tracing::warn!(error = %e, "storage operation failed");
        Self::Internal("storage operation failed".into())
    }
}
impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Self::Internal(e.to_string())
    }
}
impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Internal(e.to_string())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TargetKind {
    Agent,
    Workflow,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Target {
    pub kind: TargetKind,
    pub id: String,
    #[serde(default)]
    pub version: Option<String>,
}
impl Target {
    pub fn new(kind: TargetKind, id: impl Into<String>) -> Self {
        Self {
            kind,
            id: id.into(),
            version: None,
        }
    }
    pub fn with_version(mut self, version: impl Into<String>) -> Self {
        self.version = Some(version.into());
        self
    }
}
fn default_request_context() -> Value {
    serde_json::json!({})
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct StartRun {
    pub request_id: String,
    pub thread_id: ThreadId,
    pub target: Target,
    pub input: Value,
    #[serde(default)]
    pub retrieval_refs: Vec<crate::retrieval::RetrievalRef>,
    #[serde(default)]
    pub context_window: crate::memory::ContextWindow,
    #[serde(default = "default_request_context")]
    pub request_context: Value,
}
impl StartRun {
    pub fn new(
        request_id: impl Into<String>,
        thread_id: impl Into<ThreadId>,
        target: Target,
        input: Value,
    ) -> Self {
        Self {
            request_id: request_id.into(),
            thread_id: thread_id.into(),
            target,
            input,
            retrieval_refs: Vec::new(),
            context_window: Default::default(),
            request_context: default_request_context(),
        }
    }
    pub fn with_retrieval_refs(mut self, refs: Vec<crate::retrieval::RetrievalRef>) -> Self {
        self.retrieval_refs = refs;
        self
    }
    /// Sets private request context passed only to host processors.
    pub fn with_request_context(mut self, context: Value) -> Self {
        self.request_context = context;
        self
    }
    pub fn with_context_window(mut self, window: crate::memory::ContextWindow) -> Self {
        self.context_window = window;
        self
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunStatus {
    #[serde(alias = "queued")]
    Waiting,
    Running,
    #[serde(alias = "waiting_approval")]
    Suspended,
    OutcomeUnknown,
    #[serde(alias = "completed")]
    Success,
    Failed,
    #[serde(alias = "cancelled")]
    Canceled,
    Tripwire,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ErrorBody {
    pub code: ErrorCode,
    pub message: String,
}
/// True model finish reason or agent human-in-the-loop boundary; unknown values are not assumed to be natural completion.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum FinishReason {
    Stop,
    Length,
    ToolCalls,
    ContentFilter,
    Unknown,
    Suspended,
    Tripwire,
    Error,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct UnknownToolCall {
    pub call_id: CallId,
    pub tool_id: String,
    pub definition_version: String,
    pub input: Value,
    #[serde(default = "default_unknown_call_kind")]
    pub kind: String,
}

fn default_unknown_call_kind() -> String {
    "tool".into()
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Run {
    pub id: RunId,
    pub thread_id: ThreadId,
    pub target: Target,
    pub status: RunStatus,
    pub last_seq: u64,
    pub input: Value,
    pub output: Option<Value>,
    pub error: Option<ErrorBody>,
    pub pending_approvals: Vec<Approval>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unknown_calls: Vec<UnknownToolCall>,
    #[serde(default)]
    pub finish_reason: Option<FinishReason>,
    #[serde(default)]
    pub suspended: Vec<Vec<String>>,
    #[serde(default)]
    pub suspend_payload: Option<SuspendPayload>,
    pub created_at: String,
    pub updated_at: String,
}
impl Run {
    /// Returns the JSON result of a completed run; persisted `null` is preserved as JSON `null`.
    pub fn completed_output(&self) -> Option<Value> {
        (self.status == RunStatus::Success).then(|| self.output.clone().unwrap_or(Value::Null))
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Event {
    /// Globally unique event ID: `evt_<run_id>_<seq>`.
    pub id: String,
    pub run_id: RunId,
    /// Monotonically increasing per-run cursor; resume reading after `seq` following a disconnect.
    pub seq: u64,
    pub created_at: String,
    /// Stream chunk type code (e.g. `text-delta`, `tool-call`); Ruza extensions start with `ruza-`.
    #[serde(rename = "type")]
    pub event_type: String,
    /// Event origin: `AGENT`, `WORKFLOW`, `USER`, `SYSTEM`.
    pub from: String,
    pub payload: Value,
}
impl Event {
    /// Recognizes registered event kinds; unknown legacy codes remain preserved verbatim in `event_type`.
    pub fn kind(&self) -> Option<EventKind> {
        EventKind::parse(&self.event_type)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EventPage {
    pub events: Vec<Event>,
    pub next_seq: u64,
    pub has_more: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Message {
    pub id: String,
    pub thread_id: ThreadId,
    pub run_id: RunId,
    pub role: String,
    pub content: Value,
    pub created_at: String,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Thread {
    pub id: ThreadId,
    pub title: String,
    /// Archiving changes catalog visibility only; it does not stop runs or delete recovery ledgers.
    #[serde(default)]
    pub archived: bool,
    pub resource_id: String,
    pub created_at: String,
    pub updated_at: String,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Approval {
    pub id: String,
    pub run_id: RunId,
    pub call_id: CallId,
    pub tool_id: String,
    pub input: Value,
    pub definition_version: String,
    pub status: ApprovalStatus,
    /// Public, model-visible rejection reason, capped at 4096 UTF-8 bytes.
    #[serde(default)]
    pub reason: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ApprovalStatus {
    Pending,
    Approved,
    Rejected,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Decision {
    Approve,
    Reject,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "resolution", rename_all = "snake_case")]
pub enum Resolution {
    Completed { output: Value },
    Failed { error: ErrorBody },
}

/// Performs deterministic equality scoring on run results.
pub fn score_exact(output: &Value, expected: &Value) -> f64 {
    if output == expected { 1.0 } else { 0.0 }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Score {
    pub scorer_id: String,
    pub value: f64,
    pub reason: String,
}

/// Kind of an immutable definition.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum DefinitionKind {
    Tool,
    Agent,
    Workflow,
    Scorer,
}
/// Stable versioned reference to a registered definition.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct DefinitionRef {
    pub kind: DefinitionKind,
    pub id: String,
    pub version: String,
}
/// Unique identity of a workflow node across runs and nested loops.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct NodeKey {
    pub run_id: RunId,
    pub node_path: Vec<String>,
    pub iteration_path: Vec<u32>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum NodeKind {
    Delegate,
    Map,
    ForEach,
    Wait,
    Tool,
    Agent,
    Sequence,
    Branch,
    #[serde(rename = "dountil", alias = "repeat")]
    DoUntil,
    #[serde(rename = "dowhile")]
    DoWhile,
    While,
    Parallel,
    Workflow,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum NodeStatus {
    Pending,
    Running,
    Waiting,
    #[serde(alias = "waiting_approval")]
    Suspended,
    OutcomeUnknown,
    #[serde(alias = "completed")]
    Success,
    Failed,
    #[serde(alias = "cancelled")]
    Canceled,
    Skipped,
}
/// Durable snapshot of a node; `revision` is used for conditional updates.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct NodeInstance {
    pub id: String,
    pub key: NodeKey,
    pub kind: NodeKind,
    pub status: NodeStatus,
    pub revision: u64,
    pub input: Value,
    pub output: Option<Value>,
    pub error: Option<ErrorBody>,
    pub created_at: String,
    pub updated_at: String,
}

impl NodeInstance {
    /// Returns the JSON result of a completed node; JSON `null` is not treated as a missing result.
    pub fn completed_output(&self) -> Option<Value> {
        (self.status == NodeStatus::Success).then(|| self.output.clone().unwrap_or(Value::Null))
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StopKind {
    #[serde(alias = "cancelled")]
    Canceled,
    Failed,
    Tripwire,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct StopIntent {
    pub kind: StopKind,
    pub error: Option<ErrorBody>,
    pub requested_at: String,
}

/// Paginated messages for a thread along with the continuation cursor.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MessagePage {
    pub messages: Vec<Message>,
    pub next_cursor: Option<String>,
    pub has_more: bool,
}

#[cfg(test)]
mod status_tests {
    use super::*;

    #[test]
    fn legacy_run_defaults_do_not_invent_a_finish_reason() {
        let run: Run = serde_json::from_value(serde_json::json!({
            "id":"run", "thread_id":"thread", "target":{"kind":"agent","id":"agent","version":"1"},
            "status":"success", "last_seq":2, "input":"hello", "output":"done", "error":null,
            "pending_approvals":[], "created_at":"2026-11-08", "updated_at":"2026-11-08"
        }))
        .unwrap();
        assert_eq!(run.finish_reason, None);
        assert!(run.suspended.is_empty());
        assert!(run.suspend_payload.is_none());
        assert_eq!(
            serde_json::to_value(FinishReason::ToolCalls).unwrap(),
            "tool-calls"
        );
        assert_eq!(
            serde_json::to_value(FinishReason::ContentFilter).unwrap(),
            "content-filter"
        );
    }

    #[test]
    fn legacy_statuses_read_but_write_only_public_names() {
        for (old, expected, new) in [
            ("queued", RunStatus::Waiting, "waiting"),
            ("waiting_approval", RunStatus::Suspended, "suspended"),
            ("completed", RunStatus::Success, "success"),
            ("cancelled", RunStatus::Canceled, "canceled"),
        ] {
            let status: RunStatus = serde_json::from_value(serde_json::json!(old)).unwrap();
            assert_eq!(status, expected);
            assert_eq!(serde_json::to_value(status).unwrap(), new);
        }
        for (old, expected, new) in [
            ("waiting_approval", NodeStatus::Suspended, "suspended"),
            ("completed", NodeStatus::Success, "success"),
            ("cancelled", NodeStatus::Canceled, "canceled"),
        ] {
            let status: NodeStatus = serde_json::from_value(serde_json::json!(old)).unwrap();
            assert_eq!(status, expected);
            assert_eq!(serde_json::to_value(status).unwrap(), new);
        }
        assert_eq!(
            serde_json::from_str::<StopKind>("\"cancelled\"").unwrap(),
            StopKind::Canceled
        );
        assert_eq!(
            serde_json::to_value(StopKind::Canceled).unwrap(),
            "canceled"
        );
    }
}
