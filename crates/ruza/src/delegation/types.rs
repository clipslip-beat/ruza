//! Transport-agnostic delegation contract; identity and permissions are host-provided and cannot be escalated by models.
use crate::{Approval, DefinitionRef, Error, ErrorBody, Resolution, Result, RunStatus};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceIdentity {
    pub workspace_id: String,
    pub incarnation: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct NodeIdentity {
    pub public_key: String,
    pub workspace: WorkspaceIdentity,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AgentAddress {
    Local {
        agent: DefinitionRef,
    },
    Remote {
        node: NodeIdentity,
        agent: DefinitionRef,
    },
}

impl AgentAddress {
    pub fn agent(&self) -> &DefinitionRef {
        match self {
            Self::Local { agent } | Self::Remote { agent, .. } => agent,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DelegateBinding {
    pub alias: String,
    pub address: AgentAddress,
    pub definition_hash: String,
    pub max_steps: usize,
}

impl DelegateBinding {
    pub fn validate(&self) -> Result<()> {
        validate_agent(self.address.agent())?;
        if self.alias.is_empty()
            || self.alias.len() > 128
            || self.max_steps == 0
            || self.definition_hash.len() != 64
            || !self.definition_hash.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(Error::Invalid("invalid delegation binding".into()));
        }
        Ok(())
    }
}

pub(crate) fn validate_agent(agent: &DefinitionRef) -> Result<()> {
    if agent.kind != crate::DefinitionKind::Agent
        || agent.id.is_empty()
        || agent.id.len() > 256
        || agent.version.is_empty()
        || agent.version.len() > 256
        || agent.version.starts_with("preview-")
    {
        return Err(Error::Invalid(
            "delegation must bind to an exact published agent version".into(),
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct InvocationKey {
    pub caller: WorkspaceIdentity,
    pub invocation_id: String,
    pub target: WorkspaceIdentity,
    pub agent: DefinitionRef,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SubmitRequest {
    pub key: InvocationKey,
    pub parent_run_id: crate::RunId,
    pub parent_node_id: String,
    pub binding: DelegateBinding,
    pub input: String,
}

impl SubmitRequest {
    pub fn validate(&self) -> Result<()> {
        self.binding.validate()?;
        if self.input.len() > 16 * 1024
            || self.key.agent != *self.binding.address.agent()
            || self.parent_run_id.is_empty()
            || self.parent_run_id.len() > 256
            || self.parent_node_id.len() > 256
            || self.parent_node_id.is_empty()
        {
            return Err(Error::Invalid(
                "invalid delegation input or parent identity".into(),
            ));
        }
        Ok(())
    }
    pub fn request_hash(&self) -> Result<String> {
        Ok(crate::digest::sha256_hex(serde_json::to_vec(self)?))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AcceptanceReceipt {
    pub key: InvocationKey,
    pub child_run_id: crate::RunId,
    pub child_thread_id: crate::ThreadId,
    pub definition_hash: String,
    pub accepted_seq: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AgentDescription {
    pub workspace: WorkspaceIdentity,
    pub agent: DefinitionRef,
    pub definition_hash: String,
    pub max_steps: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ChildSnapshot {
    pub receipt: Option<AcceptanceReceipt>,
    pub canceled_before_acceptance: bool,
    pub status: Option<RunStatus>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    pub output: Option<Value>,
    pub error: Option<ErrorBody>,
    pub approvals: Vec<Approval>,
    pub unknown_call_ids: Vec<crate::CallId>,
    pub next_cursor: u64,
    pub has_more: bool,
}

// A missing field means no output was produced; an explicit JSON `null` is a valid success result.
fn present_value<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

impl ChildSnapshot {
    pub fn validate(&self) -> std::result::Result<(), DelegationTransportError> {
        let invalid = || DelegationTransportError::Integrity("invalid_snapshot".into());
        if self.receipt.is_some() == self.canceled_before_acceptance {
            return Err(invalid());
        }
        let Some(receipt) = &self.receipt else {
            return if self.status.is_none()
                && self.output.is_none()
                && self.error.is_none()
                && self.approvals.is_empty()
                && self.unknown_call_ids.is_empty()
                && self.next_cursor == 0
                && !self.has_more
            {
                Ok(())
            } else {
                Err(invalid())
            };
        };
        if receipt.child_run_id.is_empty()
            || receipt.child_thread_id.is_empty()
            || receipt.child_run_id.len() > 256
            || receipt.child_thread_id.len() > 256
            || receipt.accepted_seq == 0
            || receipt.accepted_seq > self.next_cursor
        {
            return Err(invalid());
        }
        let valid = match self.status.as_ref() {
            Some(RunStatus::Success) => {
                self.output.is_some()
                    && self.error.is_none()
                    && self.approvals.is_empty()
                    && self.unknown_call_ids.is_empty()
            }
            Some(RunStatus::Failed | RunStatus::Tripwire) => {
                self.output.is_none()
                    && self.error.is_some()
                    && self.approvals.is_empty()
                    && self.unknown_call_ids.is_empty()
            }
            Some(RunStatus::Canceled) => {
                self.output.is_none()
                    && self.error.is_none()
                    && self.approvals.is_empty()
                    && self.unknown_call_ids.is_empty()
            }
            Some(RunStatus::Waiting | RunStatus::Running) => {
                self.output.is_none()
                    && self.error.is_none()
                    && self.approvals.is_empty()
                    && self.unknown_call_ids.is_empty()
            }
            Some(RunStatus::Suspended) => {
                self.output.is_none() && self.error.is_none() && self.unknown_call_ids.is_empty()
            }
            Some(RunStatus::OutcomeUnknown) => self.output.is_none(),
            None => false,
        };
        if valid { Ok(()) } else { Err(invalid()) }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct DelegationEvent {
    pub seq: u64,
    pub status: RunStatus,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DelegationRequest {
    Describe {
        agent: DefinitionRef,
    },
    Submit {
        request: SubmitRequest,
    },
    Query {
        key: InvocationKey,
    },
    Observe {
        key: InvocationKey,
        after_cursor: u64,
        wait_ms: u64,
    },
    Cancel {
        key: InvocationKey,
        command_id: String,
        request_hash: String,
    },
    DecideApproval {
        key: InvocationKey,
        command_id: String,
        approval_id: String,
        approved: bool,
        reason: Option<String>,
    },
    ResolveUnknown {
        key: InvocationKey,
        command_id: String,
        call_id: crate::CallId,
        resolution: Resolution,
    },
}

impl DelegationRequest {
    pub fn agent(&self) -> &DefinitionRef {
        match self {
            Self::Describe { agent } => agent,
            Self::Submit { request } => &request.key.agent,
            Self::Query { key }
            | Self::Observe { key, .. }
            | Self::Cancel { key, .. }
            | Self::DecideApproval { key, .. }
            | Self::ResolveUnknown { key, .. } => &key.agent,
        }
    }
    pub fn key(&self) -> Option<&InvocationKey> {
        match self {
            Self::Describe { .. } => None,
            Self::Submit { request } => Some(&request.key),
            Self::Query { key }
            | Self::Observe { key, .. }
            | Self::Cancel { key, .. }
            | Self::DecideApproval { key, .. }
            | Self::ResolveUnknown { key, .. } => Some(key),
        }
    }
    pub(crate) fn validate_fields(&self) -> Result<()> {
        validate_agent(self.agent())?;
        match self {
            Self::DecideApproval {
                approval_id,
                reason,
                ..
            } if approval_id.is_empty()
                || approval_id.len() > 256
                || reason.as_ref().is_some_and(|v| v.len() > 4096) =>
            {
                return Err(Error::Invalid("approval control field out of range".into()));
            }
            Self::ResolveUnknown { call_id, .. } if call_id.is_empty() || call_id.len() > 256 => {
                return Err(Error::Invalid("invalid resolution call ID".into()));
            }
            Self::Cancel { request_hash, .. }
                if request_hash.len() != 64
                    || !request_hash.bytes().all(|b| b.is_ascii_hexdigit()) =>
            {
                return Err(Error::Invalid("invalid cancellation request digest".into()));
            }
            _ => {}
        }
        if let Some(key) = self.key() {
            for value in [
                &key.caller.workspace_id,
                &key.caller.incarnation,
                &key.invocation_id,
                &key.target.workspace_id,
                &key.target.incarnation,
            ] {
                if value.is_empty() || value.len() > 256 {
                    return Err(Error::Invalid("invalid delegation identity".into()));
                }
            }
        }
        match self {
            Self::Submit { request } => request.validate(),
            Self::Observe { wait_ms, .. } if *wait_ms > 15_000 => {
                Err(Error::Invalid("observe wait exceeds 15 seconds".into()))
            }
            Self::Cancel { command_id, .. }
            | Self::DecideApproval { command_id, .. }
            | Self::ResolveUnknown { command_id, .. }
                if command_id.is_empty() || command_id.len() > 256 =>
            {
                Err(Error::Invalid("invalid control command ID".into()))
            }
            _ => Ok(()),
        }
    }
    pub fn validate(&self) -> Result<()> {
        self.validate_fields()?;
        struct BoundedCounter {
            used: usize,
            max: usize,
        }
        impl std::io::Write for BoundedCounter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.used = self.used.saturating_add(bytes.len());
                if self.used > self.max {
                    return Err(std::io::Error::other("delegation frame exceeds 2 MiB"));
                }
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut counter = BoundedCounter {
            used: 0,
            max: 2 * 1024 * 1024,
        };
        if let Err(err) = serde_json::to_writer(&mut counter, self) {
            if counter.used > counter.max {
                return Err(Error::Invalid("delegation frame exceeds 2 MiB".into()));
            }
            return Err(Error::Internal(err.to_string()));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DelegationResponse {
    Description {
        description: AgentDescription,
    },
    HistoryLost,
    NotAccepted,
    Snapshot {
        snapshot: ChildSnapshot,
    },
    Observed {
        snapshot: ChildSnapshot,
        events: Vec<DelegationEvent>,
    },
}

#[derive(Clone, Copy, Debug, Default)]
pub struct DelegationPermissions {
    pub approve: bool,
    pub resolve: bool,
}

/// Only safe categories enter parent node records; network implementations must never place raw remote error text in `code`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum DelegationTransportError {
    #[error("node temporarily unreachable")]
    Unreachable,
    #[error("node rejected delegation operation")]
    Rejected(String),
    #[error("delegation history integrity check failed")]
    Integrity(String),
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum DelegationFailure {
    Unreachable,
    Rejected,
    Integrity,
}

impl DelegationTransportError {
    pub fn kind(&self) -> DelegationFailure {
        match self {
            Self::Unreachable => DelegationFailure::Unreachable,
            Self::Rejected(_) => DelegationFailure::Rejected,
            Self::Integrity(_) => DelegationFailure::Integrity,
        }
    }
}

impl From<DelegationTransportError> for Error {
    fn from(error: DelegationTransportError) -> Self {
        match error {
            DelegationTransportError::Unreachable => {
                Self::Internal("node temporarily unreachable".into())
            }
            DelegationTransportError::Rejected(_) => {
                Self::Conflict("node rejected delegation operation".into())
            }
            DelegationTransportError::Integrity(_) => {
                Self::Conflict("delegation history integrity check failed".into())
            }
        }
    }
}

/// One incremental item pushed over a persistent streaming observation channel.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RemoteStreamChunk {
    /// Sanitized public projection of a newly committed durable event on the remote run.
    Event {
        seq: u64,
        event_type: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        text_delta: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tool_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<RunStatus>,
    },
    /// Ephemeral live tool progress emitted by the remote child's running tool.
    Progress {
        call_id: crate::CallId,
        text: String,
    },
    /// Authoritative remote snapshot pushed on state change, approval, or completion.
    Snapshot { snapshot: Box<ChildSnapshot> },
}

/// Async stream of [`RemoteStreamChunk`] items received from a remote peer.
pub struct RemoteEventStream {
    rx: tokio::sync::mpsc::Receiver<
        std::result::Result<RemoteStreamChunk, DelegationTransportError>,
    >,
}

impl RemoteEventStream {
    pub fn new(
        rx: tokio::sync::mpsc::Receiver<
            std::result::Result<RemoteStreamChunk, DelegationTransportError>,
        >,
    ) -> Self {
        Self { rx }
    }

    pub async fn next(
        &mut self,
    ) -> Option<std::result::Result<RemoteStreamChunk, DelegationTransportError>> {
        self.rx.recv().await
    }
}

pub trait DelegationTransport: Send + Sync + 'static {
    fn local_peer(&self) -> String;
    fn request<'a>(
        &'a self,
        node: &'a NodeIdentity,
        request: DelegationRequest,
    ) -> BoxFuture<'a, std::result::Result<DelegationResponse, DelegationTransportError>>;

    /// Optionally opens a persistent streaming observation channel for a remote invocation.
    ///
    /// Returns `None` when the transport only supports single-shot `request()` RPCs.
    fn observe_stream<'a>(
        &'a self,
        _node: &'a NodeIdentity,
        _key: InvocationKey,
        _after_cursor: u64,
        _include_progress: bool,
    ) -> BoxFuture<'a, Option<std::result::Result<RemoteEventStream, DelegationTransportError>>>
    {
        Box::pin(async { None })
    }
}

fn unknown_dispatch() -> bool {
    true
}

/// Parent-side consumption identity; excluded from the remote request digest.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ChildOrigin {
    #[default]
    WorkflowNode,
    AgentTool {
        call_id: crate::CallId,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ChildInvocationSummary {
    pub id: String,
    pub parent_run_id: crate::RunId,
    pub parent_node_id: String,
    pub origin: ChildOrigin,
    pub alias: String,
    pub agent: DefinitionRef,
    pub node: Option<NodeIdentity>,
    pub status: Option<RunStatus>,
    pub observable: bool,
    pub history_lost: bool,
    pub cancel_requested: bool,
    pub applied: bool,
    pub last_error: Option<DelegationFailure>,
    pub approval_count: usize,
    pub unknown_call_count: usize,
}

impl From<ChildInvocation> for ChildInvocationSummary {
    fn from(child: ChildInvocation) -> Self {
        let node = match &child.request.binding.address {
            AgentAddress::Local { .. } => None,
            AgentAddress::Remote { node, .. } => Some(node.clone()),
        };
        Self {
            id: child.id,
            parent_run_id: child.parent_run_id,
            parent_node_id: child.parent_node_id,
            origin: child.origin,
            alias: child.request.binding.alias.clone(),
            agent: child.request.binding.address.agent().clone(),
            node,
            status: child.snapshot.as_ref().and_then(|s| {
                if s.canceled_before_acceptance {
                    Some(RunStatus::Canceled)
                } else {
                    s.status.clone()
                }
            }),
            observable: child.observable,
            history_lost: child.history_lost,
            cancel_requested: child.cancel_requested,
            applied: child.applied,
            last_error: child.last_error,
            approval_count: child.snapshot.as_ref().map_or(0, |s| s.approvals.len()),
            unknown_call_count: child
                .snapshot
                .as_ref()
                .map_or(0, |s| s.unknown_call_ids.len()),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ChildInvocationPage {
    pub children: Vec<ChildInvocationSummary>,
    pub next_cursor: Option<String>,
    pub has_more: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ChildInvocation {
    #[serde(default)]
    pub origin: ChildOrigin,
    pub id: String,
    pub parent_run_id: crate::RunId,
    pub parent_node_id: String,
    pub request: SubmitRequest,
    pub snapshot: Option<ChildSnapshot>,
    pub cursor: u64,
    pub observable: bool,
    pub history_lost: bool,
    pub cancel_requested: bool,
    #[serde(default)]
    pub cancel_acknowledged: bool,
    pub applied: bool,
    /// Legacy records missing this field must conservatively be treated as potentially sent.
    #[serde(default = "unknown_dispatch")]
    pub may_have_submitted: bool,
    #[serde(default)]
    pub sender_peer: Option<String>,
    #[serde(default)]
    pub last_error: Option<DelegationFailure>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn completed() -> ChildSnapshot {
        let agent = DefinitionRef {
            kind: crate::DefinitionKind::Agent,
            id: "child".into(),
            version: "1".into(),
        };
        let identity = WorkspaceIdentity {
            workspace_id: "workspace".into(),
            incarnation: "incarnation".into(),
        };
        ChildSnapshot {
            receipt: Some(AcceptanceReceipt {
                key: InvocationKey {
                    caller: identity.clone(),
                    invocation_id: "invocation".into(),
                    target: identity,
                    agent,
                },
                child_run_id: "run".into(),
                child_thread_id: "thread".into(),
                definition_hash: "0".repeat(64),
                accepted_seq: 1,
            }),
            canceled_before_acceptance: false,
            status: Some(RunStatus::Success),
            output: Some(Value::Null),
            error: None,
            approvals: vec![],
            unknown_call_ids: vec![],
            next_cursor: 2,
            has_more: false,
        }
    }

    #[test]
    fn null_result_is_distinct_from_missing_output_across_wire_and_storage() {
        let snapshot = completed();
        let encoded = serde_json::to_value(&snapshot).unwrap();
        assert!(encoded.as_object().unwrap().contains_key("output"));
        let decoded: ChildSnapshot = serde_json::from_value(encoded.clone()).unwrap();
        assert_eq!(decoded.output, Some(Value::Null));
        assert!(decoded.validate().is_ok());
        let mut missing = encoded;
        missing.as_object_mut().unwrap().remove("output");
        let decoded: ChildSnapshot = serde_json::from_value(missing).unwrap();
        assert_eq!(decoded.output, None);
        assert!(decoded.validate().is_err());
        let mut pending = snapshot;
        pending.status = Some(RunStatus::Running);
        pending.output = None;
        let encoded = serde_json::to_value(&pending).unwrap();
        assert!(!encoded.as_object().unwrap().contains_key("output"));
        assert!(
            serde_json::from_value::<ChildSnapshot>(encoded)
                .unwrap()
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn receipt_tombstone_and_status_combinations_are_strict() {
        let original = completed();
        let mut value = original.clone();
        value.canceled_before_acceptance = true;
        assert!(value.validate().is_err());
        let mut value = original.clone();
        value.receipt = None;
        assert!(value.validate().is_err());
        let mut value = original.clone();
        value.status = None;
        assert!(value.validate().is_err());
        let mut value = original;
        value.status = Some(RunStatus::Running);
        assert!(value.validate().is_err());
        let tombstone:ChildSnapshot=serde_json::from_value(json!({"receipt":null,"canceled_before_acceptance":true,"status":null,"error":null,"approvals":[],"unknown_call_ids":[],"next_cursor":0,"has_more":false})).unwrap();
        assert!(tombstone.validate().is_ok());
    }

    #[test]
    fn legacy_dispatch_defaults_to_possibly_sent_without_inventing_sender() {
        let snapshot = completed();
        let receipt = snapshot.receipt.unwrap();
        let raw = json!({"id":"child","parent_run_id":"parent","parent_node_id":"node","request":{"key":receipt.key,"parent_run_id":"parent","parent_node_id":"node","binding":{"alias":"child","address":{"kind":"local","agent":{"kind":"agent","id":"child","version":"1"}},"definition_hash":"0".repeat(64),"max_steps":3},"input":"task"},"snapshot":null,"cursor":0,"observable":false,"history_lost":false,"cancel_requested":false,"applied":false});
        let child: ChildInvocation = serde_json::from_value(raw).unwrap();
        assert!(child.may_have_submitted);
        assert_eq!(child.sender_peer, None);
    }
}
