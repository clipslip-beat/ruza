//! Optional native Agent RPC; the core delegation contract lives in `delegation` and has no iroh dependency.
//!
//! Hosts mount [`AgentProtocol`] onto a shared `iroh::protocol::Router`. This module does not take over
//! the Endpoint's ALPN, accept loop, or lifecycle; each bidirectional stream processes a single bounded frame.

mod auth;
mod frame;
mod stream;
pub mod sync;
mod ticket;
mod transport;

pub use auth::{AgentGrant, AgentVerb};
pub use frame::MAX_FRAME_BYTES;
pub use stream::AGENT_STREAM_ALPN;
pub use sync::{
    BundleFile, SyncGrant, SyncReceipt, SyncVerb, WORKSPACE_SYNC_ALPN, WorkspaceBundle,
    WorkspaceSyncClient, WorkspaceSyncProtocol, apply_workspace_bundle, pack_workspace_files,
};
pub use ticket::{PairingTicket, TICKET_PREFIX};
pub use transport::{AgentClient, AgentProtocol};

use serde::{Deserialize, Serialize};

use crate::delegation::{DelegationRequest, DelegationResponse};

/// Native Agent protocol, authorized independently from HTTP channels.
pub const AGENT_ALPN: &[u8] = b"ruza/v1/agent";

/// Protocol errors contain only fixed categories and never carry SQL, private context, or upstream credentials.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RpcError {
    #[error("invalid agent RPC frame")]
    InvalidFrame,
    #[error("invalid agent RPC request")]
    InvalidRequest,
    #[error("unauthorized agent RPC")]
    Forbidden,
    #[error("agent RPC rate limit exceeded")]
    LimitExceeded,
    #[error("agent RPC temporarily busy")]
    Busy,
    #[error("agent RPC resource not found")]
    NotFound,
    #[error("agent RPC state conflict")]
    Conflict,
    #[error("agent RPC temporarily unobservable; reconcile using the original call ID")]
    Unavailable,
    #[error("agent RPC internal error")]
    Internal,
}

impl RpcError {
    fn code(self) -> &'static str {
        match self {
            Self::InvalidFrame => "invalid_frame",
            Self::InvalidRequest => "invalid_request",
            Self::Forbidden => "forbidden",
            Self::LimitExceeded => "limit_exceeded",
            Self::Busy => "busy",
            Self::NotFound => "not_found",
            Self::Conflict => "conflict",
            Self::Unavailable => "unavailable",
            Self::Internal => "internal",
        }
    }
    fn from_sdk(error: crate::Error) -> Self {
        match error {
            crate::Error::DelegationBusy => Self::Busy,
            crate::Error::Invalid(_) | crate::Error::ContextBudgetExceeded => Self::InvalidRequest,
            crate::Error::NotFound(_) => Self::NotFound,
            crate::Error::Conflict(_) | crate::Error::ThreadBusy | crate::Error::ShuttingDown => {
                Self::Conflict
            }
            _ => Self::Internal,
        }
    }

    pub(crate) fn from_sdk_error(error: crate::Error) -> Self {
        Self::from_sdk(error)
    }

    fn into_sdk(self) -> crate::Error {
        match self {
            Self::InvalidFrame | Self::InvalidRequest | Self::LimitExceeded => {
                crate::Error::Invalid(self.to_string())
            }
            Self::Forbidden | Self::Conflict => crate::Error::Conflict(self.to_string()),
            Self::NotFound => crate::Error::NotFound(self.to_string()),
            Self::Unavailable | Self::Busy | Self::Internal => {
                crate::Error::Internal(self.to_string())
            }
        }
    }

    pub(crate) fn into_sdk_error(self) -> crate::Error {
        self.into_sdk()
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestFrame {
    version: u8,
    request: DelegationRequest,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
enum ResponseFrame {
    Ok {
        version: u8,
        response: Box<DelegationResponse>,
    },
    Error {
        version: u8,
        code: RpcError,
    },
}

impl ResponseFrame {
    fn error(code: RpcError) -> Self {
        Self::Error { version: 1, code }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        DefinitionKind, DefinitionRef,
        delegation::{
            AgentAddress, DelegateBinding, InvocationKey, SubmitRequest, WorkspaceIdentity,
        },
    };

    fn submission(input: String) -> DelegationRequest {
        let identity = WorkspaceIdentity {
            workspace_id: "workspace".into(),
            incarnation: "epoch".into(),
        };
        let agent = DefinitionRef {
            kind: DefinitionKind::Agent,
            id: "child".into(),
            version: "1".into(),
        };
        DelegationRequest::Submit {
            request: SubmitRequest {
                key: InvocationKey {
                    caller: identity.clone(),
                    invocation_id: "stable-invocation".into(),
                    target: identity,
                    agent: agent.clone(),
                },
                parent_run_id: "parent".into(),
                parent_node_id: "delegate".into(),
                binding: DelegateBinding {
                    alias: "child".into(),
                    address: AgentAddress::Local { agent },
                    definition_hash: "a".repeat(64),
                    max_steps: 1,
                },
                input,
            },
        }
    }

    #[test]
    fn task_limit_counts_utf8_bytes_without_truncation() {
        assert!(submission("a".repeat(16 * 1024)).validate().is_ok());
        assert!(submission("a".repeat(16 * 1024 + 1)).validate().is_err());
        assert!(
            submission("中".repeat(16 * 1024 / 3 + 1))
                .validate()
                .is_err()
        );
    }

    #[test]
    fn unknown_private_context_and_claimed_peer_are_rejected() {
        let frame = RequestFrame {
            version: 1,
            request: submission("hello".into()),
        };
        let mut value = serde_json::to_value(&frame).unwrap();
        value["peer"] = serde_json::json!("spoofed");
        assert!(serde_json::from_value::<RequestFrame>(value).is_err());
        let mut value = serde_json::to_value(&frame).unwrap();
        value["request"]["request"]["request_context"] = serde_json::json!({"private":"secret"});
        assert!(serde_json::from_value::<RequestFrame>(value).is_err());
    }

    #[test]
    fn errors_never_serialize_internal_details() {
        let frame = ResponseFrame::error(RpcError::from_sdk(crate::Error::Internal(
            "secret SQL credential".into(),
        )));
        let value = serde_json::to_string(&frame).unwrap();
        assert_eq!(value, r#"{"status":"error","version":1,"code":"internal"}"#);
    }

    #[test]
    fn control_commands_require_stable_id_and_observation_is_bounded() {
        let key = submission("hello".into()).key().unwrap().clone();
        assert!(
            DelegationRequest::Cancel {
                key: key.clone(),
                command_id: String::new(),
                request_hash: "a".repeat(64)
            }
            .validate()
            .is_err()
        );
        assert!(
            DelegationRequest::Observe {
                key,
                after_cursor: 0,
                wait_ms: 15_001
            }
            .validate()
            .is_err()
        );
    }
}
