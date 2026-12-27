//! Durable sub-agent delegation; all execution is driven by the existing Runtime.
pub(crate) mod coordinator;
mod service;
pub(crate) mod store;
mod types;
pub(crate) use service::terminal;
pub use types::*;

/// Largest limit [`Registry::set_max_concurrent_local_children`](crate::Registry::set_max_concurrent_local_children) accepts.
pub const MAX_CONCURRENT_LOCAL_CHILDREN: usize = 32;
/// Unfinished children admitted per remote peer, and locally unless the host sets another limit.
pub(crate) const DEFAULT_CONCURRENT_CHILDREN: usize = 8;

/// The peer name under which a workspace admits children it delegates to itself.
pub(crate) fn local_peer(workspace: &WorkspaceIdentity) -> String {
    format!("local:{}:{}", workspace.workspace_id, workspace.incarnation)
}

pub(crate) fn agent_definition_hash(snapshot: &serde_json::Value) -> crate::Result<String> {
    use sha2::{Digest, Sha256};
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(snapshot)?)
    ))
}
