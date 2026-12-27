//! Authorization comes strictly from host configuration; connection public keys cannot be overridden by in-packet identity.

use std::{collections::HashMap, sync::Arc};

use iroh::EndpointId;
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;

use crate::{DefinitionKind, DefinitionRef, Error};

/// A single remote operation explicitly granted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentVerb {
    Describe,
    Submit,
    Query,
    Observe,
    Cancel,
    DecideApproval,
    ResolveUnknown,
}

/// Explicit capability granted to a single authentic peer for an exact agent version.
#[derive(Clone, Debug)]
pub struct AgentGrant {
    pub peer: EndpointId,
    pub agent: DefinitionRef,
    pub verbs: Vec<AgentVerb>,
}

#[derive(Clone, Debug)]
pub(super) struct Authorization {
    grants: Vec<AgentGrant>,
    pub(super) peers: HashMap<EndpointId, Arc<Semaphore>>,
    pub(super) connections: HashMap<EndpointId, Arc<Semaphore>>,
}

impl Authorization {
    pub(super) fn new(grants: Vec<AgentGrant>) -> crate::Result<Self> {
        let mut peers = HashMap::new();
        let mut connections = HashMap::new();
        for grant in &grants {
            if grant.agent.kind != DefinitionKind::Agent
                || !valid_text(&grant.agent.id)
                || !valid_text(&grant.agent.version)
                || grant.verbs.is_empty()
            {
                return Err(Error::Invalid(
                    "agent authorization requires an exact version and a non-empty action list"
                        .into(),
                ));
            }
            peers
                .entry(grant.peer)
                .or_insert_with(|| Arc::new(Semaphore::new(32)));
            connections
                .entry(grant.peer)
                .or_insert_with(|| Arc::new(Semaphore::new(32)));
        }
        Ok(Self {
            grants,
            peers,
            connections,
        })
    }

    pub(super) fn allows(&self, peer: EndpointId, agent: &DefinitionRef, verb: AgentVerb) -> bool {
        self.grants
            .iter()
            .any(|grant| grant.peer == peer && grant.agent == *agent && grant.verbs.contains(&verb))
    }
}

pub(super) fn valid_text(value: &str) -> bool {
    !value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grants_bind_real_peer_exact_agent_version_and_verb() {
        let peer = iroh::SecretKey::from_bytes(&[1; 32]).public();
        let stranger = iroh::SecretKey::from_bytes(&[2; 32]).public();
        let agent = DefinitionRef {
            kind: DefinitionKind::Agent,
            id: "child".into(),
            version: "1".into(),
        };
        let policy = Authorization::new(vec![AgentGrant {
            peer,
            agent: agent.clone(),
            verbs: vec![AgentVerb::Submit, AgentVerb::Query],
        }])
        .unwrap();
        assert!(policy.allows(peer, &agent, AgentVerb::Submit));
        assert!(!policy.allows(stranger, &agent, AgentVerb::Submit));
        assert!(!policy.allows(peer, &agent, AgentVerb::DecideApproval));
        let mut changed = agent.clone();
        changed.version = "2".into();
        assert!(!policy.allows(peer, &changed, AgentVerb::Query));
        changed = agent;
        changed.id = "other".into();
        assert!(!policy.allows(peer, &changed, AgentVerb::Submit));
    }

    #[test]
    fn empty_policy_denies_and_invalid_exports_are_rejected() {
        let peer = iroh::SecretKey::from_bytes(&[1; 32]).public();
        let agent = DefinitionRef {
            kind: DefinitionKind::Agent,
            id: "child".into(),
            version: "".into(),
        };
        assert!(Authorization::new(Vec::new()).unwrap().peers.is_empty());
        assert!(
            Authorization::new(vec![AgentGrant {
                peer,
                agent,
                verbs: vec![AgentVerb::Submit]
            }])
            .is_err()
        );
    }

    #[tokio::test]
    async fn rpc_quota_is_shared_across_connections_and_returns_on_drop() {
        let peer = iroh::SecretKey::from_bytes(&[1; 32]).public();
        let agent = DefinitionRef {
            kind: DefinitionKind::Agent,
            id: "child".into(),
            version: "1".into(),
        };
        let policy = Authorization::new(vec![AgentGrant {
            peer,
            agent,
            verbs: vec![AgentVerb::Query],
        }])
        .unwrap();
        let quota = policy.peers.get(&peer).unwrap();
        let permits = (0..32)
            .map(|_| quota.clone().try_acquire_owned().unwrap())
            .collect::<Vec<_>>();
        assert!(quota.clone().try_acquire_owned().is_err());
        drop(permits);
        assert!(quota.clone().try_acquire_owned().is_ok());
    }
}
