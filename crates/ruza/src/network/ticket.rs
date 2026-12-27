//! Compact, strict-validated pairing tickets (`ruza-ticket-v1:...`) for single-command iroh setup.
//!
//! A ticket carries an endpoint public key, optional routing hints (direct addresses and relay URL),
//! and an optional pinned remote Agent description (`workspace`, `agent`, `definition_hash`,
//! `max_steps`) so peers can establish remote tunnels or offline background bindings in one step.

use crate::{
    DefinitionRef, Error, Result,
    delegation::{AgentAddress, DelegateBinding, NodeIdentity, WorkspaceIdentity},
};
use iroh::{EndpointAddr, EndpointId, RelayUrl};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;

pub const TICKET_PREFIX: &str = "ruza-ticket-v1:";
const MAX_TICKET_CHARS: usize = 8192;
const MAX_DIRECT_ADDRS: usize = 16;

/// Self-contained iroh pairing ticket.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PairingTicket {
    pub version: u8,
    pub endpoint_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub direct_addrs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<DefinitionRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<WorkspaceIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub definition_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_steps: Option<usize>,
}

impl PairingTicket {
    /// Creates an endpoint-only ticket (for `ruza remote` or `ruza sync`).
    pub fn for_endpoint(
        endpoint_id: EndpointId,
        direct_addrs: Vec<SocketAddr>,
        relay_url: Option<RelayUrl>,
    ) -> Self {
        Self {
            version: 1,
            endpoint_id: endpoint_id.to_string(),
            direct_addrs: direct_addrs
                .into_iter()
                .take(MAX_DIRECT_ADDRS)
                .map(|a| a.to_string())
                .collect(),
            relay_url: relay_url.map(|u| u.to_string()),
            agent: None,
            workspace: None,
            definition_hash: None,
            max_steps: None,
        }
    }

    /// Attaches a pinned remote Agent description so the ticket can build a [`DelegateBinding`] offline.
    pub fn with_agent_description(
        mut self,
        description: crate::delegation::AgentDescription,
    ) -> Self {
        self.agent = Some(description.agent);
        self.workspace = Some(description.workspace);
        self.definition_hash = Some(description.definition_hash);
        self.max_steps = Some(description.max_steps);
        self
    }

    /// Validates all identity, routing, and optional pinned agent fields.
    pub fn validate(&self) -> Result<()> {
        if self.version != 1 {
            return Err(Error::Invalid("unsupported pairing ticket version".into()));
        }
        let _id: EndpointId = self
            .endpoint_id
            .parse()
            .map_err(|_| Error::Invalid("invalid endpoint ID in pairing ticket".into()))?;
        if self.direct_addrs.len() > MAX_DIRECT_ADDRS {
            return Err(Error::Invalid(
                "too many direct addresses in pairing ticket".into(),
            ));
        }
        for addr in &self.direct_addrs {
            addr.parse::<SocketAddr>()
                .map_err(|_| Error::Invalid("invalid socket address in pairing ticket".into()))?;
        }
        if let Some(url) = &self.relay_url {
            url.parse::<RelayUrl>()
                .map_err(|_| Error::Invalid("invalid relay URL in pairing ticket".into()))?;
        }
        let agent_fields = [
            self.agent.is_some(),
            self.workspace.is_some(),
            self.definition_hash.is_some(),
            self.max_steps.is_some(),
        ];
        if agent_fields.iter().any(|&present| present)
            && !agent_fields.iter().all(|&present| present)
        {
            return Err(Error::Invalid(
                "pairing ticket agent metadata must specify agent, workspace, definition_hash, and max_steps together"
                    .into(),
            ));
        }
        if let (Some(agent), Some(workspace), Some(hash), Some(max_steps)) = (
            &self.agent,
            &self.workspace,
            &self.definition_hash,
            self.max_steps,
        ) && (agent.kind != crate::DefinitionKind::Agent
            || !exact_id(&agent.id)
            || !exact_id(&agent.version)
            || !exact_id(&workspace.workspace_id)
            || !exact_id(&workspace.incarnation)
            || max_steps == 0
            || hash.len() != 64
            || !hash.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Err(Error::Invalid(
                "pairing ticket contains invalid pinned agent metadata".into(),
            ));
        }
        Ok(())
    }

    /// Encodes this ticket as `ruza-ticket-v1:<base64url>`.
    pub fn encode(&self) -> Result<String> {
        self.validate()?;
        let json = serde_json::to_vec(self)?;
        let encoded = format!("{TICKET_PREFIX}{}", base64url_encode(&json));
        if encoded.len() > MAX_TICKET_CHARS {
            return Err(Error::Invalid("pairing ticket exceeds size limit".into()));
        }
        Ok(encoded)
    }

    /// Decodes and strictly validates a `ruza-ticket-v1:...` string.
    pub fn decode(input: &str) -> Result<Self> {
        let trimmed = input.trim();
        if trimmed.len() > MAX_TICKET_CHARS {
            return Err(Error::Invalid("pairing ticket exceeds size limit".into()));
        }
        let body = trimmed.strip_prefix(TICKET_PREFIX).ok_or_else(|| {
            Error::Invalid("pairing ticket must start with `ruza-ticket-v1:`".into())
        })?;
        let bytes = base64url_decode(body)
            .map_err(|_| Error::Invalid("invalid base64url encoding in pairing ticket".into()))?;
        let ticket: Self = serde_json::from_slice(&bytes)
            .map_err(|_| Error::Invalid("invalid JSON payload in pairing ticket".into()))?;
        ticket.validate()?;
        Ok(ticket)
    }

    /// Returns the verified peer [`EndpointId`].
    pub fn endpoint_id(&self) -> Result<EndpointId> {
        self.endpoint_id
            .parse()
            .map_err(|_| Error::Invalid("invalid endpoint ID in pairing ticket".into()))
    }

    /// Returns the parsed optional [`RelayUrl`].
    pub fn relay_url(&self) -> Result<Option<RelayUrl>> {
        self.relay_url
            .as_deref()
            .map(|u| {
                u.parse::<RelayUrl>()
                    .map_err(|_| Error::Invalid("invalid relay URL in pairing ticket".into()))
            })
            .transpose()
    }

    /// Builds an [`EndpointAddr`] populated with the ticket's endpoint ID, direct addresses, and relay.
    pub fn endpoint_addr(&self) -> Result<EndpointAddr> {
        self.validate()?;
        let mut addr = EndpointAddr::new(self.endpoint_id()?);
        for raw in &self.direct_addrs {
            if let Ok(sock) = raw.parse::<SocketAddr>() {
                addr = addr.with_ip_addr(sock);
            }
        }
        if let Some(relay) = self.relay_url()? {
            addr = addr.with_relay_url(relay);
        }
        Ok(addr)
    }

    /// Converts a pinned agent ticket into a frozen remote [`DelegateBinding`] without a network round-trip.
    pub fn into_delegate_binding(&self, alias: impl Into<String>) -> Result<DelegateBinding> {
        self.validate()?;
        let (Some(agent), Some(workspace), Some(definition_hash), Some(max_steps)) = (
            self.agent.clone(),
            self.workspace.clone(),
            self.definition_hash.clone(),
            self.max_steps,
        ) else {
            return Err(Error::Invalid(
                "pairing ticket does not include pinned agent metadata".into(),
            ));
        };
        let binding = DelegateBinding {
            alias: alias.into(),
            address: AgentAddress::Remote {
                node: NodeIdentity {
                    public_key: self.endpoint_id.clone(),
                    workspace,
                },
                agent,
            },
            definition_hash,
            max_steps,
        };
        binding.validate()?;
        Ok(binding)
    }
}

fn exact_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && !value
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '*')
        && value != "current"
        && !value.starts_with("preview-")
}

/// RFC 4648 URL-safe base64 without padding.
pub(crate) fn base64url_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity((input.len() * 4).div_ceil(3));
    let mut chunks = input.chunks_exact(3);
    for chunk in &mut chunks {
        let n = ((chunk[0] as u32) << 16) | ((chunk[1] as u32) << 8) | (chunk[2] as u32);
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 6) & 0x3f) as usize] as char);
        out.push(TABLE[(n & 0x3f) as usize] as char);
    }
    let rem = chunks.remainder();
    match rem.len() {
        1 => {
            let n = (rem[0] as u32) << 16;
            out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
            out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        }
        2 => {
            let n = ((rem[0] as u32) << 16) | ((rem[1] as u32) << 8);
            out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
            out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
            out.push(TABLE[((n >> 6) & 0x3f) as usize] as char);
        }
        _ => {}
    }
    out
}

/// RFC 4648 URL-safe base64 decoder (strict, unpadded).
pub(crate) fn base64url_decode(input: &str) -> std::result::Result<Vec<u8>, ()> {
    fn val(b: u8) -> std::result::Result<u32, ()> {
        match b {
            b'A'..=b'Z' => Ok((b - b'A') as u32),
            b'a'..=b'z' => Ok((b - b'a' + 26) as u32),
            b'0'..=b'9' => Ok((b - b'0' + 52) as u32),
            b'-' => Ok(62),
            b'_' => Ok(63),
            _ => Err(()),
        }
    }
    let bytes = input.as_bytes();
    if bytes.len() % 4 == 1 {
        return Err(());
    }
    let mut out = Vec::with_capacity((bytes.len() * 3) / 4);
    let mut chunks = bytes.chunks_exact(4);
    for chunk in &mut chunks {
        let n = (val(chunk[0])? << 18)
            | (val(chunk[1])? << 12)
            | (val(chunk[2])? << 6)
            | val(chunk[3])?;
        out.push(((n >> 16) & 0xff) as u8);
        out.push(((n >> 8) & 0xff) as u8);
        out.push((n & 0xff) as u8);
    }
    let rem = chunks.remainder();
    match rem.len() {
        2 => {
            let v0 = val(rem[0])?;
            let v1 = val(rem[1])?;
            if v1 & 0x0f != 0 {
                return Err(());
            }
            let n = (v0 << 18) | (v1 << 12);
            out.push(((n >> 16) & 0xff) as u8);
        }
        3 => {
            let v0 = val(rem[0])?;
            let v1 = val(rem[1])?;
            let v2 = val(rem[2])?;
            if v2 & 0x03 != 0 {
                return Err(());
            }
            let n = (v0 << 18) | (v1 << 12) | (v2 << 6);
            out.push(((n >> 16) & 0xff) as u8);
            out.push(((n >> 8) & 0xff) as u8);
        }
        _ => {}
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DefinitionKind;

    #[test]
    fn pairing_ticket_round_trips_endpoint_and_pinned_agent() {
        let peer = iroh::SecretKey::from_bytes(&[7; 32]).public();
        let ticket = PairingTicket::for_endpoint(
            peer,
            vec!["127.0.0.1:4111".parse().unwrap()],
            Some("https://relay.example.com".parse().unwrap()),
        )
        .with_agent_description(crate::delegation::AgentDescription {
            workspace: WorkspaceIdentity {
                workspace_id: "ws_1".into(),
                incarnation: "inc_1".into(),
            },
            agent: DefinitionRef {
                kind: DefinitionKind::Agent,
                id: "worker".into(),
                version: "1".into(),
            },
            definition_hash: "a".repeat(64),
            max_steps: 12,
        });
        let encoded = ticket.encode().unwrap();
        assert!(encoded.starts_with(TICKET_PREFIX));
        let decoded = PairingTicket::decode(&encoded).unwrap();
        assert_eq!(decoded, ticket);
        let binding = decoded.into_delegate_binding("worker").unwrap();
        assert_eq!(binding.alias, "worker");
        assert_eq!(binding.max_steps, 12);
    }

    #[test]
    fn rejects_partial_agent_metadata_and_bad_prefix() {
        let peer = iroh::SecretKey::from_bytes(&[3; 32]).public();
        let mut bad = PairingTicket::for_endpoint(peer, vec![], None);
        bad.max_steps = Some(4);
        assert!(bad.encode().is_err());
        assert!(PairingTicket::decode("not-a-ticket").is_err());
    }
}
