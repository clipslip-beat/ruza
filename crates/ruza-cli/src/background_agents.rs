//! Explicit, pinned remote background Agent configuration and one-time discovery.

use clap::Args;
use ruza::delegation::{AgentAddress, DelegateBinding, NodeIdentity};
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, path::PathBuf};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackgroundAgent {
    pub tool_id: String,
    pub tool_version: String,
    pub binding: DelegateBinding,
}

fn exact(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && !value
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '*')
        && value != "current"
        && !value.starts_with("preview-")
}

pub fn parse(data: &[u8]) -> Result<Vec<BackgroundAgent>, Box<dyn std::error::Error>> {
    let entries: Vec<BackgroundAgent> =
        serde_json::from_slice(data).map_err(|_| "invalid background Agent JSON configuration")?;
    // DefinitionRef is shared with APIs that permit extension fields. This host configuration is strict.
    let raw: serde_json::Value = serde_json::from_slice(data)?;
    for entry in raw.as_array().ok_or("expected background Agent array")? {
        let agent = entry["binding"]["address"]["agent"]
            .as_object()
            .ok_or("missing background Agent target")?;
        if agent.len() != 3
            || agent
                .keys()
                .any(|key| !matches!(key.as_str(), "kind" | "id" | "version"))
        {
            return Err("unexpected background Agent target field".into());
        }
    }
    let mut tools = HashSet::new();
    for entry in &entries {
        entry.binding.validate()?;
        let AgentAddress::Remote { node, agent } = &entry.binding.address else {
            return Err("background Agent configuration requires remote targets".into());
        };
        node.public_key
            .parse::<iroh::EndpointId>()
            .map_err(|_| "invalid background Agent peer public key")?;
        if [
            &entry.tool_id,
            &entry.tool_version,
            &entry.binding.alias,
            &agent.id,
            &agent.version,
            &node.workspace.workspace_id,
            &node.workspace.incarnation,
        ]
        .into_iter()
        .any(|value| !exact(value))
        {
            return Err(
                "background Agent configuration requires exact tools, versions and identities"
                    .into(),
            );
        }
        if !tools.insert((&entry.tool_id, &entry.tool_version)) {
            return Err("duplicate background Agent tool version".into());
        }
    }
    Ok(entries)
}

#[derive(Args)]
pub struct DescribeArgs {
    /// Trusted remote public key; omit when passing `--ticket`.
    #[arg(long)]
    endpoint: Option<iroh::EndpointId>,
    /// Self-contained `ruza-ticket-v1:...` pairing ticket (builds binding offline when agent metadata is embedded).
    #[arg(long, conflicts_with = "endpoint")]
    ticket: Option<String>,
    /// Existing local serve identity key, required when dialing live `Describe`.
    #[arg(long)]
    key: Option<PathBuf>,
    /// Exact published Agent ID@VERSION; optional when embedded in `--ticket`.
    #[arg(long, value_parser = crate::serve::parse_agent_reference)]
    agent: Option<ruza::DefinitionRef>,
    /// Background launch tool ID@VERSION to emit.
    #[arg(long)]
    tool: String,
    /// Optional direct peer socket address used only for this discovery request.
    #[arg(long)]
    address: Option<std::net::SocketAddr>,
    /// Custom relay used by the peer, when applicable.
    #[arg(long)]
    relay_url: Option<iroh::RelayUrl>,
}

pub async fn describe(args: DescribeArgs) -> Result<(), Box<dyn std::error::Error>> {
    let (tool_id, tool_version) = args
        .tool
        .split_once('@')
        .ok_or("--tool requires ID@VERSION")?;
    if !exact(tool_id) || !exact(tool_version) || tool_version.contains('@') {
        return Err("--tool requires an exact ID@VERSION".into());
    }
    if let Some(raw_ticket) = &args.ticket {
        let parsed = ruza::network::PairingTicket::decode(raw_ticket)?;
        if parsed.agent.is_some() {
            let binding = parsed.into_delegate_binding(tool_id)?;
            let entries = vec![BackgroundAgent {
                tool_id: tool_id.into(),
                tool_version: tool_version.into(),
                binding,
            }];
            let encoded = serde_json::to_vec_pretty(&entries)?;
            parse(&encoded)?;
            println!("{}", String::from_utf8(encoded)?);
            return Ok(());
        }
    }
    let (target_endpoint, mut route, effective_relay) = match (&args.endpoint, &args.ticket) {
        (Some(ep), None) => {
            let mut route = iroh::EndpointAddr::new(*ep);
            if let Some(url) = args.relay_url.clone() {
                route = route.with_relay_url(url);
            }
            (*ep, route, args.relay_url.clone())
        }
        (None, Some(raw_ticket)) => {
            let parsed = ruza::network::PairingTicket::decode(raw_ticket)?;
            let ep = parsed.endpoint_id()?;
            let mut route = parsed.endpoint_addr()?;
            let effective_relay = args.relay_url.clone().or(parsed.relay_url()?);
            if let Some(url) = effective_relay.clone() {
                route = route.with_relay_url(url);
            }
            (ep, route, effective_relay)
        }
        _ => return Err("pass either --endpoint or --ticket".into()),
    };
    let agent = args
        .agent
        .ok_or("--agent ID@VERSION is required when not embedded in --ticket")?;
    let key_path = args
        .key
        .ok_or("--key is required when dialing remote Describe")?;
    let key = ruza_server::iroh::key::load(&key_path)?;
    let mut builder = iroh::Endpoint::builder(iroh::endpoint::presets::N0).secret_key(key);
    if let Some(url) = effective_relay {
        builder = builder.relay_mode(iroh::RelayMode::Custom(iroh::RelayMap::from(url)));
    }
    let endpoint = builder.bind().await?;
    let client = ruza::network::AgentClient::new(endpoint.clone());
    if let Some(address) = args.address {
        route = route.with_ip_addr(address);
    }
    client.set_route(route)?;
    let result = client.describe(target_endpoint, agent).await;
    endpoint.close().await;
    let description = result?;
    let entries = vec![BackgroundAgent {
        tool_id: tool_id.into(),
        tool_version: tool_version.into(),
        binding: DelegateBinding {
            alias: tool_id.into(),
            address: AgentAddress::Remote {
                node: NodeIdentity {
                    public_key: target_endpoint.to_string(),
                    workspace: description.workspace,
                },
                agent: description.agent,
            },
            definition_hash: description.definition_hash,
            max_steps: description.max_steps,
        },
    }];
    let encoded = serde_json::to_vec_pretty(&entries)?;
    parse(&encoded)?;
    println!("{}", String::from_utf8(encoded)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn valid() -> Value {
        json!([{"tool_id":"remote_job","tool_version":"1","binding":{
            "alias":"remote_job","address":{"kind":"remote","node":{
                "public_key":iroh::SecretKey::from_bytes(&[9;32]).public().to_string(),
                "workspace":{"workspace_id":"workspace","incarnation":"instance"}},
                "agent":{"kind":"agent","id":"worker","version":"1"}},
            "definition_hash":"0".repeat(64),"max_steps":4}}])
    }

    #[test]
    fn validates_pinned_remote_configuration_without_connecting() {
        assert_eq!(
            parse(&serde_json::to_vec(&valid()).unwrap()).unwrap().len(),
            1
        );
        for pointer in [
            "/0/tool_id",
            "/0/tool_version",
            "/0/binding/alias",
            "/0/binding/address/agent/id",
            "/0/binding/address/agent/version",
            "/0/binding/address/node/workspace/workspace_id",
            "/0/binding/address/node/workspace/incarnation",
        ] {
            for bad in ["", "*", "current", "preview-1", "a b"] {
                let mut value = valid();
                *value.pointer_mut(pointer).unwrap() = json!(bad);
                assert!(
                    parse(&serde_json::to_vec(&value).unwrap()).is_err(),
                    "{pointer} {bad}"
                );
            }
        }
    }

    #[test]
    fn rejects_wrong_targets_unknown_fields_and_duplicate_tools() {
        for (pointer, bad) in [
            (
                "/0/binding/address",
                json!({"kind":"local","agent":{"kind":"agent","id":"worker","version":"1"}}),
            ),
            ("/0/binding/address/node/public_key", json!("bad-key")),
            ("/0/binding/address/agent/kind", json!("workflow")),
            ("/0/binding/max_steps", json!(0)),
            ("/0/binding/definition_hash", json!("bad-hash")),
        ] {
            let mut value = valid();
            *value.pointer_mut(pointer).unwrap() = bad;
            assert!(
                parse(&serde_json::to_vec(&value).unwrap()).is_err(),
                "{pointer}"
            );
        }
        for pointer in [
            "/0",
            "/0/binding",
            "/0/binding/address",
            "/0/binding/address/node",
            "/0/binding/address/node/workspace",
            "/0/binding/address/agent",
        ] {
            let mut value = valid();
            value
                .pointer_mut(pointer)
                .unwrap()
                .as_object_mut()
                .unwrap()
                .insert("bearer".into(), json!("never-accepted"));
            assert!(
                parse(&serde_json::to_vec(&value).unwrap()).is_err(),
                "{pointer}"
            );
        }
        let mut value = valid();
        let duplicate = value[0].clone();
        value.as_array_mut().unwrap().push(duplicate);
        assert!(parse(&serde_json::to_vec(&value).unwrap()).is_err());
    }
}
