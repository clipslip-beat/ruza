//! Connects the MCP servers listed in `config.toml` and registers their tools.
//!
//! A server that fails to start does not stop the session: its failure becomes a notice shown when
//! the interface opens, and the agent works without those tools.

use crate::config::McpServer;
use ruza::Registry;
use ruza_tools::ApprovalPolicy;
use std::collections::BTreeMap;

const DEFAULT_TIMEOUT_SECS: u64 = 30;

/// Returns the registered tool identifiers and notices for servers that could not be used.
pub async fn connect_all(
    registry: &mut Registry,
    servers: &BTreeMap<String, McpServer>,
    approval: ApprovalPolicy,
) -> (Vec<String>, Vec<String>) {
    let mut tools = Vec::new();
    let mut notices = Vec::new();
    for (name, server) in servers {
        match connect(registry, name, server, approval).await {
            Ok(ids) => tools.extend(ids),
            Err(reason) => notices.push(format!("MCP server {name} is unavailable: {reason}")),
        }
    }
    (tools, notices)
}

#[cfg(feature = "mcp")]
async fn connect(
    registry: &mut Registry,
    name: &str,
    server: &McpServer,
    approval: ApprovalPolicy,
) -> Result<Vec<String>, String> {
    use ruza::mcp::{HttpConfig, McpConnection, StdioConfig};
    let timeout =
        std::time::Duration::from_secs(server.timeout_secs.unwrap_or(DEFAULT_TIMEOUT_SECS).max(1));
    let allowed = server.tools.clone().unwrap_or_else(|| vec!["*".into()]);
    let connection = match (&server.command, &server.url) {
        (Some(command), None) => McpConnection::connect(StdioConfig {
            namespace: name.to_owned(),
            command: command.clone(),
            args: server.args.clone(),
            allowed_tools: allowed,
            timeout,
        })
        .await
        .map_err(|error| error.to_string())?,
        (None, Some(url)) => {
            let mut headers = std::collections::HashMap::new();
            for (key, value) in &server.headers {
                headers.insert(key.clone(), header_value(value)?);
            }
            McpConnection::connect_http(HttpConfig {
                namespace: name.to_owned(),
                url: url.clone(),
                headers,
                allowed_tools: allowed,
                timeout,
            })
            .await
            .map_err(|error| error.to_string())?
        }
        _ => return Err("set exactly one of `command` or `url`".into()),
    };
    let ask = !server.trust && approval != ApprovalPolicy::FullAuto;
    connection
        .register_tools_with_approval(registry, "1", ask)
        .map_err(|error| error.to_string())?;
    Ok(connection.tool_ids())
}

#[cfg(feature = "mcp")]
fn header_value(value: &str) -> Result<String, String> {
    match value.strip_prefix('$') {
        Some(variable) => std::env::var(variable)
            .map_err(|_| format!("environment variable {variable} is not set")),
        None => Ok(value.to_owned()),
    }
}

#[cfg(not(feature = "mcp"))]
async fn connect(
    _registry: &mut Registry,
    _name: &str,
    _server: &McpServer,
    _approval: ApprovalPolicy,
) -> Result<Vec<String>, String> {
    let _ = DEFAULT_TIMEOUT_SECS;
    Err("this build of ruza does not include MCP support".into())
}
