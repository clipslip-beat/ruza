//! User configuration and per-project data locations.
//!
//! Everything lives under `RUZA_HOME` (default `~/.ruza`):
//!
//! ```text
//! ~/.ruza/config.toml                       defaults for model, approvals and limits
//! ~/.ruza/projects/<name>-<hash>/ruza.db  sessions of one project directory
//! ```

use serde::Deserialize;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

/// Values read from `config.toml`. Command-line flags and environment variables take precedence.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Model as `provider/model`, for example `openai/gpt-5` or `anthropic/claude-sonnet-4-5`.
    pub model: Option<String>,
    /// More models to switch to with `/model` during a session.
    #[serde(default)]
    pub models: Vec<String>,
    /// Custom base URL for the model provider endpoint.
    pub base_url: Option<String>,
    /// Automatically discover additional models from `base_url` at startup for `/model`.
    pub discover_models: Option<bool>,
    /// Sampling temperature (`0.0..=2.0`).
    pub temperature: Option<f64>,
    /// `on-request` (default), `auto-edit` or `full-auto` (aliases: `ask`, `never`).
    pub approval: Option<String>,
    /// `workspace-write` (default) or `off`.
    pub sandbox: Option<String>,
    /// Let sandboxed commands use the network (default false).
    pub network: Option<bool>,
    /// Provider and search credentials (such as `OPENAI_API_KEY`) that shell commands may read.
    /// All of them are hidden from commands by default.
    #[serde(default)]
    pub pass_env: Vec<String>,
    /// Offer the `web_fetch` and `web_search` tools (default true).
    pub web: Option<bool>,
    /// Enable read-only specialist subagents (`explorer` and `reviewer`; default true).
    pub subagents: Option<bool>,
    /// Maximum concurrent specialist subagents (`1..=32`, default 8).
    pub max_subagents: Option<usize>,
    /// Maximum model calls per prompt.
    pub max_steps: Option<usize>,
    pub max_output_tokens: Option<u64>,
    /// History characters sent to the model with each prompt (default 400 000).
    pub context_chars: Option<usize>,
    /// Compact the session when its history reaches this many characters (default 75% of
    /// `context_chars`); 0 turns automatic compaction off. Only used with servers that cannot
    /// summarize conversations themselves.
    pub compact_at_chars: Option<usize>,
    /// Model context window in tokens (default: known per model, otherwise 128 000). Each request
    /// stays within it, minus `max_output_tokens`, by eliding older tool output.
    pub context_tokens: Option<u64>,
    /// Summarize older messages once unsummarized history exceeds this many tokens (default a
    /// quarter of `context_tokens`); 0 turns conversation compaction off.
    pub compact_at_tokens: Option<u64>,
    /// Models (`provider/model`) tried in order when the session model fails before replying,
    /// for example on rate limits or outages.
    #[serde(default)]
    pub fallback_models: Vec<String>,
    /// Title new sessions with the session model after the first reply (default true).
    pub titles: Option<bool>,
    /// MCP servers whose tools the agent may use, keyed by a short alphanumeric name.
    #[serde(default)]
    pub mcp_servers: BTreeMap<String, McpServer>,
    /// Capability-sandboxed WebAssembly tool plugins loaded into local sessions.
    #[serde(default)]
    pub wasm_plugins: BTreeMap<String, WasmPluginConfig>,
}

/// Configuration for one capability-sandboxed WebAssembly tool plugin.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "wasm"), allow(dead_code))]
pub struct WasmPluginConfig {
    /// Path to the compiled `.wasm` file (relative to `RUZA_HOME` or manifest directory).
    pub wasm: String,
    /// Optional explicit tool ID; defaults to the table key or manifest file stem.
    pub id: Option<String>,
    /// Exact immutable version string (defaults to `"1"`).
    pub version: Option<String>,
    /// Tool description shown to the model.
    pub description: Option<String>,
    /// Optional human-readable display title.
    pub title: Option<String>,
    /// JSON Schema string for tool inputs.
    pub input_schema: Option<String>,
    /// JSON Schema string for tool outputs.
    pub output_schema: Option<String>,
    /// Mark tool read-only (only honored when write/HTTP capabilities are disabled).
    #[serde(default)]
    pub read_only: bool,
    /// Override approval requirement (defaults to true when write/HTTP capabilities are granted).
    pub require_approval: Option<bool>,
    /// Grant read-only workspace filesystem access.
    #[serde(default)]
    pub allow_read_fs: bool,
    /// Grant workspace filesystem write access (blocks `.git/hooks` and `.git/config`).
    #[serde(default)]
    pub allow_write_fs: bool,
    /// Explicit host allowlist for outbound HTTP requests.
    #[serde(default)]
    pub allowed_http_hosts: Vec<String>,
    /// Optional per-call timeout in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Optional per-call linear memory cap in bytes.
    pub max_memory_bytes: Option<usize>,
}

/// One MCP server: either a command started over stdio or a Streamable HTTP URL.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpServer {
    pub command: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    pub url: Option<String>,
    /// Extra HTTP headers, e.g. authorization. Values starting with `$` are read from the environment.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// Tools to expose; `["*"]` (the default) exposes every tool the server lists.
    pub tools: Option<Vec<String>>,
    /// Run this server's tools without asking (default false).
    #[serde(default)]
    pub trust: bool,
    pub timeout_secs: Option<u64>,
}

pub fn home() -> Result<PathBuf, String> {
    if let Some(home) = std::env::var_os("RUZA_HOME").filter(|value| !value.is_empty()) {
        return Ok(PathBuf::from(home));
    }
    let user = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .filter(|value| !value.is_empty())
        .ok_or("cannot find the home directory; set RUZA_HOME")?;
    Ok(PathBuf::from(user).join(".ruza"))
}

pub fn load(home: &Path) -> Result<Config, String> {
    let path = home.join("config.toml");
    match std::fs::read_to_string(&path) {
        Ok(text) => {
            toml::from_str(&text).map_err(|error| format!("invalid {}: {error}", path.display()))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Config::default()),
        Err(error) => Err(format!("cannot read {}: {error}", path.display())),
    }
}

/// Session database for a project directory. Each project gets its own database, so separate
/// projects can run side by side while one project is served by a single process at a time.
pub fn project_database(home: &Path, root: &Path) -> PathBuf {
    let name: String = root
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "root".into())
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .take(40)
        .collect();
    let digest = fnv1a(root.to_string_lossy().as_bytes());
    home.join("projects")
        .join(format!("{name}-{digest:016x}"))
        .join("ruza.db")
}

/// Stable 64-bit FNV-1a. Unlike `DefaultHasher`, its output never changes between Rust releases,
/// so it can name directories and versions that must stay the same across upgrades.
pub fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_paths_are_stable_and_readable() {
        let home = Path::new("/home/u/.ruza");
        let path = project_database(home, Path::new("/work/My App"));
        assert_eq!(path, project_database(home, Path::new("/work/My App")));
        assert!(path.to_string_lossy().contains("projects/My-App-"));
        assert_ne!(path, project_database(home, Path::new("/other/My App")));
        // Reference vectors of 64-bit FNV-1a.
        assert_eq!(fnv1a(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a(b"a"), 0xaf63_dc4c_8601_ec8c);
    }

    #[test]
    fn config_rejects_unknown_keys_and_parses_subagent_and_endpoint_fields() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("config.toml"),
            "model = \"openai/gpt-5\"\n\
             base_url = \"http://127.0.0.1:11434/v1\"\n\
             discover_models = true\n\
             temperature = 0.2\n\
             approval = \"auto-edit\"\n\
             subagents = false\n\
             max_subagents = 12\n",
        )
        .unwrap();
        let config = load(dir.path()).unwrap();
        assert_eq!(config.model.as_deref(), Some("openai/gpt-5"));
        assert_eq!(
            config.base_url.as_deref(),
            Some("http://127.0.0.1:11434/v1")
        );
        assert_eq!(config.discover_models, Some(true));
        assert_eq!(config.temperature, Some(0.2));
        assert_eq!(config.subagents, Some(false));
        assert_eq!(config.max_subagents, Some(12));
        std::fs::write(
            dir.path().join("config.toml"),
            "[mcp_servers.docs]\ncommand = \"docs-mcp\"\nargs = [\"--stdio\"]\n",
        )
        .unwrap();
        let config = load(dir.path()).unwrap();
        assert_eq!(
            config.mcp_servers["docs"].command.as_deref(),
            Some("docs-mcp")
        );
        std::fs::write(dir.path().join("config.toml"), "modle = \"x\"\n").unwrap();
        assert!(load(dir.path()).unwrap_err().contains("unknown field"));
        assert!(load(&dir.path().join("missing")).unwrap().model.is_none());
    }
}
