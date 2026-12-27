//! Loading and AOT-caching capability-sandboxed WebAssembly tool plugins in the CLI.

use crate::config::WasmPluginConfig;
use ruza::Registry;
use ruza_tools::Workspace;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

/// Loads plugins configured in `config.toml` and any `*.toml` manifests in `<home>/plugins/` or
/// an explicit plugin directory, returning registered tool IDs and user notices.
pub fn load_plugins(
    registry: &mut Registry,
    workspace: &Workspace,
    home: &Path,
    extra_dir: Option<&Path>,
    configured: &BTreeMap<String, WasmPluginConfig>,
) -> Result<(Vec<String>, Vec<String>), String> {
    let mut manifests: Vec<(String, PathBuf, WasmPluginConfig)> = Vec::new();
    for (name, entry) in configured {
        let wasm_path = resolve_plugin_path(home, Path::new(&entry.wasm));
        manifests.push((name.clone(), wasm_path, entry.clone()));
    }
    let default_dir = home.join("plugins");
    for dir in [Some(default_dir.as_path()), extra_dir]
        .into_iter()
        .flatten()
    {
        if !dir.is_dir() {
            continue;
        }
        for manifest_path in manifest_paths(dir)? {
            let text = std::fs::read_to_string(&manifest_path).map_err(|error| {
                format!(
                    "cannot read WASM plugin manifest {}: {error}",
                    manifest_path.display()
                )
            })?;
            let cfg: WasmPluginConfig = toml::from_str(&text).map_err(|error| {
                format!(
                    "invalid WASM plugin manifest {}: {error}",
                    manifest_path.display()
                )
            })?;
            let name = manifest_path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("plugin")
                .to_owned();
            let base = manifest_path.parent().unwrap_or(dir);
            let wasm_path = resolve_plugin_path(base, Path::new(&cfg.wasm));
            manifests.push((name, wasm_path, cfg));
        }
    }
    if manifests.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }

    #[cfg(not(feature = "wasm"))]
    {
        let _ = (registry, workspace);
        return Err(
            "WASM tool plugins are configured, but this build omits WebAssembly support; rebuild ruza-cli with --features wasm"
                .into(),
        );
    }

    #[cfg(feature = "wasm")]
    {
        let cache_dir = home.join("cache").join("wasm");
        let mut tool_ids = Vec::with_capacity(manifests.len());
        let mut notices = Vec::new();
        for (fallback_name, wasm_path, cfg) in manifests {
            let id = cfg.id.unwrap_or(fallback_name);
            let version = cfg.version.unwrap_or_else(|| "1".into());
            let input_schema = match cfg.input_schema {
                Some(raw) => serde_json::from_str(&raw).map_err(|error| {
                    format!("invalid input_schema JSON for WASM plugin {id}: {error}")
                })?,
                None => serde_json::json!({"type": "object"}),
            };
            let output_schema = match cfg.output_schema {
                Some(raw) => serde_json::from_str(&raw).map_err(|error| {
                    format!("invalid output_schema JSON for WASM plugin {id}: {error}")
                })?,
                None => serde_json::json!({}),
            };
            let manifest = ruza::wasm_tools::WasmToolManifest {
                id: id.clone(),
                version,
                description: cfg.description.unwrap_or_default(),
                title: cfg.title,
                input_schema,
                output_schema,
                require_approval: cfg.require_approval,
                read_only: cfg.read_only,
                strict: false,
            };
            let capabilities = ruza::wasm_tools::WasmCapabilities {
                workspace_root: Some(workspace.root().to_path_buf()),
                allow_read_fs: cfg.allow_read_fs,
                allow_write_fs: cfg.allow_write_fs,
                allowed_http_hosts: cfg.allowed_http_hosts,
                allow_loopback_http: false,
            };
            let mut limits = ruza::wasm_tools::WasmToolLimits::default();
            if let Some(timeout_ms) = cfg.timeout_ms {
                limits.timeout_ms = timeout_ms;
            }
            if let Some(max_memory_bytes) = cfg.max_memory_bytes {
                limits.max_memory_bytes = max_memory_bytes;
            }
            let plugin = ruza::wasm_tools::WasmTool::load_cached(
                manifest,
                &wasm_path,
                capabilities,
                limits,
                &cache_dir,
            )
            .map_err(|error| {
                format!(
                    "cannot load WASM plugin {id} from {}: {error}",
                    wasm_path.display()
                )
            })?;
            let digest_short = plugin.sha256()[..12].to_owned();
            let cached = if plugin.loaded_from_cache() {
                "cached"
            } else {
                "compiled"
            };
            registry
                .register_wasm_tool(plugin)
                .map_err(|error| format!("cannot register WASM plugin {id}: {error}"))?;
            notices.push(format!(
                "Loaded WASM plugin `{id}` ({cached}, sha256:{digest_short})"
            ));
            tool_ids.push(id);
        }
        Ok((tool_ids, notices))
    }
}

/// Rust tooling files that live next to a plugin's source and are never plugin manifests.
const NON_MANIFEST_FILES: &[&str] = &[
    "Cargo.toml",
    "rust-toolchain.toml",
    "rustfmt.toml",
    ".rustfmt.toml",
    "clippy.toml",
    ".clippy.toml",
];

/// Lists the plugin manifests in `dir` in a stable order: every `*.toml` file except Rust tooling
/// files, so a plugin's own crate directory can be passed as a plugin directory.
fn manifest_paths(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let mut entries: Vec<PathBuf> = std::fs::read_dir(dir)
        .map_err(|error| {
            format!(
                "cannot read WASM plugin directory {}: {error}",
                dir.display()
            )
        })?
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|path| path.extension().and_then(|s| s.to_str()) == Some("toml"))
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_none_or(|name| !NON_MANIFEST_FILES.contains(&name))
        })
        .collect();
    entries.sort();
    Ok(entries)
}

fn resolve_plugin_path(base: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        base.join(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plugin_directories_skip_rust_tooling_files() {
        let dir = tempfile::tempdir().unwrap();
        for name in [
            "Cargo.toml",
            "rust-toolchain.toml",
            "b.toml",
            "a.toml",
            "notes.md",
        ] {
            std::fs::write(dir.path().join(name), "").unwrap();
        }
        let names: Vec<_> = manifest_paths(dir.path())
            .unwrap()
            .into_iter()
            .map(|path| path.file_name().unwrap().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, ["a.toml", "b.toml"]);
    }
}
