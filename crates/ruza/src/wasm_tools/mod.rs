//! Capability-sandboxed WebAssembly plugin tools.
//!
//! Supports both WebAssembly Component Model plugins (`ruza:tool-plugin@0.1.0`) and zero-toolchain
//! Core WebAssembly modules (`ruza_tool_v1`), sharing deterministic resource limits, AOT caching,
//! and cross-platform capability confinement (workspace-scoped FS and allowlisted SSRF-safe HTTP).

pub mod cache;

use crate::{Error, Result, ToolContext, ToolDefinition};
use cache::WasmAotCache;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::Read,
    net::IpAddr,
    path::{Component as PathComponent, Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use wasmtime::{
    Caller, Config, Engine, Linker as CoreLinker, Module, Store, StoreLimits, StoreLimitsBuilder,
    UpdateDeadline,
    component::{HasSelf, InstancePre, Linker as ComponentLinker},
};

mod bindings {
    wasmtime::component::bindgen!({
        path: "src/wasm_tools/wit",
        world: "tool-plugin",
    });
}

const DEFAULT_MAX_WASM_BYTES: u64 = 32 * 1024 * 1024;
const DEFAULT_MAX_MEMORY_BYTES: usize = 32 * 1024 * 1024;
const DEFAULT_MAX_STACK_BYTES: usize = 512 * 1024;
const DEFAULT_MAX_FUEL: u64 = 500_000_000;
const DEFAULT_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_MAX_OUTPUT_BYTES: usize = 1024 * 1024;
const DEFAULT_MAX_FS_BYTES: usize = 2 * 1024 * 1024;
const MAX_SYMLINK_HOPS: usize = 16;
const ENGINE_TAG: &str = "wasmtime-51:tool-plugin-v1:speed:canonical-nan";

static PLUGIN_SLOTS: Semaphore = Semaphore::const_new(4);

/// Execution ABI detected from the WebAssembly binary header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WasmAbi {
    /// Component Model plugin implementing `ruza:tool-plugin@0.1.0`.
    Component,
    /// Core WebAssembly module implementing `memory`, `alloc(i32)->i32`, `execute(i32,i32)->i32`.
    CoreModule,
}

/// Static declaration metadata for a WebAssembly tool plugin.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WasmToolManifest {
    pub id: String,
    pub version: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default = "default_object_schema")]
    pub input_schema: Value,
    #[serde(default = "default_any_schema")]
    pub output_schema: Value,
    #[serde(default)]
    pub require_approval: Option<bool>,
    #[serde(default)]
    pub read_only: bool,
    #[serde(default)]
    pub strict: bool,
}

fn default_object_schema() -> Value {
    serde_json::json!({"type": "object"})
}

fn default_any_schema() -> Value {
    serde_json::json!({})
}

/// Explicit host capabilities granted to a WASM tool plugin.
///
/// By default every capability is denied (pure computation only).
#[derive(Clone, Debug, Default)]
pub struct WasmCapabilities {
    /// Workspace root confining `read_file`, `write_file`, and `list_dir`.
    pub workspace_root: Option<PathBuf>,
    /// Allow reading files and listing directories inside `workspace_root`.
    pub allow_read_fs: bool,
    /// Allow creating/writing files inside `workspace_root` (blocks `.git/hooks` and `.git/config`).
    pub allow_write_fs: bool,
    /// Explicit host allowlist for outbound HTTP requests (e.g. `api.example.com` or `127.0.0.1:8080`).
    pub allowed_http_hosts: Vec<String>,
    /// Allow loopback targets when explicitly listed in `allowed_http_hosts` (false by default).
    pub allow_loopback_http: bool,
}

/// Resource bounds enforced independently of plugin code.
#[derive(Clone, Debug)]
pub struct WasmToolLimits {
    pub max_wasm_bytes: u64,
    pub max_memory_bytes: usize,
    pub max_stack_bytes: usize,
    pub max_fuel: u64,
    pub timeout_ms: u64,
    pub max_output_bytes: usize,
    pub max_fs_bytes: usize,
}

impl Default for WasmToolLimits {
    fn default() -> Self {
        Self {
            max_wasm_bytes: DEFAULT_MAX_WASM_BYTES,
            max_memory_bytes: DEFAULT_MAX_MEMORY_BYTES,
            max_stack_bytes: DEFAULT_MAX_STACK_BYTES,
            max_fuel: DEFAULT_MAX_FUEL,
            timeout_ms: DEFAULT_TIMEOUT_MS,
            max_output_bytes: DEFAULT_MAX_OUTPUT_BYTES,
            max_fs_bytes: DEFAULT_MAX_FS_BYTES,
        }
    }
}

enum CompiledArtifact {
    Component(InstancePre<PluginState>),
    CoreModule(Module),
}

/// A precompiled, content-addressed WebAssembly tool ready to register with [`crate::Registry`].
#[derive(Clone)]
pub struct WasmTool {
    inner: Arc<WasmToolInner>,
}

struct WasmToolInner {
    definition: ToolDefinition,
    sha256: String,
    abi: WasmAbi,
    cache_hit: bool,
    engine: Engine,
    artifact: CompiledArtifact,
    capabilities: ResolvedCapabilities,
    limits: WasmToolLimits,
}

#[derive(Clone, Debug)]
struct ResolvedCapabilities {
    workspace_root: Option<PathBuf>,
    allow_read_fs: bool,
    allow_write_fs: bool,
    allowed_http_hosts: Vec<String>,
    allow_loopback_http: bool,
}

fn invalid(message: impl Into<String>) -> Error {
    Error::Invalid(format!("WASM tool: {}", message.into()))
}

fn detect_abi(bytes: &[u8]) -> Result<WasmAbi> {
    if bytes.len() < 8 || &bytes[0..4] != b"\0asm" {
        return Err(invalid(
            "binary does not start with WebAssembly magic header",
        ));
    }
    // Core modules carry version 1 (01 00 00 00); Component Model binaries carry layer 1 (.. .. 01 00).
    if &bytes[4..8] == b"\x01\x00\x00\x00" {
        Ok(WasmAbi::CoreModule)
    } else if bytes[6] == 0x01 && bytes[7] == 0x00 {
        Ok(WasmAbi::Component)
    } else {
        Err(invalid("unsupported WebAssembly binary version"))
    }
}

fn build_engine(max_stack: usize) -> Result<Engine> {
    let mut config = Config::new();
    config
        .wasm_component_model(true)
        .cranelift_opt_level(wasmtime::OptLevel::Speed)
        .cranelift_nan_canonicalization(true)
        .relaxed_simd_deterministic(true)
        .consume_fuel(true)
        .epoch_interruption(true)
        .max_wasm_stack(max_stack);
    Engine::new(&config).map_err(|_| invalid("failed to initialize Wasmtime engine"))
}

impl WasmTool {
    /// Loads and compiles a WASM tool from disk without caching.
    pub fn load(
        manifest: WasmToolManifest,
        path: impl AsRef<Path>,
        capabilities: WasmCapabilities,
        limits: WasmToolLimits,
    ) -> Result<Self> {
        Self::load_inner(manifest, path.as_ref(), capabilities, limits, None)
    }

    /// Loads a WASM tool from disk using a private AOT cache directory for instant subsequent startups.
    pub fn load_cached(
        manifest: WasmToolManifest,
        path: impl AsRef<Path>,
        capabilities: WasmCapabilities,
        limits: WasmToolLimits,
        cache_dir: impl AsRef<Path>,
    ) -> Result<Self> {
        let cache = WasmAotCache::open(cache_dir)?;
        Self::load_inner(manifest, path.as_ref(), capabilities, limits, Some(&cache))
    }

    /// Compiles a WASM tool directly from in-memory bytes (optionally using an AOT cache).
    pub fn from_bytes(
        manifest: WasmToolManifest,
        bytes: &[u8],
        capabilities: WasmCapabilities,
        limits: WasmToolLimits,
        cache: Option<&WasmAotCache>,
    ) -> Result<Self> {
        validate_manifest(&manifest, &capabilities, &limits)?;
        if bytes.len() as u64 > limits.max_wasm_bytes {
            return Err(invalid("WASM binary size exceeds limit"));
        }
        let abi = detect_abi(bytes)?;
        let sha256 = format!("{:x}", Sha256::digest(bytes));
        let resolved_caps = resolve_capabilities(capabilities)?;
        let engine = build_engine(limits.max_stack_bytes)?;
        let (artifact, cache_hit) = match abi {
            WasmAbi::Component => {
                let (component, hit) = match cache {
                    Some(cache) => cache.load_or_compile_component(&engine, ENGINE_TAG, bytes)?,
                    None => (
                        wasmtime::component::Component::new(&engine, bytes)
                            .map_err(|_| invalid("invalid WebAssembly component"))?,
                        false,
                    ),
                };
                let mut linker = ComponentLinker::new(&engine);
                bindings::ToolPlugin::add_to_linker::<_, HasSelf<_>>(&mut linker, |state| state)
                    .map_err(|_| invalid("failed to wire component host bridge"))?;
                let pre = linker.instantiate_pre(&component).map_err(|_| {
                    invalid("component imports do not match ruza:tool-plugin@0.1.0")
                })?;
                (CompiledArtifact::Component(pre), hit)
            }
            WasmAbi::CoreModule => {
                let (module, hit) = match cache {
                    Some(cache) => cache.load_or_compile_module(&engine, ENGINE_TAG, bytes)?,
                    None => (
                        Module::new(&engine, bytes)
                            .map_err(|_| invalid("invalid WebAssembly core module"))?,
                        false,
                    ),
                };
                validate_core_module(&module)?;
                (CompiledArtifact::CoreModule(module), hit)
            }
        };

        let has_side_effect_caps =
            resolved_caps.allow_write_fs || !resolved_caps.allowed_http_hosts.is_empty();
        let require_approval = manifest.require_approval.unwrap_or(has_side_effect_caps);
        let read_only = manifest.read_only && !has_side_effect_caps;
        let definition = ToolDefinition {
            id: manifest.id,
            version: manifest.version,
            description: manifest.description,
            title: manifest.title,
            request_context_schema: None,
            input_schema: manifest.input_schema,
            output_schema: manifest.output_schema,
            require_approval,
            read_only,
            strict: manifest.strict,
        };

        Ok(Self {
            inner: Arc::new(WasmToolInner {
                definition,
                sha256,
                abi,
                cache_hit,
                engine,
                artifact,
                capabilities: resolved_caps,
                limits,
            }),
        })
    }

    fn load_inner(
        manifest: WasmToolManifest,
        path: &Path,
        capabilities: WasmCapabilities,
        limits: WasmToolLimits,
        cache: Option<&WasmAotCache>,
    ) -> Result<Self> {
        let file = File::open(path)?;
        if file.metadata()?.len() > limits.max_wasm_bytes {
            return Err(invalid("WASM binary size exceeds limit"));
        }
        let mut bytes = Vec::new();
        file.take(limits.max_wasm_bytes + 1)
            .read_to_end(&mut bytes)?;
        Self::from_bytes(manifest, &bytes, capabilities, limits, cache)
    }

    /// Tool definition frozen on registration.
    pub fn definition(&self) -> &ToolDefinition {
        &self.inner.definition
    }

    /// Content-addressed SHA-256 digest of the compiled WASM binary.
    pub fn sha256(&self) -> &str {
        &self.inner.sha256
    }

    /// Detected execution ABI (`Component` or `CoreModule`).
    pub fn abi(&self) -> WasmAbi {
        self.inner.abi
    }

    /// Whether the artifact was loaded from an existing AOT disk cache entry.
    pub fn loaded_from_cache(&self) -> bool {
        self.inner.cache_hit
    }

    /// Executes the WASM tool inside a fresh bounded `Store`.
    pub async fn execute(&self, context: ToolContext, input: Value) -> Result<Value> {
        let input_json = serde_json::to_string(&input)?;
        let limits = self.inner.limits.clone();
        let deadline = Instant::now()
            .checked_add(Duration::from_millis(limits.timeout_ms))
            .ok_or_else(|| invalid("invalid deadline"))?;
        let cancel = context.cancelled.child_token();
        let _cancel_guard = cancel.clone().drop_guard();
        let permit = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(Error::KnownToolFailure {
                code: crate::ErrorCode::custom("wasm_tool_cancelled"),
                message: "WASM tool execution was cancelled".into(),
                retryable: false,
            }),
            _ = tokio::time::sleep_until(deadline.into()) => return Err(Error::KnownToolFailure {
                code: crate::ErrorCode::custom("wasm_tool_timeout"),
                message: "WASM tool execution exceeded time limit".into(),
                retryable: false,
            }),
            permit = PLUGIN_SLOTS.acquire() => permit.map_err(|_| invalid("WASM plugin runner unavailable"))?,
        };

        let inner = self.inner.clone();
        let watch_engine = inner.engine.clone();
        let finished = CancellationToken::new();
        let watch_finished = finished.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = watch_finished.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(5)) => watch_engine.increment_epoch(),
                }
            }
        });
        let finished_guard = finished.drop_guard();
        let handle = tokio::runtime::Handle::current();

        let (tx, rx) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .name("ruza-wasm-tool".into())
            .spawn(move || {
                let _permit = permit;
                let _finished = finished_guard;
                let result = run_plugin_sync(inner, context, input_json, cancel, deadline, handle);
                let _ = tx.send(result);
            })?;
        rx.await
            .map_err(|_| Error::Internal("WASM tool worker exited unexpectedly".into()))?
    }
}

fn validate_manifest(
    manifest: &WasmToolManifest,
    capabilities: &WasmCapabilities,
    limits: &WasmToolLimits,
) -> Result<()> {
    if manifest.id.is_empty()
        || manifest.id.len() > 128
        || manifest.version.is_empty()
        || manifest.version.len() > 128
        || manifest.id == "ruza_memory_update"
    {
        return Err(invalid("invalid tool id or version"));
    }
    if limits.max_memory_bytes == 0
        || limits.max_stack_bytes == 0
        || limits.max_fuel == 0
        || limits.timeout_ms == 0
        || limits.max_output_bytes == 0
    {
        return Err(invalid("resource limits must be non-zero"));
    }
    if (capabilities.allow_read_fs || capabilities.allow_write_fs)
        && capabilities.workspace_root.is_none()
    {
        return Err(invalid(
            "workspace_root is required when filesystem capabilities are enabled",
        ));
    }
    crate::schema::compile(&manifest.input_schema)?;
    crate::schema::compile(&manifest.output_schema)?;
    Ok(())
}

fn resolve_capabilities(capabilities: WasmCapabilities) -> Result<ResolvedCapabilities> {
    let workspace_root = match capabilities.workspace_root {
        Some(path) => {
            let real = fs::canonicalize(&path)?;
            if !real.is_dir() {
                return Err(invalid("workspace_root must be a directory"));
            }
            Some(real)
        }
        None => None,
    };
    let allowed_http_hosts = capabilities
        .allowed_http_hosts
        .into_iter()
        .map(|host| host.trim().to_ascii_lowercase())
        .filter(|host| !host.is_empty())
        .collect();
    Ok(ResolvedCapabilities {
        workspace_root,
        allow_read_fs: capabilities.allow_read_fs,
        allow_write_fs: capabilities.allow_write_fs,
        allowed_http_hosts,
        allow_loopback_http: capabilities.allow_loopback_http,
    })
}

fn validate_core_module(module: &Module) -> Result<()> {
    let mut has_memory = false;
    let mut has_alloc = false;
    let mut has_execute = false;
    for export in module.exports() {
        match export.name() {
            "memory" if export.ty().memory().is_some() => has_memory = true,
            "alloc" => has_alloc = true,
            "execute" => has_execute = true,
            _ => {}
        }
    }
    if !has_memory || !has_alloc || !has_execute {
        return Err(invalid(
            "core module must export `memory`, `alloc(i32)->i32`, and `execute(i32,i32)->i32`",
        ));
    }
    for import in module.imports() {
        if import.module() != "ruza_host" {
            return Err(invalid(format!(
                "unsupported core module import module `{}`",
                import.module()
            )));
        }
    }
    Ok(())
}

struct PluginState {
    resource: StoreLimits,
    capabilities: ResolvedCapabilities,
    limits: WasmToolLimits,
    context: ToolContext,
    cancel: CancellationToken,
    deadline: Instant,
    handle: tokio::runtime::Handle,
    output: Option<String>,
    error: Option<String>,
    side_effect_occurred: bool,
}

impl PluginState {
    fn check_active(&self) -> std::result::Result<(), String> {
        if self.cancel.is_cancelled() || Instant::now() >= self.deadline {
            return Err("execution stopped".into());
        }
        Ok(())
    }

    fn host_read_file(&self, path: &str) -> std::result::Result<String, String> {
        self.check_active()?;
        if !self.capabilities.allow_read_fs {
            return Err("filesystem read capability is not granted".into());
        }
        let root = self
            .capabilities
            .workspace_root
            .as_deref()
            .ok_or_else(|| "workspace root is not configured".to_owned())?;
        let resolved = resolve_confined_path(root, path)?;
        let file = open_confined_read(root, &resolved)?;
        if file.metadata().map_err(|e| e.to_string())?.len() as usize > self.limits.max_fs_bytes {
            return Err("file exceeds WASM read size limit".into());
        }
        let mut content = String::new();
        file.take(self.limits.max_fs_bytes as u64 + 1)
            .read_to_string(&mut content)
            .map_err(|e| e.to_string())?;
        if content.len() > self.limits.max_fs_bytes {
            return Err("file exceeds WASM read size limit".into());
        }
        Ok(content)
    }

    fn host_write_file(&mut self, path: &str, content: &str) -> std::result::Result<(), String> {
        self.check_active()?;
        if !self.capabilities.allow_write_fs {
            return Err("filesystem write capability is not granted".into());
        }
        if content.len() > self.limits.max_fs_bytes {
            return Err("content exceeds WASM write size limit".into());
        }
        let root = self
            .capabilities
            .workspace_root
            .as_deref()
            .ok_or_else(|| "workspace root is not configured".to_owned())?;
        let resolved = resolve_confined_path(root, path)?;
        if is_protected_git_path(root, &resolved) {
            return Err("modifying protected .git metadata is forbidden".into());
        }
        self.side_effect_occurred = true;
        write_confined_file(root, &resolved, content.as_bytes())
    }

    fn host_list_dir(&self, path: &str) -> std::result::Result<Vec<String>, String> {
        self.check_active()?;
        if !self.capabilities.allow_read_fs {
            return Err("filesystem read capability is not granted".into());
        }
        let root = self
            .capabilities
            .workspace_root
            .as_deref()
            .ok_or_else(|| "workspace root is not configured".to_owned())?;
        let resolved = resolve_confined_path(root, path)?;
        let mut entries = Vec::new();
        for entry in fs::read_dir(&resolved).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            entries.push(entry.file_name().to_string_lossy().into_owned());
            if entries.len() >= 1024 {
                break;
            }
        }
        entries.sort();
        Ok(entries)
    }

    fn host_progress(&self, text: &str) {
        if !text.is_empty() {
            self.context.progress(text);
        }
    }

    fn host_http_request(
        &mut self,
        method: &str,
        url: &str,
        body: Option<String>,
    ) -> std::result::Result<String, String> {
        self.check_active()?;
        if self.capabilities.allowed_http_hosts.is_empty() {
            return Err("HTTP capability is not granted".into());
        }
        let method_upper = method.trim().to_ascii_uppercase();
        if !matches!(method_upper.as_str(), "GET" | "POST" | "PUT" | "HEAD") {
            return Err("unsupported HTTP method".into());
        }
        let (host, port) = parse_http_host_port(url)?;
        let host_lower = host.to_ascii_lowercase();
        let host_with_port = format!("{host_lower}:{port}");
        if !self
            .capabilities
            .allowed_http_hosts
            .iter()
            .any(|allowed| allowed == &host_lower || allowed == &host_with_port)
        {
            return Err(format!(
                "HTTP host `{host}` is not in the capability allowlist"
            ));
        }
        #[cfg(feature = "mcp")]
        {
            let max_bytes = self.limits.max_output_bytes;
            let allow_loopback = self.capabilities.allow_loopback_http;
            let deadline = self.deadline;
            let cancel = self.cancel.clone();
            self.side_effect_occurred = true;
            self.handle.block_on(async move {
                validate_http_dns(&host, port, allow_loopback).await?;
                let client = reqwest::Client::builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .timeout(deadline.saturating_duration_since(Instant::now()).max(Duration::from_millis(50)))
                    .build()
                    .map_err(|e| e.to_string())?;
                let req_method = reqwest::Method::from_bytes(method_upper.as_bytes())
                    .map_err(|e| e.to_string())?;
                let mut req = client.request(req_method, url);
                if let Some(body) = body {
                    if body.len() > max_bytes {
                        return Err("HTTP request body exceeds limit".into());
                    }
                    req = req.body(body);
                }
                let response = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err("cancelled".into()),
                    _ = tokio::time::sleep_until(deadline.into()) => return Err("time limit exceeded".into()),
                    res = req.send() => res.map_err(|e| e.to_string())?,
                };
                if !response.status().is_success() {
                    return Err(format!("HTTP status {}", response.status().as_u16()));
                }
                let bytes = response.bytes().await.map_err(|e| e.to_string())?;
                if bytes.len() > max_bytes {
                    return Err("HTTP response exceeds limit".into());
                }
                String::from_utf8(bytes.to_vec()).map_err(|_| "HTTP response is not valid UTF-8".into())
            })
        }
        #[cfg(not(feature = "mcp"))]
        {
            let _ = (port, body);
            Err("HTTP client support requires compiling ruza with feature `mcp`".into())
        }
    }
}

impl bindings::ruza::tool_plugin::host::Host for PluginState {
    fn read_file(&mut self, path: String) -> std::result::Result<String, String> {
        self.host_read_file(&path)
    }
    fn write_file(&mut self, path: String, content: String) -> std::result::Result<(), String> {
        self.host_write_file(&path, &content)
    }
    fn list_dir(&mut self, path: String) -> std::result::Result<Vec<String>, String> {
        self.host_list_dir(&path)
    }
    fn progress(&mut self, text: String) {
        self.host_progress(&text);
    }
    fn http_request(
        &mut self,
        method: String,
        url: String,
        body: Option<String>,
    ) -> std::result::Result<String, String> {
        self.host_http_request(&method, &url, body)
    }
}

fn run_plugin_sync(
    inner: Arc<WasmToolInner>,
    context: ToolContext,
    input_json: String,
    cancel: CancellationToken,
    deadline: Instant,
    handle: tokio::runtime::Handle,
) -> Result<Value> {
    if cancel.is_cancelled() || Instant::now() >= deadline {
        return Err(Error::KnownToolFailure {
            code: crate::ErrorCode::custom("wasm_tool_stopped"),
            message: "WASM tool execution stopped before start".into(),
            retryable: false,
        });
    }
    let resource = StoreLimitsBuilder::new()
        .memory_size(inner.limits.max_memory_bytes)
        .memories(2)
        .tables(8)
        .table_elements(100_000)
        .instances(32)
        .trap_on_grow_failure(true)
        .build();
    let mut store = Store::new(
        &inner.engine,
        PluginState {
            resource,
            capabilities: inner.capabilities.clone(),
            limits: inner.limits.clone(),
            context,
            cancel: cancel.clone(),
            deadline,
            handle,
            output: None,
            error: None,
            side_effect_occurred: false,
        },
    );
    store.limiter(|state| &mut state.resource);
    store
        .set_fuel(inner.limits.max_fuel)
        .map_err(|_| invalid("failed to configure WASM fuel"))?;
    store.set_epoch_deadline(1);
    let epoch_cancel = cancel.clone();
    store.epoch_deadline_callback(move |_| {
        if epoch_cancel.is_cancelled() || Instant::now() >= deadline {
            return Err(wasmtime::Error::msg("WASM tool execution stopped"));
        }
        Ok(UpdateDeadline::Continue(1))
    });

    let raw_result: std::result::Result<String, String> = match &inner.artifact {
        CompiledArtifact::Component(pre) => {
            let instance = pre
                .instantiate(&mut store)
                .map_err(|_| invalid("component instantiation failed"))?;
            let func = instance
                .get_typed_func::<(&str,), (std::result::Result<String, String>,)>(
                    &mut store, "execute",
                )
                .map_err(|_| invalid("component `execute` export signature mismatch"))?;
            match func.call(&mut store, (&input_json,)) {
                Ok((res,)) => res,
                Err(_) => return Err(classify_trap(store.data(), deadline)),
            }
        }
        CompiledArtifact::CoreModule(module) => {
            let mut linker = CoreLinker::new(&inner.engine);
            wire_core_host_functions(&mut linker)?;
            let instance = linker
                .instantiate(&mut store, module)
                .map_err(|_| invalid("core module instantiation failed"))?;
            let memory = instance
                .get_memory(&mut store, "memory")
                .ok_or_else(|| invalid("core module missing `memory` export"))?;
            let alloc = instance
                .get_typed_func::<i32, i32>(&mut store, "alloc")
                .map_err(|_| invalid("core module `alloc` must have signature (i32) -> i32"))?;
            let execute = instance
                .get_typed_func::<(i32, i32), i32>(&mut store, "execute")
                .map_err(|_| {
                    invalid("core module `execute` must have signature (i32, i32) -> i32")
                })?;

            let input_bytes = input_json.as_bytes();
            let input_len = i32::try_from(input_bytes.len())
                .map_err(|_| invalid("input JSON exceeds WASM pointer range"))?;
            let input_ptr = match alloc.call(&mut store, input_len) {
                Ok(ptr) => ptr,
                Err(_) => return Err(classify_trap(store.data(), deadline)),
            };
            if input_len > 0 {
                memory
                    .write(&mut store, input_ptr as usize, input_bytes)
                    .map_err(|_| invalid("failed to write input into WASM memory"))?;
            }
            match execute.call(&mut store, (input_ptr, input_len)) {
                Ok(0) => match store.data_mut().output.take() {
                    Some(output) => Ok(output),
                    None => Err("WASM plugin returned 0 without calling set_output".into()),
                },
                Ok(_) => Err(store
                    .data_mut()
                    .error
                    .take()
                    .unwrap_or_else(|| "WASM plugin returned non-zero status".into())),
                Err(_) => return Err(classify_trap(store.data(), deadline)),
            }
        }
    };

    if store.data().cancel.is_cancelled() || Instant::now() >= deadline {
        return Err(classify_trap(store.data(), deadline));
    }

    match raw_result {
        Ok(output_json) => {
            if output_json.len() > inner.limits.max_output_bytes {
                return Err(Error::KnownToolFailure {
                    code: crate::ErrorCode::custom("wasm_tool_output_limit"),
                    message: "WASM tool output exceeds byte limit".into(),
                    retryable: false,
                });
            }
            serde_json::from_str(&output_json).map_err(|_| Error::KnownToolFailure {
                code: crate::ErrorCode::custom("wasm_tool_invalid_json"),
                message: "WASM tool output must be valid JSON".into(),
                retryable: false,
            })
        }
        Err(message) => {
            if store.data().side_effect_occurred {
                Err(Error::Internal(format!(
                    "WASM tool failed after external side effect: {message}"
                )))
            } else {
                Err(Error::KnownToolFailure {
                    code: crate::ErrorCode::custom("wasm_tool_failed"),
                    message,
                    retryable: false,
                })
            }
        }
    }
}

fn classify_trap(state: &PluginState, deadline: Instant) -> Error {
    if state.side_effect_occurred {
        return Error::Internal("WASM tool trapped after external side effect".into());
    }
    let (code, message) = if state.cancel.is_cancelled() {
        ("wasm_tool_cancelled", "WASM tool was cancelled")
    } else if Instant::now() >= deadline {
        ("wasm_tool_timeout", "WASM tool exceeded time limit")
    } else {
        (
            "wasm_tool_trapped",
            "WASM tool trapped or exhausted fuel/memory",
        )
    };
    Error::KnownToolFailure {
        code: crate::ErrorCode::custom(code),
        message: message.into(),
        retryable: false,
    }
}

fn read_guest_str(caller: &mut Caller<'_, PluginState>, ptr: i32, len: i32) -> Option<String> {
    if ptr < 0 || len < 0 {
        return None;
    }
    let mem = caller.get_export("memory")?.into_memory()?;
    let data = mem.data(&caller);
    let start = ptr as usize;
    let end = start.checked_add(len as usize)?;
    if end > data.len() {
        return None;
    }
    std::str::from_utf8(&data[start..end])
        .ok()
        .map(str::to_owned)
}

fn write_guest_bytes(
    caller: &mut Caller<'_, PluginState>,
    out_ptr: i32,
    out_cap: i32,
    bytes: &[u8],
) -> i32 {
    if out_ptr < 0 || out_cap < 0 {
        return -4;
    }
    if bytes.len() > out_cap as usize {
        return -3;
    }
    let Some(mem) = caller.get_export("memory").and_then(|e| e.into_memory()) else {
        return -4;
    };
    if mem.write(&mut *caller, out_ptr as usize, bytes).is_err() {
        return -4;
    }
    i32::try_from(bytes.len()).unwrap_or(-3)
}

fn wire_core_host_functions(linker: &mut CoreLinker<PluginState>) -> Result<()> {
    linker
        .func_wrap(
            "ruza_host",
            "set_output",
            |mut caller: Caller<'_, PluginState>, ptr: i32, len: i32| -> i32 {
                let max = caller.data().limits.max_output_bytes;
                if len < 0 || len as usize > max {
                    return -1;
                }
                let Some(text) = read_guest_str(&mut caller, ptr, len) else {
                    return -1;
                };
                caller.data_mut().output = Some(text);
                0
            },
        )
        .map_err(|_| invalid("failed to link set_output"))?;

    linker
        .func_wrap(
            "ruza_host",
            "set_error",
            |mut caller: Caller<'_, PluginState>, ptr: i32, len: i32| -> i32 {
                if len < 0 || len as usize > 4096 {
                    return -1;
                }
                let Some(text) = read_guest_str(&mut caller, ptr, len) else {
                    return -1;
                };
                caller.data_mut().error = Some(text);
                0
            },
        )
        .map_err(|_| invalid("failed to link set_error"))?;

    linker
        .func_wrap(
            "ruza_host",
            "progress",
            |mut caller: Caller<'_, PluginState>, ptr: i32, len: i32| {
                if len > 0
                    && len as usize <= 4096
                    && let Some(text) = read_guest_str(&mut caller, ptr, len)
                {
                    caller.data().host_progress(&text);
                }
            },
        )
        .map_err(|_| invalid("failed to link progress"))?;

    linker
        .func_wrap(
            "ruza_host",
            "read_file",
            |mut caller: Caller<'_, PluginState>,
             path_ptr: i32,
             path_len: i32,
             out_ptr: i32,
             out_cap: i32|
             -> i32 {
                let Some(path) = read_guest_str(&mut caller, path_ptr, path_len) else {
                    return -4;
                };
                match caller.data().host_read_file(&path) {
                    Ok(content) => {
                        write_guest_bytes(&mut caller, out_ptr, out_cap, content.as_bytes())
                    }
                    Err(msg) if msg.contains("capability") => -1,
                    Err(_) => -2,
                }
            },
        )
        .map_err(|_| invalid("failed to link read_file"))?;

    linker
        .func_wrap(
            "ruza_host",
            "write_file",
            |mut caller: Caller<'_, PluginState>,
             path_ptr: i32,
             path_len: i32,
             data_ptr: i32,
             data_len: i32|
             -> i32 {
                let Some(path) = read_guest_str(&mut caller, path_ptr, path_len) else {
                    return -4;
                };
                let Some(content) = read_guest_str(&mut caller, data_ptr, data_len) else {
                    return -4;
                };
                match caller.data_mut().host_write_file(&path, &content) {
                    Ok(()) => 0,
                    Err(msg) if msg.contains("capability") || msg.contains("forbidden") => -1,
                    Err(_) => -2,
                }
            },
        )
        .map_err(|_| invalid("failed to link write_file"))?;

    linker
        .func_wrap(
            "ruza_host",
            "list_dir",
            |mut caller: Caller<'_, PluginState>,
             path_ptr: i32,
             path_len: i32,
             out_ptr: i32,
             out_cap: i32|
             -> i32 {
                let Some(path) = read_guest_str(&mut caller, path_ptr, path_len) else {
                    return -4;
                };
                match caller.data().host_list_dir(&path) {
                    Ok(entries) => match serde_json::to_vec(&entries) {
                        Ok(bytes) => write_guest_bytes(&mut caller, out_ptr, out_cap, &bytes),
                        Err(_) => -2,
                    },
                    Err(msg) if msg.contains("capability") => -1,
                    Err(_) => -2,
                }
            },
        )
        .map_err(|_| invalid("failed to link list_dir"))?;

    linker
        .func_wrap(
            "ruza_host",
            "http_request",
            |mut caller: Caller<'_, PluginState>,
             method_ptr: i32,
             method_len: i32,
             url_ptr: i32,
             url_len: i32,
             body_ptr: i32,
             body_len: i32,
             out_ptr: i32,
             out_cap: i32|
             -> i32 {
                let Some(method) = read_guest_str(&mut caller, method_ptr, method_len) else {
                    return -4;
                };
                let Some(url) = read_guest_str(&mut caller, url_ptr, url_len) else {
                    return -4;
                };
                let body = if body_len > 0 {
                    match read_guest_str(&mut caller, body_ptr, body_len) {
                        Some(b) => Some(b),
                        None => return -4,
                    }
                } else {
                    None
                };
                match caller.data_mut().host_http_request(&method, &url, body) {
                    Ok(resp) => write_guest_bytes(&mut caller, out_ptr, out_cap, resp.as_bytes()),
                    Err(msg) if msg.contains("capability") || msg.contains("allowlist") => -1,
                    Err(_) => -2,
                }
            },
        )
        .map_err(|_| invalid("failed to link http_request"))?;

    Ok(())
}

fn normalize_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            PathComponent::CurDir => {}
            PathComponent::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn resolve_confined_path(root: &Path, requested: &str) -> std::result::Result<PathBuf, String> {
    let trimmed = requested.trim();
    if trimmed.contains('\0') {
        return Err("path must not contain NUL bytes".into());
    }
    if trimmed.is_empty() || trimmed == "." {
        return Ok(root.to_path_buf());
    }
    let candidate = Path::new(trimmed);
    if candidate.is_absolute() {
        return Err("WASM plugin filesystem paths must be relative to workspace".into());
    }
    resolve_confined_inner(root, &root.join(candidate), 0)
}

fn resolve_confined_inner(
    root: &Path,
    candidate: &Path,
    hops: usize,
) -> std::result::Result<PathBuf, String> {
    if hops > MAX_SYMLINK_HOPS {
        return Err("too many symbolic link levels".into());
    }
    let normalized = normalize_path(candidate);
    let mut existing = normalized.as_path();
    let mut rest = Vec::new();
    let resolved = loop {
        match fs::canonicalize(existing) {
            Ok(real) => {
                let mut full = real;
                for part in rest.iter().rev() {
                    full.push(part);
                }
                break full;
            }
            Err(_) => {
                if let Ok(meta) = fs::symlink_metadata(existing)
                    && meta.file_type().is_symlink()
                {
                    let target = fs::read_link(existing).map_err(|e| e.to_string())?;
                    let base = existing.parent().unwrap_or(root);
                    let mut combined = if target.is_absolute() {
                        target
                    } else {
                        base.join(target)
                    };
                    for part in rest.iter().rev() {
                        combined.push(part);
                    }
                    return resolve_confined_inner(root, &combined, hops + 1);
                }
                let (Some(parent), Some(name)) = (existing.parent(), existing.file_name()) else {
                    return Err("cannot resolve path".into());
                };
                rest.push(name.to_os_string());
                existing = parent;
            }
        }
    };
    if resolved.starts_with(root) {
        Ok(resolved)
    } else {
        Err("path escapes workspace root".into())
    }
}

fn is_protected_git_path(root: &Path, resolved: &Path) -> bool {
    let Ok(rel) = resolved.strip_prefix(root) else {
        return true;
    };
    let mut components = rel.components().filter_map(|c| match c {
        PathComponent::Normal(s) => s.to_str(),
        _ => None,
    });
    if components.next() != Some(".git") {
        return false;
    }
    matches!(
        components.next(),
        None | Some("hooks" | "config" | "config.worktree" | "commondir")
    )
}

fn reject_symlink_ancestors(root: &Path, path: &Path) -> std::result::Result<(), String> {
    let rel = path
        .strip_prefix(root)
        .map_err(|_| "path escapes workspace root".to_owned())?;
    let mut current = root.to_path_buf();
    for component in rel.components() {
        current.push(component);
        if let Ok(meta) = fs::symlink_metadata(&current)
            && meta.file_type().is_symlink()
        {
            return Err("refusing to traverse symbolic link".into());
        }
    }
    Ok(())
}

fn open_confined_read(root: &Path, path: &Path) -> std::result::Result<File, String> {
    reject_symlink_ancestors(root, path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)
            .map_err(|e| e.to_string())
    }
    #[cfg(not(unix))]
    {
        File::open(path).map_err(|e| e.to_string())
    }
}

fn write_confined_file(
    root: &Path,
    path: &Path,
    content: &[u8],
) -> std::result::Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| "target path has no parent directory".to_owned())?;
    reject_symlink_ancestors(root, parent)?;
    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    reject_symlink_ancestors(root, path)?;
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    let mut file = options.open(path).map_err(|e| e.to_string())?;
    std::io::Write::write_all(&mut file, content).map_err(|e| e.to_string())
}

fn parse_http_host_port(url: &str) -> std::result::Result<(String, u16), String> {
    let (scheme, rest) = url
        .split_once("://")
        .ok_or_else(|| "URL must include scheme".to_owned())?;
    let default_port = match scheme.to_ascii_lowercase().as_str() {
        "http" => 80,
        "https" => 443,
        _ => return Err("only http and https URLs are supported".into()),
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty() || authority.contains('@') {
        return Err("invalid URL authority".into());
    }
    if let Some(bracketed) = authority.strip_prefix('[') {
        let (host, tail) = bracketed
            .split_once(']')
            .ok_or_else(|| "invalid IPv6 host".to_owned())?;
        let port = if let Some(port_str) = tail.strip_prefix(':') {
            port_str
                .parse::<u16>()
                .map_err(|_| "invalid port".to_owned())?
        } else if tail.is_empty() {
            default_port
        } else {
            return Err("invalid authority".into());
        };
        return Ok((host.to_owned(), port));
    }
    if let Some((host, port_str)) = authority.rsplit_once(':') {
        let port = port_str
            .parse::<u16>()
            .map_err(|_| "invalid port".to_owned())?;
        Ok((host.to_owned(), port))
    } else {
        Ok((authority.to_owned(), default_port))
    }
}

#[cfg(feature = "mcp")]
async fn validate_http_dns(
    host: &str,
    port: u16,
    allow_loopback: bool,
) -> std::result::Result<(), String> {
    let addrs = tokio::net::lookup_host((host, port))
        .await
        .map_err(|_| "DNS lookup failed".to_owned())?;
    let mut resolved_any = false;
    for socket in addrs {
        resolved_any = true;
        let ip = socket.ip();
        if is_blocked_ip(ip, allow_loopback) {
            return Err("HTTP target resolves to a blocked private or local IP".into());
        }
    }
    if !resolved_any {
        return Err("DNS returned no addresses".into());
    }
    Ok(())
}

#[cfg(any(feature = "mcp", test))]
fn is_blocked_ip(ip: IpAddr, allow_loopback: bool) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            if v4.is_loopback() {
                return !allow_loopback;
            }
            let octets = v4.octets();
            v4.is_private()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || v4.is_multicast()
                || (octets[0] == 100 && (octets[1] & 0xc0) == 64)
        }
        IpAddr::V6(v6) => {
            if v6.is_loopback() {
                return !allow_loopback;
            }
            let segs = v6.segments();
            v6.is_unspecified()
                || v6.is_multicast()
                || (segs[0] & 0xfe00) == 0xfc00
                || (segs[0] & 0xffc0) == 0xfe80
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocks_private_and_link_local_ips_and_protects_git_metadata() {
        assert!(is_blocked_ip("127.0.0.1".parse().unwrap(), false));
        assert!(!is_blocked_ip("127.0.0.1".parse().unwrap(), true));
        assert!(is_blocked_ip("169.254.169.254".parse().unwrap(), true));
        assert!(is_blocked_ip("10.0.0.1".parse().unwrap(), true));
        assert!(is_blocked_ip("100.64.0.1".parse().unwrap(), true));
        assert!(!is_blocked_ip("93.184.216.34".parse().unwrap(), false));

        let root = Path::new("/tmp/ws");
        assert!(is_protected_git_path(
            root,
            &root.join(".git/hooks/pre-commit")
        ));
        assert!(is_protected_git_path(root, &root.join(".git/config")));
        assert!(!is_protected_git_path(root, &root.join("src/lib.rs")));
    }

    #[test]
    fn detects_core_and_component_headers() {
        assert_eq!(
            detect_abi(b"\0asm\x01\x00\x00\x00").unwrap(),
            WasmAbi::CoreModule
        );
        assert_eq!(
            detect_abi(b"\0asm\x0d\x00\x01\x00").unwrap(),
            WasmAbi::Component
        );
        assert!(detect_abi(b"not-wasm").is_err());
    }
}
