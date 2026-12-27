use crate::code_mode::{CodeModeBackend, CodeModeBridge, CodeModeLimits};
use crate::wasm_tools::cache::WasmAotCache;
use futures::future::BoxFuture;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::Read,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use wasmtime::component::{Component, HasSelf, InstancePre, Linker};
use wasmtime::{Config, Engine, Store, StoreLimits, StoreLimitsBuilder, UpdateDeadline};

mod bindings {
    wasmtime::component::bindgen!({path: "src/code_mode/wit", world: "backend"});
}

const MAX_COMPONENT_BYTES: u64 = 32 * 1024 * 1024;
const FUEL: u64 = 500_000_000;
const STACK_BYTES: usize = 256 * 1024;
const CODE_MODE_AOT_TAG: &str = "wasmtime-51:code-mode-v1:speed:canonical-nan";
static SLOTS: Semaphore = Semaphore::const_new(2);

/// Explicitly loaded, immutable component. No WASI linker is installed.
pub struct WasmtimeBackend {
    engine: Engine,
    pre: InstancePre<State>,
    resumable: bool,
    identity: String,
    cache_hit: bool,
}

fn invalid(message: &str) -> crate::Error {
    crate::Error::Invalid(format!("WASM code mode: {message}"))
}

impl WasmtimeBackend {
    /// Loads and compiles a host-selected component once, with a content-bound identity.
    /// This blocking setup belongs outside request execution; the linker exposes only tools.
    pub fn load(path: impl AsRef<Path>) -> crate::Result<Self> {
        Self::load_inner(path.as_ref(), None)
    }

    /// Loads a host-selected component using a private AOT cache directory so subsequent starts
    /// deserialize the compiled artifact in milliseconds instead of recompiling from scratch.
    pub fn load_cached(path: impl AsRef<Path>, cache_dir: impl AsRef<Path>) -> crate::Result<Self> {
        let cache = WasmAotCache::open(cache_dir)?;
        Self::load_inner(path.as_ref(), Some(&cache))
    }

    /// Whether the component was deserialized from the AOT disk cache.
    pub fn loaded_from_cache(&self) -> bool {
        self.cache_hit
    }

    fn load_inner(path: &Path, cache: Option<&WasmAotCache>) -> crate::Result<Self> {
        let file = File::open(path)?;
        if file.metadata()?.len() > MAX_COMPONENT_BYTES {
            return Err(invalid("component size limit exceeded"));
        }
        let mut bytes = Vec::new();
        file.take(MAX_COMPONENT_BYTES + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_COMPONENT_BYTES {
            return Err(invalid("component size limit exceeded"));
        }
        let identity = format!(
            "wasmtime-51:js-bridge-v1:sha256:{:x}",
            Sha256::digest(&bytes)
        );
        let mut config = Config::new();
        config
            .wasm_component_model(true)
            .cranelift_opt_level(if cache.is_some() {
                wasmtime::OptLevel::Speed
            } else {
                wasmtime::OptLevel::None
            })
            .cranelift_nan_canonicalization(true)
            .relaxed_simd_deterministic(true)
            .consume_fuel(true)
            .epoch_interruption(true)
            .max_wasm_stack(STACK_BYTES);
        let engine = Engine::new(&config).map_err(|_| invalid("engine setup failed"))?;
        let (component, cache_hit) = match cache {
            Some(cache) => cache
                .load_or_compile_component(&engine, CODE_MODE_AOT_TAG, &bytes)
                .map_err(|_| invalid("invalid component"))?,
            None => (
                Component::new(&engine, &bytes).map_err(|_| invalid("invalid component"))?,
                false,
            ),
        };
        let mut linker = Linker::new(&engine);
        bindings::Backend::add_to_linker::<_, HasSelf<_>>(&mut linker, |state| state)
            .map_err(|_| invalid("link setup failed"))?;
        let instance = linker
            .instantiate_pre(&component)
            .map_err(|_| invalid("component imports do not match the tool bridge"))?;
        validate_run_type(&engine, &component, "run")?;
        let resumable = component
            .component_type()
            .get_export(&engine, "run-resumable-v1")
            .is_some();
        if resumable {
            validate_run_type(&engine, &component, "run-resumable-v1")?;
        }
        let pre = instance;
        Ok(Self {
            engine,
            pre,
            resumable,
            identity,
            cache_hit,
        })
    }
}

fn validate_run_type(engine: &Engine, component: &Component, name: &str) -> crate::Result<()> {
    use wasmtime::component::types::{ComponentItem, Type};
    let ty = component.component_type();
    let Some(export) = ty.get_export(engine, name) else {
        return Err(invalid("component backend export is missing"));
    };
    let ComponentItem::ComponentFunc(run) = export.ty else {
        return Err(invalid("component run export must be a function"));
    };
    let params: Vec<_> = run.params().collect();
    let results: Vec<_> = run.results().collect();
    if params.len() != 1 || !matches!(params[0].1, Type::String) {
        return Err(invalid("component run input must be a string"));
    }
    if !matches!(results.as_slice(), [Type::Result(result)] if matches!(result.ok(), Some(Type::String)) && matches!(result.err(), Some(Type::String)))
    {
        return Err(invalid(
            "component run output must be result<string, string>",
        ));
    }
    Ok(())
}

struct State {
    resource: StoreLimits,
    limits: CodeModeLimits,
    bridge: Arc<dyn CodeModeBridge>,
    cancel: CancellationToken,
    deadline: Instant,
    handle: tokio::runtime::Handle,
    calls: u32,
    failure: Option<crate::Error>,
}

impl bindings::ruza::js_code_mode::tools::Host for State {
    fn call(&mut self, name: String, arguments: String) -> Result<String, String> {
        let result = self.dispatch(name, arguments);
        match result {
            Ok(result) => Ok(result),
            Err(error) => {
                self.failure = Some(error);
                self.cancel.cancel();
                Err("host tool call failed".into())
            }
        }
    }
}

impl State {
    fn dispatch(&mut self, name: String, arguments: String) -> crate::Result<String> {
        if self.cancel.is_cancelled() || Instant::now() >= self.deadline {
            return Err(invalid("execution stopped"));
        }
        if name.len() > 256 || arguments.len() > self.limits.max_arguments_bytes {
            return Err(invalid("argument limit exceeded"));
        }
        if self.calls >= self.limits.max_tool_calls {
            return Err(invalid("call limit exceeded"));
        }
        self.calls += 1;
        let args =
            serde_json::from_str(&arguments).map_err(|_| invalid("arguments must be JSON"))?;
        let value = self.handle.block_on(async {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => Err(invalid("cancelled")),
                _ = tokio::time::sleep_until(self.deadline.into()) => Err(invalid("time limit exceeded")),
                value = self.bridge.call(name, args) => value,
            }
        })?;
        let output = serde_json::to_string(&value)?;
        if output.len() > self.limits.max_result_bytes {
            return Err(invalid("result limit exceeded"));
        }
        Ok(output)
    }
}

impl CodeModeBackend for WasmtimeBackend {
    fn identity(&self) -> &str {
        &self.identity
    }
    fn resumable_identity(&self) -> Option<&str> {
        self.resumable
            .then_some("wasmtime-51:run-resumable-v1:canonical-nan:deterministic-simd")
    }
    fn execute_resumable(
        &self,
        source: String,
        limits: CodeModeLimits,
        bridge: Arc<dyn CodeModeBridge>,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, crate::Result<Value>> {
        if !self.resumable {
            return Box::pin(async { Err(invalid("component does not support resumable writes")) });
        }
        self.execute_mode(source, limits, bridge, cancel, "run-resumable-v1")
    }
    fn execute(
        &self,
        source: String,
        limits: CodeModeLimits,
        bridge: Arc<dyn CodeModeBridge>,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, crate::Result<Value>> {
        self.execute_mode(source, limits, bridge, cancel, "run")
    }
}

impl WasmtimeBackend {
    fn execute_mode(
        &self,
        source: String,
        limits: CodeModeLimits,
        bridge: Arc<dyn CodeModeBridge>,
        cancel: CancellationToken,
        entry: &'static str,
    ) -> BoxFuture<'_, crate::Result<Value>> {
        Box::pin(async move {
            if source.len() > limits.max_source_bytes {
                return Err(invalid("source limit exceeded"));
            }
            if limits.timeout_ms == 0
                || limits.max_memory_bytes == 0
                || limits.max_stack_bytes < STACK_BYTES
            {
                return Err(invalid("invalid resource limits"));
            }
            let deadline = Instant::now()
                .checked_add(Duration::from_millis(limits.timeout_ms))
                .ok_or_else(|| invalid("invalid deadline"))?;
            let cancel = cancel.child_token();
            let _guard = cancel.clone().drop_guard();
            let permit = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(invalid("cancelled")),
                _ = tokio::time::sleep_until(deadline.into()) => return Err(invalid("time limit exceeded")),
                permit = SLOTS.acquire() => permit.map_err(|_| invalid("VM unavailable"))?,
            };
            let engine = self.engine.clone();
            let pre = self.pre.clone();
            let watch_engine = engine.clone();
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
            let handle = tokio::runtime::Handle::current();
            let finished = finished.drop_guard();
            super::on_vm_thread(move || {
                let _permit = permit;
                let _finished = finished;
                let _guard = cancel.clone().drop_guard();
                if cancel.is_cancelled() || Instant::now() >= deadline {
                    return Err(invalid("execution stopped"));
                }
                let resource = StoreLimitsBuilder::new()
                    .memory_size(limits.max_memory_bytes)
                    .memories(1)
                    .tables(8)
                    .table_elements(100_000)
                    .instances(32)
                    .trap_on_grow_failure(true)
                    .build();
                let mut store = Store::new(
                    &engine,
                    State {
                        resource,
                        limits: limits.clone(),
                        bridge,
                        cancel: cancel.clone(),
                        deadline,
                        handle,
                        calls: 0,
                        failure: None,
                    },
                );
                store.limiter(|state| &mut state.resource);
                store
                    .set_fuel(FUEL)
                    .map_err(|_| invalid("fuel setup failed"))?;
                store.set_epoch_deadline(1);
                store.epoch_deadline_callback(move |_| {
                    if cancel.is_cancelled() || Instant::now() >= deadline {
                        return Err(wasmtime::Error::msg("execution stopped"));
                    }
                    Ok(UpdateDeadline::Continue(1))
                });
                let guest = pre
                    .instantiate(&mut store)
                    .map_err(|_| invalid("component instantiation failed"))?;
                let run = guest
                    .get_typed_func::<(&str,), (Result<String, String>,)>(&mut store, entry)
                    .map_err(|_| invalid("component execution export is invalid"))?;
                let prepared = super::typescript::strip_typescript(&source);
                let result = run.call(&mut store, (&prepared,));
                if let Some(error) = store.data_mut().failure.take() {
                    return Err(error);
                }
                if store.data().cancel.is_cancelled() || Instant::now() >= deadline {
                    return Err(invalid("execution stopped"));
                }
                let (output,) = result.map_err(|_| invalid("component execution trapped"))?;
                let output = output.map_err(|_| invalid("JavaScript execution failed"))?;
                if output.len() > limits.max_output_bytes {
                    return Err(invalid("output limit exceeded"));
                }
                serde_json::from_str(&output).map_err(|_| invalid("output must be JSON"))
            })
            .await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_backend_export_is_rejected_during_load() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), b"\0asm\x0d\0\x01\0").unwrap();
        let error = WasmtimeBackend::load(file.path()).err().unwrap();
        assert!(error.to_string().contains("backend export is missing"));
    }

    #[test]
    fn core_module_is_not_a_backend_component() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), b"\0asm\x01\0\0\0").unwrap();
        let error = WasmtimeBackend::load(file.path()).err().unwrap();
        assert!(error.to_string().contains("invalid component"));
    }

    #[test]
    fn oversized_component_is_rejected_before_compilation() {
        let file = tempfile::NamedTempFile::new().unwrap();
        file.as_file().set_len(MAX_COMPONENT_BYTES + 1).unwrap();
        let error = WasmtimeBackend::load(file.path()).err().unwrap();
        assert!(error.to_string().contains("component size limit exceeded"));
    }
}
