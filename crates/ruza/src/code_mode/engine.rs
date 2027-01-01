use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
    },
    time::{Duration, Instant},
};

use futures::future::BoxFuture;
use rquickjs::{Context, Ctx, Exception, Function, Promise, Runtime};
use serde_json::Value;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use crate::{Error, Result};

/// Resource limits enforced independently of the script and tool implementation.
#[derive(Clone, Debug)]
pub struct CodeModeLimits {
    pub max_source_bytes: usize,
    pub max_memory_bytes: usize,
    pub max_stack_bytes: usize,
    pub timeout_ms: u64,
    pub max_tool_calls: u32,
    pub max_arguments_bytes: usize,
    pub max_result_bytes: usize,
    pub max_output_bytes: usize,
}

impl Default for CodeModeLimits {
    fn default() -> Self {
        Self {
            max_source_bytes: 64 * 1024,
            max_memory_bytes: 16 * 1024 * 1024,
            max_stack_bytes: 256 * 1024,
            timeout_ms: 10_000,
            max_tool_calls: 32,
            max_arguments_bytes: 64 * 1024,
            max_result_bytes: super::MAX_RESULT_BYTES,
            max_output_bytes: 1024 * 1024,
        }
    }
}

/// The host checks each call against the frozen authorization and durable ledger.
pub trait CodeModeBridge: Send + Sync + 'static {
    fn call(&self, name: String, arguments: Value) -> BoxFuture<'_, Result<Value>>;

    /// Executes a deterministic batch of host calls in request order.
    ///
    /// Unguarded read-only tools in a batch may run concurrently while preserving exact ordinals;
    /// batches containing approval-gated or invalid calls fall back to strict sequential dispatch.
    fn call_batch(&self, calls: Vec<(String, Value)>) -> BoxFuture<'_, Result<Vec<Value>>> {
        Box::pin(async move {
            let mut results = Vec::with_capacity(calls.len());
            for (name, arguments) in calls {
                results.push(self.call(name, arguments).await?);
            }
            Ok(results)
        })
    }
}

/// A host-selected backend receives only source and a capability-limited bridge.
/// Implementations must stop dispatching when cancelled and enforce all limits.
pub trait CodeModeBackend: Send + Sync + 'static {
    /// Stable engine and bridge version included in the registered tool identity.
    fn identity(&self) -> &str;
    /// Whether this backend guarantees deterministic reconstruction across approvals.
    /// Implementations must isolate ambient time, randomness, and external state.
    fn supports_resumable_writes(&self) -> bool {
        self.resumable_identity().is_some()
    }
    /// Stable replay ABI, frozen independently of the legacy read-only identity.
    fn resumable_identity(&self) -> Option<&str> {
        None
    }
    /// Executes with the stronger deterministic reconstruction contract.
    /// Existing third-party backends remain read-only until they explicitly implement it.
    fn execute_resumable(
        &self,
        _source: String,
        _limits: CodeModeLimits,
        _bridge: Arc<dyn CodeModeBridge>,
        _cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<Value>> {
        Box::pin(async { Err(invalid("backend does not support resumable writes")) })
    }
    fn execute(
        &self,
        source: String,
        limits: CodeModeLimits,
        bridge: Arc<dyn CodeModeBridge>,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<Value>>;
}

/// A fresh QuickJS runtime with no filesystem, networking, or module loader.
/// Calls cross the host bridge serially, including calls inside `Promise.all`.
#[derive(Default)]
pub struct QuickJsBackend;

impl CodeModeBackend for QuickJsBackend {
    fn identity(&self) -> &str {
        "quickjs:rquickjs-0.14.0:bridge-v1"
    }
    fn resumable_identity(&self) -> Option<&str> {
        Some("quickjs:rquickjs-0.14.0:replay-v1:no-ambient-time-random")
    }
    fn execute_resumable(
        &self,
        source: String,
        limits: CodeModeLimits,
        bridge: Arc<dyn CodeModeBridge>,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<Value>> {
        Box::pin(execute_with_mode(source, limits, bridge, cancel, true))
    }
    fn execute(
        &self,
        source: String,
        limits: CodeModeLimits,
        bridge: Arc<dyn CodeModeBridge>,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<Value>> {
        Box::pin(execute_javascript(source, limits, bridge, cancel))
    }
}

static VM_SLOTS: Semaphore = Semaphore::const_new(4);

fn invalid(message: &str) -> Error {
    Error::Invalid(format!("code mode: {message}"))
}

pub(super) async fn execute_javascript(
    source: String,
    limits: CodeModeLimits,
    bridge: Arc<dyn CodeModeBridge>,
    cancel: CancellationToken,
) -> Result<Value> {
    execute_with_mode(source, limits, bridge, cancel, false).await
}

async fn execute_with_mode(
    source: String,
    limits: CodeModeLimits,
    bridge: Arc<dyn CodeModeBridge>,
    cancel: CancellationToken,
    resumable: bool,
) -> Result<Value> {
    if source.len() > limits.max_source_bytes {
        return Err(invalid("source limit exceeded"));
    }
    if limits.max_memory_bytes == 0 || limits.max_stack_bytes == 0 || limits.timeout_ms == 0 {
        return Err(invalid("resource limits must be nonzero"));
    }
    let deadline = Instant::now()
        .checked_add(Duration::from_millis(limits.timeout_ms))
        .ok_or_else(|| invalid("invalid deadline"))?;
    let cancel = cancel.child_token();
    // Dropping the caller also interrupts queued or running blocking work.
    let _guard = cancel.clone().drop_guard();
    let permit = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(invalid("cancelled")),
        _ = tokio::time::sleep_until(deadline.into()) => return Err(invalid("time limit exceeded")),
        permit = VM_SLOTS.acquire() => permit.map_err(|_| invalid("VM unavailable"))?,
    };
    let handle = tokio::runtime::Handle::current();
    super::on_vm_thread(move || {
        let _permit = permit;
        run(source, limits, bridge, cancel, deadline, handle, resumable)
    })
    .await
}

fn run(
    source: String,
    limits: CodeModeLimits,
    bridge: Arc<dyn CodeModeBridge>,
    cancel: CancellationToken,
    deadline: Instant,
    handle: tokio::runtime::Handle,
    resumable: bool,
) -> Result<Value> {
    let stopped = || cancel.is_cancelled() || Instant::now() >= deadline;
    if stopped() {
        return Err(invalid("cancelled or time limit exceeded"));
    }
    let runtime = Runtime::new().map_err(|_| invalid("VM allocation failed"))?;
    runtime.set_memory_limit(limits.max_memory_bytes);
    runtime.set_max_stack_size(limits.max_stack_bytes);
    let interrupt = cancel.clone();
    runtime.set_interrupt_handler(Some(Box::new(move || {
        interrupt.is_cancelled() || Instant::now() >= deadline
    })));
    let context = if resumable {
        // Clock and garbage-collection observations cannot be reconstructed from tool results.
        use rquickjs::context::intrinsic;
        Context::custom::<(
            intrinsic::Eval,
            intrinsic::RegExpCompiler,
            intrinsic::RegExp,
            intrinsic::Json,
            intrinsic::Proxy,
            intrinsic::MapSet,
            intrinsic::TypedArrays,
            intrinsic::Promise,
        )>(&runtime)
    } else {
        Context::full(&runtime)
    }
    .map_err(|_| invalid("VM context allocation failed"))?;
    let failure = Arc::new(Mutex::new(None));
    let host_failure = failure.clone();
    let batch_failure = failure.clone();
    let calls = Arc::new(AtomicU32::new(0));
    let batch_calls = calls.clone();
    let host_cancel = cancel.clone();
    let batch_cancel = cancel.clone();
    let output_limit = limits.max_output_bytes;
    let single_bridge = bridge.clone();
    let batch_bridge = bridge;
    let single_handle = handle.clone();
    let batch_handle = handle;
    let single_limits = limits.clone();
    let batch_limits = limits;
    let prepared_source = super::typescript::strip_typescript(&source);
    let dispatch = move |name: String, arguments: String| -> Result<String> {
        if host_cancel.is_cancelled() || Instant::now() >= deadline {
            return Err(invalid("cancelled or time limit exceeded"));
        }
        if name.len() > 256 || arguments.len() > single_limits.max_arguments_bytes {
            return Err(invalid("tool arguments limit exceeded"));
        }
        if calls.fetch_add(1, Ordering::Relaxed) >= single_limits.max_tool_calls {
            return Err(invalid("tool call limit exceeded"));
        }
        let arguments =
            serde_json::from_str(&arguments).map_err(|_| invalid("tool arguments must be JSON"))?;
        let value = single_handle.block_on(async {
            tokio::select! {
                biased;
                _ = host_cancel.cancelled() => Err(invalid("cancelled")),
                _ = tokio::time::sleep_until(deadline.into()) => Err(invalid("time limit exceeded")),
                result = single_bridge.call(name, arguments) => result,
            }
        })?;
        let output = serde_json::to_string(&value).map_err(|_| invalid("invalid tool result"))?;
        if output.len() > single_limits.max_result_bytes {
            return Err(invalid("tool result limit exceeded"));
        }
        Ok(output)
    };
    let dispatch_batch = move |encoded: String| -> Result<String> {
        if batch_cancel.is_cancelled() || Instant::now() >= deadline {
            return Err(invalid("cancelled or time limit exceeded"));
        }
        #[derive(serde::Deserialize)]
        struct Entry {
            name: String,
            args: Value,
        }
        let entries: Vec<Entry> =
            serde_json::from_str(&encoded).map_err(|_| invalid("tool batch must be JSON"))?;
        if entries.is_empty() {
            return Ok("[]".into());
        }
        let count =
            u32::try_from(entries.len()).map_err(|_| invalid("tool call limit exceeded"))?;
        let prev = batch_calls.fetch_add(count, Ordering::Relaxed);
        if prev.saturating_add(count) > batch_limits.max_tool_calls {
            return Err(invalid("tool call limit exceeded"));
        }
        let mut requests = Vec::with_capacity(entries.len());
        for entry in entries {
            if entry.name.len() > 256 {
                return Err(invalid("tool arguments limit exceeded"));
            }
            let arg_len = serde_json::to_vec(&entry.args)
                .map_err(|_| invalid("tool arguments must be JSON"))?
                .len();
            if arg_len > batch_limits.max_arguments_bytes {
                return Err(invalid("tool arguments limit exceeded"));
            }
            requests.push((entry.name, entry.args));
        }
        let values = batch_handle.block_on(async {
            tokio::select! {
                biased;
                _ = batch_cancel.cancelled() => Err(invalid("cancelled")),
                _ = tokio::time::sleep_until(deadline.into()) => Err(invalid("time limit exceeded")),
                result = batch_bridge.call_batch(requests) => result,
            }
        })?;
        for value in &values {
            let item_len = serde_json::to_vec(value)
                .map_err(|_| invalid("invalid tool result"))?
                .len();
            if item_len > batch_limits.max_result_bytes {
                return Err(invalid("tool result limit exceeded"));
            }
        }
        serde_json::to_string(&values).map_err(|_| invalid("invalid tool result"))
    };
    let stop_on_error = cancel.clone();
    let stop_on_batch_error = cancel.clone();
    let result = context.with(|ctx| -> Result<Value> {
        let call = move |ctx: Ctx<'_>, name: String, arguments: String| {
            dispatch(name, arguments).map_err(|error| {
                if let Ok(mut failure) = host_failure.lock() {
                    *failure = Some(error);
                }
                stop_on_error.cancel();
                Exception::throw_message(&ctx, "host tool call failed")
            })
        };
        let call_batch = move |ctx: Ctx<'_>, encoded: String| {
            dispatch_batch(encoded).map_err(|error| {
                if let Ok(mut failure) = batch_failure.lock() {
                    *failure = Some(error);
                }
                stop_on_batch_error.cancel();
                Exception::throw_message(&ctx, "host tool batch failed")
            })
        };
        let host =
            Function::new(ctx.clone(), call).map_err(|_| invalid("bridge allocation failed"))?;
        let host_batch = Function::new(ctx.clone(), call_batch)
            .map_err(|_| invalid("bridge allocation failed"))?;
        let launcher: Function = ctx
            .eval(include_str!("quickjs.js"))
            .map_err(|_| invalid("VM initialization failed"))?;
        let promise: Promise = launcher
            .call((host, host_batch, prepared_source, resumable))
            .map_err(|_| invalid("invalid JavaScript source"))?;
        // Runs one job at a time and returns as soon as the promise settles. The interrupt handler
        // stops a job that outlives the deadline or a cancellation, which fails the promise here.
        let settled = promise.finish::<String>();
        if stopped() {
            return Err(invalid("cancelled or time limit exceeded"));
        }
        let output = settled.map_err(|error| match error {
            rquickjs::Error::WouldBlock => invalid("unresolved promise without pending jobs"),
            _ => invalid("JavaScript exception or invalid JSON output"),
        })?;
        if output.len() > output_limit {
            return Err(invalid("output limit exceeded"));
        }
        serde_json::from_str(&output).map_err(|_| invalid("output must be JSON"))
    });
    // No further jobs are driven after completion; dropping the VM discards them.
    cancel.cancel();
    if let Some(error) = failure
        .lock()
        .map_err(|_| invalid("bridge state unavailable"))?
        .take()
    {
        return Err(error);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[derive(Default)]
    struct Bridge {
        calls: AtomicU32,
    }
    impl CodeModeBridge for Bridge {
        fn call(&self, name: String, arguments: Value) -> BoxFuture<'_, Result<Value>> {
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                if name == "wait" {
                    std::future::pending::<()>().await;
                }
                if name == "deny" {
                    return Err(invalid("denied"));
                }
                if name == "blocking_read" {
                    return tokio::task::spawn_blocking(move || arguments)
                        .await
                        .map_err(|_| invalid("read worker failed"));
                }
                Ok(arguments)
            })
        }
    }

    async fn execute(source: &str) -> Result<Value> {
        execute_javascript(
            source.into(),
            CodeModeLimits::default(),
            Arc::new(Bridge::default()),
            CancellationToken::new(),
        )
        .await
    }

    #[tokio::test]
    async fn resumable_mode_rejects_ambient_values_before_the_first_write() {
        for source in [
            "const value = Date.now(); await tools.call('write', {}); return value;",
            "const value = new Date(); await tools.call('write', {}); return value.toISOString();",
            "const value = performance.now(); await tools.call('write', {}); return value;",
            "const weak = new WeakRef({}); await tools.call('write', {}); return !!weak.deref();",
            "const value = Math.random(); await tools.call('write', {}); return value;",
            "const factory = Function('return Math.random()'); const value = factory(); await tools.call('write', {}); return value;",
        ] {
            let bridge = Arc::new(Bridge::default());
            assert!(
                QuickJsBackend
                    .execute_resumable(
                        source.into(),
                        CodeModeLimits::default(),
                        bridge.clone(),
                        CancellationToken::new()
                    )
                    .await
                    .is_err()
            );
            assert_eq!(bridge.calls.load(Ordering::SeqCst), 0);
        }
        assert!(
            execute(
                "return {now:Date.now(), date:new Date().toISOString(), random:Math.random()};"
            )
            .await
            .is_ok()
        );
    }

    #[tokio::test]
    async fn resumable_mode_reconstructs_local_closures_from_stable_inputs() {
        let source = "const local = {count: 3}; const next = () => ++local.count; const value = next(); await tools.call('write', {value}); return {value: next(), original: value};";
        let mut outputs = Vec::new();
        for _ in 0..2 {
            outputs.push(
                QuickJsBackend
                    .execute_resumable(
                        source.into(),
                        CodeModeLimits::default(),
                        Arc::new(Bridge::default()),
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap(),
            );
        }
        assert_eq!(outputs, vec![json!({"value":5,"original":4}); 2]);
    }

    #[tokio::test]
    async fn javascript_loops_await_and_transforms_real_values() {
        let bridge = Arc::new(Bridge::default());
        let result = execute_javascript("let sum=0; for (const x of [1,2,3]) { const r=await tools.call('echo',{x}); sum+=r.x; } return {sum, values:[3,1,2].sort()};".into(), CodeModeLimits::default(), bridge.clone(), CancellationToken::new()).await.unwrap();
        assert_eq!(result, json!({"sum":6,"values":[1,2,3]}));
        assert_eq!(bridge.calls.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn vm_can_wait_for_a_tool_using_the_only_blocking_worker() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let output = runtime
            .block_on(execute(
                "return (await tools.call('blocking_read', {count: 7})).count;",
            ))
            .unwrap();
        assert_eq!(output, json!(7));
    }

    #[tokio::test]
    async fn no_host_ambient_capabilities_or_module_loader() {
        assert_eq!(execute("return [typeof process,typeof require,typeof fetch,typeof std,typeof os,typeof setTimeout,typeof __host];").await.unwrap(), json!(["undefined","undefined","undefined","undefined","undefined","undefined","undefined"]));
        for module in ["std", "os", "node:fs", "https://example.com/module.js"] {
            assert!(
                execute(&format!("return await import('{module}');"))
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn rejects_exceptions_non_json_and_unresolved_promises() {
        for source in [
            "throw new Error('secret');",
            "return undefined;",
            "return {a:undefined};",
            "return NaN;",
            "return 1n;",
            "const x={};x.self=x;return x;",
            "await new Promise(()=>{});return 1;",
            "return (() => {});",
        ] {
            assert!(execute(source).await.is_err(), "{source}");
        }
    }

    #[tokio::test]
    async fn interrupts_loops_and_pending_host_calls() {
        for source in [
            "while(true){}",
            "await tools.call('wait',{});return 1;",
            "await Promise.resolve();while(true){}",
        ] {
            let limits = CodeModeLimits {
                timeout_ms: 40,
                ..Default::default()
            };
            let result = tokio::time::timeout(
                Duration::from_secs(2),
                execute_javascript(
                    source.into(),
                    limits,
                    Arc::new(Bridge::default()),
                    CancellationToken::new(),
                ),
            )
            .await;
            assert!(result.unwrap().is_err());
        }
    }

    #[tokio::test]
    async fn interrupts_endless_microtask_chains() {
        // Every job is short, so only the interrupt handler can end these scripts. Two of them use
        // more and more memory, and a fast machine would reach that limit first.
        for source in [
            "while (true) await null;",
            "while (true) { try { await null; } catch (_) {} }",
            "const again = () => Promise.resolve().then(again); return again();",
            "const again = () => Promise.resolve().then(again).catch(again); return again();",
        ] {
            let started = Instant::now();
            let error = tokio::time::timeout(
                Duration::from_secs(10),
                execute_javascript(
                    source.into(),
                    CodeModeLimits {
                        timeout_ms: 100,
                        max_memory_bytes: 1024 * 1024 * 1024,
                        ..CodeModeLimits::default()
                    },
                    Arc::new(Bridge::default()),
                    CancellationToken::new(),
                ),
            )
            .await
            .unwrap_or_else(|_| panic!("script outlived its limit: {source}"))
            .unwrap_err();
            assert!(
                error.to_string().contains("time limit"),
                "{source}: {error}"
            );
            assert!(started.elapsed() < Duration::from_secs(5), "{source}");
        }
    }

    #[tokio::test]
    async fn source_arguments_output_and_call_limits() {
        for (source, limits) in [
            (
                "return 123;",
                CodeModeLimits {
                    max_source_bytes: 2,
                    ..Default::default()
                },
            ),
            (
                "return 'abcdefghij';",
                CodeModeLimits {
                    max_output_bytes: 4,
                    ..Default::default()
                },
            ),
            (
                "return await tools.call('echo',{a:'abcdef'});",
                CodeModeLimits {
                    max_arguments_bytes: 4,
                    ..Default::default()
                },
            ),
            (
                "return await tools.call('echo',{a:'abcdef'});",
                CodeModeLimits {
                    max_result_bytes: 4,
                    ..Default::default()
                },
            ),
            (
                "await tools.call('echo',{});return await tools.call('echo',{});",
                CodeModeLimits {
                    max_tool_calls: 1,
                    ..Default::default()
                },
            ),
        ] {
            assert!(
                execute_javascript(
                    source.into(),
                    limits,
                    Arc::new(Bridge::default()),
                    CancellationToken::new()
                )
                .await
                .is_err()
            );
        }
    }

    #[tokio::test]
    async fn cancellation_stops_new_dispatch_even_when_script_catches() {
        let bridge = Arc::new(Bridge::default());
        assert!(execute_javascript("try { await tools.call('deny',{}); } catch {} await tools.call('echo',{}); return true;".into(), CodeModeLimits::default(), bridge.clone(), CancellationToken::new()).await.is_err());
        assert_eq!(bridge.calls.load(Ordering::SeqCst), 1);
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert!(
            execute_javascript(
                "return await tools.call('echo',{});".into(),
                CodeModeLimits::default(),
                bridge.clone(),
                cancel
            )
            .await
            .is_err()
        );
        assert_eq!(bridge.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn dropping_execution_cancels_pending_bridge_and_discards_later_calls() {
        let bridge = Arc::new(Bridge::default());
        let task_bridge = bridge.clone();
        let task = tokio::spawn(async move {
            execute_javascript(
                "await tools.call('wait',{}); await tools.call('echo',{}); return 1;".into(),
                CodeModeLimits::default(),
                task_bridge,
                CancellationToken::new(),
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while bridge.calls.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        task.abort();
        let _ = task.await;
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(bridge.calls.load(Ordering::SeqCst), 1);
        assert_eq!(execute("return 42;").await.unwrap(), json!(42));
    }

    #[tokio::test]
    async fn heap_and_stack_are_bounded() {
        for source in [
            "const a=[];while(true){a.push(new Array(10000).fill('abcdefgh'));}",
            "function recurse(){return recurse()+1;} return recurse();",
        ] {
            assert!(execute(source).await.is_err());
        }
    }

    #[tokio::test]
    async fn script_cannot_escape_function_body_or_poison_json_bridge() {
        assert!(execute("}); return 1; (async()=>{").await.is_err());
        assert_eq!(execute("JSON.stringify=()=> 'null'; JSON.parse=()=> null; Number.isFinite=()=>false; return await tools.call('echo',{x:42});").await.unwrap(), json!({"x":42}));
    }
}
