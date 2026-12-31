#![cfg(feature = "code-mode-wasm")]

#[path = "support/code_mode_fixture.rs"]
mod fixture;

use futures::future::BoxFuture;
use ruza::code_mode::WasmtimeBackend;
use ruza::code_mode::{CodeModeBackend, CodeModeBridge, CodeModeLimits};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct Bridge {
    calls: AtomicU32,
}
impl CodeModeBridge for Bridge {
    fn call(&self, name: String, arguments: Value) -> BoxFuture<'_, ruza::Result<Value>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if name == "wait" {
                std::future::pending::<()>().await;
            }
            if name == "deny" {
                return Err(ruza::Error::Invalid("denied".into()));
            }
            Ok(arguments)
        })
    }
}

#[tokio::test]
#[ignore = "requires a built JavaScript component via RUZA_JS_COMPONENT"]
async fn real_javascript_component_limits_and_cancellation() {
    let backend = Arc::new(
        WasmtimeBackend::load(std::env::var("RUZA_JS_COMPONENT").expect("set RUZA_JS_COMPONENT"))
            .unwrap(),
    );
    let limits = CodeModeLimits::default();
    let bridge = Arc::new(Bridge::default());
    let value = backend.execute("let sum=0;for(const x of [1,2,3]){let r=await tools.call('echo',{x});sum+=r.x;}return {sum};".into(), limits.clone(), bridge.clone(), CancellationToken::new()).await.unwrap();
    assert_eq!(value, json!({"sum":6}));
    assert_eq!(bridge.calls.load(Ordering::SeqCst), 3);
    let value = backend
        .execute(
            "return [typeof process,typeof require,typeof std,typeof os];".into(),
            limits.clone(),
            bridge.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        value,
        json!(["undefined", "undefined", "undefined", "undefined"])
    );
    assert!(
        backend
            .execute(
                "return await fetch('https://example.invalid');".into(),
                limits.clone(),
                bridge.clone(),
                CancellationToken::new()
            )
            .await
            .is_err()
    );
    // Same tool surface as the built-in engine: named access, batches and promise fan-out.
    for (source, expected) in [
        ("return await tools.echo({x:1});", json!({"x":1})),
        ("return await tools.echo();", json!({})),
        (
            "return await tools.all([['echo',{x:1}],{name:'echo',args:{x:2}},{name:'echo'}]);",
            json!([{"x":1},{"x":2},{}]),
        ),
        (
            "return await Promise.all([1,2,3].map(x=>tools.echo({x})));",
            json!([{"x":1},{"x":2},{"x":3}]),
        ),
        (
            "await tools; return [typeof tools.then, typeof tools.__proto__ === 'function'];",
            json!(["undefined", false]),
        ),
    ] {
        let value = backend
            .execute(
                source.into(),
                limits.clone(),
                bridge.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap_or_else(|error| panic!("{source}: {error}"));
        assert_eq!(value, expected, "{source}");
    }
    let before = bridge.calls.load(Ordering::SeqCst);
    for source in [
        "return await tools.all('echo');",
        "return await tools.all([['echo',{}],42]);",
    ] {
        assert!(
            backend
                .execute(
                    source.into(),
                    limits.clone(),
                    bridge.clone(),
                    CancellationToken::new()
                )
                .await
                .is_err(),
            "{source}"
        );
    }
    assert_eq!(
        bridge.calls.load(Ordering::SeqCst),
        before,
        "a malformed batch must not call any tool"
    );
    let hardened = backend.execute("JSON.stringify=()=> 'null'; JSON.parse=()=>null; Number.isFinite=()=>false; return await tools.call('echo',{x:42});".into(), limits.clone(), bridge.clone(), CancellationToken::new()).await.unwrap();
    assert_eq!(hardened, json!({"x":42}));
    for source in [
        "return {x:undefined};",
        "return [NaN];",
        "return await tools.call('echo',{x:undefined});",
        "return await tools.call('echo',[NaN]);",
    ] {
        assert!(
            backend
                .execute(
                    source.into(),
                    limits.clone(),
                    bridge.clone(),
                    CancellationToken::new()
                )
                .await
                .is_err()
        );
    }
    for source in [
        "while(true){}",
        "await tools.call('wait',{}); await tools.call('echo',{}); return 1;",
    ] {
        let bridge = Arc::new(Bridge::default());
        let limits = CodeModeLimits {
            timeout_ms: 100,
            ..limits.clone()
        };
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            backend.execute(
                source.into(),
                limits,
                bridge.clone(),
                CancellationToken::new(),
            ),
        )
        .await;
        assert!(result.unwrap().is_err());
        let count = bridge.calls.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(bridge.calls.load(Ordering::SeqCst), count);
        assert!(count <= 1);
    }
    for (source, limits) in [
        (
            "return 'abcdef';",
            CodeModeLimits {
                max_output_bytes: 2,
                ..limits.clone()
            },
        ),
        (
            "return await tools.call('echo',{x:123});",
            CodeModeLimits {
                max_arguments_bytes: 2,
                ..limits.clone()
            },
        ),
        (
            "return await tools.call('echo',{x:123});",
            CodeModeLimits {
                max_result_bytes: 2,
                ..limits.clone()
            },
        ),
        (
            "await tools.call('echo',{}); return await tools.call('echo',{});",
            CodeModeLimits {
                max_tool_calls: 1,
                ..limits.clone()
            },
        ),
        (
            "return 1;",
            CodeModeLimits {
                max_memory_bytes: 65536,
                ..limits.clone()
            },
        ),
        (
            "return 1;",
            CodeModeLimits {
                max_source_bytes: 1,
                ..limits.clone()
            },
        ),
    ] {
        assert!(
            backend
                .execute(
                    source.into(),
                    limits,
                    Arc::new(Bridge::default()),
                    CancellationToken::new()
                )
                .await
                .is_err()
        );
    }
    let denied = Arc::new(Bridge::default());
    assert!(
        backend
            .execute(
                "try{await tools.call('deny',{});}catch{}return await tools.call('echo',{});"
                    .into(),
                limits.clone(),
                denied.clone(),
                CancellationToken::new()
            )
            .await
            .is_err()
    );
    assert_eq!(denied.calls.load(Ordering::SeqCst), 1);
    let pending = Arc::new(Bridge::default());
    let task_backend = backend.clone();
    let task_bridge = pending.clone();
    let task = tokio::spawn(async move {
        task_backend
            .execute(
                "await tools.call('wait',{});return await tools.call('echo',{});".into(),
                limits,
                task_bridge,
                CancellationToken::new(),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while pending.calls.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    task.abort();
    let _ = task.await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(pending.calls.load(Ordering::SeqCst), 1);
    real_write_approvals(backend.clone()).await;
    real_write_reconciliation(backend).await;
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct Write {
    key: String,
    value: i64,
}

type Observed = Arc<Mutex<Vec<Value>>>;

fn write_registry(
    backend: Arc<WasmtimeBackend>,
    base: &str,
    directory: &std::path::Path,
    observed: Observed,
    lose_write_result: bool,
) -> ruza::Registry {
    let mut registry = ruza::Registry::new();
    registry
        .register_code_mode_with_backend("execute_js", "1", backend)
        .unwrap();
    let directory = directory.to_path_buf();
    let read_directory = directory.clone();
    let reads = observed.clone();
    registry
        .register_tool::<Value, Value, _>("read", "3", false, move |context, _| {
            assert_eq!(context.agent_id(), Some("programmer"));
            assert_eq!(context.request_context(), &json!({"tenant":"wasm-test"}));
            reads.lock().unwrap().push(json!({"tool":"read"}));
            Ok(serde_json::from_slice(&std::fs::read(
                read_directory.join("marker"),
            )?)?)
        })
        .unwrap();
    registry.set_tool_read_only("read", "3", true).unwrap();
    registry
        .register_tool::<Write, Value, _>("write", "7", true, move |context, input| {
            assert_eq!(context.agent_id(), Some("programmer"));
            assert_eq!(context.request_context(), &json!({"tenant":"wasm-test"}));
            let output = json!({"key":input.key,"value":input.value});
            std::fs::write(directory.join("written"), serde_json::to_vec(&output)?)?;
            observed.lock().unwrap().push(json!({
                "tool":"write","input":output,"id":context.tool_call_id()
            }));
            if lose_write_result {
                return Err(ruza::Error::Internal("write receipt unavailable".into()));
            }
            Ok(output)
        })
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("forbidden", "1", false, |_, _| {
            panic!("tool outside the parent agent scope executed")
        })
        .unwrap();
    registry.set_tool_read_only("forbidden", "1", true).unwrap();
    registry
        .register_agent(
            ruza::AgentDefinition::new("programmer", "1", fixture::model(base)).with_tools([
                "execute_js",
                "read",
                "write",
            ]),
        )
        .unwrap();
    registry
}

async fn stable(runtime: &ruza::Runtime, id: &ruza::RunId) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if !matches!(
                run.status,
                ruza::RunStatus::Waiting | ruza::RunStatus::Running
            ) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("WASM program did not reach its expected boundary")
}

async fn real_write_approvals(backend: Arc<WasmtimeBackend>) {
    use ruza::code_mode::CodeModeCallStatus;
    use ruza::{RunStatus, Runtime, StartRun, Target, TargetKind};
    assert!(backend.supports_resumable_writes());
    assert!(backend.resumable_identity().is_some());
    for approve in [true, false] {
        let fixture = fixture::Fixture::start("const r=await tools.call('read',{});const w=await tools.call('write',{key:r.key,value:r.value+5});return {key:w.key,sum:r.value+w.value,count:2};").await;
        let directory = tempfile::tempdir().unwrap();
        let key = directory.path().file_name().unwrap().to_str().unwrap();
        std::fs::write(
            directory.path().join("marker"),
            json!({"key":key,"value":37}).to_string(),
        )
        .unwrap();
        let database = directory.path().join("db");
        let observed = Observed::default();
        let runtime = Runtime::open(
            &database,
            write_registry(
                backend.clone(),
                &fixture.base,
                directory.path(),
                observed.clone(),
                false,
            ),
        )
        .await
        .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let request = StartRun::new(
            "wasm-write",
            thread.id.clone(),
            Target::new(TargetKind::Agent, "programmer"),
            json!("execute"),
        )
        .with_request_context(json!({"tenant":"wasm-test"}));
        let budget = ruza::options::BudgetSpec {
            max_tool_attempts: Some(3),
            ..Default::default()
        };
        let run = runtime
            .start_with_budget(request.clone(), budget.clone())
            .await
            .unwrap();
        let pending = stable(&runtime, &run.id).await;
        assert_eq!(pending.status, RunStatus::Suspended, "{pending:?}");
        assert_eq!(pending.pending_approvals.len(), 1);
        let approval = pending.pending_approvals[0].clone();
        assert_eq!(approval.tool_id, "write");
        assert_eq!(approval.definition_version, "7");
        assert_eq!(approval.input, json!({"key":key,"value":42}));
        assert_eq!(observed.lock().unwrap().len(), 1);
        assert!(!directory.path().join("written").exists());
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        let history_before = runtime.messages(&thread.id).await.unwrap().len();
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
        drop(runtime);
        std::fs::write(
            directory.path().join("marker"),
            json!({"key":"changed-after-pause","value":900}).to_string(),
        )
        .unwrap();
        let runtime = Runtime::open(
            &database,
            write_registry(
                backend.clone(),
                &fixture.base,
                directory.path(),
                observed.clone(),
                false,
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            runtime.messages(&thread.id).await.unwrap().len(),
            history_before
        );
        if approve {
            let decision = runtime
                .approve_tool_call(&run.id, &approval.call_id)
                .await
                .unwrap();
            assert_eq!(
                runtime
                    .approve_tool_call(&run.id, &approval.call_id)
                    .await
                    .unwrap(),
                decision
            );
        } else {
            let decision = runtime
                .decline_tool_call(&run.id, &approval.call_id, Some("denied".into()))
                .await
                .unwrap();
            assert_eq!(
                runtime
                    .decline_tool_call(&run.id, &approval.call_id, Some("denied".into()))
                    .await
                    .unwrap(),
                decision
            );
            assert!(
                runtime
                    .approve_tool_call(&run.id, &approval.call_id)
                    .await
                    .is_err()
            );
        }
        let done = stable(&runtime, &run.id).await;
        assert_eq!(done.status, RunStatus::Success, "{done:?}");
        let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].status, CodeModeCallStatus::Completed);
        assert_eq!(
            calls[1].status,
            if approve {
                CodeModeCallStatus::Completed
            } else {
                CodeModeCallStatus::Denied
            }
        );
        assert_eq!(calls[1].id, approval.call_id);
        assert_eq!(calls[1].input, approval.input);
        assert_eq!(observed.lock().unwrap().len(), if approve { 2 } else { 1 });
        assert_eq!(directory.path().join("written").exists(), approve);
        assert_eq!(fixture.requests.lock().unwrap().len(), 2);
        let requests = fixture.requests.lock().unwrap().clone();
        let results: Vec<_> = requests[1]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|m| m["content"].as_array().into_iter().flatten())
            .filter(|b| b["type"] == "tool_result")
            .collect();
        assert_eq!(results.len(), 1);
        if approve {
            assert!(results[0].to_string().contains("79"), "{results:?}");
            assert!(results[0].to_string().contains(key), "{results:?}");
            assert_eq!(
                serde_json::from_slice::<Value>(
                    &std::fs::read(directory.path().join("written")).unwrap()
                )
                .unwrap(),
                approval.input
            );
        }
        let history = runtime.messages(&thread.id).await.unwrap().len();
        let usage = runtime.get_budget_usage(&run.id).await.unwrap().unwrap();
        assert_eq!(usage.tool_attempts, if approve { 3 } else { 2 });
        assert_eq!(
            runtime.start_with_budget(request, budget).await.unwrap().id,
            run.id
        );
        if approve {
            runtime
                .approve_tool_call(&run.id, &approval.call_id)
                .await
                .unwrap();
        }
        assert_eq!(runtime.messages(&thread.id).await.unwrap().len(), history);
        assert_eq!(runtime.list_runs(None).await.unwrap().len(), 1);
        assert_eq!(
            serde_json::to_value(runtime.list_code_mode_calls(&run.id, None).await.unwrap())
                .unwrap(),
            serde_json::to_value(calls).unwrap()
        );
        assert_eq!(
            runtime
                .get_budget_usage(&run.id)
                .await
                .unwrap()
                .unwrap()
                .tool_attempts,
            usage.tool_attempts
        );
        assert_eq!(observed.lock().unwrap().len(), if approve { 2 } else { 1 });
        assert_eq!(fixture.requests.lock().unwrap().len(), 2);
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
    let fixture = fixture::Fixture::start("return await tools.call('forbidden',{});").await;
    let directory = tempfile::tempdir().unwrap();
    let observed = Observed::default();
    let runtime = Runtime::open(
        directory.path().join("db"),
        write_registry(
            backend,
            &fixture.base,
            directory.path(),
            observed.clone(),
            false,
        ),
    )
    .await
    .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "scope",
            thread.id,
            Target::new(TargetKind::Agent, "programmer"),
            json!("execute"),
        ))
        .await
        .unwrap();
    assert_eq!(stable(&runtime, &run.id).await.status, RunStatus::Success);
    assert!(observed.lock().unwrap().is_empty());
    let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].status, CodeModeCallStatus::Rejected);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

async fn real_write_reconciliation(backend: Arc<WasmtimeBackend>) {
    use ruza::code_mode::CodeModeCallStatus;
    use ruza::{Resolution, RunStatus, Runtime, StartRun, Target, TargetKind};

    let fixture = fixture::Fixture::start("const r=await tools.call('read',{});const w=await tools.call('write',{key:r.key,value:r.value+5});return {key:w.key,sum:r.value+w.value,count:2};").await;
    let directory = tempfile::tempdir().unwrap();
    let key = directory.path().file_name().unwrap().to_str().unwrap();
    std::fs::write(
        directory.path().join("marker"),
        json!({"key":key,"value":37}).to_string(),
    )
    .unwrap();
    let database = directory.path().join("db");
    let observed = Observed::default();
    let runtime = Runtime::open(
        &database,
        write_registry(
            backend.clone(),
            &fixture.base,
            directory.path(),
            observed.clone(),
            true,
        ),
    )
    .await
    .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let request = StartRun::new(
        "wasm-reconcile",
        thread.id.clone(),
        Target::new(TargetKind::Agent, "programmer"),
        json!("execute"),
    )
    .with_request_context(json!({"tenant":"wasm-test"}));
    let budget = ruza::options::BudgetSpec {
        max_tool_attempts: Some(3),
        ..Default::default()
    };
    let run = runtime
        .start_with_budget(request.clone(), budget.clone())
        .await
        .unwrap();
    let pending = stable(&runtime, &run.id).await;
    assert_eq!(pending.status, RunStatus::Suspended, "{pending:?}");
    assert_eq!(pending.pending_approvals.len(), 1);
    let approval = pending.pending_approvals[0].clone();
    assert_eq!(approval.input, json!({"key":key,"value":42}));
    runtime
        .approve_tool_call(&run.id, &approval.call_id)
        .await
        .unwrap();
    let unknown = stable(&runtime, &run.id).await;
    assert_eq!(unknown.status, RunStatus::OutcomeUnknown, "{unknown:?}");
    let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].status, CodeModeCallStatus::Completed);
    assert_eq!(calls[1].status, CodeModeCallStatus::OutcomeUnknown);
    assert_eq!(calls[1].id, approval.call_id);
    assert_eq!(observed.lock().unwrap().len(), 2);
    assert_eq!(observed.lock().unwrap()[1]["id"], approval.call_id);
    assert_eq!(
        serde_json::from_slice::<Value>(&std::fs::read(directory.path().join("written")).unwrap())
            .unwrap(),
        approval.input
    );
    assert_eq!(fixture.requests.lock().unwrap().len(), 1);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    std::fs::write(
        directory.path().join("marker"),
        json!({"key":"changed-after-unknown","value":900}).to_string(),
    )
    .unwrap();
    let runtime = Runtime::open(
        &database,
        write_registry(
            backend,
            &fixture.base,
            directory.path(),
            observed.clone(),
            true,
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        stable(&runtime, &run.id).await.status,
        RunStatus::OutcomeUnknown
    );
    let resolution = Resolution::Completed {
        output: json!({"key":key,"value":100}),
    };
    runtime
        .resolve(&run.id, &approval.call_id, resolution.clone())
        .await
        .unwrap();
    runtime
        .resolve(&run.id, &approval.call_id, resolution.clone())
        .await
        .unwrap();
    let done = stable(&runtime, &run.id).await;
    assert_eq!(done.status, RunStatus::Success, "{done:?}");
    let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].status, CodeModeCallStatus::Completed);
    assert_eq!(calls[1].status, CodeModeCallStatus::Completed);
    assert_eq!(calls[1].id, approval.call_id);
    assert_eq!(calls[1].input, approval.input);
    assert_eq!(calls[1].output, Some(json!({"key":key,"value":100})));
    assert!(calls[1].reconciled_at.is_some());
    let requests = fixture.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 2);
    let results: Vec<_> = requests[1]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().into_iter().flatten())
        .filter(|block| block["type"] == "tool_result")
        .collect();
    assert_eq!(results.len(), 1);
    assert!(results[0].to_string().contains("137"), "{results:?}");
    assert!(results[0].to_string().contains(key), "{results:?}");
    let events = serde_json::to_value(runtime.events(&run.id, 0, 1000).await.unwrap()).unwrap();
    let history = serde_json::to_value(runtime.messages(&thread.id).await.unwrap()).unwrap();
    runtime
        .resolve(&run.id, &approval.call_id, resolution)
        .await
        .unwrap();
    assert_eq!(
        runtime.start_with_budget(request, budget).await.unwrap().id,
        run.id
    );
    assert_eq!(
        serde_json::to_value(runtime.events(&run.id, 0, 1000).await.unwrap()).unwrap(),
        events
    );
    assert_eq!(
        serde_json::to_value(runtime.messages(&thread.id).await.unwrap()).unwrap(),
        history
    );
    assert_eq!(
        serde_json::to_value(runtime.list_code_mode_calls(&run.id, None).await.unwrap()).unwrap(),
        serde_json::to_value(calls).unwrap()
    );
    assert_eq!(
        runtime
            .get_budget_usage(&run.id)
            .await
            .unwrap()
            .unwrap()
            .tool_attempts,
        3
    );
    assert_eq!(observed.lock().unwrap().len(), 2);
    assert_eq!(fixture.requests.lock().unwrap().len(), 2);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}
