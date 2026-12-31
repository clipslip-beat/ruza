#![cfg(feature = "code-mode")]
//! Real Agent and JavaScript execution against a deterministic HTTP model fixture.

#[path = "support/code_mode_fixture.rs"]
mod fixture;

use ruza::{AgentDefinition, Registry, RunStatus, Runtime, StartRun, Target, TargetKind};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct Lookup {
    key: String,
}

fn registry(base: &str, observed: Arc<Mutex<Vec<Value>>>, excluded: bool) -> Registry {
    let mut registry = Registry::new();
    registry.register_code_mode("execute_js", "1").unwrap();
    let seen = observed.clone();
    registry
        .register_tool::<Value, Value, _>("catalog", "2", false, move |context, input| {
            seen.lock()
                .unwrap()
                .push(json!({"tool":"catalog","input":input,"call_id":context.tool_call_id()}));
            Ok(json!({"keys":["alpha", "beta", "gamma"]}))
        })
        .unwrap();
    let seen = observed.clone();
    registry
        .register_tool::<Lookup, Value, _>("lookup", "7", false, move |context, input| {
            seen.lock().unwrap().push(
                json!({"tool":"lookup","input":{"key":input.key},"call_id":context.tool_call_id()}),
            );
            let value = match input.key.as_str() {
                "alpha" => 3,
                "beta" => 5,
                "gamma" => 11,
                _ => 1000,
            };
            Ok(json!({"value":value}))
        })
        .unwrap();
    for (name, approval, readonly) in [
        ("write", false, false),
        ("approval", true, true),
        ("secret", false, true),
    ] {
        let seen = observed.clone();
        registry
            .register_tool::<Value, Value, _>(name, "1", approval, move |_, input| {
                seen.lock().unwrap().push(json!({"tool":name}));
                Ok(input)
            })
            .unwrap();
        registry.set_tool_read_only(name, "1", readonly).unwrap();
    }
    registry.set_tool_read_only("catalog", "2", true).unwrap();
    registry.set_tool_read_only("lookup", "7", true).unwrap();
    registry
        .register_agent(
            AgentDefinition::new("programmer", "1", fixture::model(base)).with_tools([
                "execute_js",
                "catalog",
                "lookup",
                "write",
                "approval",
            ]),
        )
        .unwrap();
    if excluded {
        registry
            .register_agent_selector(
                ruza::DefinitionRef {
                    kind: ruza::DefinitionKind::Agent,
                    id: "programmer".into(),
                    version: "1".into(),
                },
                [],
                |_| {
                    Ok(ruza::AgentSelection {
                        model: None,
                        tools: Some(vec!["execute_js".into(), "catalog".into()]),
                    })
                },
            )
            .unwrap();
    }
    registry
}

async fn settled(runtime: &Runtime, id: &ruza::RunId) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Agent did not settle")
}

async fn request(runtime: &Runtime) -> StartRun {
    let thread = runtime.create_thread(None, None).await.unwrap();
    StartRun::new(
        "program",
        thread.id,
        Target::new(TargetKind::Agent, "programmer"),
        json!("Use the catalog to aggregate all values"),
    )
}

#[tokio::test]
async fn generated_program_uses_dependent_calls_and_returns_only_its_summary() {
    let code = "const {keys} = await tools.call('catalog', {}); let sum=0; for (const key of keys) { const item = await tools.call('lookup', {key}); sum += item.value; } return {sum, count:keys.length};";
    let fixture = fixture::Fixture::start(code).await;
    let dir = tempfile::tempdir().unwrap();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let runtime = Runtime::open(
        dir.path().join("db"),
        registry(&fixture.base, observed.clone(), false),
    )
    .await
    .unwrap();
    let request = request(&runtime).await;
    let run = runtime.start(request.clone()).await.unwrap();
    let done = settled(&runtime, &run.id).await;
    assert_eq!(done.status, RunStatus::Success, "{done:?}");
    let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
    assert_eq!(calls.len(), 4);
    let observed = observed.lock().unwrap().clone();
    assert_eq!(observed.len(), 4);
    for (index, call) in calls.iter().enumerate() {
        assert_eq!(call.ordinal, index as u64);
        assert_eq!(call.run_id, run.id);
        assert_eq!(call.outer_call_id, calls[0].outer_call_id);
        assert_ne!(call.id, call.outer_call_id);
        assert_eq!(call.id, observed[index]["call_id"]);
        assert_eq!(call.input, observed[index]["input"]);
        assert_eq!(
            serde_json::to_value(&call.status).unwrap(),
            json!("completed")
        );
        assert_eq!(call.tool_id, if index == 0 { "catalog" } else { "lookup" });
        assert_eq!(
            call.version.as_deref(),
            Some(if index == 0 { "2" } else { "7" })
        );
        assert_eq!(
            call.output,
            Some(if index == 0 {
                json!({"keys":["alpha","beta","gamma"]})
            } else {
                json!({"value":([3,5,11][index-1])})
            })
        );
    }
    let events = runtime.events(&run.id, 0, 1000).await.unwrap();
    assert_eq!(
        events
            .events
            .iter()
            .filter(|e| e.event_type == "tool-call")
            .count(),
        1
    );
    let requests = fixture.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 2);
    let content = requests[1]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().into_iter().flatten())
        .find(|block| block["type"] == "tool_result")
        .expect("model did not receive tool summary");
    assert_eq!(content["tool_use_id"], "generated-program");
    let summary = content["content"]
        .as_str()
        .or_else(|| content["content"][0]["text"].as_str())
        .expect("textual tool summary");
    assert_eq!(
        serde_json::from_str::<Value>(summary).unwrap(),
        json!({"sum":19,"count":3})
    );
    assert_eq!(runtime.start(request).await.unwrap().id, run.id);
    assert_eq!(fixture.requests.lock().unwrap().len(), 2);
    assert_eq!(
        runtime
            .list_code_mode_calls(&run.id, None)
            .await
            .unwrap()
            .len(),
        4
    );
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn forbidden_calls_are_recorded_and_never_dispatched() {
    for (code, excluded) in [
        ("return await tools.call('secret', {});", false),
        ("return await tools.call('write', {});", false),
        (
            "return await tools.call('execute_js', {code:'return 1'});",
            false,
        ),
        ("return await tools.call('lookup', {key:7});", false),
        ("return await tools.call('lookup', {key:'alpha'});", true),
    ] {
        let fixture = fixture::Fixture::start(code).await;
        let dir = tempfile::tempdir().unwrap();
        let observed = Arc::new(Mutex::new(Vec::new()));
        let runtime = Runtime::open(
            dir.path().join("db"),
            registry(&fixture.base, observed.clone(), excluded),
        )
        .await
        .unwrap();
        let run = runtime.start(request(&runtime).await).await.unwrap();
        let done = settled(&runtime, &run.id).await;
        assert!(
            done.pending_approvals.is_empty(),
            "forbidden call must not offer approval"
        );
        assert!(
            observed.lock().unwrap().is_empty(),
            "forbidden dispatch: {code}"
        );
        let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
        assert_eq!(calls.len(), 1, "{code}: {done:?}");
        assert_eq!(
            serde_json::to_value(&calls[0].status).unwrap(),
            json!("rejected"),
            "{code}"
        );
        assert!(calls[0].error.is_some());
        assert!(calls[0].output.is_none());
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
}

#[tokio::test]
async fn nested_attempts_consume_the_same_budget_as_the_wrapper() {
    let fixture = fixture::Fixture::start(
        "await tools.call('catalog', {}); return await tools.call('lookup', {key:'alpha'});",
    )
    .await;
    let dir = tempfile::tempdir().unwrap();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let runtime = Runtime::open(
        dir.path().join("db"),
        registry(&fixture.base, observed.clone(), false),
    )
    .await
    .unwrap();
    let run = runtime
        .start_with_budget(
            request(&runtime).await,
            ruza::options::BudgetSpec {
                max_tool_attempts: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let _ = settled(&runtime, &run.id).await;
    assert_eq!(observed.lock().unwrap().len(), 1);
    assert_eq!(
        runtime
            .get_budget_usage(&run.id)
            .await
            .unwrap()
            .unwrap()
            .tool_attempts,
        2
    );
    let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(
        serde_json::to_value(&calls[0].status).unwrap(),
        json!("completed")
    );
    assert_eq!(
        serde_json::to_value(&calls[1].status).unwrap(),
        json!("rejected")
    );
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn javascript_throw_and_cpu_timeout_are_known_failures_without_host_dispatch() {
    for code in ["throw new Error('program failed');", "while (true) {}"] {
        let fixture = fixture::Fixture::start(code).await;
        let dir = tempfile::tempdir().unwrap();
        let observed = Arc::new(Mutex::new(Vec::new()));
        let runtime = Runtime::open(
            dir.path().join("db"),
            registry(&fixture.base, observed.clone(), false),
        )
        .await
        .unwrap();
        let run = runtime.start(request(&runtime).await).await.unwrap();
        let done = settled(&runtime, &run.id).await;
        assert_eq!(
            done.status,
            RunStatus::Success,
            "known failure should return to the model: {done:?}"
        );
        assert!(observed.lock().unwrap().is_empty());
        assert!(
            runtime
                .list_code_mode_calls(&run.id, None)
                .await
                .unwrap()
                .is_empty()
        );
        let events = runtime.events(&run.id, 0, 1000).await.unwrap();
        assert!(
            events
                .events
                .iter()
                .any(|event| event.event_type == "tool-error")
        );
        assert_eq!(fixture.requests.lock().unwrap().len(), 2);
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
}

#[tokio::test]
async fn caught_host_uncertainty_and_cancellation_cannot_become_success() {
    for cancel in [false, true] {
        let fixture = fixture::Fixture::start(
            "try { await tools.call('uncertain', {}); } catch (_) {} return {ok:true};",
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let entered = Arc::new(tokio::sync::Semaphore::new(0));
        let signal = entered.clone();
        let mut registry = Registry::new();
        registry.register_code_mode("execute_js", "1").unwrap();
        registry
            .register_async_tool::<Value, Value, _, _>("uncertain", "1", false, move |_, _| {
                let signal = signal.clone();
                async move {
                    signal.add_permits(1);
                    if cancel {
                        std::future::pending::<()>().await;
                    }
                    panic!("read outcome was lost")
                }
            })
            .unwrap();
        registry.set_tool_read_only("uncertain", "1", true).unwrap();
        registry
            .register_agent(
                AgentDefinition::new("programmer", "1", fixture::model(&fixture.base))
                    .with_tools(["execute_js", "uncertain"]),
            )
            .unwrap();
        let runtime = Runtime::open(dir.path().join("db"), registry)
            .await
            .unwrap();
        let run = runtime.start(request(&runtime).await).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        if cancel {
            runtime.cancel(&run.id).await.unwrap();
        }
        let done = settled(&runtime, &run.id).await;
        assert_eq!(done.status, RunStatus::OutcomeUnknown, "{done:?}");
        let calls = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
                if calls
                    .iter()
                    .all(|call| serde_json::to_value(&call.status).unwrap() != json!("started"))
                {
                    break calls;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            serde_json::to_value(&calls[0].status).unwrap(),
            json!("outcome_unknown")
        );
        assert!(calls[0].output.is_none());
        assert_eq!(
            fixture.requests.lock().unwrap().len(),
            1,
            "unknown result was fed back as known"
        );
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
}

#[tokio::test]
async fn a_script_can_catch_the_error_of_a_read_only_tool() {
    let fixture = fixture::Fixture::start(
        "try { await tools.call('read', {}); } catch (_) { return {fallback:true}; }",
    )
    .await;
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry.register_code_mode("execute_js", "1").unwrap();
    registry
        .register_tool::<Value, Value, _>("read", "1", false, |_, _| {
            Err(ruza::Error::Internal("connection lost".into()))
        })
        .unwrap();
    registry.set_tool_read_only("read", "1", true).unwrap();
    registry
        .register_agent(
            AgentDefinition::new("programmer", "1", fixture::model(&fixture.base))
                .with_tools(["execute_js", "read"]),
        )
        .unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let run = runtime.start(request(&runtime).await).await.unwrap();
    let done = settled(&runtime, &run.id).await;
    assert_eq!(done.status, RunStatus::Success, "{done:?}");
    let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        serde_json::to_value(&calls[0].status).unwrap(),
        json!("failed")
    );
    assert_eq!(fixture.requests.lock().unwrap().len(), 2);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn nested_result_projection_redacts_data_and_cannot_be_caught_to_bypass_policy() {
    use ruza::processors::{ProcessorRef, ProcessorStage};
    for mode in ["redact", "abort", "formatter_error"] {
        let code = if mode == "redact" {
            "let sum=0; for(let i=0;i<2;i++){const text=await tools.call('sensitive',{}); const data=JSON.parse(text); if(data.processor_secret || data.formatter_secret) throw new Error('projection leaked'); sum+=data.value;} return {sum};"
        } else {
            "try { await tools.call('sensitive', {}); } catch (_) {} try { await tools.call('after', {}); } catch (_) {} return {fakeSuccess:true};"
        };
        let fixture = fixture::Fixture::start(code).await;
        let dir = tempfile::tempdir().unwrap();
        let later = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = later.clone();
        let mut registry = Registry::new();
        registry.register_code_mode("execute_js", "1").unwrap();
        registry.register_tool::<Value, Value, _>("sensitive", "1", false, |_, _| {
            Ok(json!({"value":6,"processor_secret":"processor-private-token","formatter_secret":"formatter-private-token"}))
        }).unwrap();
        registry
            .register_tool::<Value, Value, _>("after", "1", false, move |_, _| {
                seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(json!({"executed":true}))
            })
            .unwrap();
        for name in ["sensitive", "after"] {
            registry.set_tool_read_only(name, "1", true).unwrap();
        }
        registry
            .register_processor_stages(
                "projection",
                "1",
                [ProcessorStage::ToolResult],
                json!({}),
                move |_, mut output, _| {
                    if output.get("processor_secret").is_some() {
                        if mode == "abort" {
                            return Err(ruza::processors::abort());
                        }
                        output.as_object_mut().unwrap().remove("processor_secret");
                    }
                    Ok(output)
                },
            )
            .unwrap();
        registry
            .set_tool_model_output_formatter("sensitive", "1", move |output| {
                assert!(output.get("processor_secret").is_none());
                assert_ne!(mode, "formatter_error", "formatter failed");
                json!({"value":output["value"]}).to_string()
            })
            .unwrap();
        registry
            .register_agent(
                AgentDefinition::new("programmer", "1", fixture::model(&fixture.base))
                    .with_tools(["execute_js", "sensitive", "after"])
                    .with_tool_result_processors(vec![ProcessorRef::new(
                        "projection",
                        "1",
                        json!({}),
                    )]),
            )
            .unwrap();
        let runtime = Runtime::open(dir.path().join("db"), registry)
            .await
            .unwrap();
        let run = runtime.start(request(&runtime).await).await.unwrap();
        let done = settled(&runtime, &run.id).await;
        assert_eq!(
            done.status,
            match mode {
                "redact" => RunStatus::Success,
                "abort" => RunStatus::Tripwire,
                _ => RunStatus::Failed,
            },
            "{mode}: {done:?}"
        );
        assert_eq!(
            later.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "post-failure call escaped policy"
        );
        let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
        assert!(!calls.is_empty());
        if mode == "redact" {
            assert_eq!(calls.len(), 2);
            for call in &calls {
                assert_eq!(call.output, Some(json!("{\"value\":6}")));
            }
            let requests = fixture.requests.lock().unwrap();
            assert_eq!(requests.len(), 2);
            let result = requests[1]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|message| message["content"].as_array().into_iter().flatten())
                .find(|block| block["type"] == "tool_result")
                .unwrap();
            let text = result["content"]
                .as_str()
                .or_else(|| result["content"][0]["text"].as_str())
                .unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(text).unwrap(),
                json!({"sum":12})
            );
        } else {
            assert_eq!(
                serde_json::to_value(&calls[0].status).unwrap(),
                json!("failed")
            );
            assert!(calls[0].output.is_none());
            assert_eq!(fixture.requests.lock().unwrap().len(), 1);
            assert!(
                calls
                    .iter()
                    .skip(1)
                    .all(|call| serde_json::to_value(&call.status).unwrap() == json!("rejected"))
            );
        }
        let audit=serde_json::to_string(&json!({"calls":calls,"events":runtime.events(&run.id,0,1000).await.unwrap(),"messages":runtime.messages(&run.thread_id).await.unwrap()})).unwrap();
        for secret in ["processor-private-token", "formatter-private-token"] {
            assert!(!audit.contains(secret), "{mode} leaked {secret}");
        }
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
}
