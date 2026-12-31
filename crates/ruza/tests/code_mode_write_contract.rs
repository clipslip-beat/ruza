#![cfg(feature = "code-mode")]
//! JavaScript write approvals use the normal durable control plane.

#[path = "support/code_mode_fixture.rs"]
mod fixture;

use ruza::{AgentDefinition, Registry, Run, RunStatus, Runtime, StartRun, Target, TargetKind};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Observed = Arc<Mutex<Vec<Value>>>;

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct Write {
    key: String,
    value: i64,
}

fn registry(base: &str, observed: Observed) -> Registry {
    registry_with_policy(base, observed, false, false)
}

fn registry_with_policy(base: &str, observed: Observed, revoke: bool, changed: bool) -> Registry {
    let mut registry = Registry::new();
    registry.register_code_mode("execute_js", "1").unwrap();
    let seen = observed.clone();
    registry
        .register_tool::<Value, Value, _>("read", "3", false, move |_, _| {
            seen.lock().unwrap().push(json!({"tool":"read"}));
            Ok(json!({"key":"dynamic-target", "value":37}))
        })
        .unwrap();
    registry.set_tool_read_only("read", "3", true).unwrap();
    for name in ["write_first", "write_second"] {
        let seen = observed.clone();
        registry
            .register_tool::<Write, Value, _>(
                name,
                if changed { "8" } else { "7" },
                true,
                move |context, input| {
                    let output = json!({"key":input.key,"value":input.value});
                    seen.lock().unwrap().push(json!({
                        "tool":name,"input":output,"call_id":context.tool_call_id()
                    }));
                    Ok(output)
                },
            )
            .unwrap();
    }
    registry
        .register_agent(
            AgentDefinition::new("programmer", "1", fixture::model(base)).with_tools(if revoke {
                vec!["execute_js", "read", "write_second"]
            } else {
                vec!["execute_js", "read", "write_first", "write_second"]
            }),
        )
        .unwrap();
    registry
}

async fn start(runtime: &Runtime) -> Run {
    let thread = runtime.create_thread(None, None).await.unwrap();
    runtime
        .start_with_budget(
            StartRun::new(
                "writes",
                thread.id,
                Target::new(TargetKind::Agent, "programmer"),
                json!("Read dynamic values and write them after approval"),
            ),
            ruza::options::BudgetSpec {
                max_tool_attempts: Some(4),
                ..Default::default()
            },
        )
        .await
        .unwrap()
}

async fn until(runtime: &Runtime, id: &ruza::RunId, ready: impl Fn(&Run) -> bool) -> Run {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if ready(&run) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("write program did not reach its expected boundary")
}

async fn settled(runtime: &Runtime, id: &ruza::RunId) -> Run {
    until(runtime, id, |run| {
        !matches!(run.status, RunStatus::Waiting | RunStatus::Running)
    })
    .await
}

async fn attempts(runtime: &Runtime, id: &ruza::RunId) -> u64 {
    runtime
        .get_budget_usage(id)
        .await
        .unwrap()
        .unwrap()
        .tool_attempts
}

const TWO_WRITES: &str = "const source=await tools.call('read',{}); const first=await tools.call('write_first',{key:source.key,value:source.value+5}); const second=await tools.call('write_second',{key:first.key+'-second',value:first.value*2}); return {first,second};";

#[tokio::test]
async fn sequential_dynamic_writes_have_distinct_idempotent_approvals_and_budget() {
    for approve_second in [true, false] {
        let fixture = fixture::Fixture::start(TWO_WRITES).await;
        let dir = tempfile::tempdir().unwrap();
        let observed = Observed::default();
        let runtime = Runtime::open(
            dir.path().join("db"),
            registry(&fixture.base, observed.clone()),
        )
        .await
        .unwrap();
        let run = start(&runtime).await;
        let first = settled(&runtime, &run.id).await;
        assert_eq!(first.status, RunStatus::Suspended, "{first:?}");
        assert_eq!(first.pending_approvals.len(), 1);
        let first = first.pending_approvals[0].clone();
        assert_eq!(first.tool_id, "write_first");
        assert_eq!(first.definition_version, "7");
        assert_eq!(first.input, json!({"key":"dynamic-target","value":42}));
        assert_eq!(observed.lock().unwrap().len(), 1);
        let initial_attempts = attempts(&runtime, &run.id).await;
        let decision = runtime
            .approve_tool_call(&run.id, &first.call_id)
            .await
            .unwrap();
        let second = until(&runtime, &run.id, |r| {
            r.status == RunStatus::Suspended
                && r.pending_approvals
                    .iter()
                    .any(|a| a.call_id != first.call_id)
        })
        .await;
        assert_eq!(second.status, RunStatus::Suspended);
        assert_eq!(second.pending_approvals.len(), 1);
        let second = second.pending_approvals[0].clone();
        assert_ne!(second.call_id, first.call_id);
        assert_eq!(second.tool_id, "write_second");
        assert_eq!(
            second.input,
            json!({"key":"dynamic-target-second","value":84})
        );
        assert_eq!(observed.lock().unwrap().len(), 2);
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        let second_attempts = attempts(&runtime, &run.id).await;
        assert!(second_attempts >= initial_attempts);
        assert_eq!(
            runtime
                .approve_tool_call(&run.id, &first.call_id)
                .await
                .unwrap(),
            decision
        );
        let unchanged = runtime.get_run(&run.id).await.unwrap();
        assert_eq!(unchanged.pending_approvals, vec![second.clone()]);
        assert_eq!(attempts(&runtime, &run.id).await, second_attempts);
        assert_eq!(observed.lock().unwrap().len(), 2);
        if approve_second {
            runtime
                .approve_tool_call(&run.id, &second.call_id)
                .await
                .unwrap();
        } else {
            let rejected = runtime
                .decline_tool_call(&run.id, &second.call_id, Some("second write denied".into()))
                .await
                .unwrap();
            assert_eq!(
                runtime
                    .decline_tool_call(&run.id, &second.call_id, Some("second write denied".into()))
                    .await
                    .unwrap(),
                rejected
            );
            assert!(
                runtime
                    .approve_tool_call(&run.id, &second.call_id)
                    .await
                    .is_err()
            );
        }
        let done = until(&runtime, &run.id, |r| {
            !matches!(
                r.status,
                RunStatus::Waiting | RunStatus::Running | RunStatus::Suspended
            )
        })
        .await;
        assert_eq!(done.status, RunStatus::Success, "{done:?}");
        let observed = observed.lock().unwrap().clone();
        assert_eq!(observed.len(), if approve_second { 3 } else { 2 });
        assert_eq!(observed.iter().filter(|v| v["tool"] == "read").count(), 1);
        let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
        assert_eq!(calls.len(), 3);
        for (index, call) in calls.iter().enumerate() {
            assert_eq!(call.ordinal, index as u64);
            assert_eq!(call.outer_call_id, calls[0].outer_call_id);
        }
        assert_eq!(calls[1].id, first.call_id);
        assert_eq!(calls[2].id, second.call_id);
        assert_eq!(
            serde_json::to_value(&calls[2].status).unwrap(),
            json!(if approve_second {
                "completed"
            } else {
                "denied"
            })
        );
        assert_eq!(
            attempts(&runtime, &run.id).await,
            if approve_second { 4 } else { 3 }
        );
        assert_eq!(fixture.requests.lock().unwrap().len(), 2);
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
}

#[tokio::test]
async fn caught_pending_or_denied_write_cannot_dispatch_a_later_host_call() {
    let code = "const source=await tools.call('read',{}); try { await tools.call('write_first',{key:source.key,value:source.value}); } catch (_) {} try { await tools.call('write_second',{key:'bypass',value:99}); } catch (_) {} return {fakeSuccess:true};";
    let fixture = fixture::Fixture::start(code).await;
    let dir = tempfile::tempdir().unwrap();
    let observed = Observed::default();
    let runtime = Runtime::open(
        dir.path().join("db"),
        registry(&fixture.base, observed.clone()),
    )
    .await
    .unwrap();
    let run = start(&runtime).await;
    let pending = settled(&runtime, &run.id).await;
    assert_eq!(pending.status, RunStatus::Suspended, "{pending:?}");
    assert_eq!(pending.pending_approvals.len(), 1);
    assert_eq!(observed.lock().unwrap().len(), 1);
    assert_eq!(fixture.requests.lock().unwrap().len(), 1);
    assert_eq!(
        runtime
            .list_code_mode_calls(&run.id, None)
            .await
            .unwrap()
            .len(),
        2
    );
    runtime
        .decline_tool_call(&run.id, &pending.pending_approvals[0].call_id, None)
        .await
        .unwrap();
    let done = until(&runtime, &run.id, |r| {
        !matches!(
            r.status,
            RunStatus::Waiting | RunStatus::Running | RunStatus::Suspended
        )
    })
    .await;
    assert_eq!(done.status, RunStatus::Success, "{done:?}");
    assert_eq!(observed.lock().unwrap().len(), 1);
    let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(attempts(&runtime, &run.id).await, 2);
    let requests = fixture.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 2);
    let result = requests[1]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().into_iter().flatten())
        .find(|block| block["type"] == "tool_result")
        .expect("write failure returned to model");
    assert!(
        !result.to_string().contains("fakeSuccess"),
        "script caught policy failure"
    );
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn nondeterministic_ambient_values_cannot_enter_a_resumable_write_program() {
    for source in ["Date.now()", "Math.random()"] {
        let code = format!(
            "const value={source}; return await tools.call('write_first',{{key:'ambient',value}});"
        );
        let fixture = fixture::Fixture::start(&code).await;
        let dir = tempfile::tempdir().unwrap();
        let observed = Observed::default();
        let runtime = Runtime::open(
            dir.path().join("db"),
            registry(&fixture.base, observed.clone()),
        )
        .await
        .unwrap();
        let run = start(&runtime).await;
        let done = settled(&runtime, &run.id).await;
        assert_ne!(done.status, RunStatus::Suspended, "{source}: {done:?}");
        assert!(done.pending_approvals.is_empty());
        assert!(
            observed.lock().unwrap().is_empty(),
            "ambient value reached a host dispatch"
        );
        assert!(
            runtime
                .list_code_mode_calls(&run.id, None)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(attempts(&runtime, &run.id).await, 1);
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
}

#[tokio::test]
async fn changed_authorization_or_tool_version_cannot_release_a_persisted_write() {
    for revoke in [false, true] {
        let fixture = fixture::Fixture::start(TWO_WRITES).await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let observed = Observed::default();
        let runtime = Runtime::open(&path, registry(&fixture.base, observed.clone()))
            .await
            .unwrap();
        let run = start(&runtime).await;
        let pending = settled(&runtime, &run.id).await;
        assert_eq!(pending.status, RunStatus::Suspended);
        let call_id = pending.pending_approvals[0].call_id.clone();
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
        drop(runtime);
        let reopened = Runtime::open(
            &path,
            registry_with_policy(&fixture.base, observed.clone(), revoke, !revoke),
        )
        .await;
        match reopened {
            Ok(runtime) => {
                let decision = runtime.approve_tool_call(&run.id, &call_id).await;
                if decision.is_ok() {
                    let done = settled(&runtime, &run.id).await;
                    assert_ne!(
                        done.status,
                        RunStatus::Success,
                        "changed policy was silently accepted: {done:?}"
                    );
                }
                assert_eq!(
                    observed.lock().unwrap().len(),
                    1,
                    "changed policy dispatched a write"
                );
                runtime.shutdown(Duration::from_secs(5)).await.unwrap();
            }
            Err(error) => assert!(
                matches!(&error, ruza::Error::Conflict(message) if message.contains("register the change under a new version")),
                "unexpected reopen failure: {error:?}"
            ),
        }
        assert_eq!(observed.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn script_approval_does_not_starve_another_tool_in_the_same_model_turn() {
    use axum::{Json, Router, extract::State, routing::post};
    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let captured = requests.clone();
    let router = Router::new().route("/v1/messages",post(move |State(requests): State<Arc<Mutex<Vec<Value>>>>,Json(body): Json<Value>| async move {
        let mut captured = requests.lock().unwrap();
        let first = captured.is_empty();
        captured.push(body);
        let mut response = fixture::response(first.then_some("return await tools.call('write_first',{key:'independent',value:19});"));
        if first {
            let marker = response.find("\"type\":\"message_delta\"").expect("message delta");
            let index = response[..marker].rfind("data: ").unwrap();
            let events = [
                json!({"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"independent-read","name":"read","input":{}}}),
                json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{}"}}),
                json!({"type":"content_block_stop","index":1}),
            ].into_iter().map(|event|format!("data: {event}\n\n")).collect::<String>();
            response.insert_str(index,&events);
        }
        ([("content-type","text/event-stream")],response)
    })).with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    let observed = Observed::default();
    let runtime = Runtime::open(dir.path().join("db"), registry(&base, observed.clone()))
        .await
        .unwrap();
    let run = start(&runtime).await;
    let pending = settled(&runtime, &run.id).await;
    assert_eq!(pending.status, RunStatus::Suspended, "{pending:?}");
    assert_eq!(pending.pending_approvals.len(), 1);
    assert_eq!(*observed.lock().unwrap(), vec![json!({"tool":"read"})]);
    runtime
        .approve_tool_call(&run.id, &pending.pending_approvals[0].call_id)
        .await
        .unwrap();
    let done = until(&runtime, &run.id, |r| {
        !matches!(
            r.status,
            RunStatus::Running | RunStatus::Waiting | RunStatus::Suspended
        )
    })
    .await;
    assert_eq!(done.status, RunStatus::Success, "{done:?}");
    assert_eq!(observed.lock().unwrap().len(), 2);
    assert_eq!(attempts(&runtime, &run.id).await, 3);
    assert_eq!(requests.lock().unwrap().len(), 2);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    server.abort();
}

#[tokio::test]
async fn invalid_write_arguments_are_rejected_before_approval_or_execution() {
    for args in [
        "{key:7,value:1}",
        "{key:'x',value:2,extra:true}",
        "{key:'x'}",
    ] {
        let code = format!("return await tools.call('write_first',{args});");
        let fixture = fixture::Fixture::start(&code).await;
        let dir = tempfile::tempdir().unwrap();
        let observed = Observed::default();
        let runtime = Runtime::open(
            dir.path().join("db"),
            registry(&fixture.base, observed.clone()),
        )
        .await
        .unwrap();
        let run = start(&runtime).await;
        let done = settled(&runtime, &run.id).await;
        assert_eq!(done.status, RunStatus::Success, "{args}: {done:?}");
        assert!(done.pending_approvals.is_empty());
        assert!(observed.lock().unwrap().is_empty());
        let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            serde_json::to_value(&calls[0].status).unwrap(),
            json!("rejected")
        );
        assert_eq!(attempts(&runtime, &run.id).await, 1);
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
}

#[tokio::test]
async fn cancelled_parent_cannot_release_a_pending_script_write() {
    let fixture = fixture::Fixture::start(
        "return await tools.call('write_first',{key:'cancelled',value:1});",
    )
    .await;
    let dir = tempfile::tempdir().unwrap();
    let observed = Observed::default();
    let runtime = Runtime::open(
        dir.path().join("db"),
        registry(&fixture.base, observed.clone()),
    )
    .await
    .unwrap();
    let run = start(&runtime).await;
    let pending = settled(&runtime, &run.id).await;
    assert_eq!(pending.status, RunStatus::Suspended);
    runtime.cancel(&run.id).await.unwrap();
    let done = settled(&runtime, &run.id).await;
    assert_eq!(done.status, RunStatus::Canceled, "{done:?}");
    assert!(done.pending_approvals.is_empty());
    let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0].status,
        ruza::code_mode::CodeModeCallStatus::Rejected
    );
    assert!(
        runtime
            .approve_tool_call(&run.id, &pending.pending_approvals[0].call_id)
            .await
            .is_err()
    );
    assert!(observed.lock().unwrap().is_empty());
    assert_eq!(attempts(&runtime, &run.id).await, 1);
    assert_eq!(fixture.requests.lock().unwrap().len(), 1);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn unresolved_or_exhausted_budget_still_allows_rejecting_a_pending_write() {
    use sqlx::Connection;
    for unknown in [false, true] {
        let fixture = fixture::Fixture::start(
            "return await tools.call('write_first',{key:'budget',value:1});",
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let observed = Observed::default();
        let runtime = Runtime::open(&path, registry(&fixture.base, observed.clone()))
            .await
            .unwrap();
        let run = start(&runtime).await;
        let pending = settled(&runtime, &run.id).await;
        assert_eq!(pending.status, RunStatus::Suspended);
        let mut connection = sqlx::SqliteConnection::connect_with(
            &sqlx::sqlite::SqliteConnectOptions::new().filename(&path),
        )
        .await
        .unwrap();
        let query = if unknown {
            "UPDATE run_budgets SET unknown_tokens=1,spec=json_set(spec,'$.max_total_tokens',1000) WHERE root_run_id=?"
        } else {
            "UPDATE run_budgets SET spec=json_set(spec,'$.max_tool_attempts',0) WHERE root_run_id=?"
        };
        sqlx::query(query)
            .bind(&run.id)
            .execute(&mut connection)
            .await
            .unwrap();
        connection.close().await.unwrap();
        let call_id = &pending.pending_approvals[0].call_id;
        assert!(runtime.approve_tool_call(&run.id, call_id).await.is_err());
        runtime
            .decline_tool_call(&run.id, call_id, Some("deny despite blocked budget".into()))
            .await
            .unwrap();
        let done = until(&runtime, &run.id, |r| {
            !matches!(
                r.status,
                RunStatus::Waiting | RunStatus::Running | RunStatus::Suspended
            )
        })
        .await;
        assert!(done.pending_approvals.is_empty());
        assert!(observed.lock().unwrap().is_empty());
        let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            serde_json::to_value(&calls[0].status).unwrap(),
            json!("denied")
        );
        assert_eq!(attempts(&runtime, &run.id).await, 1);
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
}
