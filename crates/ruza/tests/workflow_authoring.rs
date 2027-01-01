#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::{
    AgentDefinition, AgentModel, Error, Registry, ResumeRequest, RunStatus, Runtime, StartRun,
    Target, TargetKind, Workflow, WorkflowNode,
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

async fn until(runtime: &Runtime, id: &ruza::RunId, status: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == status {
                return run;
            }
            assert!(
                !matches!(
                    run.status,
                    RunStatus::Failed | RunStatus::Canceled | RunStatus::Tripwire
                ),
                "unexpected terminal status: {run:?}"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("timed out waiting for run status")
}
fn loop_registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<String, bool, _>("done", "1", false, |_, input| Ok(input == "last"))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "loop",
            "1",
            WorkflowNode::dountil(
                "loop",
                WorkflowNode::wait_input::<String>("ask", "Please enter input"),
                WorkflowNode::tool("condition", "done"),
                3,
            ),
        ))
        .unwrap();
    registry
}
async fn next_wait(
    runtime: &Runtime,
    id: &ruza::RunId,
    previous: Option<&str>,
) -> ruza::suspension::WaitRecord {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(wait) = runtime
                .waits(id, true)
                .await
                .unwrap()
                .into_iter()
                .find(|w| Some(w.id.as_str()) != previous)
            {
                return wait;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn resume_receipts_do_not_consume_next_iteration_and_reject_changed_originals() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), loop_registry())
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "loop",
            thread.id,
            Target::new(TargetKind::Workflow, "loop"),
            json!("initial"),
        ))
        .await
        .unwrap();
    let first = next_wait(&runtime, &run.id, None).await;
    let node = runtime
        .nodes(&run.id)
        .await
        .unwrap()
        .into_iter()
        .find(|n| n.id == first.node_instance_id)
        .unwrap();
    let request = ResumeRequest::from_data("first-command", "next")
        .unwrap()
        .with_step(node.key.node_path.clone())
        .with_node_instance_id(&first.node_instance_id);
    runtime.resume(&run.id, request.clone()).await.unwrap();
    let second = next_wait(&runtime, &run.id, Some(&first.id)).await;
    // The scheduler may still append suspension events after the Wait row is persisted; idempotency must check the input consumption itself.
    assert_eq!(
        runtime.resume(&run.id, request.clone()).await.unwrap().id,
        run.id
    );
    assert_eq!(runtime.waits(&run.id, true).await.unwrap()[0].id, second.id);
    let mut changed = request.clone();
    changed.resume_data = json!("last");
    assert!(matches!(
        runtime.resume(&run.id, changed).await,
        Err(Error::Conflict(_))
    ));
    let mut changed = request.clone();
    changed.step = None;
    assert!(matches!(
        runtime.resume(&run.id, changed).await,
        Err(Error::Conflict(_))
    ));
    let mut changed = request.clone();
    changed.ruza_node_instance_id = Some(second.node_instance_id.clone());
    assert!(matches!(
        runtime.resume(&run.id, changed).await,
        Err(Error::Conflict(_))
    ));
    let replay = ResumeRequest::new("new-id-same-consumed-instance", json!("next"))
        .with_node_instance_id(&first.node_instance_id);
    runtime.resume(&run.id, replay).await.unwrap();
    assert!(matches!(
        runtime
            .resume(
                &run.id,
                ResumeRequest::new("new-id-wrong-data", json!("last"))
                    .with_node_instance_id(&first.node_instance_id)
            )
            .await,
        Err(Error::Conflict(_))
    ));
    let waits = runtime.waits(&run.id, false).await.unwrap();
    assert_eq!(
        waits.len(),
        2,
        "replay must not create or consume an extra wait round"
    );
    assert_eq!(
        waits
            .iter()
            .find(|wait| wait.id == first.id)
            .unwrap()
            .payload,
        Some(json!("next"))
    );
    assert_eq!(
        runtime.waits(&run.id, true).await.unwrap(),
        vec![second.clone()]
    );
    let events = runtime.events(&run.id, 0, 200).await.unwrap();
    let resumed = events
        .events
        .iter()
        .filter(|event| event.event_type == "ruza-wait-resumed")
        .collect::<Vec<_>>();
    assert_eq!(
        resumed.len(),
        1,
        "same input and receipt must consume wait only once"
    );
    assert_eq!(resumed[0].payload["wait_id"], first.id);
    runtime
        .resume(
            &run.id,
            ResumeRequest::new("second-command", json!("last"))
                .with_node_instance_id(&second.node_instance_id),
        )
        .await
        .unwrap();
    until(&runtime, &run.id, RunStatus::Success).await;
    let events = runtime.events(&run.id, 0, 200).await.unwrap();
    let resumed = events
        .events
        .iter()
        .filter(|event| event.event_type == "ruza-wait-resumed")
        .collect::<Vec<_>>();
    assert_eq!(
        resumed.len(),
        2,
        "two input rounds must each be consumed exactly once"
    );
    assert_eq!(resumed[0].payload["wait_id"], first.id);
    assert_eq!(resumed[1].payload["wait_id"], second.id);
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn same_path_parallel_input_requires_instance_and_discovery_filters_intersect() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_workflow(Workflow::new(
            "inputs",
            "1",
            WorkflowNode::for_each(
                "each",
                WorkflowNode::wait_input::<String>("ask", "Please enter input"),
                2,
            ),
        ))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "timer",
            "1",
            WorkflowNode::sleep("sleep", 3_600_000),
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime
        .create_thread(None, Some("resource-a".into()))
        .await
        .unwrap();
    let other = runtime
        .create_thread(None, Some("resource-b".into()))
        .await
        .unwrap();
    let run = runtime
        .start(StartRun::new(
            "inputs",
            &thread.id,
            Target::new(TargetKind::Workflow, "inputs"),
            json!([1, 2]),
        ))
        .await
        .unwrap();
    let timer = runtime
        .start(StartRun::new(
            "timer",
            &other.id,
            Target::new(TargetKind::Workflow, "timer"),
            json!("pass"),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while runtime.waits(&run.id, true).await.unwrap().len() != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let waits = runtime.waits(&run.id, true).await.unwrap();
    let path = runtime
        .nodes(&run.id)
        .await
        .unwrap()
        .into_iter()
        .find(|n| n.id == waits[0].node_instance_id)
        .unwrap()
        .key
        .node_path;
    assert!(matches!(
        runtime
            .resume(&run.id, ResumeRequest::new("ambiguous", json!("answer")))
            .await,
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        runtime
            .resume(
                &run.id,
                ResumeRequest::new("ambiguous-path", json!("answer")).with_step(path.clone())
            )
            .await,
        Err(Error::Conflict(_))
    ));
    let found = runtime.list_suspended_runs(None, None).await.unwrap();
    assert_eq!(
        found.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
        vec![run.id.as_str()]
    );
    assert!(
        runtime
            .list_suspended_runs(Some(&thread.id), Some("resource-b"))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        runtime
            .list_suspended_runs(Some(&thread.id), Some("resource-a"))
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        runtime
            .list_suspended_runs(Some(&other.id), None)
            .await
            .unwrap()
            .is_empty()
    );
    for (index, wait) in waits.into_iter().enumerate() {
        runtime
            .resume(
                &run.id,
                ResumeRequest::new(format!("answer-{index}"), json!("answer"))
                    .with_step(path.clone())
                    .with_node_instance_id(wait.node_instance_id),
            )
            .await
            .unwrap();
    }
    until(&runtime, &run.id, RunStatus::Success).await;
    assert!(
        runtime
            .list_suspended_runs(None, None)
            .await
            .unwrap()
            .is_empty()
    );
    runtime.cancel(&timer.id).await.unwrap();
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn sleep_freezes_deadline_across_reopen_and_preserves_input() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("db.sqlite");
    let mut registry = Registry::new();
    registry
        .register_workflow(Workflow::new(
            "sleep",
            "1",
            WorkflowNode::sleep("sleep", 2_000),
        ))
        .unwrap();
    registry
        .register_workflow(Workflow::new("zero", "1", WorkflowNode::sleep("sleep", 0)))
        .unwrap();
    let runtime = Runtime::open(&db, registry.clone()).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let input = json!({"中文":"原样","nested":[1,null]});
    let request = StartRun::new(
        "sleep",
        &thread.id,
        Target::new(TargetKind::Workflow, "sleep"),
        input.clone(),
    );
    let run = runtime.start(request.clone()).await.unwrap();
    let wait = next_wait(&runtime, &run.id, None).await;
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let runtime = Runtime::open(&db, registry).await.unwrap();
    assert_eq!(runtime.start(request).await.unwrap().id, run.id);
    assert_eq!(
        runtime.waits(&run.id, false).await.unwrap()[0].condition,
        wait.condition
    );
    assert_eq!(
        until(&runtime, &run.id, RunStatus::Success).await.output,
        Some(input.clone())
    );
    let zero = runtime
        .start(StartRun::new(
            "zero",
            thread.id,
            Target::new(TargetKind::Workflow, "zero"),
            input.clone(),
        ))
        .await
        .unwrap();
    assert_eq!(
        until(&runtime, &zero.id, RunStatus::Success).await.output,
        Some(input)
    );
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn dountil_and_dowhile_run_body_first_and_respect_exit_and_boundaries() {
    for (while_loop, immediate, exhaust) in [
        (false, true, false),
        (true, true, false),
        (false, false, false),
        (true, false, false),
        (false, false, true),
        (true, false, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let seen = count.clone();
        let mut registry = Registry::new();
        registry
            .register_tool::<i64, i64, _>("body", "1", false, move |_, n| {
                seen.fetch_add(1, Ordering::SeqCst);
                Ok(n + 1)
            })
            .unwrap();
        registry
            .register_tool::<i64, bool, _>("condition", "1", false, move |_, n| {
                Ok(if while_loop {
                    exhaust || (!immediate && n < 2)
                } else {
                    !exhaust && (immediate || n >= 2)
                })
            })
            .unwrap();
        let body = WorkflowNode::tool("body", "body");
        let condition = WorkflowNode::tool("condition", "condition");
        let node = if while_loop {
            WorkflowNode::dowhile("loop", body, condition, 2)
        } else {
            WorkflowNode::dountil("loop", body, condition, 2)
        };
        registry
            .register_workflow(Workflow::new("loop", "1", node))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "loop",
                thread.id,
                Target::new(TargetKind::Workflow, "loop"),
                json!(0),
            ))
            .await
            .unwrap();
        let done = until(
            &runtime,
            &run.id,
            if exhaust {
                RunStatus::Failed
            } else {
                RunStatus::Success
            },
        )
        .await;
        assert_eq!(count.load(Ordering::SeqCst), if immediate { 1 } else { 2 });
        if !exhaust {
            assert_eq!(done.output, Some(json!(if immediate { 1 } else { 2 })));
        }
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    }
}

#[derive(Clone)]
struct ApprovalWire {
    requests: Arc<Mutex<Vec<Value>>>,
    responses: Arc<Mutex<Vec<Vec<u8>>>>,
}
impl<W> rig_core::driver::Transport<W> for ApprovalWire
where
    W: rig_core::wire::Wire<Payload = rig_core::wire::Encoded, Frame = rig_core::wire::WireFrame>,
{
    fn send(
        &self,
        payload: rig_core::wire::Encoded,
        _: rig_core::driver::Exchange,
    ) -> rig_core::driver::Opening<rig_core::wire::WireFrame> {
        if let rig_core::wire::Body::Bytes(bytes) = payload.request.body() {
            self.requests
                .lock()
                .unwrap()
                .push(serde_json::from_slice(bytes).unwrap());
        }
        let bytes = self.responses.lock().unwrap().remove(0);
        let mut framer = payload.framing.framer().unwrap();
        let mut frames = framer
            .push(&bytes)
            .map(|frame| frame.unwrap())
            .collect::<Vec<_>>();
        frames.extend(framer.finish());
        rig_core::driver::Opening::ready(rig_core::driver::Opened::new(futures::stream::iter(
            frames.into_iter().map(Ok),
        )))
    }
}
fn approval_wire() -> ApprovalWire {
    let mut tools = vec![
        json!({"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","model":"claude-sonnet-4-6","content":[],"usage":{"input_tokens":3,"output_tokens":1}}}),
    ];
    for (index, name) in ["allowed", "denied"].into_iter().enumerate() {
        tools.push(json!({"type":"content_block_start","index":index,"content_block":{"type":"tool_use","id":format!("wire-{name}"),"name":name,"input":{}}}));
        tools.push(json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":"{}"}}));
        tools.push(json!({"type":"content_block_stop","index":index}));
    }
    tools.push(json!({"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"output_tokens":5}}));
    tools.push(json!({"type":"message_stop"}));
    let done = vec![
        json!({"type":"message_start","message":{"id":"msg_2","type":"message","role":"assistant","model":"claude-sonnet-4-6","content":[],"usage":{"input_tokens":3,"output_tokens":1}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"done"}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":5}}),
        json!({"type":"message_stop"}),
    ];
    ApprovalWire {
        requests: Arc::new(Mutex::new(Vec::new())),
        responses: Arc::new(Mutex::new(
            [tools, done]
                .into_iter()
                .map(|events| {
                    events
                        .into_iter()
                        .map(|event| format!("data: {event}\n\n"))
                        .collect::<String>()
                        .into_bytes()
                })
                .collect(),
        )),
    }
}
#[tokio::test]
async fn declined_reason_reaches_next_real_model_request_root_and_nested_out_of_order() {
    for nested in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let wire = approval_wire();
        let allowed = Arc::new(AtomicUsize::new(0));
        let denied = Arc::new(AtomicUsize::new(0));
        let mut registry = Registry::new();
        for (name, count) in [("allowed", allowed.clone()), ("denied", denied.clone())] {
            registry
                .register_tool::<Value, Value, _>(name, "1", true, move |_, input| {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(input)
                })
                .unwrap();
        }
        let model = rig_core::driver::Model::new(
            rig_core::providers::anthropic::AnthropicConfig::new("unused")
                .completion("claude-sonnet-4-6"),
            wire.clone(),
        );
        registry
            .register_agent(
                AgentDefinition::new(
                    "agent",
                    "1",
                    AgentModel::instance("anthropic/offline", ruza::LanguageModel::from_rig(model)),
                )
                .with_tools(["allowed", "denied"]),
            )
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "nested",
                "1",
                WorkflowNode::Agent {
                    id: "agent".into(),
                    agent_id: "agent".into(),
                    version: "1".into(),
                },
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let target = if nested {
            Target::new(TargetKind::Workflow, "nested")
        } else {
            Target::new(TargetKind::Agent, "agent")
        };
        let run = runtime
            .start(StartRun::new("approval", thread.id, target, json!("hello")))
            .await
            .unwrap();
        let pending = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let run = runtime.get_run(&run.id).await.unwrap();
                if run.pending_approvals.len() == 2 {
                    break run;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let refused = pending
            .pending_approvals
            .iter()
            .find(|a| a.tool_id == "denied")
            .unwrap();
        let approved = pending
            .pending_approvals
            .iter()
            .find(|a| a.tool_id == "allowed")
            .unwrap();
        let reason = Some("DENIAL_REASON_specific_reason".to_owned());
        let decision = runtime
            .decline_tool_call(&run.id, &refused.call_id, reason.clone())
            .await
            .unwrap();
        assert_eq!(decision.reason, reason);
        assert_eq!(
            runtime
                .decline_tool_call(&run.id, &refused.call_id, reason.clone())
                .await
                .unwrap(),
            decision
        );
        assert!(matches!(
            runtime
                .decline_tool_call(&run.id, &refused.call_id, Some("changed".into()))
                .await,
            Err(Error::Conflict(_))
        ));
        assert!(matches!(
            runtime.approve_tool_call(&run.id, &refused.call_id).await,
            Err(Error::Conflict(_))
        ));
        assert_eq!(
            runtime
                .get_run(&run.id)
                .await
                .unwrap()
                .pending_approvals
                .len(),
            1
        );
        runtime
            .approve_tool_call(&run.id, &approved.call_id)
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::Success).await;
        assert_eq!(allowed.load(Ordering::SeqCst), 1);
        assert_eq!(denied.load(Ordering::SeqCst), 0);
        let requests = wire.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 2);
        let next = requests[1].to_string();
        assert_eq!(next.matches("DENIAL_REASON_specific_reason").count(), 1);
        assert!(next.contains("wire-denied"));
        assert!(next.contains("is_error"));
        let events = runtime.events(&run.id, 0, 200).await.unwrap();
        assert_eq!(
            events
                .events
                .iter()
                .filter(|e| e.event_type == "tool-output-denied")
                .count(),
            1
        );
        assert!(
            !events
                .events
                .iter()
                .any(|e| e.event_type == "tool-result"
                    && e.payload["tool_call_id"] == refused.call_id)
        );
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    }
}

async fn assert_single_denial_feedback(
    pool: &sqlx::SqlitePool,
    run: &str,
    tool_name: &str,
    reason: &str,
) {
    use rig_core::message::{Message, UserContent};
    // Answers wait in the state until every call of the turn has one, so both parts are needed.
    let (node, snapshot): (String, String) =
        sqlx::query_as("SELECT node_instance_id,snapshot FROM agent_snapshots WHERE run_id=?")
            .bind(run)
            .fetch_one(pool)
            .await
            .unwrap();
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT data FROM agent_messages WHERE node_instance_id=? ORDER BY position",
    )
    .bind(node)
    .fetch_all(pool)
    .await
    .unwrap();
    let mut envelope: Value = serde_json::from_str(&snapshot).unwrap();
    let history = envelope["messages"][0].as_u64().unwrap() as usize;
    let mut messages = rows
        .iter()
        .map(|row| serde_json::from_str::<Value>(row).unwrap());
    let earlier: Vec<Value> = messages.by_ref().take(history).collect();
    if history > 0 {
        envelope["state"]["chat_history"] = earlier.into();
    }
    envelope["state"]["new_messages"] = messages.collect();
    let state: rig_agent::run::AgentRun = serde_json::from_value(envelope["state"].take()).unwrap();
    // The Done state also stores a copy of the response; count logical tool feedback only in the canonical conversation.
    let results = state
        .canonical_history()
        .into_iter()
        .flat_map(|message| match message {
            Message::User { content } => content,
            _ => Vec::new(),
        })
        .filter_map(|content| match content {
            UserContent::ToolResult(result) if result.name.as_str() == tool_name => Some(result),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        results.len(),
        1,
        "denial feedback must appear exactly once in canonical conversation"
    );
    assert!(results[0].is_error);
    assert!(
        serde_json::to_string(&results[0].content)
            .unwrap()
            .contains(reason)
    );
}

fn decline_registry(dir: &std::path::Path, nested: bool) -> Registry {
    let mut registry = Registry::new();
    let effect = dir.join("effect");
    registry
        .register_tool::<Value, Value, _>("protected", "1", true, move |_, input| {
            std::fs::write(&effect, "unexpected effect").unwrap();
            Ok(input)
        })
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "agent",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ruza::ScriptedTurn::tool_call("wire", "protected", json!({})),
                        ruza::ScriptedTurn::text("done"),
                    ],
                },
            )
            .with_tools(["protected"]),
        )
        .unwrap();
    if nested {
        registry
            .register_workflow(Workflow::new(
                "nested",
                "1",
                WorkflowNode::Agent {
                    id: "agent".into(),
                    agent_id: "agent".into(),
                    version: "1".into(),
                },
            ))
            .unwrap();
    }
    registry
}
#[test]
#[ignore]
fn suspension_cold_harness() {
    let Ok(dir) = std::env::var("RUZA_SUSP_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    let action = std::env::var("RUZA_SUSP_ACTION").unwrap();
    let mode = std::env::var("RUZA_SUSP_MODE").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let registry = if mode == "receipt" {
            loop_registry()
        } else {
            decline_registry(&dir, mode == "nested")
        };
        let runtime = Runtime::open(dir.join("db.sqlite"), registry)
            .await
            .unwrap();
        if action == "prepare" {
            let thread = runtime.create_thread(None, None).await.unwrap();
            let target = match mode.as_str() {
                "receipt" => Target::new(TargetKind::Workflow, "loop"),
                "nested" => Target::new(TargetKind::Workflow, "nested"),
                _ => Target::new(TargetKind::Agent, "agent"),
            };
            let run = runtime
                .start(StartRun::new("cold", thread.id, target, json!("initial")))
                .await
                .unwrap();
            let state = if mode == "receipt" {
                let first = next_wait(&runtime, &run.id, None).await;
                let request = ResumeRequest::new("first", json!("next"))
                    .with_node_instance_id(&first.node_instance_id);
                runtime.resume(&run.id, request.clone()).await.unwrap();
                let second = next_wait(&runtime, &run.id, Some(&first.id)).await;
                json!({"run":run.id,"request":request,"second":second})
            } else {
                let pending = until(&runtime, &run.id, RunStatus::Suspended).await;
                json!({"run":run.id,"call":pending.pending_approvals[0].call_id})
            };
            std::fs::write(dir.join("state.json"), serde_json::to_vec(&state).unwrap()).unwrap();
            runtime.shutdown(Duration::from_secs(2)).await.unwrap();
            return;
        }
        let state: Value =
            serde_json::from_slice(&std::fs::read(dir.join("state.json")).unwrap()).unwrap();
        let run = &ruza::RunId::from(state["run"].as_str().unwrap());
        if mode == "receipt" {
            let second: ruza::suspension::WaitRecord =
                serde_json::from_value(state["second"].clone()).unwrap();
            // A reopened scheduler may still be committing the suspended state; reach a quiescent point before checking that replay appends no events.
            until(&runtime, run, RunStatus::Suspended).await;
            let seq = runtime.get_run(run).await.unwrap().last_seq;
            assert_eq!(
                runtime
                    .resume(
                        run,
                        serde_json::from_value(state["request"].clone()).unwrap()
                    )
                    .await
                    .unwrap()
                    .last_seq,
                seq
            );
            assert_eq!(runtime.waits(run, true).await.unwrap()[0].id, second.id);
            runtime
                .resume(
                    run,
                    ResumeRequest::new("second", json!("last"))
                        .with_node_instance_id(second.node_instance_id),
                )
                .await
                .unwrap();
        } else if action == "decline" {
            runtime
                .decline_tool_call(
                    run,
                    &state["call"].as_str().unwrap().into(),
                    Some("COLD_DECLINE_REASON".into()),
                )
                .await
                .unwrap();
            panic!("denial commit hook did not pause");
        }
        until(&runtime, run, RunStatus::Success).await;
        if mode != "receipt" {
            assert!(!dir.join("effect").exists());
            let events = runtime.events(run, 0, 200).await.unwrap();
            assert_eq!(
                events
                    .events
                    .iter()
                    .filter(|e| e.event_type == "tool-output-denied")
                    .count(),
                1
            );
            assert!(!events.events.iter().any(|e| e.event_type == "tool-result"));
            let pool =
                sqlx::SqlitePool::connect(&format!("sqlite://{}", dir.join("db.sqlite").display()))
                    .await
                    .unwrap();
            assert_single_denial_feedback(&pool, run, "protected", "COLD_DECLINE_REASON").await;
            let started: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM calls WHERE run_id=? AND status='started'",
            )
            .bind(run)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(started, 0);
            pool.close().await;
        }
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    });
}
struct ColdChild(std::process::Child);
impl Drop for ColdChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn spawn_cold(dir: &std::path::Path, mode: &str, action: &str) -> ColdChild {
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--ignored",
            "--exact",
            "suspension_cold_harness",
            "--nocapture",
        ])
        .env("RUZA_SUSP_DIR", dir)
        .env("RUZA_SUSP_MODE", mode)
        .env("RUZA_SUSP_ACTION", action)
        .env_remove("RUZA_TEST_COMMIT_BARRIER")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::inherit());
    if action == "decline" {
        command.env("RUZA_TEST_COMMIT_BARRIER", dir);
    }
    ColdChild(command.spawn().unwrap())
}
fn finish_cold(mut child: ColdChild) {
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            assert!(
                status.success(),
                "cold recovery subprocess failed: {status}"
            );
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "cold recovery subprocess timed out"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}
#[test]
fn resume_receipt_replay_after_new_process_does_not_target_next_wait() {
    let dir = tempfile::tempdir().unwrap();
    finish_cold(spawn_cold(dir.path(), "receipt", "prepare"));
    finish_cold(spawn_cold(dir.path(), "receipt", "verify"));
}
#[test]
#[cfg(feature = "test-hooks")]
fn decline_commit_before_wake_sigkill_preserves_one_feedback_and_no_effect() {
    for mode in ["root", "nested"] {
        let dir = tempfile::tempdir().unwrap();
        finish_cold(spawn_cold(dir.path(), mode, "prepare"));
        let mut child = spawn_cold(dir.path(), mode, "decline");
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !dir.path().join("commit-ready").exists() {
            assert!(
                child.0.try_wait().unwrap().is_none(),
                "denial subprocess exited prematurely"
            );
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for denial commit window"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        // Read the WAL independently before killing the process to confirm the hook really sits after the rejection commit.
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let state:Value=serde_json::from_slice(&std::fs::read(dir.path().join("state.json")).unwrap()).unwrap();
            let pool=sqlx::SqlitePool::connect(&format!("sqlite://{}",dir.path().join("db.sqlite").display())).await.unwrap();
            let approval:String=sqlx::query_scalar("SELECT data FROM approvals WHERE run_id=?").bind(state["run"].as_str().unwrap()).fetch_one(&pool).await.unwrap();
            let approval:ruza::Approval=serde_json::from_str(&approval).unwrap();
            assert_eq!(approval.status,ruza::ApprovalStatus::Rejected);
            assert_eq!(approval.reason.as_deref(),Some("COLD_DECLINE_REASON"));
            let denied:i64=sqlx::query_scalar("SELECT count(*) FROM events WHERE run_id=? AND json_extract(data,'$.type')='tool-output-denied'").bind(&approval.run_id).fetch_one(&pool).await.unwrap();
            assert_eq!(denied,1);
            assert_single_denial_feedback(&pool, &approval.run_id, "protected", "COLD_DECLINE_REASON").await;
            assert!(!dir.path().join("effect").exists());
            pool.close().await;
        });
        child.0.kill().unwrap();
        child.0.wait().unwrap();
        finish_cold(spawn_cold(dir.path(), mode, "verify"));
        finish_cold(spawn_cold(dir.path(), mode, "verify"));
    }
}

#[tokio::test]
async fn suspension_discovery_includes_unknown_and_excludes_stop_intents() {
    for stop in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        let release = Arc::new(tokio::sync::Notify::new());
        let ready = release.clone();
        registry
            .register_async_tool::<Value, Value, _, _>("unknown", "1", false, move |_, _| {
                let ready = ready.clone();
                async move {
                    ready.notified().await;
                    Err(Error::Internal("outcome unknown".into()))
                }
            })
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "mixed",
                "1",
                WorkflowNode::Parallel {
                    id: "root".into(),
                    max_concurrency: 2,
                    branches: vec![
                        WorkflowNode::tool("unknown", "unknown"),
                        WorkflowNode::wait_input::<String>("ask", "Please enter input"),
                    ],
                },
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime
            .create_thread(None, Some("resource".into()))
            .await
            .unwrap();
        let run = runtime
            .start(StartRun::new(
                "mixed",
                thread.id,
                Target::new(TargetKind::Workflow, "mixed"),
                json!({}),
            ))
            .await
            .unwrap();
        let wait = next_wait(&runtime, &run.id, None).await;
        release.notify_one();
        until(&runtime, &run.id, RunStatus::OutcomeUnknown).await;
        assert_eq!(
            runtime
                .list_suspended_runs(None, Some("resource"))
                .await
                .unwrap()[0]
                .id,
            run.id
        );
        if stop {
            runtime.cancel(&run.id).await.unwrap();
        } else {
            assert_eq!(
                runtime
                    .resume(
                        &run.id,
                        ResumeRequest::new("unknown-ready", json!("answer"))
                            .with_node_instance_id(wait.node_instance_id)
                    )
                    .await
                    .unwrap()
                    .status,
                RunStatus::OutcomeUnknown
            );
        }
        assert!(
            runtime
                .list_suspended_runs(None, None)
                .await
                .unwrap()
                .is_empty()
        );
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    }
}

#[tokio::test]
async fn decline_feedback_is_not_overwritten_by_an_inflight_agent_tool_checkpoint() {
    for nested in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let wire = approval_wire();
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let mut registry = Registry::new();
        let started = entered.clone();
        let ready = release.clone();
        registry
            .register_async_tool::<Value, Value, _, _>("allowed", "1", false, move |_, _| {
                let started = started.clone();
                let ready = ready.clone();
                async move {
                    started.notify_one();
                    ready.notified().await;
                    Ok(json!({"result":"ALLOWED_OUTPUT"}))
                }
            })
            .unwrap();
        registry
            .register_tool::<Value, Value, _>("denied", "1", true, |_, _| {
                panic!("denied tool must not execute")
            })
            .unwrap();
        let model = rig_core::driver::Model::new(
            rig_core::providers::anthropic::AnthropicConfig::new("unused")
                .completion("claude-sonnet-4-6"),
            wire.clone(),
        );
        registry
            .register_agent(
                AgentDefinition::new(
                    "agent",
                    "1",
                    AgentModel::instance("anthropic/offline", ruza::LanguageModel::from_rig(model)),
                )
                .with_tools(["allowed", "denied"]),
            )
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "nested",
                "1",
                WorkflowNode::Agent {
                    id: "agent".into(),
                    agent_id: "agent".into(),
                    version: "1".into(),
                },
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let target = if nested {
            Target::new(TargetKind::Workflow, "nested")
        } else {
            Target::new(TargetKind::Agent, "agent")
        };
        let run = runtime
            .start(StartRun::new("inflight", thread.id, target, json!("hello")))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        let approval = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let current = runtime.get_run(&run.id).await.unwrap();
                if let Some(approval) = current.pending_approvals.first() {
                    break approval.clone();
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        runtime
            .decline_tool_call(
                &run.id,
                &approval.call_id,
                Some("INFLIGHT_DENIAL_REASON".into()),
            )
            .await
            .unwrap();
        release.notify_one();
        until(&runtime, &run.id, RunStatus::Success).await;
        let requests = wire.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 2);
        let next = requests[1].to_string();
        assert_eq!(next.matches("INFLIGHT_DENIAL_REASON").count(), 1);
        assert!(next.contains("ALLOWED_OUTPUT"));
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    }
}

#[tokio::test]
async fn decline_while_sibling_outcome_unknown_persists_feedback_without_dispatch() {
    for nested in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let wire = approval_wire();
        let allowed = Arc::new(AtomicUsize::new(0));
        let denied = Arc::new(AtomicUsize::new(0));
        let mut registry = Registry::new();
        let seen = allowed.clone();
        registry
            .register_tool::<Value, Value, _>("allowed", "1", true, move |_, _| {
                seen.fetch_add(1, Ordering::SeqCst);
                Err(Error::Internal("external effect unknown".into()))
            })
            .unwrap();
        let seen = denied.clone();
        registry
            .register_tool::<Value, Value, _>("denied", "1", true, move |_, input| {
                seen.fetch_add(1, Ordering::SeqCst);
                Ok(input)
            })
            .unwrap();
        let model = rig_core::driver::Model::new(
            rig_core::providers::anthropic::AnthropicConfig::new("unused")
                .completion("claude-sonnet-4-6"),
            wire.clone(),
        );
        registry
            .register_agent(
                AgentDefinition::new(
                    "agent",
                    "1",
                    AgentModel::instance("anthropic/offline", ruza::LanguageModel::from_rig(model)),
                )
                .with_tools(["allowed", "denied"]),
            )
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "nested",
                "1",
                WorkflowNode::Agent {
                    id: "agent".into(),
                    agent_id: "agent".into(),
                    version: "1".into(),
                },
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let target = if nested {
            Target::new(TargetKind::Workflow, "nested")
        } else {
            Target::new(TargetKind::Agent, "agent")
        };
        let run = runtime
            .start(StartRun::new(
                "unknown-decline",
                thread.id,
                target,
                json!("hello"),
            ))
            .await
            .unwrap();
        let pending = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let current = runtime.get_run(&run.id).await.unwrap();
                if current.pending_approvals.len() == 2 {
                    break current;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let approved = pending
            .pending_approvals
            .iter()
            .find(|a| a.tool_id == "allowed")
            .unwrap();
        let refused = pending
            .pending_approvals
            .iter()
            .find(|a| a.tool_id == "denied")
            .unwrap();
        runtime
            .approve_tool_call(&run.id, &approved.call_id)
            .await
            .unwrap();
        let unknown = until(&runtime, &run.id, RunStatus::OutcomeUnknown).await;
        assert_eq!(unknown.pending_approvals.len(), 1);
        assert_eq!(unknown.pending_approvals[0].call_id, refused.call_id);
        assert_eq!(allowed.load(Ordering::SeqCst), 1);
        let reason = Some("UNKNOWN_DECLINE_REASON".to_owned());
        let decision = runtime
            .decline_tool_call(&run.id, &refused.call_id, reason.clone())
            .await
            .unwrap();
        assert_eq!(decision.status, ruza::ApprovalStatus::Rejected);
        assert_eq!(decision.reason, reason);
        let unknown = runtime.get_run(&run.id).await.unwrap();
        assert_eq!(unknown.status, RunStatus::OutcomeUnknown);
        assert!(unknown.pending_approvals.is_empty());
        assert_eq!(wire.requests.lock().unwrap().len(), 1);
        let seq = unknown.last_seq;
        assert_eq!(
            runtime
                .decline_tool_call(&run.id, &refused.call_id, reason)
                .await
                .unwrap(),
            decision
        );
        assert_eq!(runtime.get_run(&run.id).await.unwrap().last_seq, seq);
        assert_eq!(wire.requests.lock().unwrap().len(), 1);
        // Read the persisted checkpoint directly before reconciliation to prove the rejection feedback was saved.
        let pool = sqlx::SqlitePool::connect(&format!(
            "sqlite://{}",
            dir.path().join("db.sqlite").display()
        ))
        .await
        .unwrap();
        assert_single_denial_feedback(&pool, &run.id, "denied", "UNKNOWN_DECLINE_REASON").await;
        pool.close().await;
        runtime
            .resolve(
                &run.id,
                &approved.call_id,
                ruza::Resolution::Completed {
                    output: json!({"result":"RECONCILED_ALLOWED"}),
                },
            )
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::Success).await;
        let requests = wire.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 2);
        let next = requests[1].to_string();
        assert_eq!(next.matches("UNKNOWN_DECLINE_REASON").count(), 1);
        assert!(next.contains("RECONCILED_ALLOWED"));
        assert_eq!(allowed.load(Ordering::SeqCst), 1);
        assert_eq!(denied.load(Ordering::SeqCst), 0);
        let events = runtime.events(&run.id, 0, 200).await.unwrap();
        assert_eq!(
            events
                .events
                .iter()
                .filter(|e| e.event_type == "tool-output-denied")
                .count(),
            1
        );
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    }
}
