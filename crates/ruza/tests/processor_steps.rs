#[path = "support/workspace.rs"]
mod workspace_support;
use bytes::Bytes;
use futures::stream;
use rig_core::{
    driver::{Exchange, Model, Opened, Opening, Transport},
    providers::anthropic::AnthropicConfig,
    wire::{Body, Encoded, Wire, WireFrame},
};
use ruza::{
    AgentDefinition, AgentModel, LanguageModel, Registry, RunStatus, Runtime, StartRun, Target,
    TargetKind, Workflow, WorkflowNode,
    processors::{ProcessorContent, ProcessorRef, ProcessorRequest, ProcessorStage},
};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

#[derive(Clone)]
struct Replay {
    responses: Arc<Mutex<VecDeque<Option<Vec<u8>>>>>,
    requests: Arc<Mutex<Vec<Value>>>,
}

impl<W> Transport<W> for Replay
where
    W: Wire<Payload = Encoded, Frame = WireFrame>,
{
    fn send(&self, payload: Encoded, _: Exchange) -> Opening<WireFrame> {
        let Body::Bytes(body) = payload.request.body() else {
            panic!("model request must be JSON");
        };
        self.requests
            .lock()
            .unwrap()
            .push(serde_json::from_slice(body).unwrap());
        match self.responses.lock().unwrap().pop_front().unwrap() {
            Some(bytes) => Opening::ready(Opened::new(stream::iter(
                payload
                    .framing
                    .split(&Bytes::from(bytes))
                    .into_iter()
                    .map(Ok),
            ))),
            None => Opening::new(std::future::pending()),
        }
    }
}

fn response(tool: bool) -> Vec<u8> {
    let mut events = vec![
        json!({"type":"message_start","message":{"id":"msg","type":"message","role":"assistant","model":"offline","content":[],"usage":{"input_tokens":1,"output_tokens":1}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"done"}}),
        json!({"type":"content_block_stop","index":0}),
    ];
    if tool {
        events.extend([
            json!({"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"call","name":"tool","input":{}}}),
            json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"value\":1}"}}),
            json!({"type":"content_block_stop","index":1}),
            json!({"type":"content_block_start","index":2,"content_block":{"type":"thinking","thinking":"","signature":""}}),
            json!({"type":"content_block_delta","index":2,"delta":{"type":"thinking_delta","thinking":"private-reasoning"}}),
            json!({"type":"content_block_delta","index":2,"delta":{"type":"signature_delta","signature":"private-signature"}}),
            json!({"type":"content_block_stop","index":2}),
        ]);
    }
    events.extend([
        json!({"type":"message_delta","delta":{"stop_reason":if tool { "tool_use" } else { "end_turn" }},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ]);
    events
        .into_iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect::<String>()
        .into_bytes()
}

#[derive(Clone, Default)]
struct Calls {
    input: Arc<AtomicUsize>,
    step: Arc<AtomicUsize>,
    request: Arc<AtomicUsize>,
    output: Arc<AtomicUsize>,
}

fn registry(replay: Replay, calls: Calls, nested: bool) -> Registry {
    let mut registry = Registry::new();
    let input = calls.input.clone();
    let output = calls.output.clone();
    registry
        .processors_mut()
        .register("legacy", "1", json!({}), move |context, value, _| {
            match context.stage {
                ProcessorStage::Input => {
                    input.fetch_add(1, Ordering::SeqCst);
                }
                ProcessorStage::Output => {
                    output.fetch_add(1, Ordering::SeqCst);
                }
                _ => panic!("legacy processor must not be invoked by per-step stage"),
            }
            Ok(value)
        })
        .unwrap();
    let step = calls.step.clone();
    let request = calls.request.clone();
    registry
        .processors_mut()
        .register_stages(
            "steps",
            "1",
            [ProcessorStage::InputStep, ProcessorStage::LlmRequest],
            json!({}),
            move |context, value, _| {
                assert_eq!(context.request_context, json!({"tenant":"private-tenant"}));
                let mut value: ProcessorRequest = serde_json::from_value(value).unwrap();
                let suffix = match context.stage {
                    ProcessorStage::InputStep => {
                        step.fetch_add(1, Ordering::SeqCst);
                        "|step"
                    }
                    ProcessorStage::LlmRequest => {
                        request.fetch_add(1, Ordering::SeqCst);
                        "|request"
                    }
                    _ => panic!("stage declaration must participate in dispatch"),
                };
                // Non-text content is exposed only through stable references; raw model content and tool payloads never leak to processors.
                assert!(
                    !serde_json::to_string(&value)
                        .unwrap()
                        .contains("private-reasoning")
                );
                value.instructions.push_str(suffix);
                let ProcessorContent::Text { text } = &mut value.messages[0].content[0] else {
                    panic!("first message must be text");
                };
                text.push_str(suffix);
                Ok(serde_json::to_value(value).unwrap())
            },
        )
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("tool", "1", true, |_, value| Ok(value))
        .unwrap();
    let model = Model::new(AnthropicConfig::new("unused").completion("offline"), replay);
    registry
        .register_agent(
            AgentDefinition::new(
                "agent",
                "1",
                AgentModel::instance("anthropic/offline", LanguageModel::from_rig(model)),
            )
            .with_instructions("instructions")
            .with_tools(["tool"])
            .with_input_processors(vec![
                ProcessorRef::new("legacy", "1", json!({})),
                ProcessorRef::new("steps", "1", json!({})),
            ])
            .with_output_processors(vec![ProcessorRef::new("legacy", "1", json!({}))]),
        )
        .unwrap();
    if nested {
        registry
            .register_workflow(Workflow::new(
                "workflow",
                "1",
                WorkflowNode::Agent {
                    id: "nested".into(),
                    agent_id: "agent".into(),
                    version: "1".into(),
                },
            ))
            .unwrap();
    }
    registry
}

async fn until(runtime: &Runtime, id: &ruza::RunId, status: RunStatus) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == status {
                break;
            }
            assert_ne!(run.status, RunStatus::Failed, "{:?}", run.error);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

fn replay(responses: Vec<Option<Vec<u8>>>) -> Replay {
    Replay {
        responses: Arc::new(Mutex::new(responses.into())),
        requests: Arc::new(Mutex::new(Vec::new())),
    }
}

#[tokio::test]
async fn each_step_persists_input_but_request_is_ephemeral_for_root_and_nested() {
    for nested in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("workspace.sqlite");
        let replay = replay(vec![Some(response(true)), Some(response(false))]);
        let calls = Calls::default();
        let registry = registry(replay.clone(), calls.clone(), nested);
        let runtime = Runtime::open(&db, registry.clone()).await.unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let target = if nested {
            Target::new(TargetKind::Workflow, "workflow")
        } else {
            Target::new(TargetKind::Agent, "agent")
        };
        let run = runtime
            .start(
                StartRun::new("steps", thread.id, target, json!("hello"))
                    .with_request_context(json!({"tenant":"private-tenant"})),
            )
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::Suspended).await;
        let approval = runtime.get_run(&run.id).await.unwrap().pending_approvals[0]
            .call_id
            .clone();
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
        drop(runtime);
        workspace_support::wait_for_release(&db).await;
        let runtime = Runtime::open(&db, registry).await.unwrap();
        runtime.approve_tool_call(&run.id, &approval).await.unwrap();
        until(&runtime, &run.id, RunStatus::Success).await;
        assert_eq!(calls.input.load(Ordering::SeqCst), 1);
        assert_eq!(calls.step.load(Ordering::SeqCst), 2);
        assert_eq!(calls.request.load(Ordering::SeqCst), 2);
        assert_eq!(calls.output.load(Ordering::SeqCst), 1);
        let requests = replay.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0]["messages"][0]["content"][0]["text"],
            "hello|step|request"
        );
        assert_eq!(
            requests[1]["messages"][0]["content"][0]["text"],
            "hello|step|step|request"
        );
        assert!(requests[1].to_string().contains("private-signature"));
        assert!(requests[1].to_string().contains("tool_result"));
        assert_eq!(
            requests[0]["system"][0]["text"],
            "instructions|step|request"
        );
        assert_eq!(
            requests[1]["system"][0]["text"],
            "instructions|step|step|request"
        );
        let events = runtime.events(&run.id, 0, 100).await.unwrap();
        assert!(
            !serde_json::to_string(&events)
                .unwrap()
                .contains("private-tenant")
        );
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
}

#[tokio::test]
async fn committed_effective_request_survives_inflight_model_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("workspace.sqlite");
    let replay = replay(vec![None, Some(response(false))]);
    let calls = Calls::default();
    let registry = registry(replay.clone(), calls.clone(), false);
    let runtime = Runtime::open(&db, registry.clone()).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(
            StartRun::new(
                "restart",
                thread.id,
                Target::new(TargetKind::Agent, "agent"),
                json!("hello"),
            )
            .with_request_context(json!({"tenant":"private-tenant"})),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while replay.requests.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let runtime = Runtime::open(&db, registry).await.unwrap();
    until(&runtime, &run.id, RunStatus::Success).await;
    let requests = replay.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0], requests[1]);
    assert_eq!(calls.input.load(Ordering::SeqCst), 1);
    assert_eq!(calls.step.load(Ordering::SeqCst), 1);
    assert_eq!(calls.request.load(Ordering::SeqCst), 1);
    assert_eq!(calls.output.load(Ordering::SeqCst), 1);
}
