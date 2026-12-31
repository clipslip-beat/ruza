use bytes::Bytes;
use futures::stream;
use rig_core::{
    driver::{Exchange, Model, Opened, Opening, Transport},
    providers::anthropic::AnthropicConfig,
    wire::{Body, Encoded, Wire, WireFrame},
};
use ruza::{
    AgentDefinition, AgentModel, LanguageModel, Registry, RunStatus, Runtime, StartRun, Target,
    TargetKind,
    memory::{MemoryScope, WorkingMemoryTarget},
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

#[derive(Clone, Default)]
struct Replay {
    responses: Arc<Mutex<VecDeque<Vec<u8>>>>,
    requests: Arc<Mutex<Vec<Value>>>,
}
impl Replay {
    fn new(turns: Vec<Option<(&str, Value)>>) -> Self {
        Self {
            responses: Arc::new(Mutex::new(turns.into_iter().map(response).collect())),
            requests: Default::default(),
        }
    }
}
impl<W> Transport<W> for Replay
where
    W: Wire<Payload = Encoded, Frame = WireFrame>,
{
    fn send(&self, payload: Encoded, _: Exchange) -> Opening<WireFrame> {
        let Body::Bytes(body) = payload.request.body() else {
            panic!("request should be JSON")
        };
        self.requests
            .lock()
            .unwrap()
            .push(serde_json::from_slice(body).unwrap());
        let response = self
            .responses
            .lock()
            .unwrap()
            .pop_front()
            .expect("extra model turn executed");
        Opening::ready(Opened::new(stream::iter(
            payload
                .framing
                .split(&Bytes::from(response))
                .into_iter()
                .map(Ok),
        )))
    }
}
fn response(call: Option<(&str, Value)>) -> Vec<u8> {
    let mut events = vec![
        json!({"type":"message_start","message":{"id":"msg","type":"message","role":"assistant","model":"offline","content":[],"usage":{"input_tokens":1,"output_tokens":1}}}),
    ];
    let stop = if let Some((name, input)) = call {
        events.extend([
            json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"call","name":name,"input":{}}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":input.to_string()}}),
            json!({"type":"content_block_stop","index":0}),
        ]);
        "tool_use"
    } else {
        events.extend([
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"done"}}),
            json!({"type":"content_block_stop","index":0}),
        ]);
        "end_turn"
    };
    events.extend([
        json!({"type":"message_delta","delta":{"stop_reason":stop},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ]);
    events
        .into_iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect::<String>()
        .into_bytes()
}
fn register_agent(registry: &mut Registry, id: &str, replay: Replay) {
    let model = Model::new(AnthropicConfig::new("unused").completion("offline"), replay);
    registry
        .register_agent(
            AgentDefinition::new(
                id,
                "1",
                AgentModel::instance("anthropic/offline", LanguageModel::from_rig(model)),
            )
            .with_tools(["ruza_memory_update", "effect", "gate"]),
        )
        .unwrap();
}
fn registry(
    target: WorkingMemoryTarget,
    agents: Vec<(&str, Replay)>,
    effects: Arc<AtomicUsize>,
) -> Registry {
    let mut registry = Registry::new();
    registry.register_working_memory_tool(target, true).unwrap();
    registry
        .register_tool::<Value, Value, _>("effect", "1", false, move |_, input| {
            effects.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("gate", "1", true, |_, input| Ok(input))
        .unwrap();
    for (id, replay) in agents {
        register_agent(&mut registry, id, replay);
    }
    registry
}
fn update(revision: u64, content: &str) -> Option<(&'static str, Value)> {
    Some((
        "ruza_memory_update",
        json!({"expected_revision":revision,"content":content}),
    ))
}
fn request(id: &str, thread: &str, agent: &str) -> StartRun {
    StartRun::new(
        id,
        thread,
        Target::new(TargetKind::Agent, agent),
        json!("remember preference"),
    )
}
async fn until(runtime: &Runtime, id: &ruza::RunId, expected: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == expected {
                return run;
            }
            assert!(
                !matches!(
                    run.status,
                    RunStatus::Failed | RunStatus::Canceled | RunStatus::OutcomeUnknown
                ),
                "unexpected terminal status: {:?}",
                run.error
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}
async fn approve(runtime: &Runtime, id: &ruza::RunId) {
    let run = until(runtime, id, RunStatus::Suspended).await;
    runtime
        .approve_tool_call(id, &run.pending_approvals[0].call_id)
        .await
        .unwrap();
}
fn assert_context(request: &Value, content: &str, revision: u64) {
    // Only inspect context documents; historical tool results may still contain old content.
    let blocks = request["messages"][0]["content"].as_array().unwrap();
    let context = blocks
        .iter()
        .filter_map(|block| block["source"]["data"].as_str())
        .find(|text| text.contains("<file id: memory:"))
        .expect("model missing working memory document");
    assert!(
        context.contains(&format!("\n{content}\n</file>")),
        "context not refreshed: {context}"
    );
    assert!(
        context.contains(&format!("revision: \"{revision}\"")),
        "wrong context version: {context}"
    );
}

#[tokio::test]
async fn consecutive_updates_refresh_next_model_request_for_both_scopes() {
    for target in [WorkingMemoryTarget::Thread, WorkingMemoryTarget::Resource] {
        let dir = tempfile::tempdir().unwrap();
        let replay = Replay::new(vec![update(1, "second"), update(2, "third"), None]);
        let runtime = Runtime::open(
            dir.path().join("db.sqlite"),
            registry(target, vec![("agent", replay.clone())], Default::default()),
        )
        .await
        .unwrap();
        let thread = runtime
            .create_thread(None, Some("owner".into()))
            .await
            .unwrap();
        let scope = MemoryScope {
            resource_id: thread.resource_id.clone(),
            thread_id: match target {
                WorkingMemoryTarget::Thread => Some(thread.id.clone()),
                WorkingMemoryTarget::Resource => None,
            },
        };
        runtime
            .update_working_memory(&scope, 0, "first")
            .await
            .unwrap();
        let run = runtime
            .start(request("sequence", &thread.id, "agent"))
            .await
            .unwrap();
        approve(&runtime, &run.id).await;
        // The second suspension must belong to the next call so the finished first call is never approved by mistake.
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if replay.requests.lock().unwrap().len() >= 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        approve(&runtime, &run.id).await;
        until(&runtime, &run.id, RunStatus::Success).await;
        let requests = replay.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 3);
        for (request, (content, revision)) in
            requests
                .iter()
                .zip([("first", 1), ("second", 2), ("third", 3)])
        {
            assert_context(request, content, revision);
        }
        let memory = runtime.get_working_memory(&scope).await.unwrap().unwrap();
        assert_eq!((memory.revision, memory.content.as_str()), (3, "third"));
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    }
}

#[tokio::test]
async fn other_run_retains_frozen_resource_view_after_writer_commits() {
    let dir = tempfile::tempdir().unwrap();
    let reader = Replay::new(vec![Some(("gate", json!({}))), None]);
    let writer = Replay::new(vec![update(1, "new-shared"), None]);
    let runtime = Runtime::open(
        dir.path().join("db.sqlite"),
        registry(
            WorkingMemoryTarget::Resource,
            vec![("reader", reader.clone()), ("writer", writer.clone())],
            Default::default(),
        ),
    )
    .await
    .unwrap();
    let a = runtime
        .create_thread(None, Some("shared".into()))
        .await
        .unwrap();
    let b = runtime
        .create_thread(None, Some("shared".into()))
        .await
        .unwrap();
    let scope = MemoryScope {
        resource_id: "shared".into(),
        thread_id: None,
    };
    runtime
        .update_working_memory(&scope, 0, "old-shared")
        .await
        .unwrap();
    let read = runtime
        .start(request("read", &a.id, "reader"))
        .await
        .unwrap();
    until(&runtime, &read.id, RunStatus::Suspended).await;
    let write = runtime
        .start(request("write", &b.id, "writer"))
        .await
        .unwrap();
    approve(&runtime, &write.id).await;
    until(&runtime, &write.id, RunStatus::Success).await;
    approve(&runtime, &read.id).await;
    until(&runtime, &read.id, RunStatus::Success).await;
    assert_context(&reader.requests.lock().unwrap()[1], "old-shared", 1);
    assert_context(&writer.requests.lock().unwrap()[1], "new-shared", 2);
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn cas_conflict_preserves_view_and_does_not_repeat_prior_side_effect() {
    let dir = tempfile::tempdir().unwrap();
    let replay = Replay::new(vec![Some(("effect", json!({}))), update(1, "loser"), None]);
    let winner = Replay::new(vec![update(1, "winner"), None]);
    let effects = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(
        dir.path().join("db.sqlite"),
        registry(
            WorkingMemoryTarget::Resource,
            vec![("agent", replay.clone()), ("winner", winner)],
            effects.clone(),
        ),
    )
    .await
    .unwrap();
    let thread = runtime
        .create_thread(None, Some("owner".into()))
        .await
        .unwrap();
    let scope = MemoryScope {
        resource_id: thread.resource_id.clone(),
        thread_id: None,
    };
    runtime
        .update_working_memory(&scope, 0, "frozen")
        .await
        .unwrap();
    let run = runtime
        .start(request("conflict", &thread.id, "agent"))
        .await
        .unwrap();
    until(&runtime, &run.id, RunStatus::Suspended).await;
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    let other = runtime
        .create_thread(None, Some("owner".into()))
        .await
        .unwrap();
    let winning = runtime
        .start(request("winning", &other.id, "winner"))
        .await
        .unwrap();
    approve(&runtime, &winning.id).await;
    until(&runtime, &winning.id, RunStatus::Success).await;
    approve(&runtime, &run.id).await;
    until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_context(&replay.requests.lock().unwrap()[2], "frozen", 1);
    let memory = runtime.get_working_memory(&scope).await.unwrap().unwrap();
    assert_eq!((memory.revision, memory.content.as_str()), (2, "winner"));
    let events = runtime.events(&run.id, 0, 100).await.unwrap();
    assert!(
        serde_json::to_string(&events)
            .unwrap()
            .contains("memory_revision_conflict")
    );
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[cfg(feature = "test-hooks")]
mod crash {
    use super::*;
    use std::{
        fs,
        path::Path,
        process::{Child, Command, Stdio},
        time::Instant,
    };

    struct Process(Child);
    impl Drop for Process {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    fn spawn(dir: &Path, action: &str) -> Process {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--ignored",
                "--exact",
                "crash::memory_view_process",
                "--nocapture",
            ])
            .env("RUZA_MEMORY_VIEW_DIR", dir)
            .env("RUZA_MEMORY_VIEW_ACTION", action)
            .env_remove("RUZA_TEST_COMMIT_BARRIER")
            .stdout(Stdio::null())
            .stderr(Stdio::inherit());
        if action == "approve" {
            command.env("RUZA_TEST_COMMIT_BARRIER", dir);
        }
        Process(command.spawn().unwrap())
    }
    fn finish(mut process: Process) {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(status) = process.0.try_wait().unwrap() {
                assert!(status.success(), "subprocess failed: {status}");
                return;
            }
            assert!(Instant::now() < deadline, "subprocess did not exit");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    #[test]
    #[ignore]
    fn memory_view_process() {
        let Ok(dir) = std::env::var("RUZA_MEMORY_VIEW_DIR") else {
            return;
        };
        let dir = std::path::PathBuf::from(dir);
        let action = std::env::var("RUZA_MEMORY_VIEW_ACTION").unwrap();
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let replay = Replay::new(if action == "prepare" { vec![update(1,"committed"), None] } else { vec![None] });
            let runtime = Runtime::open(dir.join("db.sqlite"), registry(WorkingMemoryTarget::Thread, vec![("agent",replay.clone())], Default::default())).await.unwrap();
            if action == "prepare" {
                let thread = runtime.create_thread(None, Some("owner".into())).await.unwrap();
                let scope = MemoryScope { resource_id:"owner".into(), thread_id:Some(thread.id.clone()) };
                runtime.update_working_memory(&scope,0,"initial").await.unwrap();
                let run = runtime.start(request("crash", &thread.id, "agent")).await.unwrap();
                let waiting = until(&runtime,&run.id,RunStatus::Suspended).await;
                fs::write(dir.join("ids.json"),serde_json::to_vec(&json!({"run":run.id,"thread":thread.id,"approval":waiting.pending_approvals[0].call_id})).unwrap()).unwrap();
            } else {
                let ids:Value = serde_json::from_slice(&fs::read(dir.join("ids.json")).unwrap()).unwrap();
                let run = &ruza::RunId::from(ids["run"].as_str().unwrap());
                if action == "approve" {
                    runtime.approve_tool_call(run,&ids["approval"].as_str().unwrap().into()).await.unwrap();
                    std::future::pending::<()>().await;
                }
                until(&runtime,run,RunStatus::Success).await;
                // The first model request of the new process must use the newly committed view.
                if action == "verify" {
                    let requests = replay.requests.lock().unwrap();
                    assert_eq!(requests.len(),1);
                    assert_context(&requests[0],"committed",2);
                } else {
                    assert!(replay.requests.lock().unwrap().is_empty(),"succeeded run must not re-request model");
                }
                runtime.approve_tool_call(run,&ids["approval"].as_str().unwrap().into()).await.unwrap();
                let scope = MemoryScope {resource_id:"owner".into(),thread_id:Some(ids["thread"].as_str().unwrap().into())};
                let memory = runtime.get_working_memory(&scope).await.unwrap().unwrap();
                assert_eq!((memory.revision,memory.content.as_str()),(2,"committed"));
                let page = runtime.events(run,0,100).await.unwrap();
                assert_eq!(page.events.iter().filter(|event|event.event_type=="tool-result").count(),1);
                assert!(!page.events.iter().any(|event|event.event_type=="ruza-tool-outcome-unknown"));
            }
            runtime.shutdown(Duration::from_secs(2)).await.unwrap();
        });
    }
    #[test]
    fn committed_view_survives_sigkill_before_broadcast_without_repeating_update() {
        let dir = tempfile::tempdir().unwrap();
        finish(spawn(dir.path(), "prepare"));
        let mut process = spawn(dir.path(), "approve");
        let deadline = Instant::now() + Duration::from_secs(20);
        while !dir.path().join("commit-ready").exists() {
            assert!(
                process.0.try_wait().unwrap().is_none(),
                "process exited before commit barrier"
            );
            assert!(
                Instant::now() < deadline,
                "timed out waiting for commit barrier"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        process.0.kill().unwrap();
        process.0.wait().unwrap();
        finish(spawn(dir.path(), "verify"));
        finish(spawn(dir.path(), "reverify"));
    }
}

#[tokio::test]
async fn oversized_combined_view_rejects_write_before_cas() {
    let dir = tempfile::tempdir().unwrap();
    let initial = "a".repeat(7_000);
    let resource_content = "b".repeat(7_000);
    let replacement = "c".repeat(12_000);
    let replay = Replay::new(vec![update(1, &replacement), None]);
    let runtime = Runtime::open(
        dir.path().join("db.sqlite"),
        registry(
            WorkingMemoryTarget::Thread,
            vec![("agent", replay.clone())],
            Default::default(),
        ),
    )
    .await
    .unwrap();
    let thread = runtime
        .create_thread(None, Some("owner".into()))
        .await
        .unwrap();
    let scope = MemoryScope {
        resource_id: thread.resource_id.clone(),
        thread_id: Some(thread.id.clone()),
    };
    let resource = MemoryScope {
        resource_id: thread.resource_id.clone(),
        thread_id: None,
    };
    runtime
        .update_working_memory(&scope, 0, &initial)
        .await
        .unwrap();
    runtime
        .update_working_memory(&resource, 0, &resource_content)
        .await
        .unwrap();
    let run = runtime
        .start(request("bounded", &thread.id, "agent"))
        .await
        .unwrap();
    approve(&runtime, &run.id).await;
    until(&runtime, &run.id, RunStatus::Success).await;
    let memory = runtime.get_working_memory(&scope).await.unwrap().unwrap();
    assert_eq!(
        (memory.revision, memory.content.as_str()),
        (1, initial.as_str())
    );
    let request = replay.requests.lock().unwrap()[1].clone();
    let text = request["messages"][0].to_string();
    assert!(text.contains(&initial));
    assert!(text.contains(&resource_content));
    assert!(!text.contains(&replacement));
    let events = runtime.events(&run.id, 0, 100).await.unwrap();
    assert!(
        serde_json::to_string(&events)
            .unwrap()
            .contains("memory_invalid_input")
    );
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}
