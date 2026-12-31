use futures::{StreamExt, pin_mut};
use ruza::ScriptedTurn;
use ruza::{
    AgentDefinition, AgentModel, Registry, RunStatus, Runtime, StartRun, Target, TargetKind,
};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

fn model_turn(content: Vec<ScriptedTurn>) -> ScriptedTurn {
    content.into_iter().collect::<ScriptedTurn>()
}
fn call() -> ScriptedTurn {
    ScriptedTurn::tool_call("call", "tool", json!({"value":1}))
}
fn request(thread_id: ruza::ThreadId) -> StartRun {
    StartRun::new(
        "request",
        thread_id,
        Target {
            kind: TargetKind::Agent,
            id: "agent".into(),
            version: None,
        },
        json!("hello"),
    )
}
fn registry(counter: Arc<AtomicUsize>, approval: bool) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("tool", "1", approval, move |_, input| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    let mut agent = AgentDefinition::new(
        "agent",
        "1",
        AgentModel::Scripted {
            turns: vec![
                model_turn(vec![call()]),
                model_turn(vec![ScriptedTurn::text("done")]),
            ],
        },
    );
    agent.tools = vec!["tool".into()];
    registry.register_agent(agent).unwrap();
    registry
}
#[tokio::test]
async fn generate_returns_approval_and_reuses_run_after_decision() {
    let dir = tempfile::tempdir().unwrap();
    let counter = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(
        dir.path().join("workspace.sqlite"),
        registry(counter.clone(), true),
    )
    .await
    .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let request = request(thread.id);
    let pending = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        runtime.generate_agent(request.clone()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(pending.status, RunStatus::Suspended);
    assert_eq!(counter.load(Ordering::SeqCst), 0);
    let again = runtime.generate_agent(request.clone()).await.unwrap();
    assert_eq!(pending.id, again.id);
    runtime
        .approve_tool_call(&pending.id, &pending.pending_approvals[0].call_id)
        .await
        .unwrap();
    let done = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        runtime.generate_agent(request),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(done.id, pending.id);
    assert_eq!(done.status, RunStatus::Success);
    assert_eq!(counter.load(Ordering::SeqCst), 1);
}
#[tokio::test]
async fn stream_delivers_all_committed_events_through_approval_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let counter = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(
        dir.path().join("workspace.sqlite"),
        registry(counter.clone(), true),
    )
    .await
    .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let (id, stream) = runtime.stream_agent(request(thread.id)).await.unwrap();
    pin_mut!(stream);
    let events = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let mut all = Vec::new();
        while let Some(event) = stream.next().await {
            all.push(event.unwrap());
        }
        all
    })
    .await
    .unwrap();
    let run = runtime.get_run(&id).await.unwrap();
    assert_eq!(run.status, RunStatus::Suspended);
    assert_eq!(counter.load(Ordering::SeqCst), 0);
    assert!(
        events
            .iter()
            .any(|event| event.event_type == "tool-call-approval")
    );
    assert_eq!(events.first().unwrap().seq, 1);
    assert_eq!(events.last().unwrap().seq, run.last_seq);
    assert!(events.windows(2).all(|pair| pair[1].seq == pair[0].seq + 1));
}
#[tokio::test]
async fn dropping_stream_does_not_cancel_agent() {
    let dir = tempfile::tempdir().unwrap();
    let counter = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(
        dir.path().join("workspace.sqlite"),
        registry(counter.clone(), false),
    )
    .await
    .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let request = request(thread.id);
    let (id, stream) = runtime.stream_agent(request.clone()).await.unwrap();
    drop(stream);
    let done = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        runtime.generate_agent(request),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(done.id, id);
    assert_eq!(done.status, RunStatus::Success);
    assert_eq!(counter.load(Ordering::SeqCst), 1);
}

#[derive(Clone)]
struct NeverTransport;
impl<W> rig_core::driver::Transport<W> for NeverTransport
where
    W: rig_core::wire::Wire<Payload = rig_core::wire::Encoded, Frame = rig_core::wire::WireFrame>,
{
    fn send(
        &self,
        _: rig_core::wire::Encoded,
        _: rig_core::driver::Exchange,
    ) -> rig_core::driver::Opening<rig_core::wire::WireFrame> {
        rig_core::driver::Opening::new(std::future::pending())
    }
}
#[tokio::test]
async fn shutdown_wakes_generate_and_stream_observers() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    let wire = rig_core::providers::anthropic::AnthropicConfig::new("unused").completion("offline");
    let model = rig_core::driver::Model::new(wire, NeverTransport);
    registry
        .register_agent(AgentDefinition::new(
            "agent",
            "1",
            AgentModel::instance("anthropic/offline", ruza::LanguageModel::from_rig(model)),
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let request = request(thread.id);
    let (id, stream) = runtime.stream_agent(request.clone()).await.unwrap();
    let observed = tokio::spawn(async move {
        pin_mut!(stream);
        while let Some(item) = stream.next().await {
            if let Err(error) = item {
                return error.to_string();
            }
        }
        "stream ended unexpectedly".into()
    });
    let generating = {
        let runtime = runtime.clone();
        tokio::spawn(async move { runtime.generate_agent(request).await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let events = runtime.events(&id, 0, 100).await.unwrap();
            if events
                .events
                .iter()
                .any(|event| event.event_type == "step-start")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    runtime
        .shutdown(std::time::Duration::from_secs(5))
        .await
        .unwrap();
    let generated = tokio::time::timeout(std::time::Duration::from_secs(1), generating)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(generated, Err(ruza::Error::Conflict(_))));
    let message = tokio::time::timeout(std::time::Duration::from_secs(1), observed)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message, "runtime is shut down");
}
#[tokio::test]
async fn stream_replays_multiple_bounded_pages_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let counter = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(
        dir.path().join("workspace.sqlite"),
        registry(counter, false),
    )
    .await
    .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let request = request(thread.id);
    let done = runtime.generate_agent(request.clone()).await.unwrap();
    for _ in 0..130 {
        runtime
            .score_exact(&done.id, "score", json!("done"))
            .await
            .unwrap();
    }
    let (id, stream) = runtime.stream_agent(request).await.unwrap();
    pin_mut!(stream);
    let events = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let mut events = Vec::new();
        while let Some(event) = stream.next().await {
            events.push(event.unwrap());
        }
        events
    })
    .await
    .unwrap();
    let final_run = runtime.get_run(&id).await.unwrap();
    assert!(events.len() > 128);
    assert_eq!(events.last().unwrap().seq, final_run.last_seq);
    assert!(events.windows(2).all(|pair| pair[1].seq == pair[0].seq + 1));
}
