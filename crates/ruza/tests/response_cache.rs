//! Identical requests reuse the reply of an earlier successful run, against a real HTTP fixture.
use axum::{Json, Router, extract::State, routing::post};
use ruza::{
    AgentDefinition, AgentModel, BudgetSpec, EventKind, LanguageModel, OutputStepDecision,
    Registry, ResponseCache, Run, RunStatus, Runtime, StartRun, Target, TargetKind, Workflow,
    WorkflowNode, processors::ProcessorRef,
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

const HOUR: Duration = Duration::from_secs(3600);

fn sse(block: Value, delta: Value, stop: &str) -> String {
    [
        json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"fixture","content":[],"usage":{"input_tokens":5,"output_tokens":0}}}),
        json!({"type":"content_block_start","index":0,"content_block":block}),
        json!({"type":"content_block_delta","index":0,"delta":delta}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":stop},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ]
    .iter()
    .map(|event| format!("data: {event}\n\n"))
    .collect()
}

/// Numbers its answers, so a reused one is recognizable; calls a tool first when asked to.
async fn respond(
    State(requests): State<Arc<AtomicUsize>>,
    Json(body): Json<Value>,
) -> impl axum::response::IntoResponse {
    let number = requests.fetch_add(1, Ordering::SeqCst) + 1;
    let messages = body["messages"].to_string();
    let reply = if messages.contains("use the tool") && !messages.contains("tool_result") {
        sse(
            json!({"type":"tool_use","id":"call","name":"note","input":{}}),
            json!({"type":"input_json_delta","partial_json":"{\"n\":1}"}),
            "tool_use",
        )
    } else {
        let stop = if messages.contains("cut off") {
            "max_tokens"
        } else {
            "end_turn"
        };
        sse(
            json!({"type":"text","text":""}),
            json!({"type":"text_delta","text":format!("answer {number}")}),
            stop,
        )
    };
    ([("content-type", "text/event-stream")], reply)
}

struct Fixture {
    runtime: Runtime,
    requests: Arc<AtomicUsize>,
    notes: Arc<AtomicUsize>,
    _dir: tempfile::TempDir,
}

impl Fixture {
    async fn new(configure: impl FnOnce(&mut Registry, AgentDefinition)) -> Self {
        let requests = Arc::new(AtomicUsize::new(0));
        let router = Router::new()
            .route("/v1/messages", post(respond))
            .with_state(requests.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let model = rig_core::providers::anthropic::AnthropicConfig::new("fixture-key")
            .with_base_url(base)
            .client()
            .completion("fixture");
        let model = AgentModel::instance("cache-fixture", LanguageModel::from_rig(model));
        let mut registry = Registry::new();
        let notes = Arc::new(AtomicUsize::new(0));
        let counter = notes.clone();
        registry
            .register_tool::<Value, Value, _>("note", "1", false, move |_, input| {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(input)
            })
            .unwrap();
        let agent = AgentDefinition::new("agent", "1", model)
            .with_tools(["note"])
            .with_response_cache(ResponseCache::new(HOUR));
        configure(&mut registry, agent);
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("db"), registry)
            .await
            .unwrap();
        Self {
            runtime,
            requests,
            notes,
            _dir: dir,
        }
    }

    /// Runs `input` on a new thread of `resource`.
    async fn ask(&self, target: Target, resource: &str, input: &str) -> Run {
        let thread = self.runtime.create_thread(None, Some(resource.into()));
        let thread = thread.await.unwrap().id;
        let request = StartRun::new(format!("{thread}"), &thread, target, json!(input));
        let spec = BudgetSpec {
            max_total_tokens: Some(1_000),
            ..BudgetSpec::default()
        };
        let run = self.runtime.start_with_budget(request, spec).await.unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let run = self.runtime.get_run(&run.id).await.unwrap();
                if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                    return run;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the run ends")
    }

    async fn agent(&self, resource: &str, input: &str) -> Run {
        let agent = Target::new(TargetKind::Agent, "agent");
        self.ask(agent, resource, input).await
    }

    /// The text that observers of the run were sent.
    async fn streamed(&self, run: &Run) -> String {
        let events = self.runtime.events(&run.id, 0, 500).await.unwrap().events;
        let deltas = events
            .iter()
            .filter(|event| event.kind() == Some(EventKind::TextDelta));
        deltas
            .map(|event| event.payload["text"].as_str().unwrap())
            .collect()
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }
}

fn plain(registry: &mut Registry, agent: AgentDefinition) {
    registry.register_agent(agent).unwrap();
}

#[tokio::test]
async fn an_identical_request_reuses_the_reply_and_uses_no_tokens() {
    let fixture = Fixture::new(plain).await;
    let first = fixture.agent("ann", "hello").await;
    assert_eq!(first.output, Some(json!("answer 1")), "{:?}", first.error);
    let again = fixture.agent("ann", "hello").await;
    assert_eq!(again.output, first.output);
    assert_eq!(fixture.requests(), 1);
    assert_eq!(fixture.streamed(&again).await, "answer 1");

    let usage = fixture.runtime.get_run_usage(&again.id).await.unwrap();
    assert_eq!((usage.total.calls, usage.total.cached_calls), (0, 1));
    assert_eq!(usage.total.input_tokens + usage.total.unreported_calls, 0);
    let budget = fixture.runtime.get_budget_usage(&again.id).await.unwrap();
    let budget = budget.unwrap();
    assert_eq!((budget.total_tokens, budget.unknown_tokens), (0, 0));

    // Another question, and the same question of another user, are other requests.
    assert_eq!(
        fixture.agent("ann", "bye").await.output,
        Some(json!("answer 2"))
    );
    assert_eq!(
        fixture.agent("bob", "hello").await.output,
        Some(json!("answer 3"))
    );
}

#[tokio::test]
async fn replies_are_shared_between_users_only_on_request_and_expire() {
    let fixture = Fixture::new(|registry, agent| {
        let cache = ResponseCache::new(Duration::from_secs(1)).shared();
        plain(registry, agent.with_response_cache(cache));
    })
    .await;
    fixture.agent("ann", "hello").await;
    fixture.agent("bob", "hello").await;
    assert_eq!(fixture.requests(), 1);
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let late = fixture.agent("ann", "hello").await;
    assert_eq!(late.output, Some(json!("answer 2")));
}

#[tokio::test]
async fn tools_run_again_on_a_reused_reply() {
    let fixture = Fixture::new(plain).await;
    for round in 1..=2 {
        let run = fixture.agent("ann", "use the tool").await;
        assert_eq!(run.output, Some(json!("answer 2")), "{:?}", run.error);
        assert_eq!(fixture.notes.load(Ordering::SeqCst), round);
        assert_eq!(fixture.requests(), 2);
    }
}

#[tokio::test]
async fn replies_that_were_cut_off_or_led_to_a_failure_are_not_reused() {
    let fixture = Fixture::new(|registry, agent| {
        let refuse = AtomicUsize::new(0);
        registry
            .processors_mut()
            .register_output_step("review", "1", json!({}), move |_, _, _| {
                let first = refuse.fetch_add(1, Ordering::SeqCst) == 0;
                async move {
                    Ok(if first {
                        OutputStepDecision::Abort
                    } else {
                        OutputStepDecision::Accept
                    })
                }
            })
            .unwrap();
        plain(
            registry,
            agent.with_output_processors(vec![ProcessorRef::new("review", "1", json!({}))]),
        );
    })
    .await;
    let refused = fixture.agent("ann", "hello").await;
    assert_eq!(refused.status, RunStatus::Tripwire);
    let accepted = fixture.agent("ann", "hello").await;
    assert_eq!(accepted.output, Some(json!("answer 2")));
    // A reused reply is reviewed like a new one, and its usage is not counted either.
    let again = fixture.agent("ann", "hello").await;
    assert_eq!(again.output, Some(json!("answer 2")));
    let usage = fixture.runtime.get_run_usage(&again.id).await.unwrap();
    assert_eq!((usage.total.calls, usage.total.cached_calls), (0, 1));
    let budget = fixture.runtime.get_budget_usage(&again.id).await.unwrap();
    assert_eq!(budget.unwrap().total_tokens, 0);

    let before = fixture.requests();
    for _ in 0..2 {
        fixture.agent("ann", "cut off").await;
    }
    assert_eq!(fixture.requests(), before + 2);
}

#[tokio::test]
async fn output_processors_apply_to_a_reused_reply() {
    let fixture = Fixture::new(|registry, agent| {
        registry
            .processors_mut()
            .register_output_stream("shout", "1", json!({}), |_, text, _| {
                Ok(text.text.to_uppercase())
            })
            .unwrap();
        plain(
            registry,
            agent.with_output_processors(vec![ProcessorRef::new("shout", "1", json!({}))]),
        );
    })
    .await;
    for _ in 0..2 {
        let run = fixture.agent("ann", "hello").await;
        assert_eq!(run.output, Some(json!("ANSWER 1")), "{:?}", run.error);
        assert_eq!(fixture.streamed(&run).await, "ANSWER 1");
    }
    assert_eq!(fixture.requests(), 1);
}

#[tokio::test]
async fn a_workflow_that_asks_twice_gets_two_answers() {
    let fixture = Fixture::new(|registry, agent| {
        plain(registry, agent);
        let ask = |id| WorkflowNode::agent(id, "agent", None);
        registry
            .register_workflow(Workflow::new(
                "flow",
                "1",
                WorkflowNode::parallel("both", 1, vec![ask("a"), ask("b")]),
            ))
            .unwrap();
    })
    .await;
    let flow = || Target::new(TargetKind::Workflow, "flow");
    let run = fixture.ask(flow(), "ann", "hello").await;
    let output = run.output.unwrap().to_string();
    assert!(output.contains("answer 1") && output.contains("answer 2"));
    // The next run repeats a finished one, so it has its pick of both.
    fixture.ask(flow(), "ann", "hello").await;
    assert_eq!(fixture.requests(), 2);
}

#[test]
fn a_lifetime_must_be_sensible() {
    let month = Duration::from_secs(30 * 24 * 3600);
    for (ttl, ok) in [
        (Duration::ZERO, false),
        (Duration::from_millis(1), true),
        (month, true),
        (month + Duration::from_secs(1), false),
    ] {
        let agent = AgentDefinition::new("agent", "1", AgentModel::Scripted { turns: vec![] })
            .with_response_cache(ResponseCache::new(ttl));
        assert_eq!(Registry::new().register_agent(agent).is_ok(), ok, "{ttl:?}");
    }
}
