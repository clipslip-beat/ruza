//! `Runtime::get_run_usage` sums tokens and cost per run and per model, follows the runs a run
//! started, and says when a figure is missing instead of counting it as zero.

use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
};
use ruza::{
    AgentDefinition, AgentModel, BudgetSpec, DefinitionKind, DefinitionRef, Error,
    ModelRouterConfig, OutputStepDecision, Registry, RunStatus, RunUsage, Runtime, StartRun,
    Target, TargetKind, Workflow, WorkflowNode, processors::ProcessorRef,
};
use serde_json::{Value, json};
use sqlx::Connection as _;
use std::{
    collections::VecDeque,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

const PRICED: &str = "claude-sonnet-4-6";

#[derive(Clone, Copy)]
enum Reply {
    Text,
    /// Like `Text`, without saying which of two prices applies to the cache write.
    UnclearPrice,
    Tool,
    Denied,
}

type Replies = Arc<Mutex<VecDeque<Reply>>>;

/// Each reply reports 100 input tokens (90 read from the cache, 5 written to it) and 3 output tokens.
async fn respond(State(replies): State<Replies>, Json(request): Json<Value>) -> Response {
    let reply = replies.lock().unwrap().pop_front().expect("unexpected");
    let write_prices = match reply {
        Reply::UnclearPrice => Value::Null,
        _ => json!({"ephemeral_5m_input_tokens":5,"ephemeral_1h_input_tokens":0}),
    };
    let block = match reply {
        Reply::Denied => {
            let error =
                json!({"type":"error","error":{"type":"authentication_error","message":"no"}});
            return (StatusCode::UNAUTHORIZED, Json(error)).into_response();
        }
        Reply::Text | Reply::UnclearPrice => [
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"done"}}),
        ],
        Reply::Tool => [
            json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"echo","input":{}}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{}"}}),
        ],
    };
    let reason = match block[0]["content_block"]["type"].as_str() {
        Some("tool_use") => "tool_use",
        _ => "end_turn",
    };
    let [start, delta] = block;
    let body: String = [
        json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":request["model"],"content":[],"usage":{"input_tokens":5,"cache_read_input_tokens":90,"cache_creation_input_tokens":5,"cache_creation":write_prices,"output_tokens":0}}}),
        start,
        delta,
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":reason},"usage":{"output_tokens":3}}),
        json!({"type":"message_stop"}),
    ]
    .iter()
    .map(|event| format!("event: {}\ndata: {event}\n\n", event["type"].as_str().unwrap()))
    .collect();
    ([("content-type", "text/event-stream")], body).into_response()
}

struct Provider {
    base: String,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Provider {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Provider {
    async fn new(replies: impl IntoIterator<Item = Reply>) -> Self {
        let replies: Replies = Arc::new(Mutex::new(replies.into_iter().collect()));
        let router = Router::new()
            .route("/v1/messages", post(respond))
            .with_state(replies);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self { base, task }
    }

    fn model(&self, name: &str) -> AgentModel {
        AgentModel::Router(
            ModelRouterConfig::new(format!("anthropic/{name}"))
                .with_api_key("fixture-key")
                .with_base_url(&self.base),
        )
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("echo", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
}

async fn open(path: &Path, registry: Registry) -> Runtime {
    Runtime::open(path.join("db"), registry).await.unwrap()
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
    .unwrap()
}

/// Registers `flow`: the agent `main`, then a delegation to the agent `child`.
fn register_flow(registry: &mut Registry) {
    let child = DefinitionRef {
        kind: DefinitionKind::Agent,
        id: "child".into(),
        version: "1".into(),
    };
    let binding = registry.local_delegate_binding("child", &child).unwrap();
    let steps = vec![
        WorkflowNode::agent("main", "main", None),
        WorkflowNode::delegate("sub", binding),
    ];
    registry
        .register_workflow(Workflow::new(
            "flow",
            "1",
            WorkflowNode::sequence("root", steps),
        ))
        .unwrap();
}

/// Runs a target to its end and returns the run with its usage.
async fn run(runtime: &Runtime, kind: TargetKind, id: &str) -> (ruza::Run, RunUsage) {
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "request",
            thread.id,
            Target::new(kind, id),
            json!("hello"),
        ))
        .await
        .unwrap();
    let run = settled(runtime, &run.id).await;
    let usage = runtime.get_run_usage(&run.id).await.unwrap();
    (run, usage)
}

#[tokio::test]
async fn tokens_and_cost_are_summed_and_survive_a_restart() {
    let provider = Provider::new([Reply::Tool, Reply::Text]).await;
    let dir = tempfile::tempdir().unwrap();
    let agent = || {
        let mut registry = registry();
        registry
            .register_agent(
                AgentDefinition::new("agent", "1", provider.model(PRICED)).with_tools(["echo"]),
            )
            .unwrap();
        registry
    };
    let runtime = open(dir.path(), agent()).await;
    let (run, usage) = run(&runtime, TargetKind::Agent, "agent").await;
    assert_eq!(run.status, RunStatus::Success);

    let total = usage.total;
    assert_eq!((total.calls, total.unreported_calls), (2, 0));
    assert_eq!((total.input_tokens, total.output_tokens), (200, 6));
    assert_eq!(
        (total.cached_input_tokens, total.cache_write_tokens),
        (180, 10)
    );
    // The cost is the sum of what the calls recorded.
    let events = runtime.events(&run.id, 0, 100).await.unwrap().events;
    let recorded: f64 = events
        .iter()
        .filter_map(|event| event.payload["usage"]["cost"]["total"].as_f64())
        .sum();
    assert!(recorded > 0.0);
    assert!((total.cost_usd.unwrap() - recorded).abs() < 1e-12);
    assert_eq!(total.unpriced_calls, 0);

    assert_eq!(usage.models.len(), 1);
    assert_eq!(
        usage.models[0].model.as_deref(),
        Some("anthropic/claude-sonnet-4-6")
    );
    assert_eq!(usage.models[0].totals, total);
    assert_eq!(usage.runs.len(), 1);
    assert_eq!(usage.runs[0].run_id, run.id);
    assert_eq!(usage.runs[0].parent_run_id, None);

    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    let reopened = open(dir.path(), agent()).await;
    assert_eq!(reopened.get_run_usage(&run.id).await.unwrap(), usage);
    assert!(matches!(
        reopened.get_run_usage(&"missing".into()).await,
        Err(Error::NotFound(_))
    ));

    // Runs stored before the model name was recorded keep their totals.
    let options = sqlx::sqlite::SqliteConnectOptions::new().filename(dir.path().join("db"));
    let mut db = sqlx::SqliteConnection::connect_with(&options)
        .await
        .unwrap();
    sqlx::query("UPDATE events SET data=json_remove(data,'$.payload.model')")
        .execute(&mut db)
        .await
        .unwrap();
    let old = reopened.get_run_usage(&run.id).await.unwrap();
    assert_eq!(old.total, total);
    assert_eq!((old.models.len(), &old.models[0].model), (1, &None));
}

#[tokio::test]
async fn a_call_counts_for_the_model_that_answered() {
    // The review keeps the reply in a checkpoint before its usage is recorded.
    for reviewed in [false, true] {
        let failing = Provider::new([Reply::Denied]).await;
        let provider = Provider::new([Reply::Text]).await;
        let mut registry = registry();
        registry
            .processors_mut()
            .register_output_step("review", "1", json!({}), |_, _, _| async {
                Ok(OutputStepDecision::Accept)
            })
            .unwrap();
        let mut agent = AgentDefinition::new("agent", "1", failing.model("primary"))
            .with_fallback_models([provider.model("not-in-any-price-list")]);
        if reviewed {
            agent.output_processors = vec![ProcessorRef::new("review", "1", json!({}))];
        }
        registry.register_agent(agent).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let runtime = open(dir.path(), registry).await;
        let (run, usage) = run(&runtime, TargetKind::Agent, "agent").await;
        assert_eq!(run.status, RunStatus::Success);
        assert_eq!(usage.models.len(), 1);
        assert_eq!(
            usage.models[0].model.as_deref(),
            Some("anthropic/not-in-any-price-list")
        );
        assert_eq!((usage.total.calls, usage.total.input_tokens), (1, 100));
        // No price is known, which is not the same as free.
        assert_eq!(
            (usage.total.cost_usd, usage.total.unpriced_calls),
            (None, 1)
        );
    }
}

#[tokio::test]
async fn a_partly_known_price_is_kept_and_flagged() {
    let provider = Provider::new([Reply::UnclearPrice]).await;
    let mut registry = registry();
    registry
        .register_agent(AgentDefinition::new("agent", "1", provider.model(PRICED)))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(dir.path(), registry).await;
    let (_, usage) = run(&runtime, TargetKind::Agent, "agent").await;
    assert_eq!((usage.total.calls, usage.total.unreported_calls), (1, 0));
    assert!(usage.total.cost_usd.unwrap() > 0.0);
    assert_eq!(usage.total.unpriced_calls, 1);
}

#[tokio::test]
async fn a_failed_call_is_counted_as_unreported() {
    let provider = Provider::new([Reply::Denied]).await;
    let mut registry = registry();
    registry
        .register_agent(AgentDefinition::new("agent", "1", provider.model(PRICED)))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(dir.path(), registry).await;
    let (run, usage) = run(&runtime, TargetKind::Agent, "agent").await;
    assert_eq!(run.status, RunStatus::Failed);
    assert_eq!((usage.total.calls, usage.total.unreported_calls), (1, 1));
    assert_eq!(
        (usage.total.cost_usd, usage.total.unpriced_calls),
        (None, 1)
    );
    assert_eq!(
        usage.models[0].model.as_deref(),
        Some("anthropic/claude-sonnet-4-6")
    );
}

#[tokio::test]
async fn delegated_runs_are_included_and_listed() {
    let provider = Provider::new([Reply::Text]).await;
    let child_provider = Provider::new([Reply::Tool, Reply::Text]).await;
    let mut registry = registry();
    registry
        .register_agent(AgentDefinition::new("main", "1", provider.model("other")))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new("child", "1", child_provider.model(PRICED)).with_tools(["echo"]),
        )
        .unwrap();
    register_flow(&mut registry);
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(dir.path(), registry).await;
    let (run, usage) = run(&runtime, TargetKind::Workflow, "flow").await;
    assert_eq!(run.status, RunStatus::Success);

    assert_eq!((usage.total.calls, usage.total.input_tokens), (3, 300));
    // Only the child's model has a price.
    assert!(usage.total.cost_usd.unwrap() > 0.0);
    assert_eq!(usage.total.unpriced_calls, 1);
    assert_eq!(usage.remote_children, 0);
    let models: Vec<_> = usage
        .models
        .iter()
        .map(|entry| (entry.model.as_deref().unwrap(), entry.totals.calls))
        .collect();
    assert_eq!(
        models,
        [("anthropic/other", 1), ("anthropic/claude-sonnet-4-6", 2)]
    );
    let [own, child] = usage.runs.as_slice() else {
        panic!("expected the run and its child: {:?}", usage.runs);
    };
    assert_eq!((own.run_id.as_str(), own.totals.calls), (&*run.id, 1));
    assert_eq!(child.parent_run_id.as_deref(), Some(&*run.id));
    assert_eq!(child.totals.calls, 2);
    // The child's own usage does not reach up to its parent.
    let alone = runtime.get_run_usage(&child.run_id).await.unwrap();
    assert_eq!((alone.total, alone.runs.len()), (child.totals, 1));
}

#[tokio::test]
async fn a_spending_limit_stops_the_next_model_call() {
    // One call costs $0.000105 or more: 105 millionths of a dollar.
    for (limit, replies, model, expected) in [
        // The first call crosses the limit and still completes; the second never starts.
        (
            100,
            vec![Reply::Tool],
            PRICED,
            Some("max_cost_micro_usd (100)"),
        ),
        (1_000, vec![Reply::Tool, Reply::Text], PRICED, None),
        // Spending cannot be checked without a price.
        (
            1_000,
            vec![Reply::Tool],
            "unlisted",
            Some("no complete price"),
        ),
        // A run may end on a call without a price: nothing follows it.
        (1_000, vec![Reply::Text], "unlisted", None),
    ] {
        let calls = replies.len() as u64;
        let provider = Provider::new(replies).await;
        let mut registry = registry();
        registry
            .register_agent(
                AgentDefinition::new("agent", "1", provider.model(model)).with_tools(["echo"]),
            )
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let runtime = open(dir.path(), registry).await;
        let thread = runtime.create_thread(None, None).await.unwrap();
        let started = runtime
            .start_with_budget(
                StartRun::new(
                    "request",
                    thread.id,
                    Target::new(TargetKind::Agent, "agent"),
                    json!("hello"),
                ),
                BudgetSpec::new().with_max_cost_micro_usd(limit),
            )
            .await
            .unwrap();
        let run = settled(&runtime, &started.id).await;
        match expected {
            None => assert_eq!(run.status, RunStatus::Success),
            Some(reason) => {
                assert_eq!(run.status, RunStatus::Failed);
                let message = run.error.unwrap().message;
                assert!(message.contains(reason), "{message}");
            }
        }
        let usage = runtime.get_run_usage(&started.id).await.unwrap();
        assert_eq!(
            (usage.total.calls, usage.total.unreported_calls),
            (calls, 0)
        );
    }
}

#[tokio::test]
async fn a_delegated_run_spends_from_the_same_limit() {
    let provider = Provider::new([Reply::Text]).await;
    let child_provider = Provider::new([]).await;
    let mut registry = registry();
    registry
        .register_agent(AgentDefinition::new("main", "1", provider.model(PRICED)))
        .unwrap();
    registry
        .register_agent(AgentDefinition::new(
            "child",
            "1",
            child_provider.model(PRICED),
        ))
        .unwrap();
    register_flow(&mut registry);
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(dir.path(), registry).await;
    let thread = runtime.create_thread(None, None).await.unwrap();
    let started = runtime
        .start_with_budget(
            StartRun::new(
                "request",
                thread.id,
                Target::new(TargetKind::Workflow, "flow"),
                json!("hello"),
            ),
            BudgetSpec::new().with_max_cost_micro_usd(100),
        )
        .await
        .unwrap();
    let run = settled(&runtime, &started.id).await;
    assert_eq!(run.status, RunStatus::Failed);
    // The parent used the limit up, so the child was admitted but never called its model.
    let usage = runtime.get_run_usage(&run.id).await.unwrap();
    assert_eq!((usage.total.calls, usage.runs.len()), (1, 2));
}
