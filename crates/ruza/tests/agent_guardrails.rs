//! Public behaviour against a real HTTP model fixture; guard counters are test telemetry and promise no exactly-once external review.
#[path = "support/guardrail_fixture.rs"]
mod fixture;
#[path = "support/workspace.rs"]
mod workspace_support;

use fixture::*;
use ruza::processors::{OutputStepDecision, ProcessorRef, ProcessorStage};
use ruza::{
    AgentDefinition, AgentModel, Registry, RunStatus, Runtime, ScriptedTurn, StartRun, Target,
    TargetKind,
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Semaphore;

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct EffectInput {
    text: String,
}

fn add_effect(registry: &mut Registry, effects: Arc<AtomicUsize>) {
    registry
        .register_tool::<EffectInput, String, _>("effect", "1", true, move |_, input| {
            effects.fetch_add(1, Ordering::SeqCst);
            Ok(input.text)
        })
        .unwrap();
}

fn guarded(model: AgentModel, refs: Vec<ProcessorRef>) -> AgentDefinition {
    AgentDefinition::new("guarded", "1", model)
        .with_tools(["effect"])
        .with_max_steps(4)
        .with_max_processor_retries(1)
        .with_output_processors(refs)
}

async fn start(runtime: &Runtime, id: &str, agent: &str) -> ruza::Run {
    let thread = runtime.create_thread(None, None).await.unwrap();
    runtime
        .start(
            StartRun::new(
                id,
                thread.id,
                Target::new(TargetKind::Agent, agent),
                json!("explicit input"),
            )
            .with_request_context(json!({"tenant":"private-guardrail-tenant"})),
        )
        .await
        .unwrap()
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
                    RunStatus::Success
                        | RunStatus::Failed
                        | RunStatus::Tripwire
                        | RunStatus::Canceled
                ),
                "expected {expected:?}, got {run:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

async fn assert_public(runtime: &Runtime, run: &ruza::Run) {
    assert_no_rejected(&runtime.get_run(&run.id).await.unwrap());
    assert_no_rejected(&runtime.events(&run.id, 0, 1000).await.unwrap());
    assert_no_rejected(&runtime.messages(&run.thread_id).await.unwrap());
    assert_no_rejected(&runtime.trace(&run.id).await.unwrap());
}

fn assert_known_candidate_usage(events: &Value, expected: usize) {
    let finishes: Vec<_> = events
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["type"] == "step-finish")
        .collect();
    assert_eq!(
        finishes.len(),
        expected,
        "known usage for each complete candidate must be recorded only once"
    );
    for event in finishes {
        assert_eq!(event["payload"]["usage"]["input_tokens"], 7);
        assert_eq!(event["payload"]["usage"]["output_tokens"], 11);
    }
}

#[tokio::test]
async fn rejected_tool_candidate_is_private_feedback_is_once_and_accepted_tool_executes_once() {
    let fixture = ModelFixture::start(vec![
        sse(
            REJECTED_TEXT,
            Some(("rejected-call", json!({"text":REJECTED_ARGUMENT}))),
            true,
        ),
        sse(
            "accepted candidate",
            Some(("accepted-call", json!({"text":"safe"}))),
            true,
        )
        .replace(REJECTED_REASONING, "accepted-private-reasoning")
        .replace("private-rejected-signature", "accepted-private-signature"),
        sse("accepted final", None, false),
    ])
    .await;
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("workspace.sqlite");
    let entered = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let effects = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    add_effect(&mut registry, effects.clone());
    let (entered_guard, release_guard, contexts_guard) =
        (entered.clone(), release.clone(), contexts.clone());
    registry
        .processors_mut()
        .register_output_step("review", "1", json!({}), move |context, response, _| {
            let (entered, release, contexts) = (
                entered_guard.clone(),
                release_guard.clone(),
                contexts_guard.clone(),
            );
            async move {
                contexts.lock().unwrap().push((
                    context.turn,
                    context.request_number,
                    context.retry_count,
                ));
                assert_eq!(
                    context.request_context,
                    json!({"tenant":"private-guardrail-tenant"})
                );
                if response.text.contains(REJECTED_TEXT) {
                    assert_eq!(response.tool_calls[0].arguments["text"], REJECTED_ARGUMENT);
                    entered.add_permits(1);
                    release.acquire().await.unwrap().forget();
                    Ok(OutputStepDecision::Retry {
                        feedback: FEEDBACK.into(),
                    })
                } else {
                    Ok(OutputStepDecision::Accept)
                }
            }
        })
        .unwrap();
    registry
        .register_agent(guarded(
            model(&fixture.base),
            vec![ProcessorRef::new("review", "1", json!({}))],
        ))
        .unwrap();
    let runtime = Runtime::open(&database, registry).await.unwrap();
    let run = start(&runtime, "candidate-private", "guarded").await;
    tokio::time::timeout(Duration::from_secs(10), entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert!(
        runtime
            .get_run(&run.id)
            .await
            .unwrap()
            .pending_approvals
            .is_empty()
    );
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(&database),
    )
    .await
    .unwrap();
    for table in ["calls", "agent_call_map", "approvals"] {
        let count: i64 =
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(count, 0, "unadmitted candidate must not produce {table}");
    }
    pool.close().await;
    assert_public(&runtime, &run).await;
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    release.add_permits(1);
    let pending = until(&runtime, &run.id, RunStatus::Suspended).await;
    assert_eq!(pending.pending_approvals.len(), 1);
    assert_eq!(pending.pending_approvals[0].input, json!({"text":"safe"}));
    runtime
        .approve_tool_call(&run.id, &pending.pending_approvals[0].call_id)
        .await
        .unwrap();
    runtime
        .approve_tool_call(&run.id, &pending.pending_approvals[0].call_id)
        .await
        .unwrap();
    until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    let requests = fixture.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 3);
    let retry = requests[1].to_string();
    assert_eq!(retry.matches(FEEDBACK).count(), 1);
    for private in [
        REJECTED_TEXT,
        REJECTED_ARGUMENT,
        REJECTED_REASONING,
        "private-rejected-signature",
        "rejected-call",
    ] {
        assert!(!retry.contains(private));
    }
    assert!(requests[2].to_string().contains("accepted-call"));
    assert!(requests[2].to_string().contains("tool_result"));
    assert!(
        requests[2]
            .to_string()
            .contains("accepted-private-signature")
    );
    assert_eq!(
        *contexts.lock().unwrap(),
        vec![(1, 1, 0), (1, 2, 1), (2, 3, 0)]
    );
    let events = runtime.events(&run.id, 0, 1000).await.unwrap();
    assert_eq!(
        events
            .events
            .iter()
            .filter(|event| event.event_type == "step-finish")
            .count(),
        3
    );
    assert_public(&runtime, &run).await;
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn async_guardrail_does_not_hold_global_gate_and_stop_discards_late_accept() {
    let entered = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    let effects = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    add_effect(&mut registry, effects.clone());
    let (guard_entered, guard_release) = (entered.clone(), release.clone());
    registry
        .processors_mut()
        .register_output_step("slow", "1", json!({}), move |_, _, _| {
            let (entered, release) = (guard_entered.clone(), guard_release.clone());
            async move {
                entered.add_permits(1);
                release.acquire().await.unwrap().forget();
                Ok(OutputStepDecision::Accept)
            }
        })
        .unwrap();
    registry
        .register_agent(guarded(
            AgentModel::Scripted {
                turns: vec![ScriptedTurn::tool_call(
                    "candidate",
                    "effect",
                    json!({"text":REJECTED_ARGUMENT}),
                )],
            },
            vec![ProcessorRef::new("slow", "1", json!({}))],
        ))
        .unwrap();
    registry
        .register_agent(AgentDefinition::new(
            "other",
            "1",
            AgentModel::Scripted {
                turns: vec![ScriptedTurn::text("independent done")],
            },
        ))
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(directory.path().join("db.sqlite"), registry)
        .await
        .unwrap();
    let run = start(&runtime, "slow", "guarded").await;
    tokio::time::timeout(Duration::from_secs(5), entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let other = tokio::time::timeout(
        Duration::from_secs(2),
        start(&runtime, "independent", "other"),
    )
    .await
    .unwrap();
    until(&runtime, &other.id, RunStatus::Success).await;
    runtime.cancel(&run.id).await.unwrap();
    release.add_permits(1);
    until(&runtime, &run.id, RunStatus::Canceled).await;
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    assert!(
        runtime
            .get_run(&run.id)
            .await
            .unwrap()
            .pending_approvals
            .is_empty()
    );
    assert_public(&runtime, &run).await;
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn abort_error_timeout_and_retry_budgets_are_distinct_and_private() {
    for (mode, retries, max_steps, expected, calls) in [
        ("abort", 1, 4, RunStatus::Tripwire, 1),
        ("error", 1, 4, RunStatus::Failed, 1),
        ("abort_error", 1, 4, RunStatus::Failed, 1),
        ("panic", 1, 4, RunStatus::Failed, 1),
        ("bad_feedback", 1, 4, RunStatus::Failed, 1),
        ("timeout", 1, 4, RunStatus::Failed, 1),
        ("retry", 0, 4, RunStatus::Tripwire, 1),
        ("retry", 1, 4, RunStatus::Tripwire, 2),
        ("retry", 5, 1, RunStatus::Tripwire, 1),
    ] {
        let count = Arc::new(AtomicUsize::new(0));
        let counter = count.clone();
        let mut registry = Registry::new();
        add_effect(&mut registry, Arc::new(AtomicUsize::new(0)));
        registry
            .processors_mut()
            .register_output_step("review", "1", json!({}), move |_, _, _| {
                counter.fetch_add(1, Ordering::SeqCst);
                async move {
                    match mode {
                        "abort" => Ok(OutputStepDecision::Abort),
                        "error" => Err(ruza::Error::Internal(REJECTED_ARGUMENT.into())),
                        "abort_error" => Err(ruza::processors::abort()),
                        "panic" => {
                            tokio::task::yield_now().await;
                            panic!("guardrail test panic");
                        }
                        "bad_feedback" => Ok(OutputStepDecision::Retry {
                            feedback: "中".repeat(1400),
                        }),
                        "timeout" => std::future::pending().await,
                        _ => Ok(OutputStepDecision::Retry {
                            feedback: FEEDBACK.into(),
                        }),
                    }
                }
            })
            .unwrap();
        let mut definition = guarded(
            AgentModel::Scripted {
                turns: vec![ScriptedTurn::text(REJECTED_TEXT); 3],
            },
            vec![ProcessorRef::new("review", "1", json!({}))],
        );
        definition.max_processor_retries = retries;
        definition.max_steps = max_steps;
        definition.model_settings.timeout.step_ms = 500;
        registry.register_agent(definition).unwrap();
        let directory = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(directory.path().join("db.sqlite"), registry)
            .await
            .unwrap();
        let run = start(&runtime, mode, "guarded").await;
        until(&runtime, &run.id, expected).await;
        assert_eq!(
            count.load(Ordering::SeqCst),
            calls,
            "{mode}/{retries}/{max_steps}"
        );
        assert_public(&runtime, &run).await;
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
}

#[tokio::test]
async fn output_step_composes_with_output_and_structured_schema() {
    for structured in [false, true] {
        let mut registry = Registry::new();
        add_effect(&mut registry, Arc::new(AtomicUsize::new(0)));
        registry
            .processors_mut()
            .register_output_step("review", "1", json!({}), |_, _, _| async {
                Ok(OutputStepDecision::Accept)
            })
            .unwrap();
        let mut refs = vec![ProcessorRef::new("review", "1", json!({}))];
        if !structured {
            registry
                .processors_mut()
                .register_stages(
                    "redact",
                    "1",
                    [ProcessorStage::Output],
                    json!({}),
                    |_, _, _| Ok(json!("redacted final")),
                )
                .unwrap();
            refs.push(ProcessorRef::new("redact", "1", json!({})));
        }
        let turns = if structured {
            vec![ScriptedTurn::tool_call(
                "final",
                "ruza_final",
                json!({"answer":42}),
            )]
        } else {
            vec![ScriptedTurn::text(REJECTED_TEXT)]
        };
        let mut definition = guarded(AgentModel::Scripted { turns }, refs);
        if structured {
            definition.structured_output = Some(ruza::StructuredOutput {
                schema: json!({"type":"object","properties":{"answer":{"type":"integer"}},"required":["answer"],"additionalProperties":false}),
                strict: false,
            });
            definition.ruza_max_output_retries = 1;
        }
        registry.register_agent(definition).unwrap();
        let directory = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(directory.path().join("db.sqlite"), registry)
            .await
            .unwrap();
        let run = start(&runtime, "composition", "guarded").await;
        let done = until(&runtime, &run.id, RunStatus::Success).await;
        assert_eq!(
            done.output,
            Some(if structured {
                json!({"answer":42})
            } else {
                json!("redacted final")
            })
        );
        assert_public(&runtime, &run).await;
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
}

#[tokio::test]
async fn shutdown_during_uncommitted_guard_resumes_same_candidate_without_model_replay() {
    let fixture = ModelFixture::start(vec![sse("accepted final", None, false)]).await;
    let entered = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    let mut registry = Registry::new();
    add_effect(&mut registry, Arc::new(AtomicUsize::new(0)));
    let (guard_entered, guard_release) = (entered.clone(), release.clone());
    registry
        .processors_mut()
        .register_output_step("review", "1", json!({}), move |_, _, _| {
            let (entered, release) = (guard_entered.clone(), guard_release.clone());
            async move {
                entered.add_permits(1);
                release.acquire().await.unwrap().forget();
                Ok(OutputStepDecision::Accept)
            }
        })
        .unwrap();
    registry
        .register_agent(guarded(
            model(&fixture.base),
            vec![ProcessorRef::new("review", "1", json!({}))],
        ))
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("db.sqlite");
    let runtime = Runtime::open(&database, registry.clone()).await.unwrap();
    let run = start(&runtime, "shutdown-review", "guarded").await;
    tokio::time::timeout(Duration::from_secs(5), entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert_known_candidate_usage(
        &serde_json::to_value(runtime.events(&run.id, 0, 1000).await.unwrap().events).unwrap(),
        0,
    );
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    assert_known_candidate_usage(
        &serde_json::to_value(runtime.events(&run.id, 0, 1000).await.unwrap().events).unwrap(),
        0,
    );
    drop(runtime);
    workspace_support::wait_for_release(&database).await;
    let runtime = Runtime::open(&database, registry).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    release.add_permits(1);
    until(&runtime, &run.id, RunStatus::Success).await;
    assert_known_candidate_usage(
        &serde_json::to_value(runtime.events(&run.id, 0, 1000).await.unwrap().events).unwrap(),
        1,
    );
    assert_eq!(fixture.requests.lock().unwrap().len(), 1);
    assert_public(&runtime, &run).await;
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn cancel_of_known_http_candidate_records_usage_once_without_accepting_candidate() {
    let fixture = ModelFixture::start(vec![sse(
        REJECTED_TEXT,
        Some(("private-call", json!({"text": REJECTED_ARGUMENT}))),
        true,
    )])
    .await;
    let entered = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    let effects = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    add_effect(&mut registry, effects.clone());
    let (guard_entered, guard_release) = (entered.clone(), release.clone());
    registry
        .processors_mut()
        .register_output_step("review", "1", json!({}), move |_, _, _| {
            let (entered, release) = (guard_entered.clone(), guard_release.clone());
            async move {
                entered.add_permits(1);
                release.acquire().await.unwrap().forget();
                Ok(OutputStepDecision::Accept)
            }
        })
        .unwrap();
    registry
        .register_agent(guarded(
            model(&fixture.base),
            vec![ProcessorRef::new("review", "1", json!({}))],
        ))
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(directory.path().join("db.sqlite"), registry)
        .await
        .unwrap();
    let run = start(&runtime, "cancel-known-usage", "guarded").await;
    tokio::time::timeout(Duration::from_secs(5), entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert_known_candidate_usage(
        &serde_json::to_value(runtime.events(&run.id, 0, 1000).await.unwrap().events).unwrap(),
        0,
    );
    runtime.cancel(&run.id).await.unwrap();
    // When Cancel returns, the StopIntent and known candidate usage must already be committed without relying on the handler to keep running.
    assert_known_candidate_usage(
        &serde_json::to_value(runtime.events(&run.id, 0, 1000).await.unwrap().events).unwrap(),
        1,
    );
    release.add_permits(1);
    until(&runtime, &run.id, RunStatus::Canceled).await;
    runtime.cancel(&run.id).await.unwrap();
    assert_known_candidate_usage(
        &serde_json::to_value(runtime.events(&run.id, 0, 1000).await.unwrap().events).unwrap(),
        1,
    );
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.requests.lock().unwrap().len(), 1);
    assert!(
        runtime
            .get_run(&run.id)
            .await
            .unwrap()
            .pending_approvals
            .is_empty()
    );
    assert_public(&runtime, &run).await;
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[cfg(all(unix, feature = "test-hooks"))]
mod recovery {
    use super::*;
    use ruza::{Workflow, WorkflowNode};
    use std::{
        fs,
        io::Write,
        path::Path,
        process::{Child, Command, Stdio},
    };

    fn telemetry(directory: &Path, name: &str) {
        let mut file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(directory.join(name))
            .unwrap();
        writeln!(file, "called").unwrap();
        file.sync_all().unwrap();
    }

    fn count(directory: &Path, name: &str) -> usize {
        fs::read_to_string(directory.join(name))
            .unwrap_or_default()
            .lines()
            .count()
    }

    fn save(path: &Path, value: &impl serde::Serialize) {
        let temporary = path.with_extension("writing");
        fs::write(&temporary, serde_json::to_vec(value).unwrap()).unwrap();
        fs::rename(temporary, path).unwrap();
    }

    fn read(path: &Path) -> Value {
        serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
    }

    fn registry(
        directory: &Path,
        base: &str,
        kind: &str,
        nested: bool,
        hold_second: bool,
    ) -> Registry {
        let mut registry = Registry::new();
        let effect_directory = directory.to_path_buf();
        registry
            .register_tool::<EffectInput, String, _>("effect", "1", true, move |_, input| {
                telemetry(&effect_directory, "effects");
                Ok(input.text)
            })
            .unwrap();
        let first_directory = directory.to_path_buf();
        let decision_kind = kind.to_owned();
        registry
            .processors_mut()
            .register_output_step("review", "1", json!({}), move |_, response, _| {
                telemetry(&first_directory, "review-count");
                let decision_kind = decision_kind.clone();
                async move {
                    match decision_kind.as_str() {
                        "abort" => Ok(OutputStepDecision::Abort),
                        "error" => Err(ruza::Error::Internal(REJECTED_ARGUMENT.into())),
                        "budget" => Ok(OutputStepDecision::Retry {
                            feedback: FEEDBACK.into(),
                        }),
                        "retry" if response.text.contains(REJECTED_TEXT) => {
                            Ok(OutputStepDecision::Retry {
                                feedback: FEEDBACK.into(),
                            })
                        }
                        _ => Ok(OutputStepDecision::Accept),
                    }
                }
            })
            .unwrap();
        let second_directory = directory.to_path_buf();
        registry
            .processors_mut()
            .register_output_step("second", "1", json!({}), move |_, _, _| {
                telemetry(&second_directory, "second-count");
                let directory = second_directory.clone();
                async move {
                    if hold_second {
                        fs::write(directory.join("second-started"), "uncommitted-handler").unwrap();
                        std::future::pending::<()>().await;
                    }
                    Ok(OutputStepDecision::Accept)
                }
            })
            .unwrap();
        let mut refs = vec![ProcessorRef::new("review", "1", json!({}))];
        if kind == "processors" {
            refs.push(ProcessorRef::new("second", "1", json!({})));
        }
        let mut definition = guarded(model(base), refs);
        if kind == "budget" {
            definition.max_processor_retries = 0;
        }
        registry.register_agent(definition).unwrap();
        if nested {
            let sibling_directory = directory.to_path_buf();
            registry
                .register_tool::<Value, Value, _>("sibling", "1", false, move |_, input| {
                    telemetry(&sibling_directory, "sibling-effects");
                    Ok(input)
                })
                .unwrap();
            registry
                .register_workflow(Workflow::new(
                    "nested",
                    "1",
                    WorkflowNode::Parallel {
                        id: "parallel".into(),
                        max_concurrency: 1,
                        branches: vec![
                            WorkflowNode::Agent {
                                id: "guarded".into(),
                                agent_id: "guarded".into(),
                                version: "1".into(),
                            },
                            WorkflowNode::tool("sibling", "sibling"),
                        ],
                    },
                ))
                .unwrap();
        }
        registry
    }

    #[test]
    #[ignore = "standalone SDK process started by the recovery parent test"]
    fn worker() {
        let directory = std::path::PathBuf::from(std::env::var_os("GUARDRAIL_DIRECTORY").unwrap());
        let base = std::env::var("GUARDRAIL_MODEL_URL").unwrap();
        let kind = std::env::var("GUARDRAIL_KIND").unwrap();
        let nested = std::env::var("GUARDRAIL_NESTED").unwrap() == "1";
        let hold = std::env::var("GUARDRAIL_HOLD_SECOND").unwrap() == "1";
        tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(async {
            let runtime = Runtime::open(directory.join("db.sqlite"),registry(&directory,&base,&kind,nested,hold)).await.unwrap();
            let request_path = directory.join("request.json");
            let request: StartRun = if request_path.exists() { serde_json::from_value(read(&request_path)).unwrap() } else {
                let thread = runtime.create_thread(None,None).await.unwrap();
                let target = if nested { Target::new(TargetKind::Workflow,"nested") } else { Target::new(TargetKind::Agent,"guarded") };
                let request = StartRun::new("guardrail-recovery",thread.id,target,json!("explicit input"));
                save(&request_path,&request);
                request
            };
            let run = runtime.start(request).await.unwrap();
            loop {
                let run = runtime.get_run(&run.id).await.unwrap();
                if directory.join("approve").exists() && !run.pending_approvals.is_empty() {
                    fs::remove_file(directory.join("approve")).unwrap();
                    for approval in &run.pending_approvals { runtime.approve_tool_call(&run.id,&approval.call_id).await.unwrap(); }
                }
                if directory.join("cancel").exists() {
                    fs::remove_file(directory.join("cancel")).unwrap();
                    let result = runtime.cancel(&run.id).await;
                    save(&directory.join("cancel-result"),&json!({"completed":true,"ok":result.is_ok()}));
                }
                save(&directory.join("state.json"),&json!({"run":run,"events":runtime.events(&run.id,0,1000).await.unwrap().events,"messages":runtime.messages(&run.thread_id).await.unwrap(),"trace":runtime.trace(&run.id).await.unwrap()}));
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
    }

    struct Process(Child);
    impl Process {
        fn kill(&mut self) {
            self.0.kill().unwrap();
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(self.0.wait().unwrap().signal(), Some(9));
        }
    }
    impl Drop for Process {
        fn drop(&mut self) {
            if self.0.try_wait().unwrap().is_none() {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
    }

    fn spawn(
        directory: &Path,
        base: &str,
        kind: &str,
        nested: bool,
        phase: Option<&str>,
        hold: bool,
    ) -> Process {
        for name in [
            "ready",
            "release",
            "state.json",
            "second-started",
            "approve",
            "cancel",
            "cancel-result",
        ] {
            let _ = fs::remove_file(directory.join(name));
        }
        let log = fs::File::create(directory.join("worker.log")).unwrap();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "recovery::worker", "--ignored", "--nocapture"])
            .env("GUARDRAIL_DIRECTORY", directory)
            .env("GUARDRAIL_MODEL_URL", base)
            .env("GUARDRAIL_KIND", kind)
            .env("GUARDRAIL_NESTED", if nested { "1" } else { "0" })
            .env("GUARDRAIL_HOLD_SECOND", if hold { "1" } else { "0" })
            .env_remove("RUZA_TEST_COMMIT_BARRIER")
            .env_remove("RUZA_TEST_GUARDRAIL_PHASE")
            .env_remove("RUZA_TEST_GUARDRAIL_BARRIER")
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log));
        if let Some(phase) = phase {
            command
                .env("RUZA_TEST_GUARDRAIL_BARRIER", directory)
                .env("RUZA_TEST_GUARDRAIL_PHASE", phase);
        }
        Process(command.spawn().unwrap())
    }

    async fn file(directory: &Path, name: &str) {
        let path = directory.join(name);
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                // The fault-injection hook writes its marker directly, so existence can precede
                // the complete JSON payload.
                let published = if name == "ready" {
                    fs::read(&path)
                        .is_ok_and(|bytes| serde_json::from_slice::<Value>(&bytes).is_ok())
                } else {
                    path.exists()
                };
                if published {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "timed out waiting for {name}: {}",
                fs::read_to_string(directory.join("worker.log")).unwrap_or_default()
            )
        });
    }

    async fn state(directory: &Path, status: &str) -> Value {
        let result = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if directory.join("state.json").exists() {
                    let state = read(&directory.join("state.json"));
                    if state["run"]["status"] == status {
                        return state;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        result.unwrap_or_else(|_| {
            panic!(
                "did not reach {status}: {}; {}",
                fs::read_to_string(directory.join("state.json")).unwrap_or_default(),
                fs::read_to_string(directory.join("worker.log")).unwrap_or_default()
            )
        })
    }

    fn finishes(state: &Value) -> usize {
        state["events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|event| event["type"] == "step-finish")
            .count()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn durable_candidate_before_first_guard_survives_sigkill() {
        let fixture = ModelFixture::start(vec![sse("accepted final", None, false)]).await;
        let directory = tempfile::tempdir().unwrap();
        let mut first = spawn(
            directory.path(),
            &fixture.base,
            "accept",
            false,
            Some("candidate"),
            false,
        );
        file(directory.path(), "ready").await;
        assert_eq!(count(directory.path(), "review-count"), 0);
        first.kill();
        let _second = spawn(
            directory.path(),
            &fixture.base,
            "accept",
            false,
            None,
            false,
        );
        let done = state(directory.path(), "success").await;
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        assert_eq!(count(directory.path(), "review-count"), 1);
        assert_eq!(finishes(&done), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn committed_processor_cursor_survives_two_sigkills_without_repeating_model_or_first_guard()
     {
        let fixture = ModelFixture::start(vec![sse("accepted final", None, false)]).await;
        let directory = tempfile::tempdir().unwrap();
        let mut first = spawn(
            directory.path(),
            &fixture.base,
            "processors",
            false,
            Some("processor_accept"),
            false,
        );
        file(directory.path(), "ready").await;
        assert_eq!(
            read(&directory.path().join("ready"))["phase"],
            "processor_accept"
        );
        assert_eq!(count(directory.path(), "review-count"), 1);
        assert_eq!(count(directory.path(), "second-count"), 0);
        first.kill();
        let mut second = spawn(
            directory.path(),
            &fixture.base,
            "processors",
            false,
            None,
            true,
        );
        file(directory.path(), "second-started").await;
        assert_eq!(count(directory.path(), "review-count"), 1);
        second.kill();
        let _third = spawn(
            directory.path(),
            &fixture.base,
            "processors",
            false,
            None,
            false,
        );
        let done = state(directory.path(), "success").await;
        assert_eq!(count(directory.path(), "review-count"), 1);
        assert_eq!(
            count(directory.path(), "second-count"),
            2,
            "uncommitted second guard allows recomputation"
        );
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        assert_eq!(finishes(&done), 1);
        assert_no_rejected(&done);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn committed_retry_sigkill_keeps_feedback_and_usage_once() {
        let fixture = ModelFixture::start(vec![
            sse(
                REJECTED_TEXT,
                Some(("rejected-call", json!({"text":REJECTED_ARGUMENT}))),
                true,
            ),
            sse("accepted final", None, false),
        ])
        .await;
        let directory = tempfile::tempdir().unwrap();
        let mut first = spawn(
            directory.path(),
            &fixture.base,
            "retry",
            false,
            Some("retry"),
            false,
        );
        file(directory.path(), "ready").await;
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        assert_eq!(count(directory.path(), "review-count"), 1);
        first.kill();
        let _second = spawn(directory.path(), &fixture.base, "retry", false, None, false);
        let done = state(directory.path(), "success").await;
        assert_eq!(count(directory.path(), "review-count"), 2);
        let requests = fixture.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].to_string().matches(FEEDBACK).count(), 1);
        for marker in [
            REJECTED_TEXT,
            REJECTED_ARGUMENT,
            REJECTED_REASONING,
            "private-rejected-signature",
        ] {
            assert!(!requests[1].to_string().contains(marker));
        }
        assert_eq!(finishes(&done), 2);
        assert_no_rejected(&done);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn committed_accept_sigkill_does_not_repeat_guard_or_tool_effect() {
        let fixture = ModelFixture::start(vec![
            sse(
                "accepted tool",
                Some(("accepted-call", json!({"text":"safe"}))),
                false,
            ),
            sse("accepted final", None, false),
        ])
        .await;
        let directory = tempfile::tempdir().unwrap();
        let mut first = spawn(
            directory.path(),
            &fixture.base,
            "accept",
            false,
            Some("accept"),
            false,
        );
        file(directory.path(), "ready").await;
        assert_eq!(count(directory.path(), "review-count"), 1);
        assert_eq!(count(directory.path(), "effects"), 0);
        first.kill();
        let _second = spawn(
            directory.path(),
            &fixture.base,
            "accept",
            false,
            None,
            false,
        );
        state(directory.path(), "suspended").await;
        assert_eq!(count(directory.path(), "review-count"), 1);
        fs::write(directory.path().join("approve"), "approve").unwrap();
        let done = state(directory.path(), "success").await;
        assert_eq!(count(directory.path(), "review-count"), 2);
        assert_eq!(count(directory.path(), "effects"), 1);
        assert_eq!(fixture.requests.lock().unwrap().len(), 2);
        assert_eq!(finishes(&done), 2);
        assert_no_rejected(&done);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancel_usage_survives_sigkill_after_api_or_stop_intent_recovery_fixture() {
        for inject_intent in [false, true] {
            let fixture = ModelFixture::start(vec![sse(
                REJECTED_TEXT,
                Some(("private-call", json!({"text":REJECTED_ARGUMENT}))),
                true,
            )])
            .await;
            let directory = tempfile::tempdir().unwrap();
            let mut first = spawn(
                directory.path(),
                &fixture.base,
                "accept",
                false,
                Some("candidate"),
                false,
            );
            file(directory.path(), "ready").await;
            let run_id = read(&directory.path().join("ready"))["run_id"]
                .as_str()
                .unwrap()
                .to_owned();
            assert_eq!(count(directory.path(), "review-count"), 0);
            let pool = sqlx::SqlitePool::connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(directory.path().join("db.sqlite")),
            )
            .await
            .unwrap();
            if inject_intent {
                // Recovery fixture: build an old state that only has a committed StopIntent; this does not claim Cancel's transaction can be split.
                let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
                sqlx::query("INSERT INTO run_controls(run_id,stop_kind,error,requested_at) VALUES (?,?,NULL,?)")
                    .bind(&run_id).bind(serde_json::to_string(&ruza::StopKind::Canceled).unwrap())
                    .bind(chrono::Utc::now().to_rfc3339()).execute(&mut *tx).await.unwrap();
                tx.commit().await.unwrap();
                let recorded: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE run_id=? AND json_extract(data,'$.type')='step-finish'").bind(&run_id).fetch_one(&pool).await.unwrap();
                assert_eq!(
                    recorded, 0,
                    "recovery fixture must not have recorded candidate usage yet"
                );
            } else {
                fs::write(
                    directory.path().join("cancel"),
                    "api-cancel-known-candidate",
                )
                .unwrap();
                file(directory.path(), "cancel-result").await;
                assert_eq!(read(&directory.path().join("cancel-result"))["ok"], true);
                let recorded: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE run_id=? AND json_extract(data,'$.type')='step-finish'").bind(&run_id).fetch_one(&pool).await.unwrap();
                assert_eq!(
                    recorded, 1,
                    "known candidate usage should be atomically recorded when cancel returns"
                );
            }
            let intents: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM run_controls WHERE run_id=?")
                    .bind(&run_id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(intents, 1);
            pool.close().await;
            first.kill();
            let mut second = spawn(
                directory.path(),
                &fixture.base,
                "accept",
                false,
                None,
                false,
            );
            let stopped = state(directory.path(), "canceled").await;
            assert_known_candidate_usage(&stopped["events"], 1);
            assert_no_rejected(&stopped);
            assert_eq!(count(directory.path(), "review-count"), 0);
            assert_eq!(count(directory.path(), "effects"), 0);
            second.kill();
            let _third = spawn(
                directory.path(),
                &fixture.base,
                "accept",
                false,
                None,
                false,
            );
            let reopened = state(directory.path(), "canceled").await;
            assert_known_candidate_usage(&reopened["events"], 1);
            assert_eq!(reopened["events"], stopped["events"]);
            assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn committed_termination_survives_sigkill_for_root_and_serial_parallel_without_sibling_dispatch()
     {
        for nested in [false, true] {
            for (kind, expected) in [
                ("abort", "tripwire"),
                ("budget", "tripwire"),
                ("error", "failed"),
            ] {
                let fixture = ModelFixture::start(vec![sse(
                    REJECTED_TEXT,
                    Some(("rejected-call", json!({"text":REJECTED_ARGUMENT}))),
                    true,
                )])
                .await;
                let directory = tempfile::tempdir().unwrap();
                let mut first = spawn(
                    directory.path(),
                    &fixture.base,
                    kind,
                    nested,
                    Some("terminated"),
                    false,
                );
                file(directory.path(), "ready").await;
                assert_eq!(count(directory.path(), "review-count"), 1);
                fs::write(
                    directory.path().join("cancel"),
                    "cancel-after-committed-termination",
                )
                .unwrap();
                file(directory.path(), "cancel-result").await;
                assert_eq!(count(directory.path(), "sibling-effects"), 0);
                first.kill();
                let _second = spawn(directory.path(), &fixture.base, kind, nested, None, false);
                let done = state(directory.path(), expected).await;
                assert_eq!(count(directory.path(), "review-count"), 1);
                assert_eq!(count(directory.path(), "effects"), 0);
                assert_eq!(count(directory.path(), "sibling-effects"), 0);
                assert_eq!(fixture.requests.lock().unwrap().len(), 1);
                assert_eq!(finishes(&done), 1);
                assert_no_rejected(&done);
            }
        }
    }
}
