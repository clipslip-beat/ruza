#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::eval::{
    CaseStatus, DatasetItem, Experiment, ExperimentSpec, ExperimentStatus, Scorer, ScorerKind,
};
use ruza::{DefinitionKind, DefinitionRef, Registry, Runtime, Workflow, WorkflowNode};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Deserialize, JsonSchema)]
struct Input {
    text: String,
}
#[derive(Serialize, JsonSchema)]
struct Output {
    text: String,
}
fn registry(approval: bool) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Input, Output, _>("echo", "1", approval, |_, input| {
            Ok(Output { text: input.text })
        })
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "echo".into(),
            version: "1".into(),
            root: WorkflowNode::Sequence {
                id: "sequence".into(),
                steps: vec![WorkflowNode::tool("step", "echo")],
            },
        })
        .unwrap();
    registry
}
fn scorer() -> Scorer {
    Scorer {
        id: "exact".into(),
        version: "1".into(),
        kind: ScorerKind::Exact,
    }
}
async fn wait(runtime: &Runtime, id: &str) -> Experiment {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let experiment = runtime.get_experiment(id).await.unwrap();
            if experiment.status != ExperimentStatus::Running {
                break experiment;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
#[tokio::test]
async fn datasets_experiments_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("eval.sqlite");
    let runtime = Runtime::open(&path, registry(false)).await.unwrap();
    let v1 = runtime
        .save_dataset_version(
            "examples",
            vec![
                DatasetItem {
                    id: "one".into(),
                    input: json!({"text":"hello"}),
                    expected: json!({"text":"hello"}),
                },
                DatasetItem {
                    id: "bad".into(),
                    input: json!({"wrong": true}),
                    expected: json!(null),
                },
            ],
        )
        .await
        .unwrap();
    let v2 = runtime
        .save_dataset_version(
            "examples",
            vec![DatasetItem {
                id: "new".into(),
                input: json!({"text":"new"}),
                expected: json!({"text":"new"}),
            }],
        )
        .await
        .unwrap();
    assert_eq!(v2.reference.version, 2);
    assert_eq!(
        runtime.get_dataset_version(&v1.reference).await.unwrap(),
        v1
    );
    let spec = ExperimentSpec {
        request_id: "first".into(),
        dataset: v1.reference.clone(),
        target: DefinitionRef {
            kind: DefinitionKind::Workflow,
            id: "echo".into(),
            version: "1".into(),
        },
        scorers: vec![
            scorer(),
            Scorer {
                id: "schema".into(),
                version: "1".into(),
                kind: ScorerKind::Schema {
                    schema: json!({"type":"object", "required":["text"]}),
                },
            },
        ],
    };
    let first = runtime.start_experiment(spec.clone()).await.unwrap();
    assert_eq!(
        runtime.start_experiment(spec.clone()).await.unwrap().id,
        first.id
    );
    let first = wait(&runtime, &first.id).await;
    assert_eq!(first.cases[0].status, CaseStatus::Completed);
    assert_eq!(first.cases[0].scores[0].value, 1.0);
    assert_eq!(first.cases[0].scores[1].value, 1.0);
    assert_eq!(first.cases[1].status, CaseStatus::Failed);
    assert_ne!(first.cases[0].thread_id, first.cases[1].thread_id);
    let mut second_spec = spec;
    second_spec.request_id = "second".into();
    let second = runtime.start_experiment(second_spec).await.unwrap();
    let second = wait(&runtime, &second.id).await;
    assert_eq!(
        runtime
            .compare_experiments(&first.id, &second.id)
            .await
            .unwrap()
            .len(),
        2
    );
    runtime
        .shutdown(std::time::Duration::from_secs(5))
        .await
        .unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(&path, registry(false)).await.unwrap();
    assert_eq!(runtime.get_experiment(&first.id).await.unwrap(), first);
}
#[tokio::test]
async fn approval_is_never_automatically_granted() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("eval.sqlite"), registry(true))
        .await
        .unwrap();
    let dataset = runtime
        .save_dataset_version(
            "approval",
            vec![DatasetItem {
                id: "one".into(),
                input: json!({"text":"x"}),
                expected: json!(null),
            }],
        )
        .await
        .unwrap();
    let result = runtime
        .start_experiment(ExperimentSpec {
            request_id: "blocked".into(),
            dataset: dataset.reference,
            target: DefinitionRef {
                kind: DefinitionKind::Workflow,
                id: "echo".into(),
                version: "1".into(),
            },
            scorers: vec![scorer()],
        })
        .await;
    assert!(result.is_err());
    assert!(runtime.list_runs(None).await.unwrap().is_empty());
}

#[tokio::test]
async fn cancellation_preserves_unknown_effect_and_stops_remaining_cases() {
    let dir = tempfile::tempdir().unwrap();
    let entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let mut registry = Registry::new();
    let signal = entered.clone();
    registry
        .register_async_tool::<Input, Output, _, _>("slow", "1", false, move |ctx, input| {
            let signal = signal.clone();
            async move {
                signal.notify_one();
                ctx.cancelled().await;
                Ok(Output { text: input.text })
            }
        })
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "slow".into(),
            version: "1".into(),
            root: WorkflowNode::tool("step", "slow"),
        })
        .unwrap();
    let runtime = Runtime::open(dir.path().join("cancel.sqlite"), registry)
        .await
        .unwrap();
    let dataset = runtime
        .save_dataset_version(
            "cancel",
            vec![
                DatasetItem {
                    id: "one".into(),
                    input: json!({"text":"one"}),
                    expected: json!(null),
                },
                DatasetItem {
                    id: "two".into(),
                    input: json!({"text":"two"}),
                    expected: json!(null),
                },
            ],
        )
        .await
        .unwrap();
    let experiment = runtime
        .start_experiment(ExperimentSpec {
            request_id: "cancel".into(),
            dataset: dataset.reference,
            target: DefinitionRef {
                kind: DefinitionKind::Workflow,
                id: "slow".into(),
                version: "1".into(),
            },
            scorers: vec![scorer()],
        })
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    runtime.cancel_experiment(&experiment.id).await.unwrap();
    let experiment = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let current = runtime.get_experiment(&experiment.id).await.unwrap();
            if current.cases[0].status == CaseStatus::OutcomeUnknown {
                break current;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(experiment.status, ExperimentStatus::Cancelled);
    assert_eq!(experiment.cases[1].status, CaseStatus::Cancelled);
    assert!(experiment.cases[1].run_id.is_none());
    assert!(experiment.cases[0].scores.is_empty());
    runtime
        .shutdown(std::time::Duration::from_secs(5))
        .await
        .unwrap();
}

#[tokio::test]
async fn interactive_wait_is_rejected_before_any_run_is_created() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "interactive".into(),
            version: "1".into(),
            root: WorkflowNode::sequence(
                "root",
                vec![WorkflowNode::wait_input::<String>(
                    "input",
                    "please enter input",
                )],
            ),
        })
        .unwrap();
    let runtime = Runtime::open(dir.path().join("wait.sqlite"), registry)
        .await
        .unwrap();
    let dataset = runtime
        .save_dataset_version(
            "waiting",
            vec![DatasetItem {
                id: "case".into(),
                input: json!("input"),
                expected: json!("output"),
            }],
        )
        .await
        .unwrap();
    let result = runtime
        .start_experiment(ExperimentSpec {
            request_id: "wait-case".into(),
            dataset: dataset.reference,
            target: DefinitionRef {
                kind: DefinitionKind::Workflow,
                id: "interactive".into(),
                version: "1".into(),
            },
            scorers: vec![scorer()],
        })
        .await;
    assert!(matches!(result, Err(ruza::Error::Conflict(_))));
    assert!(runtime.list_runs(None).await.unwrap().is_empty());
    assert!(runtime.list_experiments().await.unwrap().is_empty());
}

#[tokio::test]
async fn completed_null_output_is_scored() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<String, (), _>("null", "1", false, |_, _| Ok(()))
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "null".into(),
            version: "1".into(),
            root: WorkflowNode::tool("step", "null"),
        })
        .unwrap();
    let runtime = Runtime::open(dir.path().join("null.sqlite"), registry)
        .await
        .unwrap();
    let dataset = runtime
        .save_dataset_version(
            "null",
            vec![DatasetItem {
                id: "one".into(),
                input: json!("input"),
                expected: json!(null),
            }],
        )
        .await
        .unwrap();
    let experiment = runtime
        .start_experiment(ExperimentSpec {
            request_id: "null".into(),
            dataset: dataset.reference,
            target: DefinitionRef {
                kind: DefinitionKind::Workflow,
                id: "null".into(),
                version: "1".into(),
            },
            scorers: vec![
                scorer(),
                Scorer {
                    id: "null-schema".into(),
                    version: "1".into(),
                    kind: ScorerKind::Schema {
                        schema: json!({"type":"null"}),
                    },
                },
            ],
        })
        .await
        .unwrap();
    let result = wait(&runtime, &experiment.id).await;
    assert_eq!(result.cases[0].status, CaseStatus::Completed);
    assert_eq!(result.cases[0].scores.len(), 2);
    assert!(
        result.cases[0]
            .scores
            .iter()
            .all(|score| score.value == 1.0)
    );
}

#[tokio::test]
async fn published_agent_with_approval_is_rejected_before_execution() {
    use ruza::{AgentConfig, AgentModel, ModelRef};
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("protected", "1", true, |_, input| Ok(input))
        .unwrap();
    let model_ref = ModelRef {
        id: "test".into(),
        version: "1".into(),
    };
    registry
        .register_model_source(
            model_ref.clone(),
            "test",
            AgentModel::router_with_key("openai/unused", "unused"),
        )
        .unwrap();
    let runtime = Runtime::open(dir.path().join("published.sqlite"), registry)
        .await
        .unwrap();
    runtime
        .save_agent_draft(
            "published",
            0,
            AgentConfig {
                model_ref,
                instructions: "test".into(),
                tool_refs: vec![DefinitionRef {
                    kind: DefinitionKind::Tool,
                    id: "protected".into(),
                    version: "1".into(),
                }],
                delegates: Vec::new(),
                max_steps: 3,
                model_settings: ruza::ModelSettings {
                    max_output_tokens: 100,
                    timeout: ruza::ModelTimeoutSettings { step_ms: 1000 },
                    temperature: None,
                    top_p: None,
                    ..Default::default()
                },
                structured_output: None,
                ruza_max_output_retries: 0,
                max_processor_retries: 0,
                input_processors: vec![],
                output_processors: vec![],
                tool_result_processors: vec![],
                llm_response_processors: vec![],
                context_budget: None,
                response_cache: None,
            },
        )
        .await
        .unwrap();
    let target = runtime.publish_agent_config("published", 1).await.unwrap();
    let dataset = runtime
        .save_dataset_version(
            "published",
            vec![DatasetItem {
                id: "one".into(),
                input: json!("input"),
                expected: json!(null),
            }],
        )
        .await
        .unwrap();
    let result = runtime
        .start_experiment(ExperimentSpec {
            request_id: "published".into(),
            dataset: dataset.reference,
            target,
            scorers: vec![scorer()],
        })
        .await;
    assert!(matches!(result, Err(ruza::Error::Conflict(_))));
    assert!(runtime.list_runs(None).await.unwrap().is_empty());
    assert!(runtime.list_experiments().await.unwrap().is_empty());
}

#[tokio::test]
async fn custom_scorers_are_versioned_and_isolate_errors() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("custom.sqlite");
    let mut custom_registry = registry(false);
    custom_registry
        .register_custom_scorer("length", "1", |sample| {
            let multiplier = sample.config["multiplier"]
                .as_f64()
                .ok_or_else(|| ruza::Error::Invalid("missing multiplier".into()))?;
            Ok(sample.output["text"].as_str().unwrap_or_default().len() as f64 * multiplier)
        })
        .unwrap();
    assert!(matches!(
        custom_registry.register_custom_scorer("length", "1", |_| Ok(0.0)),
        Err(ruza::Error::Conflict(_))
    ));
    custom_registry
        .register_custom_scorer("length", "2", |_| Ok(f64::NAN))
        .unwrap();
    let runtime = Runtime::open(&path, custom_registry).await.unwrap();
    let dataset = runtime
        .save_dataset_version(
            "custom",
            vec![DatasetItem {
                id: "one".into(),
                input: json!({"text":"abc"}),
                expected: json!({"text":"abc"}),
            }],
        )
        .await
        .unwrap();
    let spec = ExperimentSpec {
        request_id: "custom".into(),
        dataset: dataset.reference,
        target: DefinitionRef {
            kind: DefinitionKind::Workflow,
            id: "echo".into(),
            version: "1".into(),
        },
        scorers: vec![
            Scorer {
                id: "length".into(),
                version: "1".into(),
                kind: ScorerKind::Custom {
                    config: json!({"multiplier":2}),
                },
            },
            Scorer {
                id: "invalid".into(),
                version: "1".into(),
                kind: ScorerKind::Exact,
            },
        ],
    };
    let mut missing = spec.clone();
    missing.request_id = "missing".into();
    missing.scorers[0].version = "missing".into();
    assert!(matches!(
        runtime.start_experiment(missing).await,
        Err(ruza::Error::Conflict(_))
    ));
    let experiment = runtime.start_experiment(spec.clone()).await.unwrap();
    let result = wait(&runtime, &experiment.id).await;
    assert_eq!(result.cases[0].scores[0].value, 6.0);
    assert_eq!(result.cases[0].scores[1].value, 1.0);
    assert!(result.cases[0].scorer_errors.is_empty());
    let mut invalid = spec;
    invalid.request_id = "nan".into();
    invalid.scorers[0].version = "2".into();
    let invalid = runtime.start_experiment(invalid).await.unwrap();
    let invalid = wait(&runtime, &invalid.id).await;
    assert_eq!(invalid.cases[0].scores.len(), 1);
    assert_eq!(invalid.cases[0].scores[0].value, 1.0);
    assert_eq!(invalid.cases[0].scorer_errors.len(), 1);
    assert_eq!(invalid.cases[0].scorer_errors[0].scorer_version, "2");
    runtime
        .shutdown(std::time::Duration::from_secs(5))
        .await
        .unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(&path, registry(false)).await.unwrap();
    assert_eq!(runtime.get_experiment(&result.id).await.unwrap(), result);
}

#[tokio::test]
async fn recovery_with_missing_custom_scorer_keeps_completed_target_and_other_scores() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scorer-recovery.sqlite");
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let build_registry = |register_scorer: bool| {
        let mut registry = Registry::new();
        let calls = calls.clone();
        registry
            .register_tool::<Input, Output, _>("echo", "1", false, move |_, input| {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(Output { text: input.text })
            })
            .unwrap();
        registry
            .register_workflow(Workflow {
                state: None,
                id: "echo".into(),
                version: "1".into(),
                root: WorkflowNode::tool("step", "echo"),
            })
            .unwrap();
        if register_scorer {
            registry
                .register_custom_scorer("custom", "1", |_| Ok(0.5))
                .unwrap();
        }
        registry
    };
    let runtime = Runtime::open(&path, build_registry(true)).await.unwrap();
    let dataset = runtime
        .save_dataset_version(
            "recovery",
            vec![DatasetItem {
                id: "one".into(),
                input: json!({"text":"x"}),
                expected: json!({"text":"x"}),
            }],
        )
        .await
        .unwrap();
    let experiment = runtime
        .start_experiment(ExperimentSpec {
            request_id: "recover-custom".into(),
            dataset: dataset.reference,
            target: DefinitionRef {
                kind: DefinitionKind::Workflow,
                id: "echo".into(),
                version: "1".into(),
            },
            scorers: vec![
                scorer(),
                Scorer {
                    id: "custom".into(),
                    version: "1".into(),
                    kind: ScorerKind::Custom {
                        config: json!(null),
                    },
                },
            ],
        })
        .await
        .unwrap();
    let finished = wait(&runtime, &experiment.id).await;
    let run_id = finished.cases[0].run_id.clone();
    runtime
        .shutdown(std::time::Duration::from_secs(5))
        .await
        .unwrap();
    drop(runtime);
    // Simulates the persisted state where the target result is committed but the case score is not.
    let options = sqlx::sqlite::SqliteConnectOptions::new().filename(&path);
    let pool = sqlx::SqlitePool::connect_with(options).await.unwrap();
    sqlx::query("UPDATE eval_experiments SET data=json_set(data,'$.status','running') WHERE id=?")
        .bind(&experiment.id)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE eval_cases SET data=json_set(data,'$.status','running','$.scores',json('[]'),'$.scorer_errors',json('[]')) WHERE experiment_id=?").bind(&experiment.id).execute(&pool).await.unwrap();
    pool.close().await;
    let runtime = Runtime::open(&path, build_registry(false)).await.unwrap();
    let recovered = wait(&runtime, &experiment.id).await;
    assert_eq!(recovered.cases[0].run_id, run_id);
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(recovered.cases[0].scores.len(), 1);
    assert_eq!(recovered.cases[0].scores[0].scorer_id, "exact");
    assert_eq!(recovered.cases[0].scorer_errors[0].scorer_id, "custom");
    assert!(
        recovered.cases[0].scorer_errors[0]
            .error
            .message
            .contains("unavailable")
    );
}

fn judge_registry(text: &str, schema: Option<serde_json::Value>, approval: bool) -> Registry {
    use ruza::ScriptedTurn;
    let mut registry = registry(false);
    let turn = ScriptedTurn::text(text);
    let mut judge = ruza::AgentDefinition::new(
        "judge",
        "1",
        ruza::AgentModel::Scripted { turns: vec![turn] },
    );
    judge.instructions = "output score object only".into();
    judge.structured_output = schema.map(ruza::StructuredOutput::new);
    if approval {
        registry
            .register_tool::<String, String, _>("judge-protected", "1", true, |_, input| Ok(input))
            .unwrap();
        judge.tools.push("judge-protected".into());
    }
    registry.register_agent(judge).unwrap();
    registry
}

async fn judge_spec(runtime: &Runtime, request_id: &str) -> ExperimentSpec {
    let dataset = runtime
        .save_dataset_version(
            request_id,
            vec![DatasetItem {
                id: "one".into(),
                input: json!({"text":"x"}),
                expected: json!({"text":"x"}),
            }],
        )
        .await
        .unwrap();
    ExperimentSpec {
        request_id: request_id.into(),
        dataset: dataset.reference,
        target: DefinitionRef {
            kind: DefinitionKind::Workflow,
            id: "echo".into(),
            version: "1".into(),
        },
        scorers: vec![
            scorer(),
            Scorer {
                id: "judge".into(),
                version: "1".into(),
                kind: ScorerKind::Judge {
                    agent: DefinitionRef {
                        kind: DefinitionKind::Agent,
                        id: "judge".into(),
                        version: "1".into(),
                    },
                    rubric: "check output".into(),
                },
            },
        ],
    }
}

#[tokio::test]
async fn judge_result_is_persisted_and_both_runs_are_reused_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("judge.sqlite");
    let runtime = Runtime::open(
        &path,
        judge_registry(r#"{"value":0.75,"reason":"correct"}"#, None, false),
    )
    .await
    .unwrap();
    let experiment = runtime
        .start_experiment(judge_spec(&runtime, "judge-run").await)
        .await
        .unwrap();
    let result = wait(&runtime, &experiment.id).await;
    assert_eq!(result.cases[0].scores.len(), 2);
    assert_eq!(result.cases[0].scores[1].value, 0.75);
    assert_eq!(result.cases[0].scores[1].reason.as_deref(), Some("correct"));
    assert_eq!(
        result.cases[0].scores[1].judge_run_id,
        result.cases[0].judge_runs[0].run_id
    );
    assert_ne!(
        result.cases[0].thread_id,
        result.cases[0].judge_runs[0].thread_id
    );
    assert_eq!(runtime.list_runs(None).await.unwrap().len(), 2);
    runtime
        .shutdown(std::time::Duration::from_secs(5))
        .await
        .unwrap();
    drop(runtime);
    let pool =
        sqlx::SqlitePool::connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(&path))
            .await
            .unwrap();
    sqlx::query("UPDATE eval_experiments SET data=json_set(data,'$.status','running') WHERE id=?")
        .bind(&experiment.id)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE eval_cases SET data=json_set(data,'$.status','running','$.scores',json('[]'),'$.scorer_errors',json('[]')) WHERE experiment_id=?").bind(&experiment.id).execute(&pool).await.unwrap();
    pool.close().await;
    let runtime = Runtime::open(
        &path,
        judge_registry(r#"{"value":0.75,"reason":"correct"}"#, None, false),
    )
    .await
    .unwrap();
    let recovered = wait(&runtime, &experiment.id).await;
    assert_eq!(recovered.cases[0].run_id, result.cases[0].run_id);
    assert_eq!(
        recovered.cases[0].judge_runs[0].run_id,
        result.cases[0].judge_runs[0].run_id
    );
    assert_eq!(recovered.cases[0].scores[1].value, 0.75);
    assert_eq!(runtime.list_runs(None).await.unwrap().len(), 2);
}

#[tokio::test]
async fn judge_invalid_output_does_not_replace_other_score_with_zero() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(
        dir.path().join("invalid.sqlite"),
        judge_registry("not-json", None, false),
    )
    .await
    .unwrap();
    let experiment = runtime
        .start_experiment(judge_spec(&runtime, "invalid-judge").await)
        .await
        .unwrap();
    let result = wait(&runtime, &experiment.id).await;
    assert_eq!(result.cases[0].scores.len(), 1);
    assert_eq!(result.cases[0].scores[0].scorer_id, "exact");
    assert_eq!(result.cases[0].scorer_errors.len(), 1);
    assert_eq!(result.cases[0].scorer_errors[0].scorer_id, "judge");
}

#[tokio::test]
async fn interactive_judge_is_rejected_before_target_runs() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(
        dir.path().join("approval-judge.sqlite"),
        judge_registry("{}", None, true),
    )
    .await
    .unwrap();
    let result = runtime
        .start_experiment(judge_spec(&runtime, "approval-judge").await)
        .await;
    assert!(matches!(result, Err(ruza::Error::Conflict(_))));
    assert!(runtime.list_runs(None).await.unwrap().is_empty());
}

#[tokio::test]
async fn judge_structured_object_is_scored() {
    let dir = tempfile::tempdir().unwrap();
    let schema = json!({"type":"object","properties":{"value":{"type":"number"},"reason":{"type":"string"}},"required":["value","reason"]});
    let runtime = Runtime::open(
        dir.path().join("structured.sqlite"),
        judge_registry(r#"{"value":0.4,"reason":"matches"}"#, Some(schema), false),
    )
    .await
    .unwrap();
    let experiment = runtime
        .start_experiment(judge_spec(&runtime, "structured-judge").await)
        .await
        .unwrap();
    let result = wait(&runtime, &experiment.id).await;
    assert_eq!(result.cases[0].scores[1].value, 0.4);
    assert_eq!(result.cases[0].scores[1].reason.as_deref(), Some("matches"));
}

#[tokio::test]
async fn cancelled_judge_unknown_remains_visible_after_reopen() {
    use ruza::ScriptedTurn;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cancel-judge.sqlite");
    let entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let build = || {
        let mut registry = registry(false);
        let signal = entered.clone();
        registry
            // The model client only accepts object-shaped tool arguments; scalar arguments are treated as malformed and never executed.
            .register_async_tool::<Input, Output, _, _>(
                "judge-tool",
                "1",
                false,
                move |ctx, input| {
                    let signal = signal.clone();
                    async move {
                        signal.notify_one();
                        ctx.cancelled().await;
                        Ok(Output { text: input.text })
                    }
                },
            )
            .unwrap();
        let call = ScriptedTurn::tool_call("judge-call", "judge-tool", json!({"text":"input"}));
        let turn = call;
        let mut agent = ruza::AgentDefinition::new(
            "judge",
            "1",
            ruza::AgentModel::Scripted { turns: vec![turn] },
        );
        agent.tools.push("judge-tool".into());
        registry.register_agent(agent).unwrap();
        registry
    };
    let runtime = Runtime::open(&path, build()).await.unwrap();
    let experiment = runtime
        .start_experiment(judge_spec(&runtime, "cancel-judge").await)
        .await
        .unwrap();
    if tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .is_err()
    {
        panic!(
            "judge tool did not start: {:?}",
            runtime.get_experiment(&experiment.id).await.unwrap()
        );
    }
    let cancelled = runtime.cancel_experiment(&experiment.id).await.unwrap();
    assert_eq!(cancelled.status, ExperimentStatus::Cancelled);
    assert_eq!(cancelled.cases[0].status, CaseStatus::OutcomeUnknown);
    assert!(
        cancelled.cases[0]
            .scores
            .iter()
            .all(|score| score.scorer_id != "judge")
    );
    runtime
        .shutdown(std::time::Duration::from_secs(5))
        .await
        .unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(&path, build()).await.unwrap();
    let restored = runtime.get_experiment(&experiment.id).await.unwrap();
    assert_eq!(restored.cases[0].status, CaseStatus::OutcomeUnknown);
    assert!(restored.cases[0].judge_runs[0].run_id.is_some());
}
