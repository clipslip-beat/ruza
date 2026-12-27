//! Integration tests for built-in deterministic/trajectory/budget scorers, `ExperimentComparison::summary()`,
//! automatic `Registry::set_live_scoring` sampling on root Agent and Workflow completions, recursion guards
//! for Judge and `OutcomeUnknown` runs, and on-demand `Runtime::score_run_async`.

#[path = "support/workspace.rs"]
mod workspace_support;

use std::time::Duration;

use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Error, EventKind, Registry,
    RunStatus, Runtime, ScriptedTurn, StartRun, Target, TargetKind, Workflow, WorkflowNode,
    eval::{
        CaseStatus, DatasetItem, Experiment, ExperimentSpec, ExperimentStatus,
        LiveScoreEligibility, LiveScoreFilter, LiveScoreStatus, LiveScoringConfig, Scorer,
        ScorerKind, SimilarityMetric,
    },
};
use serde_json::{Value, json};

async fn wait_experiment(runtime: &Runtime, id: &str) -> Experiment {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let exp = runtime.get_experiment(id).await.unwrap();
            if exp.status != ExperimentStatus::Running {
                break exp;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn builtin_scorers_budget_not_scorable_and_experiment_comparison_summary() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scorers_and_summary.sqlite");

    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("step_fetch", "1", false, |_, _| {
            Ok(json!({"fetched": true}))
        })
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("step_verify", "1", false, |_, _| {
            Ok(json!({"verified": true}))
        })
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("json_producer", "1", false, |_, input| Ok(input))
        .unwrap();

    // Baseline agent calls only step_fetch and emits v1 text.
    registry
        .register_agent(
            AgentDefinition::new(
                "release_agent",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("c1", "step_fetch", json!({})),
                        ScriptedTurn::text("alpha release note v1"),
                    ],
                },
            )
            .with_tools(["step_fetch", "step_verify"]),
        )
        .unwrap();

    // Candidate agent calls step_fetch -> step_verify in order and emits v2 text.
    registry
        .register_agent(
            AgentDefinition::new(
                "release_agent",
                "2",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("c1", "step_fetch", json!({})),
                        ScriptedTurn::tool_call("c2", "step_verify", json!({})),
                        ScriptedTurn::text("  Deploy   Alpha Release v2 "),
                    ],
                },
            )
            .with_tools(["step_fetch", "step_verify"])
            .with_max_steps(4),
        )
        .unwrap();
    registry
        .set_current_definition(&DefinitionRef {
            kind: DefinitionKind::Agent,
            id: "release_agent".into(),
            version: "2".into(),
        })
        .unwrap();

    registry
        .register_workflow(Workflow::new(
            "json_flow",
            "1",
            WorkflowNode::tool("produce", "json_producer"),
        ))
        .unwrap();

    let runtime = Runtime::open(&path, registry).await.unwrap();

    // Part 1: Baseline vs Candidate Agent experiments exercising Regex, PatternMatch,
    // Similarity (Levenshtein, TokenJaccard, JaroWinkler), ToolTrajectory, Budget, and summary().
    let text_ds = runtime
        .save_dataset_version(
            "release-cases",
            vec![
                DatasetItem {
                    id: "case-deploy".into(),
                    input: json!("prepare deploy"),
                    expected: json!("deploy alpha release v2"),
                },
                DatasetItem {
                    id: "case-legacy".into(),
                    input: json!("legacy note"),
                    expected: json!("alpha release note v1"),
                },
            ],
        )
        .await
        .unwrap();

    let shared_scorers = vec![
        Scorer {
            id: "regex".into(),
            version: "1".into(),
            kind: ScorerKind::Regex {
                pattern: r"^\s*deploy\s+alpha\s+release\s+v\d+\s*$".into(),
                pointer: None,
                case_insensitive: true,
            },
        },
        Scorer {
            id: "pattern".into(),
            version: "1".into(),
            kind: ScorerKind::PatternMatch {
                terms: vec!["deploy".into(), "release".into()],
                match_all: true,
                case_insensitive: true,
                pointer: None,
            },
        },
        Scorer {
            id: "sim_lev".into(),
            version: "1".into(),
            kind: ScorerKind::Similarity {
                metric: SimilarityMetric::Levenshtein,
                case_insensitive: true,
                normalize_whitespace: true,
            },
        },
        Scorer {
            id: "sim_jaccard".into(),
            version: "1".into(),
            kind: ScorerKind::Similarity {
                metric: SimilarityMetric::TokenJaccard,
                case_insensitive: true,
                normalize_whitespace: true,
            },
        },
        Scorer {
            id: "sim_jw".into(),
            version: "1".into(),
            kind: ScorerKind::Similarity {
                metric: SimilarityMetric::JaroWinkler,
                case_insensitive: true,
                normalize_whitespace: true,
            },
        },
        Scorer {
            id: "trajectory_ordered".into(),
            version: "1".into(),
            kind: ScorerKind::ToolTrajectory {
                expected_tools: vec!["step_fetch".into(), "step_verify".into()],
                exact_order: true,
            },
        },
        Scorer {
            id: "call_budget".into(),
            version: "1".into(),
            kind: ScorerKind::Budget {
                max_tool_calls: Some(2),
                max_total_tokens: None,
            },
        },
        Scorer {
            id: "token_budget_unreported".into(),
            version: "1".into(),
            kind: ScorerKind::Budget {
                max_tool_calls: Some(2),
                max_total_tokens: Some(1_000),
            },
        },
    ];

    let baseline_exp = runtime
        .start_experiment(ExperimentSpec {
            request_id: "exp-baseline".into(),
            dataset: text_ds.reference.clone(),
            target: DefinitionRef {
                kind: DefinitionKind::Agent,
                id: "release_agent".into(),
                version: "1".into(),
            },
            scorers: shared_scorers.clone(),
        })
        .await
        .unwrap();
    let baseline = wait_experiment(&runtime, &baseline_exp.id).await;
    assert_eq!(baseline.status, ExperimentStatus::Completed);

    let candidate_exp = runtime
        .start_experiment(ExperimentSpec {
            request_id: "exp-candidate".into(),
            dataset: text_ds.reference.clone(),
            target: DefinitionRef {
                kind: DefinitionKind::Agent,
                id: "release_agent".into(),
                version: "2".into(),
            },
            scorers: shared_scorers,
        })
        .await
        .unwrap();
    let candidate = wait_experiment(&runtime, &candidate_exp.id).await;
    assert_eq!(candidate.status, ExperimentStatus::Completed);

    // Verify Budget with max_total_tokens recorded NotScorable because scripted models omit token usage.
    for exp in [&baseline, &candidate] {
        for case in &exp.cases {
            assert_eq!(case.status, CaseStatus::Completed);
            assert_eq!(case.not_scorable.len(), 1);
            assert_eq!(case.not_scorable[0].scorer_id, "token_budget_unreported");
            assert!(case.not_scorable[0].reason.contains("token usage"));
        }
    }

    // Candidate case 0 normalized whitespace + case matches expected string 1.0 across all 3 similarity metrics.
    let cand_c0 = &candidate.cases[0];
    for metric_id in [
        "regex",
        "pattern",
        "sim_lev",
        "sim_jaccard",
        "sim_jw",
        "trajectory_ordered",
        "call_budget",
    ] {
        let val = cand_c0
            .scores
            .iter()
            .find(|s| s.scorer_id == metric_id)
            .unwrap()
            .value;
        assert!(
            (val - 1.0).abs() < 1e-9,
            "expected {metric_id} to score 1.0 on candidate case 0, got {val}"
        );
    }

    // Verify ExperimentComparison::summary() deltas and win/loss/tie counts.
    let comparison = runtime
        .compare_experiment_summary(&baseline.id, &candidate.id)
        .await
        .unwrap();
    let summary = comparison.summary();

    let regex_stats = &summary["regex"];
    assert_eq!(regex_stats.mean_baseline, Some(0.0));
    assert_eq!(regex_stats.mean_candidate, Some(1.0));
    assert_eq!(regex_stats.delta, Some(1.0));
    assert_eq!(regex_stats.improved_cases, 2);
    assert_eq!(regex_stats.regressed_cases, 0);

    let traj_stats = &summary["trajectory_ordered"];
    assert_eq!(traj_stats.mean_baseline, Some(0.5));
    assert_eq!(traj_stats.mean_candidate, Some(1.0));
    assert_eq!(traj_stats.delta, Some(0.5));
    assert_eq!(traj_stats.improved_cases, 2);
    assert_eq!(traj_stats.unchanged_cases, 0);

    // On case-deploy candidate improved to 1.0; on case-legacy baseline was 1.0 so candidate regressed.
    for sim_id in ["sim_lev", "sim_jaccard", "sim_jw"] {
        let stats = &summary[sim_id];
        assert_eq!(stats.improved_cases, 1, "{sim_id} improved_cases");
        assert_eq!(stats.regressed_cases, 1, "{sim_id} regressed_cases");
        assert_eq!(stats.unchanged_cases, 0, "{sim_id} unchanged_cases");
    }

    let call_budget_stats = &summary["call_budget"];
    assert_eq!(call_budget_stats.unchanged_cases, 2);
    assert_eq!(call_budget_stats.delta, Some(0.0));

    let token_budget_stats = &summary["token_budget_unreported"];
    assert_eq!(token_budget_stats.mean_baseline, None);
    assert_eq!(token_budget_stats.mean_candidate, None);
    assert_eq!(token_budget_stats.delta, None);

    // Part 2: JsonMatch with pointer, allow_extra_fields, and numeric_tolerance.
    let json_ds = runtime
        .save_dataset_version(
            "json-cases",
            vec![DatasetItem {
                id: "j1".into(),
                input: json!({
                    "result": {
                        "score": 0.875,
                        "status": "ready",
                        "extra_trace": "ignored-when-allowed"
                    }
                }),
                expected: json!({
                    "score": 0.88,
                    "status": "ready"
                }),
            }],
        )
        .await
        .unwrap();

    let json_exp = runtime
        .start_experiment(ExperimentSpec {
            request_id: "exp-json-match".into(),
            dataset: json_ds.reference,
            target: DefinitionRef {
                kind: DefinitionKind::Workflow,
                id: "json_flow".into(),
                version: "1".into(),
            },
            scorers: vec![
                Scorer {
                    id: "json_tolerant_extra".into(),
                    version: "1".into(),
                    kind: ScorerKind::JsonMatch {
                        pointer: Some("/result".into()),
                        allow_extra_fields: true,
                        numeric_tolerance: Some(0.01),
                    },
                },
                Scorer {
                    id: "json_reject_extra".into(),
                    version: "1".into(),
                    kind: ScorerKind::JsonMatch {
                        pointer: Some("/result".into()),
                        allow_extra_fields: false,
                        numeric_tolerance: Some(0.01),
                    },
                },
                Scorer {
                    id: "json_tight_tolerance".into(),
                    version: "1".into(),
                    kind: ScorerKind::JsonMatch {
                        pointer: Some("/result".into()),
                        allow_extra_fields: true,
                        numeric_tolerance: Some(0.001),
                    },
                },
            ],
        })
        .await
        .unwrap();
    let json_done = wait_experiment(&runtime, &json_exp.id).await;
    assert_eq!(json_done.status, ExperimentStatus::Completed);
    let j_scores = &json_done.cases[0].scores;
    let score_of = |id: &str| j_scores.iter().find(|s| s.scorer_id == id).unwrap().value;
    assert_eq!(score_of("json_tolerant_extra"), 1.0);
    assert_eq!(score_of("json_reject_extra"), 0.0);
    assert_eq!(score_of("json_tight_tolerance"), 0.0);

    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn live_scoring_samples_runs_skips_unknown_and_judge_and_runs_on_demand() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live_scoring.sqlite");

    let build_registry = || {
        let mut registry = Registry::new();
        registry
            .register_tool::<Value, Value, _>("ok_step", "1", false, |_, _| {
                Ok(json!({"tag": "wf-result-99"}))
            })
            .unwrap();
        registry
            .register_tool::<Value, Value, _>("uncertain_step", "1", false, |_, _| {
                Err(Error::Internal("connection reset after write".into()))
            })
            .unwrap();

        registry
            .register_workflow(Workflow::new(
                "ok_workflow",
                "1",
                WorkflowNode::tool("step", "ok_step"),
            ))
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "unknown_workflow",
                "1",
                WorkflowNode::tool("step", "uncertain_step"),
            ))
            .unwrap();

        registry
            .register_agent(AgentDefinition::new(
                "root_agent",
                "1",
                AgentModel::Scripted {
                    turns: vec![ScriptedTurn::text("agent-live-answer-99")],
                },
            ))
            .unwrap();

        registry
            .register_agent(
                AgentDefinition::new(
                    "judge_agent",
                    "1",
                    AgentModel::Scripted {
                        turns: vec![ScriptedTurn::text(
                            r#"{"value": 0.92, "reason": "meets rubric"}"#,
                        )],
                    },
                )
                .with_instructions("Return JSON score and reason."),
            )
            .unwrap();

        registry
            .set_live_scoring(LiveScoringConfig::new(
                vec![
                    Scorer {
                        id: "auto_budget".into(),
                        version: "1".into(),
                        kind: ScorerKind::Budget {
                            max_tool_calls: Some(3),
                            max_total_tokens: None,
                        },
                    },
                    Scorer {
                        id: "auto_judge".into(),
                        version: "1".into(),
                        kind: ScorerKind::Judge {
                            agent: DefinitionRef {
                                kind: DefinitionKind::Agent,
                                id: "judge_agent".into(),
                                version: "1".into(),
                            },
                            rubric: "Verify concise, accurate output.".into(),
                        },
                    },
                ],
                1.0,
            ))
            .unwrap();

        registry
    };

    let runtime = Runtime::open(&path, build_registry()).await.unwrap();

    // 1. Root Agent completion atomically queues live score jobs and background scorer settles them.
    let agent_thread = runtime
        .create_thread(None, Some("prod-user".into()))
        .await
        .unwrap();
    let agent_run = runtime
        .generate_agent(StartRun::new(
            "root-agent-live",
            &agent_thread.id,
            Target::new(TargetKind::Agent, "root_agent"),
            json!("hello live scorer"),
        ))
        .await
        .unwrap();
    assert_eq!(agent_run.status, RunStatus::Success);

    // Live score jobs are enqueued in the same transaction as run completion, so 2 records exist immediately.
    let queued_immediately = runtime.run_scores(&agent_run.id).await.unwrap();
    assert_eq!(queued_immediately.len(), 2);

    let settled_agent_scores = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let scores = runtime.run_scores(&agent_run.id).await.unwrap();
            if scores
                .iter()
                .all(|s| s.status == LiveScoreStatus::Completed)
            {
                break scores;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(settled_agent_scores[0].score.as_ref().unwrap().value, 1.0);
    assert_eq!(settled_agent_scores[1].score.as_ref().unwrap().value, 0.92);

    // Verify Judge run completed on an isolated thread and was NEVER recursively sampled!
    let judge_run_id = settled_agent_scores[1].judge_run_id.clone().unwrap();
    let judge_run = runtime.get_run(&judge_run_id).await.unwrap();
    assert_eq!(judge_run.status, RunStatus::Success);
    assert!(
        runtime.run_scores(&judge_run_id).await.unwrap().is_empty(),
        "judge runs must never be recursively sampled by live scoring"
    );
    assert!(matches!(
        runtime
            .score_run_async(
                &judge_run_id,
                vec![Scorer {
                    id: "manual_blocked".into(),
                    version: "1".into(),
                    kind: ScorerKind::Exact,
                }]
            )
            .await,
        Err(Error::Conflict(_))
    ));

    // Verify ruza-score events were emitted on the root Agent run.
    let agent_page = runtime.events(&agent_run.id, 0, 100).await.unwrap();
    let agent_score_events: Vec<_> = agent_page
        .events
        .iter()
        .filter(|e| e.event_type == EventKind::RuzaScore.as_str())
        .collect();
    assert_eq!(agent_score_events.len(), 2);

    // 2. Root Workflow completion also atomically queues live score jobs and emits ruza-score events.
    let wf_thread = runtime
        .create_thread(None, Some("prod-user".into()))
        .await
        .unwrap();
    let wf_started = runtime
        .start(StartRun::new(
            "root-wf-live",
            &wf_thread.id,
            Target::new(TargetKind::Workflow, "ok_workflow"),
            json!({}),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if runtime.get_run(&wf_started.id).await.unwrap().status == RunStatus::Success {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(runtime.run_scores(&wf_started.id).await.unwrap().len(), 2);

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let scores = runtime.run_scores(&wf_started.id).await.unwrap();
            if scores
                .iter()
                .all(|s| s.status == LiveScoreStatus::Completed)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();

    // 3. OutcomeUnknown runs are never sampled and reject score_run_async.
    let unk_thread = runtime
        .create_thread(None, Some("prod-user".into()))
        .await
        .unwrap();
    let unk_started = runtime
        .start(StartRun::new(
            "unk-wf-live",
            &unk_thread.id,
            Target::new(TargetKind::Workflow, "unknown_workflow"),
            json!({}),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&unk_started.id).await.unwrap();
            if current.status == RunStatus::OutcomeUnknown {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let unk_scores = runtime.run_scores(&unk_started.id).await.unwrap();
    assert!(unk_scores.is_empty());
    assert!(matches!(
        runtime
            .score_run_async(
                &unk_started.id,
                vec![Scorer {
                    id: "manual_unk".into(),
                    version: "1".into(),
                    kind: ScorerKind::Exact,
                }]
            )
            .await,
        Err(Error::Conflict(_))
    ));

    // 4. On-demand Runtime::score_run_async appends additional live score jobs and persists across reopen.
    let on_demand = runtime
        .score_run_async(
            &wf_started.id,
            vec![Scorer {
                id: "manual_regex".into(),
                version: "1".into(),
                kind: ScorerKind::Regex {
                    pattern: r"^wf-result-\d+$".into(),
                    pointer: Some("/tag".into()),
                    case_insensitive: false,
                },
            }],
        )
        .await
        .unwrap();
    assert_eq!(on_demand.len(), 1);

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let scores = runtime.run_scores(&wf_started.id).await.unwrap();
            if scores.len() == 3
                && scores
                    .iter()
                    .all(|s| s.status == LiveScoreStatus::Completed)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();

    let wf_page = runtime.events(&wf_started.id, 0, 100).await.unwrap();
    let wf_score_events: Vec<_> = wf_page
        .events
        .iter()
        .filter(|e| e.event_type == EventKind::RuzaScore.as_str())
        .collect();
    assert_eq!(wf_score_events.len(), 3);

    // Cold reopen preserves all 5 completed live score records (2 on agent_run + 3 on wf_started).
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;

    let reopened = Runtime::open(&path, build_registry()).await.unwrap();
    let all_completed = reopened
        .list_live_scores(&LiveScoreFilter {
            run_id: None,
            status: Some(LiveScoreStatus::Completed),
            limit: 20,
        })
        .await
        .unwrap();
    assert_eq!(all_completed.len(), 5);

    reopened.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn live_scoring_eligibility_limits_which_runs_are_scored() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    for id in ["support_agent", "internal_agent"] {
        registry
            .register_agent(AgentDefinition::new(
                id,
                "1",
                AgentModel::Scripted {
                    turns: vec![ScriptedTurn::text("done")],
                },
            ))
            .unwrap();
    }
    let mut request_context = serde_json::Map::new();
    request_context.insert("env".into(), json!("prod"));
    registry
        .set_live_scoring(
            LiveScoringConfig::new(
                vec![Scorer {
                    id: "budget".into(),
                    version: "1".into(),
                    kind: ScorerKind::Budget {
                        max_tool_calls: Some(3),
                        max_total_tokens: None,
                    },
                }],
                1.0,
            )
            .with_eligibility(LiveScoreEligibility {
                targets: vec!["support_agent".into()],
                target_kind: Some(TargetKind::Agent),
                request_context,
            }),
        )
        .unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let run = |id: &'static str, agent: &'static str, env: &'static str| {
        let runtime = &runtime;
        async move {
            let thread = runtime.create_thread(None, None).await.unwrap();
            runtime
                .generate_agent(
                    StartRun::new(
                        id,
                        &thread.id,
                        Target::new(TargetKind::Agent, agent),
                        json!("hi"),
                    )
                    .with_request_context(json!({"env": env})),
                )
                .await
                .unwrap()
        }
    };
    let eligible = run("eligible", "support_agent", "prod").await;
    let other_agent = run("other-agent", "internal_agent", "prod").await;
    let other_env = run("other-env", "support_agent", "staging").await;
    assert_eq!(runtime.run_scores(&eligible.id).await.unwrap().len(), 1);
    assert!(
        runtime
            .run_scores(&other_agent.id)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(runtime.run_scores(&other_env.id).await.unwrap().is_empty());
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}
