//! Integration tests for single-turn concurrent `read_only` tool execution, `Error::KnownToolFailure`
//! self-correction without `OutcomeUnknown`, multimodal user content arrays on `Runtime::generate_agent`,
//! direct `Runtime::invoke_tool`, and shared parent-child `BudgetSpec` enforcement across `delegate_*` subagents.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use ruza::{
    AgentDefinition, AgentModel, BudgetSpec, DefinitionKind, DefinitionRef, Error, ErrorCode,
    EventKind, Registry, RunStatus, Runtime, ScriptedTurn, StartRun, Target, TargetKind, Workflow,
    WorkflowNode,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Barrier;

#[derive(Deserialize, JsonSchema)]
struct ShardInput {
    shard: usize,
}

#[derive(Serialize, JsonSchema)]
struct ShardOutput {
    shard: usize,
    payload: String,
}

#[tokio::test]
async fn single_turn_concurrent_read_only_tools_preserve_call_id_order() {
    let dir = tempfile::tempdir().unwrap();
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(4));

    let mut registry = Registry::new();
    {
        let active = active.clone();
        let peak = peak.clone();
        let barrier = barrier.clone();
        registry
            .register_async_tool::<ShardInput, ShardOutput, _, _>(
                "read_shard",
                "1",
                false,
                move |_, input| {
                    let active = active.clone();
                    let peak = peak.clone();
                    let barrier = barrier.clone();
                    async move {
                        let current = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(current, Ordering::SeqCst);
                        // Synchronize all 4 concurrent futures before sleeping so peak >= 2 is deterministic
                        // without relying on wall-clock timing assumptions.
                        let _ = tokio::time::timeout(Duration::from_secs(2), barrier.wait()).await;
                        // Reverse-stagger sleep durations around 80ms so higher shard indices complete first,
                        // verifying committed ToolResult order still follows deterministic call_id order.
                        let stagger_ms = (3usize.saturating_sub(input.shard) * 5) as u64;
                        tokio::time::sleep(Duration::from_millis(80 + stagger_ms)).await;
                        active.fetch_sub(1, Ordering::SeqCst);
                        Ok(ShardOutput {
                            shard: input.shard,
                            payload: format!("data-{}", input.shard),
                        })
                    }
                },
            )
            .unwrap();
    }
    registry
        .set_tool_read_only("read_shard", "1", true)
        .unwrap();

    registry
        .register_agent(
            AgentDefinition::new(
                "parallel_reader",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("w0", "read_shard", json!({"shard": 0}))
                            .with_tool_call("w1", "read_shard", json!({"shard": 1}))
                            .with_tool_call("w2", "read_shard", json!({"shard": 2}))
                            .with_tool_call("w3", "read_shard", json!({"shard": 3})),
                        ScriptedTurn::text("combined all 4 shards"),
                    ],
                },
            )
            .with_tools(["read_shard"])
            .with_max_concurrent_tools(4)
            .with_max_steps(3),
        )
        .unwrap();

    let runtime = Runtime::open(dir.path().join("parallel_tools.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();

    let run = runtime
        .generate_agent(StartRun::new(
            "parallel-4-readonly",
            &thread.id,
            Target::new(TargetKind::Agent, "parallel_reader"),
            json!("fetch all 4 shards"),
        ))
        .await
        .unwrap();

    assert_eq!(run.status, RunStatus::Success);
    assert_eq!(run.output, Some(json!("combined all 4 shards")));
    assert_eq!(active.load(Ordering::SeqCst), 0);
    assert!(
        peak.load(Ordering::SeqCst) >= 2,
        "expected concurrent execution peak >= 2, observed {}",
        peak.load(Ordering::SeqCst)
    );
    assert_eq!(peak.load(Ordering::SeqCst), 4);

    let nodes = runtime.nodes(&run.id).await.unwrap();
    assert_eq!(nodes.len(), 1);
    let node_id = &nodes[0].id;
    let expected_call_ids: Vec<String> = (0..4).map(|i| format!("{node_id}:1:{i}")).collect();

    let events = runtime.events(&run.id, 0, 100).await.unwrap().events;
    let step_starts = events
        .iter()
        .filter(|e| e.event_type == EventKind::StepStart.as_str())
        .count();
    assert_eq!(
        step_starts, 2,
        "all 4 read-only tools must execute in a single turn batch followed by 1 final answer turn"
    );

    let tool_call_ids: Vec<String> = events
        .iter()
        .filter(|e| e.event_type == EventKind::ToolCall.as_str())
        .map(|e| e.payload["tool_call_id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(tool_call_ids, expected_call_ids);

    let tool_result_events: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == EventKind::ToolResult.as_str())
        .collect();
    let tool_result_ids: Vec<String> = tool_result_events
        .iter()
        .map(|e| e.payload["tool_call_id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(tool_result_ids, expected_call_ids);

    let result_shards: Vec<u64> = tool_result_events
        .iter()
        .map(|e| e.payload["result"]["shard"].as_u64().unwrap())
        .collect();
    assert_eq!(result_shards, vec![0, 1, 2, 3]);

    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[derive(Deserialize, JsonSchema)]
struct ConfigPathInput {
    path: String,
}

#[tokio::test]
async fn stopping_a_run_while_it_reads_leaves_nothing_to_settle() {
    for reads in [1, 2] {
        stop_while_reading(reads).await;
    }
}

async fn stop_while_reading(reads: u32) {
    let started = Arc::new(tokio::sync::Semaphore::new(0));
    let signal = started.clone();
    let mut registry = Registry::new();
    registry
        .register_async_tool::<Value, Value, _, _>("read", "1", false, move |_, _| {
            let signal = signal.clone();
            async move {
                signal.add_permits(1);
                std::future::pending().await
            }
        })
        .unwrap();
    registry.set_tool_read_only("read", "1", true).unwrap();
    let mut turn = ScriptedTurn::text("reading");
    for index in 0..reads {
        turn = turn.with_tool_call(format!("call-{index}"), "read", json!({}));
    }
    let turns = vec![turn];
    registry
        .register_agent(
            AgentDefinition::new("reader", "1", AgentModel::Scripted { turns })
                .with_tools(["read"]),
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let request = |id: &str| {
        StartRun::new(
            id,
            &thread.id,
            Target::new(TargetKind::Agent, "reader"),
            json!("read"),
        )
    };
    let run = runtime.start(request("stopped")).await.unwrap();
    let all = started.acquire_many(reads);
    tokio::time::timeout(Duration::from_secs(10), all)
        .await
        .unwrap()
        .unwrap()
        .forget();
    runtime.cancel(&run.id).await.unwrap();
    let stopped = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(&run.id).await.unwrap();
            if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(stopped.status, RunStatus::Canceled, "{stopped:?}");
    assert!(stopped.unknown_calls.is_empty());
    let events = runtime.events(&run.id, 0, 100).await.unwrap().events;
    let results: Vec<_> = events
        .iter()
        .filter(|event| event.kind() == Some(EventKind::ToolResult))
        .map(|event| &event.payload["error"]["code"])
        .collect();
    assert_eq!(results, vec!["canceled"; reads as usize]);
    // The thread takes the next message at once.
    runtime.start(request("next")).await.unwrap();
}

#[tokio::test]
async fn known_tool_failure_records_tool_error_and_lets_agent_self_correct_to_success() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("known_tool_failure.sqlite");

    let mut registry = Registry::new();
    registry
        .register_tool::<ConfigPathInput, Value, _>("read_config", "1", false, |_, input| {
            if input.path == "/missing.toml" {
                Err(Error::KnownToolFailure {
                    code: ErrorCode::InvalidToolInput,
                    message: "file /missing.toml not found; retry with /default.toml".into(),
                    retryable: false,
                })
            } else {
                Ok(json!({"path": input.path, "port": 8080}))
            }
        })
        .unwrap();

    registry
        .register_agent(
            AgentDefinition::new(
                "self_healer",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call(
                            "bad_call",
                            "read_config",
                            json!({"path": "/missing.toml"}),
                        ),
                        ScriptedTurn::tool_call(
                            "good_call",
                            "read_config",
                            json!({"path": "/default.toml"}),
                        ),
                        ScriptedTurn::text("service runs on port 8080"),
                    ],
                },
            )
            .with_tools(["read_config"])
            .with_max_steps(4),
        )
        .unwrap();

    let runtime = Runtime::open(&db_path, registry).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();

    let run = runtime
        .generate_agent(StartRun::new(
            "self-heal-req",
            &thread.id,
            Target::new(TargetKind::Agent, "self_healer"),
            json!("check configured service port"),
        ))
        .await
        .unwrap();

    assert_eq!(run.status, RunStatus::Success);
    assert!(run.unknown_calls.is_empty());
    assert_eq!(run.output, Some(json!("service runs on port 8080")));

    let events = runtime.events(&run.id, 0, 100).await.unwrap().events;
    assert!(
        events
            .iter()
            .all(|e| e.event_type != EventKind::RuzaToolOutcomeUnknown.as_str()),
        "KnownToolFailure must never transition the run into OutcomeUnknown"
    );

    let tool_errors: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == EventKind::ToolError.as_str())
        .collect();
    assert_eq!(tool_errors.len(), 1);
    assert_eq!(tool_errors[0].payload["code"], json!("invalid_tool_input"));
    assert_eq!(
        tool_errors[0].payload["error"],
        json!("file /missing.toml not found; retry with /default.toml")
    );

    let tool_results: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == EventKind::ToolResult.as_str())
        .collect();
    assert_eq!(tool_results.len(), 1);
    assert_eq!(tool_results[0].payload["is_error"], json!(false));
    assert_eq!(tool_results[0].payload["result"]["port"], json!(8080));

    // Verify the formatted tool error feedback was written into the durable agent conversation snapshot
    // and passed into the next ScriptedTurn.
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&db_path)
            .read_only(true),
    )
    .await
    .unwrap();
    let conversation: Vec<String> = sqlx::query_scalar(
        "SELECT m.data FROM agent_messages m JOIN agent_snapshots s USING(node_instance_id) WHERE s.run_id=? ORDER BY m.position",
    )
    .bind(&run.id)
    .fetch_all(&pool)
    .await
    .unwrap();
    pool.close().await;
    let expected_err = concat!(
        "Tool error (invalid_tool_input): ",
        "file /missing.toml not found; retry with /default.toml",
    );
    assert!(
        conversation
            .iter()
            .any(|message| message.contains(expected_err)),
        "expected formatted tool error text in agent conversation history, got: {conversation:?}"
    );

    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn multimodal_user_content_array_succeeds_on_generate_agent_and_history_replay() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_agent(AgentDefinition::new(
            "vision_agent",
            "1",
            AgentModel::Scripted {
                turns: vec![ScriptedTurn::text("1x1 PNG header detected")],
            },
        ))
        .unwrap();

    let runtime = Runtime::open(dir.path().join("multimodal.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();

    let multimodal_input = json!([
        {"type": "text", "text": "describe this"},
        {"type": "image", "data": "data:image/png;base64,iVBORw0KGgo=", "media_type": "image/png"}
    ]);

    let first_run = runtime
        .generate_agent(StartRun::new(
            "mm-turn-1",
            &thread.id,
            Target::new(TargetKind::Agent, "vision_agent"),
            multimodal_input.clone(),
        ))
        .await
        .unwrap();
    assert_eq!(first_run.status, RunStatus::Success);
    assert_eq!(first_run.output, Some(json!("1x1 PNG header detected")));

    let messages = runtime.messages(&thread.id).await.unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].role, "user");
    assert_eq!(messages[0].content, multimodal_input);

    // Follow-up run on the same thread reloads the multimodal user message from persisted history.
    let second_run = runtime
        .generate_agent(StartRun::new(
            "mm-turn-2",
            &thread.id,
            Target::new(TargetKind::Agent, "vision_agent"),
            json!("confirm previous image"),
        ))
        .await
        .unwrap();
    assert_eq!(second_run.status, RunStatus::Success);

    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[derive(Deserialize, JsonSchema)]
struct AddInput {
    a: i64,
    b: i64,
}

#[derive(Serialize, JsonSchema)]
struct AddOutput {
    sum: i64,
}

#[tokio::test]
async fn invoke_tool_and_shared_parent_child_budget_across_local_delegation() {
    let dir = tempfile::tempdir().unwrap();
    let sub_tool_executions = Arc::new(AtomicUsize::new(0));

    let mut registry = Registry::new();
    registry
        .register_tool::<AddInput, AddOutput, _>("add_nums", "1", false, |_, input| {
            if input.a < 0 {
                return Err(Error::KnownToolFailure {
                    code: ErrorCode::InvalidToolInput,
                    message: "negative operands disallowed".into(),
                    retryable: false,
                });
            }
            Ok(AddOutput {
                sum: input.a + input.b,
            })
        })
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("gate_tool", "1", true, |_, input| Ok(input))
        .unwrap();
    {
        let counter = sub_tool_executions.clone();
        registry
            .register_tool::<Value, Value, _>("sub_work_tool", "1", false, move |_, _| {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"done": true}))
            })
            .unwrap();
    }

    // Child subagent executes 1 tool call on turn 1, then replies on turn 2.
    registry
        .register_agent(
            AgentDefinition::new(
                "sub_worker",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("sub_c1", "sub_work_tool", json!({})),
                        ScriptedTurn::text("subworker-complete"),
                    ],
                },
            )
            .with_tools(["sub_work_tool"])
            .with_max_steps(4),
        )
        .unwrap();

    let delegate_binding = registry
        .local_delegate_binding(
            "worker",
            &DefinitionRef {
                kind: DefinitionKind::Agent,
                id: "sub_worker".into(),
                version: "1".into(),
            },
        )
        .unwrap();

    // Parent agent pauses on gate_tool in turn 1 so attach_budget is deterministically bound
    // before turn 2 dispatches delegate_worker.
    registry
        .register_agent(
            AgentDefinition::new(
                "parent_coordinator",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("g1", "gate_tool", json!({"ready": true})),
                        ScriptedTurn::tool_call(
                            "d1",
                            "delegate_worker",
                            json!({"input": "execute delegated subtask"}),
                        ),
                        ScriptedTurn::text("parent-complete"),
                    ],
                },
            )
            .with_tools(["gate_tool"])
            .with_delegates(vec![delegate_binding])
            .with_max_steps(5),
        )
        .unwrap();

    let runtime = Runtime::open(dir.path().join("budget_and_invoke.sqlite"), registry)
        .await
        .unwrap();

    // Part A: Runtime::invoke_tool direct execution, idempotent replay, approval gate, and KnownToolFailure.
    let direct_thread = runtime.create_thread(None, None).await.unwrap();
    let sum_run = runtime
        .invoke_tool(
            "direct-sum-1",
            &direct_thread.id,
            "add_nums",
            json!({"a": 19, "b": 23}),
        )
        .await
        .unwrap();
    assert_eq!(sum_run.status, RunStatus::Success);
    assert_eq!(sum_run.output, Some(json!({"sum": 42})));

    // Idempotent replay returns same Run ID; altered input with same request_id conflicts.
    let sum_replay = runtime
        .invoke_tool(
            "direct-sum-1",
            &direct_thread.id,
            "add_nums",
            json!({"a": 19, "b": 23}),
        )
        .await
        .unwrap();
    assert_eq!(sum_replay.id, sum_run.id);
    assert!(matches!(
        runtime
            .invoke_tool(
                "direct-sum-1",
                &direct_thread.id,
                "add_nums",
                json!({"a": 1, "b": 2}),
            )
            .await,
        Err(Error::Conflict(_))
    ));

    let known_fail_run = runtime
        .invoke_tool(
            "direct-known-fail",
            &direct_thread.id,
            "add_nums",
            json!({"a": -1, "b": 5}),
        )
        .await
        .unwrap();
    assert_eq!(known_fail_run.status, RunStatus::Failed);
    assert!(known_fail_run.unknown_calls.is_empty());

    let gated = runtime
        .invoke_tool(
            "direct-gated",
            &direct_thread.id,
            "gate_tool",
            json!({"token": "ok"}),
        )
        .await
        .unwrap();
    assert_eq!(gated.status, RunStatus::Suspended);
    runtime
        .approve_tool_call(&gated.id, &gated.pending_approvals[0].call_id)
        .await
        .unwrap();
    let gated_done = runtime
        .invoke_tool(
            "direct-gated",
            &direct_thread.id,
            "gate_tool",
            json!({"token": "ok"}),
        )
        .await
        .unwrap();
    assert_eq!(gated_done.status, RunStatus::Success);
    assert_eq!(gated_done.output, Some(json!({"token": "ok"})));

    // Part B1: Shared parent-child BudgetSpec exceeding max_tool_attempts in delegated subagent.
    let thread_tools = runtime.create_thread(None, None).await.unwrap();
    let tool_budget_spec = BudgetSpec::new()
        .with_max_tool_attempts(1)
        .with_max_model_dispatches(10)
        .with_max_child_runs(2);
    let parent_tools = runtime
        .start_with_budget(
            StartRun::new(
                "budget-max-tools",
                &thread_tools.id,
                Target::new(TargetKind::Agent, "parent_coordinator"),
                json!("run with tool budget 1"),
            ),
            tool_budget_spec.clone(),
        )
        .await
        .unwrap();

    let suspended_tools = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let r = runtime.get_run(&parent_tools.id).await.unwrap();
            if r.status == RunStatus::Suspended {
                break r;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    // Allow only 1 tool attempt total across parent + child: gate_tool uses attempt 1/1,
    // so child's sub_work_tool attempt (2/1) is rejected cleanly before side effects!
    runtime
        .attach_budget(&parent_tools.id, tool_budget_spec.clone())
        .await
        .unwrap();
    // Idempotent replay succeeds; conflicting limits fail with Conflict.
    runtime
        .attach_budget(&parent_tools.id, tool_budget_spec)
        .await
        .unwrap();
    let conflicting_spec = BudgetSpec::new().with_max_tool_attempts(9);
    assert!(matches!(
        runtime
            .attach_budget(&parent_tools.id, conflicting_spec)
            .await,
        Err(Error::Conflict(_))
    ));

    runtime
        .approve_tool_call(
            &suspended_tools.id,
            &suspended_tools.pending_approvals[0].call_id,
        )
        .await
        .unwrap();

    let settled_parent_tools = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let r = runtime.get_run(&parent_tools.id).await.unwrap();
            if matches!(r.status, RunStatus::Success | RunStatus::Failed) {
                break r;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(settled_parent_tools.status, RunStatus::Success);
    assert_eq!(
        sub_tool_executions.load(Ordering::SeqCst),
        0,
        "child tool must not execute when shared max_tool_attempts is already exhausted"
    );

    let children_tools = runtime.child_invocations(&parent_tools.id).await.unwrap();
    assert_eq!(children_tools.len(), 1);
    let child_tools_run_id = &children_tools[0]
        .snapshot
        .as_ref()
        .unwrap()
        .receipt
        .as_ref()
        .unwrap()
        .child_run_id;
    let child_tools_run = runtime.get_run(child_tools_run_id).await.unwrap();
    assert_eq!(child_tools_run.status, RunStatus::Failed);
    assert!(
        child_tools_run
            .error
            .as_ref()
            .unwrap()
            .message
            .contains("max_tool_attempts")
    );

    let child_usage = runtime
        .get_budget_usage(child_tools_run_id)
        .await
        .unwrap()
        .unwrap();
    let parent_usage = runtime
        .get_budget_usage(&parent_tools.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(child_usage, parent_usage);
    assert_eq!(child_usage.root_run_id, parent_tools.id);
    assert_eq!(child_usage.tool_attempts, 1);
    assert_eq!(child_usage.child_runs, 1);

    // Part B2: Shared parent-child BudgetSpec exceeding max_model_dispatches across parent + child.
    let thread_models = runtime.create_thread(None, None).await.unwrap();
    let parent_models = runtime
        .start(StartRun::new(
            "budget-max-models",
            &thread_models.id,
            Target::new(TargetKind::Agent, "parent_coordinator"),
            json!("run with model dispatch budget 2"),
        ))
        .await
        .unwrap();

    let suspended_models = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let r = runtime.get_run(&parent_models.id).await.unwrap();
            if r.status == RunStatus::Suspended {
                break r;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    // Allow 2 model dispatches after gate approval:
    //   dispatch #1 -> parent turn 2 (calls delegate_worker)
    //   dispatch #2 -> child turn 1 (calls sub_work_tool, which succeeds)
    //   dispatch #3 -> child turn 2 exceeds max_model_dispatches(2), failing child cleanly,
    //                  and parent turn 3 also exceeds max_model_dispatches(2), failing parent cleanly!
    runtime
        .attach_budget(
            &parent_models.id,
            BudgetSpec::new()
                .with_max_model_dispatches(2)
                .with_max_tool_attempts(5)
                .with_max_child_runs(2),
        )
        .await
        .unwrap();

    runtime
        .approve_tool_call(
            &suspended_models.id,
            &suspended_models.pending_approvals[0].call_id,
        )
        .await
        .unwrap();

    let failed_parent_models = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let r = runtime.get_run(&parent_models.id).await.unwrap();
            if matches!(
                r.status,
                RunStatus::Failed | RunStatus::Success | RunStatus::OutcomeUnknown
            ) {
                break r;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(failed_parent_models.status, RunStatus::Failed);
    assert_eq!(
        failed_parent_models.error.as_ref().unwrap().code,
        ErrorCode::Conflict
    );
    assert!(
        failed_parent_models
            .error
            .as_ref()
            .unwrap()
            .message
            .contains("max_model_dispatches")
    );
    assert_eq!(sub_tool_executions.load(Ordering::SeqCst), 1);

    let children_models = runtime.child_invocations(&parent_models.id).await.unwrap();
    let child_models_run_id = &children_models[0]
        .snapshot
        .as_ref()
        .unwrap()
        .receipt
        .as_ref()
        .unwrap()
        .child_run_id;
    let child_models_run = runtime.get_run(child_models_run_id).await.unwrap();
    assert_eq!(child_models_run.status, RunStatus::Failed);
    assert!(
        child_models_run
            .error
            .as_ref()
            .unwrap()
            .message
            .contains("max_model_dispatches")
    );

    let models_usage = runtime
        .get_budget_usage(child_models_run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(models_usage.root_run_id, parent_models.id);
    assert_eq!(models_usage.model_dispatches, 2);
    assert_eq!(models_usage.tool_attempts, 2);
    assert_eq!(models_usage.child_runs, 1);

    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

/// Runs `children` local children under `limit` and returns the most that were active at once.
/// Each child holds its slot until `hold` others are active, or for a short while.
async fn peak_local_children(limit: Option<usize>, children: usize, hold: usize) -> usize {
    let dir = tempfile::tempdir().unwrap();
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    if let Some(limit) = limit {
        registry.set_max_concurrent_local_children(limit).unwrap();
    }
    {
        let (active, peak) = (active.clone(), peak.clone());
        registry
            .register_dynamic_tool(
                ruza::ToolDefinition {
                    id: "occupy".into(),
                    title: None,
                    request_context_schema: None,
                    version: "1".into(),
                    description: String::new(),
                    input_schema: json!({"type":"object"}),
                    output_schema: json!({}),
                    require_approval: false,
                    read_only: true,
                    strict: false,
                },
                move |_, input| {
                    let (active, peak) = (active.clone(), peak.clone());
                    async move {
                        let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(now, Ordering::SeqCst);
                        for _ in 0..60 {
                            if peak.load(Ordering::SeqCst) >= hold {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        active.fetch_sub(1, Ordering::SeqCst);
                        Ok(input)
                    }
                },
            )
            .unwrap();
    }
    registry
        .register_agent(
            AgentDefinition::new(
                "child",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("occupy", "occupy", json!({})),
                        ScriptedTurn::text("done"),
                    ],
                },
            )
            .with_tools(["occupy"]),
        )
        .unwrap();
    let binding = registry
        .local_delegate_binding(
            "child",
            &DefinitionRef {
                kind: DefinitionKind::Agent,
                id: "child".into(),
                version: "1".into(),
            },
        )
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "fanout",
            "1",
            WorkflowNode::Parallel {
                id: "fanout".into(),
                branches: (0..children)
                    .map(|index| WorkflowNode::delegate(format!("child-{index}"), binding.clone()))
                    .collect(),
                max_concurrency: children,
            },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("children.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "fanout",
            &thread.id,
            Target::new(TargetKind::Workflow, "fanout"),
            json!("task"),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let status = runtime.get_run(&run.id).await.unwrap().status;
            if status == RunStatus::Success {
                break;
            }
            assert!(
                matches!(status, RunStatus::Running | RunStatus::Waiting),
                "unexpected status {status:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("queued children must finish once slots free up");
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    peak.load(Ordering::SeqCst)
}

#[tokio::test(flavor = "multi_thread")]
async fn local_child_limit_is_enforced_below_and_above_the_default() {
    let (low, default, high) = tokio::join!(
        peak_local_children(Some(2), 5, 2),
        peak_local_children(None, 10, 8),
        peak_local_children(Some(12), 12, 12),
    );
    assert_eq!((low, default, high), (2, 8, 12));

    let mut registry = Registry::new();
    for invalid in [0, ruza::MAX_CONCURRENT_LOCAL_CHILDREN + 1] {
        assert!(matches!(
            registry.set_max_concurrent_local_children(invalid),
            Err(Error::Invalid(_))
        ));
    }
}
