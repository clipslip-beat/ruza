//! Uses an offline model to verify real local child runs, durable call pairing and human approval; not a real-provider test.
#[allow(dead_code)]
#[path = "support/guardrail_fixture.rs"]
mod fixture;
#[path = "support/workspace.rs"]
mod workspace_support;

use ruza::delegation::{ChildInvocation, ChildOrigin};
use ruza::processors::{OutputStepDecision, ProcessorRef};
use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Registry, RunStatus, Runtime,
    ScriptedTurn, StartRun, Target, TargetKind,
};
use serde_json::json;
use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct Input {
    value: String,
}

fn registry(effects: Arc<AtomicUsize>, turns: Vec<ScriptedTurn>, review: bool) -> Registry {
    registry_model(effects, AgentModel::Scripted { turns }, review)
}

fn registry_model(effects: Arc<AtomicUsize>, model: AgentModel, review: bool) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Input, String, _>("effect", "1", true, move |context, input| {
            assert_eq!(context.request_context(), &json!({}));
            effects.fetch_add(1, Ordering::SeqCst);
            Ok(input.value)
        })
        .unwrap();
    // A regular tool that happens to have the `delegate_` prefix must still be distinguished by its persisted kind.
    registry
        .register_tool::<Input, String, _>("delegate_plain", "1", false, |_, input| Ok(input.value))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "child",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call(
                            "effect",
                            "effect",
                            json!({"value":"child effect"}),
                        ),
                        ScriptedTurn::text("child answer"),
                    ],
                },
            )
            .with_tools(["effect"]),
        )
        .unwrap();
    let binding = registry
        .local_delegate_binding(
            "work",
            &DefinitionRef {
                kind: DefinitionKind::Agent,
                id: "child".into(),
                version: "1".into(),
            },
        )
        .unwrap();
    let mut parent = AgentDefinition::new("parent", "1", model)
        .with_tools(["delegate_plain"])
        .with_delegates(vec![binding])
        .with_delegate_description("work", "Does the work in a workshop.")
        .with_max_steps(8);
    if review {
        registry
            .processors_mut()
            .register_output_step("reject", "1", json!({}), |_, _, _| async {
                Ok(OutputStepDecision::Abort)
            })
            .unwrap();
        parent = parent.with_output_processors(vec![ProcessorRef::new("reject", "1", json!({}))]);
    }
    registry.register_agent(parent).unwrap();
    registry
}

async fn start(runtime: &Runtime) -> ruza::Run {
    let thread = runtime.create_thread(None, None).await.unwrap();
    runtime
        .start(
            StartRun::new(
                "n2",
                thread.id,
                Target::new(TargetKind::Agent, "parent"),
                json!("task"),
            )
            .with_request_context(json!({"private":"never-forward"})),
        )
        .await
        .unwrap()
}

async fn children(runtime: &Runtime, run: &ruza::RunId, count: usize) -> Vec<ChildInvocation> {
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let children = runtime.child_invocations(run).await.unwrap();
            if children.len() == count
                && children.iter().all(|child| {
                    child.applied
                        || child
                            .snapshot
                            .as_ref()
                            .is_some_and(|snapshot| !snapshot.approvals.is_empty())
                })
            {
                return children;
            }
            let parent = runtime.get_run(run).await.unwrap();
            assert!(
                !matches!(
                    parent.status,
                    RunStatus::Failed | RunStatus::Tripwire | RunStatus::Success
                ),
                "child invocation not ready while parent already finished: {parent:?}; children={children:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

async fn complete(runtime: &Runtime, child: &ChildInvocation) {
    let approval = &child.snapshot.as_ref().unwrap().approvals[0];
    runtime
        .decide_child_approval(
            &child.id,
            format!("approve-{}", child.id),
            approval.id.clone(),
            true,
            None,
        )
        .await
        .unwrap();
}

async fn success(runtime: &Runtime, run: &ruza::RunId) {
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let run = runtime.get_run(run).await.unwrap();
            if run.status == RunStatus::Success {
                assert_eq!(run.output, Some(json!("parent final")));
                break;
            }
            assert!(
                !matches!(
                    run.status,
                    RunStatus::Failed | RunStatus::Tripwire | RunStatus::Canceled
                ),
                "parent run error: {run:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn same_alias_batch_reverse_approval_and_next_turn_keep_distinct_calls() {
    let effects = Arc::new(AtomicUsize::new(0));
    let turns = vec![
        ScriptedTurn::tool_call("same", "delegate_work", json!({"input":"same task"}))
            .with_tool_call("plain", "delegate_plain", json!({"value":"plain answer"}))
            .with_tool_call("second", "delegate_work", json!({"input":"same task"})),
        ScriptedTurn::tool_call("same", "delegate_work", json!({"input":"same task"})),
        ScriptedTurn::text("parent final"),
    ];
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("workspace.sqlite");
    let runtime = Runtime::open(&database, registry(effects.clone(), turns.clone(), false))
        .await
        .unwrap();
    let parent = start(&runtime).await;
    let first = children(&runtime, &parent.id, 2).await;
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    assert_eq!(first[0].parent_node_id, first[1].parent_node_id);
    complete(&runtime, &first[1]).await;
    tokio::time::timeout(Duration::from_secs(8), async {
        while !runtime
            .child_invocation(&first[1].id)
            .await
            .unwrap()
            .applied
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_ne!(
        runtime.get_run(&parent.id).await.unwrap().status,
        RunStatus::Success
    );
    assert_eq!(
        runtime.child_invocations(&parent.id).await.unwrap().len(),
        2,
        "cannot advance to next model turn before current turn answers are complete"
    );
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&database).await;
    let runtime = Runtime::open(&database, registry(effects.clone(), turns, false))
        .await
        .unwrap();
    assert_eq!(
        runtime
            .child_invocations(&parent.id)
            .await
            .unwrap()
            .iter()
            .map(|child| &child.id)
            .collect::<HashSet<_>>(),
        first.iter().map(|child| &child.id).collect::<HashSet<_>>()
    );
    complete(&runtime, &first[0]).await;
    let all = children(&runtime, &parent.id, 3).await;
    let third = all.iter().find(|child| !child.applied).unwrap();
    complete(&runtime, third).await;
    success(&runtime, &parent.id).await;
    assert_eq!(effects.load(Ordering::SeqCst), 3);
    let all = runtime.child_invocations(&parent.id).await.unwrap();
    let ids: HashSet<_> = all
        .iter()
        .map(|child| match &child.origin {
            ChildOrigin::AgentTool { call_id } => call_id,
            other => panic!("error source: {other:?}"),
        })
        .collect();
    assert_eq!(ids.len(), 3);
    assert!(all.iter().all(|child| child.applied));
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(&database),
    )
    .await
    .unwrap();
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT tool_id,kind FROM calls WHERE run_id=? ORDER BY id")
            .bind(&parent.id)
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        rows.iter()
            .filter(|(name, kind)| name == "delegate_plain" && kind == "tool")
            .count(),
        1
    );
    assert_eq!(
        rows.iter().filter(|(_, kind)| kind == "delegate").count(),
        3
    );
    pool.close().await;
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn rejected_delegate_candidate_creates_no_call_child_or_effect() {
    let directory = tempfile::tempdir().unwrap();
    let effects = Arc::new(AtomicUsize::new(0));
    let database = directory.path().join("workspace.sqlite");
    let runtime = Runtime::open(
        &database,
        registry(
            effects.clone(),
            vec![ScriptedTurn::tool_call(
                "delegate",
                "delegate_work",
                json!({"input":"task"}),
            )],
            true,
        ),
    )
    .await
    .unwrap();
    let parent = start(&runtime).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if matches!(
                runtime.get_run(&parent.id).await.unwrap().status,
                RunStatus::Tripwire | RunStatus::Failed
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        runtime
            .child_invocations(&parent.id)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(&database),
    )
    .await
    .unwrap();
    for table in ["calls", "agent_call_map", "child_invocations"] {
        let count: i64 =
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(count, 0, "rejected candidate must not produce {table}");
    }
    pool.close().await;
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn parent_cancel_while_child_approval_pending_never_executes_effect() {
    let directory = tempfile::tempdir().unwrap();
    let effects = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(
        directory.path().join("workspace.sqlite"),
        registry(
            effects.clone(),
            vec![
                ScriptedTurn::tool_call("delegate", "delegate_work", json!({"input":"task"})),
                ScriptedTurn::text("parent final"),
            ],
            false,
        ),
    )
    .await
    .unwrap();
    let parent = start(&runtime).await;
    let pending = children(&runtime, &parent.id, 1).await;
    assert!(
        runtime
            .get_run(&parent.id)
            .await
            .unwrap()
            .pending_approvals
            .is_empty(),
        "child approval must not masquerade as parent local tool approval"
    );
    let ChildOrigin::AgentTool { call_id } = &pending[0].origin else {
        panic!("must be an agent delegation");
    };
    assert!(
        runtime
            .approve_tool_call(&parent.id, call_id)
            .await
            .is_err()
    );
    assert!(
        runtime
            .resolve(
                &parent.id,
                call_id,
                ruza::Resolution::Completed {
                    output: json!("forged")
                }
            )
            .await
            .is_err()
    );
    let approval = &pending[0].snapshot.as_ref().unwrap().approvals[0];
    assert!(
        runtime
            .decide_child_approval(
                &pending[0].id,
                "cancel:reserved".into(),
                approval.id.clone(),
                true,
                None
            )
            .await
            .is_err()
    );
    runtime.cancel(&parent.id).await.unwrap();
    let approval = &pending[0].snapshot.as_ref().unwrap().approvals[0];
    assert!(
        runtime
            .decide_child_approval(
                &pending[0].id,
                "late-approval".into(),
                approval.id.clone(),
                true,
                None
            )
            .await
            .is_err()
    );
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            if runtime.get_run(&parent.id).await.unwrap().status == RunStatus::Canceled {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    assert!(
        runtime
            .child_invocation(&pending[0].id)
            .await
            .unwrap()
            .cancel_requested
    );
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

fn batch_sse() -> String {
    let mut events: Vec<serde_json::Value> = fixture::sse("delegating", None, false)
        .split("\n\n")
        .filter_map(|event| event.strip_prefix("data: "))
        .map(|event| serde_json::from_str(event).unwrap())
        .collect();
    let tail = events.split_off(events.len() - 2);
    for (index, id, name, input) in [
        (
            1,
            "delegate-first",
            "delegate_work",
            json!({"input":"same task"}),
        ),
        (
            2,
            "ordinary-middle",
            "delegate_plain",
            json!({"value":"ordinary result"}),
        ),
        (
            3,
            "delegate-last",
            "delegate_work",
            json!({"input":"same task"}),
        ),
    ] {
        events.extend([
            json!({"type":"content_block_start","index":index,"content_block":{"type":"tool_use","id":id,"name":name,"input":{}}}),
            json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":input.to_string()}}),
            json!({"type":"content_block_stop","index":index}),
        ]);
    }
    events.extend(tail);
    let delta = events.len() - 2;
    events[delta]["delta"]["stop_reason"] = json!("tool_use");
    events
        .into_iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect()
}

#[tokio::test]
async fn model_receives_each_mixed_batch_answer_under_original_provider_call_id() {
    let fixture =
        fixture::ModelFixture::start(vec![batch_sse(), fixture::sse("parent final", None, false)])
            .await;
    let directory = tempfile::tempdir().unwrap();
    let effects = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(
        directory.path().join("workspace.sqlite"),
        registry_model(effects.clone(), fixture::model(&fixture.base), false),
    )
    .await
    .unwrap();
    let parent = start(&runtime).await;
    let pending = children(&runtime, &parent.id, 2).await;
    assert_eq!(
        fixture.requests.lock().unwrap().len(),
        1,
        "cannot request next model turn before both child results are ready"
    );
    complete(&runtime, &pending[1]).await;
    complete(&runtime, &pending[0]).await;
    success(&runtime, &parent.id).await;
    let requests = fixture.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 2);
    let tools = requests[0]["tools"].as_array().unwrap();
    assert!(
        requests[0]["tools"]
            .to_string()
            .contains("Does the work in a workshop."),
        "{tools:?}"
    );
    assert!(tools.iter().any(|tool| tool["name"] == "delegate_work"));
    assert!(tools.iter().any(|tool| tool["name"] == "delegate_plain"));
    let answers: Vec<_> = requests[1]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().into_iter().flatten())
        .filter(|block| block["type"] == "tool_result")
        .collect();
    for (id, result) in [
        ("delegate-first", "child answer"),
        ("ordinary-middle", "ordinary result"),
        ("delegate-last", "child answer"),
    ] {
        let paired: Vec<_> = answers
            .iter()
            .filter(|answer| answer["tool_use_id"] == id)
            .collect();
        assert_eq!(
            paired.len(),
            1,
            "tool answers must be paired once by original provider ID: {answers:?}"
        );
        assert!(
            paired[0]["content"].to_string().contains(result),
            "answer pairing mismatch: {paired:?}"
        );
    }
    assert_eq!(effects.load(Ordering::SeqCst), 2);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn successful_sibling_does_not_clear_child_unknown_and_resolution_reuses_call() {
    let directory = tempfile::tempdir().unwrap();
    let fail = Arc::new(tokio::sync::Semaphore::new(0));
    let succeed = Arc::new(tokio::sync::Semaphore::new(0));
    let mut registry = Registry::new();
    let failure = fail.clone();
    registry
        .register_async_tool::<Input, String, _, _>("fault", "1", false, move |_, _| {
            let failure = failure.clone();
            async move {
                failure.acquire().await.unwrap().forget();
                Err(ruza::Error::Internal(
                    "effect pending manual verification".into(),
                ))
            }
        })
        .unwrap();
    let success_gate = succeed.clone();
    registry
        .register_async_tool::<Input, String, _, _>("finish", "1", false, move |_, input| {
            let success = success_gate.clone();
            async move {
                success.acquire().await.unwrap().forget();
                Ok(input.value)
            }
        })
        .unwrap();
    for (id, tool) in [("fault-child", "fault"), ("success-child", "finish")] {
        registry
            .register_agent(
                AgentDefinition::new(
                    id,
                    "1",
                    AgentModel::Scripted {
                        turns: vec![
                            ScriptedTurn::tool_call(
                                "effect",
                                tool,
                                json!({"value":"child effect"}),
                            ),
                            ScriptedTurn::text("child answer"),
                        ],
                    },
                )
                .with_tools([tool]),
            )
            .unwrap();
    }
    let bindings = [("fault", "fault-child"), ("success", "success-child")]
        .into_iter()
        .map(|(alias, id)| {
            registry
                .local_delegate_binding(
                    alias,
                    &DefinitionRef {
                        kind: DefinitionKind::Agent,
                        id: id.into(),
                        version: "1".into(),
                    },
                )
                .unwrap()
        })
        .collect();
    registry
        .register_agent(
            AgentDefinition::new(
                "parent",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("fault", "delegate_fault", json!({"input":"task"}))
                            .with_tool_call("success", "delegate_success", json!({"input":"task"})),
                        ScriptedTurn::text("parent final"),
                    ],
                },
            )
            .with_delegates(bindings),
        )
        .unwrap();
    let runtime = Runtime::open(directory.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let parent = start(&runtime).await;
    fail.add_permits(1);
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            if runtime.get_run(&parent.id).await.unwrap().status == RunStatus::OutcomeUnknown {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    succeed.add_permits(1);
    let state = tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let state = runtime.child_invocations(&parent.id).await.unwrap();
            if state.len() == 2
                && state
                    .iter()
                    .any(|child| child.request.binding.alias == "success" && child.applied)
            {
                break state;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        runtime.get_run(&parent.id).await.unwrap().status,
        RunStatus::OutcomeUnknown,
        "successful response must not overwrite unknown facts of other child invocations"
    );
    let unknown = state
        .iter()
        .find(|child| child.request.binding.alias == "fault")
        .unwrap();
    assert!(!unknown.applied);
    let call = unknown.snapshot.as_ref().unwrap().unknown_call_ids[0].clone();
    runtime
        .resolve_child_unknown(
            &unknown.id,
            "manual-reconciliation".into(),
            call,
            ruza::Resolution::Completed {
                output: json!("reconciled"),
            },
        )
        .await
        .unwrap();
    success(&runtime, &parent.id).await;
    let after = runtime.child_invocations(&parent.id).await.unwrap();
    assert_eq!(after.len(), 2);
    assert!(
        after
            .iter()
            .all(|child| child.applied && state.iter().any(|before| before.id == child.id))
    );
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn missing_persisted_child_link_rejects_reopen_without_recreating_work() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("workspace.sqlite");
    let effects = Arc::new(AtomicUsize::new(0));
    let turns = vec![
        ScriptedTurn::tool_call("delegate", "delegate_work", json!({"input":"task"})),
        ScriptedTurn::text("parent final"),
    ];
    let runtime = Runtime::open(&database, registry(effects.clone(), turns.clone(), false))
        .await
        .unwrap();
    let parent = start(&runtime).await;
    let pending = children(&runtime, &parent.id, 1).await;
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(&database),
    )
    .await
    .unwrap();
    sqlx::query("DELETE FROM child_invocations WHERE id=?")
        .bind(&pending[0].id)
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    assert!(
        matches!(
            Runtime::open(&database, registry(effects.clone(), turns, false)).await,
            Err(ruza::Error::Conflict(_))
        ),
        "missing association must reject cold recovery as an integrity error"
    );
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(&database),
    )
    .await
    .unwrap();
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM child_invocations")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        count, 0,
        "corrupted ledger must not automatically create replacement child"
    );
    let calls: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM calls WHERE kind='delegate' AND status='waiting_child'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(calls, 1);
    pool.close().await;
}

#[tokio::test]
async fn same_id_and_version_workflow_and_agent_use_the_agent_frozen_delegates() {
    let directory = tempfile::tempdir().unwrap();
    let effects = Arc::new(AtomicUsize::new(0));
    let mut registry = registry(
        effects.clone(),
        vec![
            ScriptedTurn::tool_call("delegate", "delegate_work", json!({"input":"task"})),
            ScriptedTurn::text("parent final"),
        ],
        false,
    );
    registry
        .register_workflow(ruza::Workflow::new(
            "parent",
            "1",
            ruza::WorkflowNode::Agent {
                id: "agent-node".into(),
                agent_id: "parent".into(),
                version: "1".into(),
            },
        ))
        .unwrap();
    let runtime = Runtime::open(directory.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let parent = runtime
        .start(StartRun::new(
            "same-id",
            thread.id,
            Target::new(TargetKind::Workflow, "parent"),
            json!("task"),
        ))
        .await
        .unwrap();
    let pending = children(&runtime, &parent.id, 1).await;
    complete(&runtime, &pending[0]).await;
    success(&runtime, &parent.id).await;
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert!(
        runtime
            .child_invocation(&pending[0].id)
            .await
            .unwrap()
            .applied
    );
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn later_child_approval_emits_observation_while_parent_already_suspended() {
    let directory = tempfile::tempdir().unwrap();
    let effects = Arc::new(AtomicUsize::new(0));
    let mut registry = registry(effects.clone(), vec![ScriptedTurn::text("unused")], false);
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let barrier = release.clone();
    registry
        .processors_mut()
        .register_output_step("hold", "1", json!({}), move |_, response, _| {
            let barrier = barrier.clone();
            async move {
                if !response.tool_calls.is_empty() {
                    barrier.acquire().await.unwrap().forget();
                }
                Ok(OutputStepDecision::Accept)
            }
        })
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "late-child",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("effect", "effect", json!({"value":"late"})),
                        ScriptedTurn::text("child answer"),
                    ],
                },
            )
            .with_tools(["effect"])
            .with_output_processors(vec![ProcessorRef::new("hold", "1", json!({}))]),
        )
        .unwrap();
    let bindings = [("early", "child"), ("late", "late-child")]
        .into_iter()
        .map(|(alias, id)| {
            registry
                .local_delegate_binding(
                    alias,
                    &DefinitionRef {
                        kind: DefinitionKind::Agent,
                        id: id.into(),
                        version: "1".into(),
                    },
                )
                .unwrap()
        })
        .collect();
    registry
        .register_agent(
            AgentDefinition::new(
                "observer",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("early", "delegate_early", json!({"input":"task"}))
                            .with_tool_call("late", "delegate_late", json!({"input":"task"})),
                        ScriptedTurn::text("parent final"),
                    ],
                },
            )
            .with_delegates(bindings),
        )
        .unwrap();
    let runtime = Runtime::open(directory.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let parent = runtime
        .start(StartRun::new(
            "observe",
            thread.id,
            Target::new(TargetKind::Agent, "observer"),
            json!("task"),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let state = runtime.child_invocations(&parent.id).await.unwrap();
            if runtime.get_run(&parent.id).await.unwrap().status == RunStatus::Suspended
                && state.len() == 2
                && state.iter().any(|child| {
                    child.request.binding.alias == "early"
                        && child
                            .snapshot
                            .as_ref()
                            .is_some_and(|snapshot| !snapshot.approvals.is_empty())
                })
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let cursor = runtime.events(&parent.id, 0, 1000).await.unwrap().next_seq;
    release.add_permits(1);
    let pending = children(&runtime, &parent.id, 2).await;
    assert_eq!(
        runtime.get_run(&parent.id).await.unwrap().status,
        RunStatus::Suspended
    );
    let late = pending
        .iter()
        .find(|child| child.request.binding.alias == "late")
        .unwrap();
    let events = runtime
        .events(&parent.id, cursor, 1000)
        .await
        .unwrap()
        .events;
    assert!(
        events
            .iter()
            .any(|event| event.payload["child_invocation_id"] == late.id),
        "second child approval must still backfill observation events while parent is suspended: {events:?}"
    );
    for child in pending.iter().rev() {
        complete(&runtime, child).await;
    }
    success(&runtime, &parent.id).await;
    assert_eq!(effects.load(Ordering::SeqCst), 2);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}
