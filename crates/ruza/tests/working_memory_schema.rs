#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::memory::{MemoryScope, WorkingMemoryPolicy, WorkingMemoryPolicyRef, WorkingMemoryTarget};
use ruza::{
    AgentDefinition, AgentModel, Error, Registry, RunStatus, Runtime, ScriptedTurn, StartRun,
    Target, TargetKind, Workflow, WorkflowNode,
};
use serde_json::{Value, json};
use std::time::Duration;

fn policy(version: &str) -> WorkingMemoryPolicy {
    let (template, schema) = if version == "1" {
        (
            r#"{"name":""}"#,
            json!({"type":"object","required":["name"],"properties":{"name":{"type":"string"}},"additionalProperties":false}),
        )
    } else {
        (
            r#"{"count":0}"#,
            json!({"type":"object","required":["count"],"properties":{"count":{"type":"integer"}},"additionalProperties":false}),
        )
    };
    WorkingMemoryPolicy {
        id: "profile".into(),
        version: version.into(),
        template: Some(template.into()),
        schema: Some(schema),
    }
}

fn registry(version: &str, target: WorkingMemoryTarget, approval: bool, content: &str) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_working_memory_policy(policy(version))
        .unwrap();
    registry
        .set_working_memory_policy(
            target,
            WorkingMemoryPolicyRef {
                id: "profile".into(),
                version: version.into(),
            },
        )
        .unwrap();
    registry
        .register_working_memory_tool(target, approval)
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "memory-flow",
            "1",
            WorkflowNode::tool("update", "ruza_memory_update"),
        ))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "memory-agent",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call(
                            "memory-call",
                            "ruza_memory_update",
                            json!({"expected_revision":0,"content":content}),
                        ),
                        ScriptedTurn::text("done"),
                    ],
                },
            )
            .with_tools(["ruza_memory_update"]),
        )
        .unwrap();
    registry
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

async fn pool(path: &std::path::Path) -> sqlx::SqlitePool {
    sqlx::SqlitePool::connect(&format!("sqlite://{}", path.display()))
        .await
        .unwrap()
}

#[test]
fn policy_registration_rejects_invalid_templates_versions_and_missing_binding() {
    let mut registry = Registry::new();
    let mut invalid = policy("1");
    invalid.template = Some(r#"{"name":9}"#.into());
    assert!(matches!(
        registry.register_working_memory_policy(invalid),
        Err(Error::Invalid(_))
    ));
    let mut external = policy("1");
    external.schema = Some(json!({"$ref":"file:///private/secret"}));
    assert!(registry.register_working_memory_policy(external).is_err());
    registry
        .register_working_memory_policy(policy("1"))
        .unwrap();
    assert!(matches!(
        registry.register_working_memory_policy(policy("1")),
        Err(Error::Conflict(_))
    ));
    assert!(
        registry
            .set_working_memory_policy(
                WorkingMemoryTarget::Thread,
                WorkingMemoryPolicyRef {
                    id: "profile".into(),
                    version: "missing".into()
                }
            )
            .is_err()
    );
}

#[tokio::test]
async fn template_is_virtual_and_manual_schema_failure_preserves_revision_and_content() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("memory.sqlite");
    let runtime = Runtime::open(&path, registry("1", WorkingMemoryTarget::Thread, false, ""))
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let scope = MemoryScope {
        resource_id: thread.resource_id,
        thread_id: Some(thread.id),
    };
    for _ in 0..2 {
        let memory = runtime.get_working_memory(&scope).await.unwrap().unwrap();
        assert_eq!(
            (memory.revision, memory.content.as_str()),
            (0, r#"{"name":""}"#)
        );
    }
    let db = pool(&path).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM working_memory")
            .fetch_one(&db)
            .await
            .unwrap(),
        0
    );
    for invalid in ["private-secret", r#"{"name":4}"#] {
        let error = runtime
            .update_working_memory(&scope, 0, invalid)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Invalid(_)));
        assert!(!error.to_string().contains("private-secret"));
    }
    let valid = r#"{"name":"中文"}"#;
    assert_eq!(
        runtime
            .update_working_memory(&scope, 0, valid)
            .await
            .unwrap()
            .revision,
        1
    );
    assert!(
        runtime
            .update_working_memory(&scope, 1, r#"{"name":false}"#)
            .await
            .is_err()
    );
    let memory = runtime.get_working_memory(&scope).await.unwrap().unwrap();
    assert_eq!((memory.revision, memory.content.as_str()), (1, valid));
    assert!(matches!(
        runtime.update_working_memory(&scope, 0, valid).await,
        Err(Error::Conflict(_))
    ));
}

#[tokio::test]
async fn policies_are_bound_independently_per_scope_and_experiments_remain_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = registry("1", WorkingMemoryTarget::Thread, false, "");
    registry
        .register_working_memory_policy(policy("2"))
        .unwrap();
    registry
        .set_working_memory_policy(
            WorkingMemoryTarget::Resource,
            WorkingMemoryPolicyRef {
                id: "profile".into(),
                version: "2".into(),
            },
        )
        .unwrap();
    let runtime = Runtime::open(dir.path().join("scope.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let scope = MemoryScope {
        resource_id: thread.resource_id,
        thread_id: Some(thread.id),
    };
    let resource = MemoryScope {
        resource_id: scope.resource_id.clone(),
        thread_id: None,
    };
    assert!(
        runtime
            .update_working_memory(&scope, 0, r#"{"count":1}"#)
            .await
            .is_err()
    );
    assert!(
        runtime
            .update_working_memory(&resource, 0, r#"{"name":"x"}"#)
            .await
            .is_err()
    );
    runtime
        .update_working_memory(&scope, 0, r#"{"name":"x"}"#)
        .await
        .unwrap();
    runtime
        .update_working_memory(&resource, 0, r#"{"count":1}"#)
        .await
        .unwrap();
    let experiment = runtime
        .create_thread(None, Some("experiment:isolated".into()))
        .await
        .unwrap();
    for thread_id in [None, Some(experiment.id)] {
        let scope = MemoryScope {
            resource_id: experiment.resource_id.clone(),
            thread_id,
        };
        assert!(matches!(
            runtime
                .update_working_memory(&scope, 0, r#"{"name":"x"}"#)
                .await,
            Err(Error::Conflict(_))
        ));
    }
}

#[tokio::test]
async fn workflow_and_agent_use_frozen_policy_after_reopen_and_current_rebinding() {
    for kind in [TargetKind::Workflow, TargetKind::Agent] {
        for target in [WorkingMemoryTarget::Thread, WorkingMemoryTarget::Resource] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("frozen.sqlite");
            let content = r#"{"name":"frozen"}"#;
            let runtime = Runtime::open(&path, registry("1", target, true, content))
                .await
                .unwrap();
            let thread = runtime.create_thread(None, None).await.unwrap();
            let scope = MemoryScope {
                resource_id: thread.resource_id,
                thread_id: match target {
                    WorkingMemoryTarget::Thread => Some(thread.id.clone()),
                    WorkingMemoryTarget::Resource => None,
                },
            };
            let id = if kind == TargetKind::Agent {
                "memory-agent"
            } else {
                "memory-flow"
            };
            let input = if kind == TargetKind::Agent {
                json!("save")
            } else {
                json!({"expected_revision":0,"content":content})
            };
            let run = runtime
                .start(StartRun::new(
                    "frozen",
                    &thread.id,
                    Target::new(kind.clone(), id),
                    input.clone(),
                ))
                .await
                .unwrap();
            let suspended = until(&runtime, &run.id, RunStatus::Suspended).await;
            let call = suspended.pending_approvals[0].call_id.clone();
            let db = pool(&path).await;
            let raw: String =
                sqlx::query_scalar("SELECT memory_snapshot FROM run_contexts WHERE run_id=?")
                    .bind(&run.id)
                    .fetch_one(&db)
                    .await
                    .unwrap();
            let snapshot: Vec<Value> = serde_json::from_str(&raw).unwrap();
            assert_eq!(snapshot[0]["revision"], 0);
            assert_eq!(
                snapshot[0]["policy"],
                serde_json::to_value(policy("1")).unwrap()
            );
            assert_eq!(
                sqlx::query_scalar::<_, i64>("SELECT count(*) FROM working_memory")
                    .fetch_one(&db)
                    .await
                    .unwrap(),
                0
            );
            db.close().await;
            runtime.shutdown(Duration::from_secs(5)).await.unwrap();
            drop(runtime);
            workspace_support::wait_for_release(&path).await;
            // The restart registers only v2; recovery must use the fully frozen v1 directly without consulting the registry.
            let runtime = Runtime::open(&path, registry("2", target, true, content))
                .await
                .unwrap();
            runtime.approve_tool_call(&run.id, &call).await.unwrap();
            until(&runtime, &run.id, RunStatus::Success).await;
            runtime.approve_tool_call(&run.id, &call).await.unwrap();
            let memory = runtime.get_working_memory(&scope).await.unwrap().unwrap();
            assert_eq!((memory.revision, memory.content.as_str()), (1, content));
            assert!(
                runtime
                    .update_working_memory(&scope, 1, content)
                    .await
                    .is_err()
            );
            runtime
                .update_working_memory(&scope, 1, r#"{"count":2}"#)
                .await
                .unwrap();
        }
    }
}

#[tokio::test]
async fn invalid_schema_tool_results_are_known_failures_without_memory_mutation() {
    for kind in [TargetKind::Workflow, TargetKind::Agent] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("invalid.sqlite");
        let runtime = Runtime::open(
            &path,
            registry("1", WorkingMemoryTarget::Thread, false, r#"{"name":99}"#),
        )
        .await
        .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let id = if kind == TargetKind::Agent {
            "memory-agent"
        } else {
            "memory-flow"
        };
        let input = if kind == TargetKind::Agent {
            json!("save")
        } else {
            json!({"expected_revision":0,"content":r#"{"name":99}"#})
        };
        let run = runtime
            .start(StartRun::new(
                "invalid",
                &thread.id,
                Target::new(kind, id),
                input,
            ))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let current = runtime.get_run(&run.id).await.unwrap();
                if matches!(current.status, RunStatus::Success | RunStatus::Failed) {
                    break;
                }
                assert_ne!(current.status, RunStatus::OutcomeUnknown);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let db = pool(&path).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM working_memory")
                .fetch_one(&db)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM calls WHERE run_id=? AND status='failed'"
            )
            .bind(&run.id)
            .fetch_one(&db)
            .await
            .unwrap(),
            1
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM calls WHERE run_id=? AND status='completed'"
            )
            .bind(&run.id)
            .fetch_one(&db)
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM tool_attempts WHERE status='failed'"
            )
            .fetch_one(&db)
            .await
            .unwrap(),
            1
        );
    }
}
