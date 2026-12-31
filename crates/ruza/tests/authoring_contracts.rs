//! Authoring name compatibility, frozen ownership and Unicode chunking contracts.
#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::{
    AgentDefinition, AgentModel, Error, ErrorCode, Registry, RunStatus, Runtime, ScriptedTurn,
    StartRun, Target, TargetKind, Workflow, WorkflowNode,
};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Clone, Debug, PartialEq)]
struct Observed {
    run: String,
    call: String,
    agent: Option<String>,
    workflow: Option<String>,
    version: String,
    input: Value,
}
type Observations = Arc<Mutex<Vec<Observed>>>;
fn forged(retry: bool) -> Value {
    json!({"agent_id":"forged-agent","workflow_id":"forged-workflow","requires_approval":false,"retry":retry})
}
fn owner_registry(observed: Observations, current: usize) -> Registry {
    let mut registry = Registry::new();
    for version in 1..=current {
        let label = version.to_string();
        let sink = observed.clone();
        let marker = label.clone();
        registry
            .register_tool::<Value, Value, _>("capture", &label, true, move |context, input| {
                let record = Observed {
                    run: context.run_id().into(),
                    call: context.tool_call_id().into(),
                    agent: context.agent_id().map(str::to_owned),
                    workflow: context.workflow_id().map(str::to_owned),
                    version: marker.clone(),
                    input: input.clone(),
                };
                let mut records = sink.lock().unwrap();
                let first = !records
                    .iter()
                    .any(|r| r.call == record.call && r.run == record.run);
                records.push(record);
                if first && input["retry"] == true {
                    Err(Error::KnownToolFailure {
                        code: ErrorCode::custom("retry-once"),
                        message: "retry".into(),
                        retryable: true,
                    })
                } else {
                    Ok(input)
                }
            })
            .unwrap();
        registry
            .set_current_definition(&ruza::DefinitionRef {
                kind: ruza::DefinitionKind::Tool,
                id: "capture".into(),
                version: label.clone(),
            })
            .unwrap();
        registry
            .register_agent(
                AgentDefinition::new(
                    "same-agent",
                    &label,
                    AgentModel::Scripted {
                        turns: vec![
                            ScriptedTurn::tool_call("wire", "capture", forged(false)),
                            ScriptedTurn::text("done"),
                        ],
                    },
                )
                .with_tools(["capture"]),
            )
            .unwrap();
        let mut body = WorkflowNode::tool("capture", "capture");
        if let WorkflowNode::Tool { retry, .. } = &mut body {
            retry.max_attempts = 2;
            retry.backoff_ms = 1;
        }
        registry
            .register_workflow(Workflow::new(
                "leaf",
                &label,
                WorkflowNode::sequence(
                    "root",
                    vec![
                        WorkflowNode::for_each("each", body, 2),
                        WorkflowNode::Agent {
                            id: "agent".into(),
                            agent_id: "same-agent".into(),
                            version: label.clone(),
                        },
                    ],
                ),
            ))
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "middle",
                &label,
                WorkflowNode::Workflow {
                    id: "child".into(),
                    workflow_id: "leaf".into(),
                    version: label.clone(),
                },
            ))
            .unwrap();
    }
    for (kind, id) in [
        (ruza::DefinitionKind::Tool, "capture"),
        (ruza::DefinitionKind::Agent, "same-agent"),
        (ruza::DefinitionKind::Workflow, "leaf"),
        (ruza::DefinitionKind::Workflow, "middle"),
    ] {
        registry
            .set_current_definition(&ruza::DefinitionRef {
                kind,
                id: id.into(),
                version: current.to_string(),
            })
            .unwrap();
    }
    registry
        .register_workflow(Workflow::new(
            "outer",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                max_concurrency: 2,
                branches: (1..=2)
                    .map(|version| WorkflowNode::Workflow {
                        id: format!("v{version}"),
                        workflow_id: "middle".into(),
                        version: version.to_string(),
                    })
                    .collect(),
            },
        ))
        .unwrap();
    registry
        .register_model_source(
            ruza::ModelRef {
                id: "source".into(),
                version: "1".into(),
            },
            "scripted model",
            AgentModel::Scripted {
                turns: vec![
                    ScriptedTurn::tool_call("configured-wire", "capture", forged(false)),
                    ScriptedTurn::text("configured-done"),
                ],
            },
        )
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "cfg-inner",
            "1",
            WorkflowNode::Agent {
                id: "agent".into(),
                agent_id: "configured".into(),
                version: "cfg-1".into(),
            },
        ))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "cfg-outer",
            "1",
            WorkflowNode::Workflow {
                id: "child".into(),
                workflow_id: "cfg-inner".into(),
                version: "1".into(),
            },
        ))
        .unwrap();
    registry
}
async fn until(runtime: &Runtime, id: &ruza::RunId, status: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == status {
                return run;
            }
            assert!(
                !matches!(
                    run.status,
                    RunStatus::Failed | RunStatus::Canceled | RunStatus::Tripwire
                ),
                "unexpected terminal status: {run:?}"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}
async fn approve_to_completion(runtime: &Runtime, id: &ruza::RunId) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == RunStatus::Success {
                break;
            }
            assert!(
                !matches!(run.status, RunStatus::Failed | RunStatus::OutcomeUnknown),
                "approval recovery failed: {run:?}"
            );
            for approval in run.pending_approvals {
                runtime
                    .approve_tool_call(id, &approval.call_id)
                    .await
                    .unwrap();
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
fn legacy_tool_flags(snapshot: &mut Value) -> usize {
    let mut changed = 0;
    if snapshot.get("input_schema").is_some()
        && snapshot.get("output_schema").is_some()
        && let Some(value) = snapshot.as_object_mut().unwrap().remove("require_approval")
    {
        snapshot["requires_approval"] = value;
        changed += 1;
    }
    if let Some(tools) = snapshot.get_mut("tools").and_then(Value::as_array_mut) {
        for tool in tools {
            changed += legacy_tool_flags(tool);
        }
    }
    if let Some(deps) = snapshot
        .get_mut("dependencies")
        .and_then(Value::as_object_mut)
    {
        for dependency in deps.values_mut() {
            changed += legacy_tool_flags(dependency);
        }
    }
    changed
}
async fn rewrite_legacy_flags(db: &std::path::Path) {
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", db.display()))
        .await
        .unwrap();
    let mut changes = 0;
    for table in ["registered_definitions", "definitions"] {
        let rows: Vec<(i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT rowid,data FROM {table}"
        )))
        .fetch_all(&pool)
        .await
        .unwrap();
        for (rowid, text) in rows {
            let mut snapshot: Value = serde_json::from_str(&text).unwrap();
            changes += legacy_tool_flags(&mut snapshot);
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {table} SET data=? WHERE rowid=?"
            )))
            .bind(serde_json::to_string(&snapshot).unwrap())
            .bind(rowid)
            .execute(&pool)
            .await
            .unwrap();
        }
    }
    assert!(
        changes >= 10,
        "root tool and multi-layer dependency snapshots not covered"
    );
    pool.close().await;
}

#[tokio::test]
async fn legacy_flags_and_exact_owners_survive_nested_parallel_loop_retry_and_cfg_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("db.sqlite");
    let observed: Observations = Arc::default();
    let runtime = Runtime::open(&db, owner_registry(observed.clone(), 2))
        .await
        .unwrap();
    let config:ruza::AgentConfig=serde_json::from_value(json!({"model_ref":{"id":"source","version":"1"},"instructions":"test","tool_refs":[{"kind":"tool","id":"capture","version":"1"}]})).unwrap();
    runtime
        .save_agent_draft("configured", 0, config)
        .await
        .unwrap();
    runtime.publish_agent_config("configured", 1).await.unwrap();
    let mut ids = Vec::new();
    for name in ["outer", "cfg-outer"] {
        let thread = runtime.create_thread(None, None).await.unwrap();
        let input = if name == "outer" {
            json!([forged(true), forged(true)])
        } else {
            forged(false)
        };
        let run = runtime
            .start(
                StartRun::new(
                    name,
                    thread.id,
                    Target::new(TargetKind::Workflow, name),
                    input,
                )
                .with_request_context(forged(false)),
            )
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::Suspended).await;
        ids.push(run.id);
    }
    assert!(observed.lock().unwrap().is_empty());
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    rewrite_legacy_flags(&db).await;
    // A same-named v3 becomes current; old approvals must stay bound to the frozen v1/v2 definitions.
    let runtime = Runtime::open(&db, owner_registry(observed.clone(), 3))
        .await
        .unwrap();
    for id in &ids {
        approve_to_completion(&runtime, id).await;
    }
    let thread = runtime.create_thread(None, None).await.unwrap();
    let mut target = Target::new(TargetKind::Agent, "same-agent");
    target.version = Some("1".into());
    let root = runtime
        .start(
            StartRun::new(
                "root-agent",
                thread.id,
                target,
                json!(forged(false).to_string()),
            )
            .with_request_context(forged(false)),
        )
        .await
        .unwrap();
    approve_to_completion(&runtime, &root.id).await;
    let records = observed.lock().unwrap().clone();
    assert_eq!(records.len(), 12);
    for record in &records {
        assert!(!record.call.is_empty());
        assert_ne!(record.version, "3");
        assert_ne!(record.agent.as_deref(), Some("forged-agent"));
        assert_ne!(record.workflow.as_deref(), Some("forged-workflow"));
        if record.run == root.id {
            assert_eq!(record.agent.as_deref(), Some("same-agent"));
            assert_eq!(record.workflow, None);
            assert_eq!(record.version, "1");
        } else if record.run == ids[1] {
            assert_eq!(record.agent.as_deref(), Some("configured"));
            assert_eq!(record.workflow.as_deref(), Some("cfg-inner"));
            assert_eq!(record.version, "1");
        } else if record.input["retry"] == true {
            assert_eq!(record.agent, None);
            assert_eq!(record.workflow.as_deref(), Some("leaf"));
            let attempts = records
                .iter()
                .filter(|r| r.call == record.call && r.run == record.run)
                .collect::<Vec<_>>();
            assert_eq!(attempts.len(), 2);
            assert_eq!(attempts[0], attempts[1]);
        } else {
            assert_eq!(record.agent.as_deref(), Some("same-agent"));
            assert_eq!(record.workflow.as_deref(), Some("leaf"));
        }
    }
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[test]
fn tool_flag_dto_alias_is_read_only_and_does_not_touch_schema_fields() {
    for approval in [false, true] {
        let old = json!({"id":"tool","version":"1","input_schema":{"type":"object","properties":{"requires_approval":{"type":"boolean"}}},"output_schema":{"requires_approval":false},"requires_approval":approval});
        let definition: ruza::ToolDefinition = serde_json::from_value(old.clone()).unwrap();
        assert_eq!(definition.require_approval, approval);
        let wire = serde_json::to_value(definition).unwrap();
        assert_eq!(wire["require_approval"], approval);
        assert!(wire.get("requires_approval").is_none());
        assert_eq!(wire["input_schema"], old["input_schema"]);
        assert_eq!(wire["output_schema"], old["output_schema"]);
        for value in [Value::Null, json!(approval)] {
            let mut duplicate = old.clone();
            duplicate["require_approval"] = value;
            assert!(serde_json::from_value::<ruza::ToolDefinition>(duplicate).is_err());
        }
        let mut missing = old.clone();
        missing.as_object_mut().unwrap().remove("requires_approval");
        assert!(serde_json::from_value::<ruza::ToolDefinition>(missing).is_err());
        let mut invalid = old;
        invalid["requires_approval"] = Value::Null;
        assert!(serde_json::from_value::<ruza::ToolDefinition>(invalid).is_err());
    }
}

#[tokio::test]
async fn real_permission_schema_or_unknown_snapshot_changes_still_conflict() {
    for change in ["permission", "schema", "unknown"] {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("db.sqlite");
        let observed: Observations = Arc::default();
        let runtime = Runtime::open(&db, owner_registry(observed.clone(), 2))
            .await
            .unwrap();
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
        drop(runtime);
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", db.display()))
            .await
            .unwrap();
        let row: (i64, String) = sqlx::query_as(
            "SELECT rowid,data FROM registered_definitions WHERE id='capture' AND version='1'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let mut snapshot: Value = serde_json::from_str(&row.1).unwrap();
        assert_eq!(snapshot["require_approval"], true);
        match change {
            "permission" => snapshot["require_approval"] = json!(false),
            "schema" => snapshot["input_schema"]["additionalProperties"] = json!(false),
            _ => snapshot["future_constraint"] = json!({"value":true}),
        }
        sqlx::query("UPDATE registered_definitions SET data=? WHERE rowid=?")
            .bind(serde_json::to_string(&snapshot).unwrap())
            .bind(row.0)
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        assert!(
            matches!(
                Runtime::open(&db, owner_registry(observed.clone(), 2)).await,
                Err(Error::Conflict(_))
            ),
            "real definition change should be rejected: {change}"
        );
        assert!(observed.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn chunk_options_aliases_keep_unicode_overlap_and_persistent_chunk_identity() {
    use ruza::{
        memory::MemoryScope,
        retrieval::{ChunkOptions, ChunkStrategy, Document, DocumentFormat, chunk_document},
    };
    let old: ChunkOptions =
        serde_json::from_value(json!({"max_chars":4,"overlap_chars":1,"strategy":"character"}))
            .unwrap();
    let current = ChunkOptions {
        max_size: 4,
        overlap: 1,
        strategy: ChunkStrategy::Character,
    };
    assert_eq!(old, current);
    assert_eq!(
        serde_json::to_value(old).unwrap(),
        json!({"max_size":4,"overlap":1,"strategy":"character"})
    );
    for value in [Value::Null, json!(4)] {
        assert!(
            serde_json::from_value::<ChunkOptions>(
                json!({"max_chars":4,"max_size":value,"overlap_chars":1,"strategy":"character"})
            )
            .is_err()
        );
    }
    for value in [Value::Null, json!(1)] {
        assert!(
            serde_json::from_value::<ChunkOptions>(
                json!({"max_chars":4,"overlap_chars":1,"overlap":value,"strategy":"character"})
            )
            .is_err()
        );
    }
    let document = Document {
        source_id: "unicode".into(),
        metadata: Default::default(),
        format: DocumentFormat::Text,
        content: "中🙂ab中字🙂cd中".into(),
    };
    let chunks = chunk_document(&document, current).unwrap();
    assert_eq!(chunks, vec!["中🙂ab", "b中字🙂", "🙂cd中"]);
    assert_eq!(chunk_document(&document, old).unwrap(), chunks);
    for pair in chunks.windows(2) {
        assert_eq!(pair[0].chars().last(), pair[1].chars().next());
    }
    for strategy in [ChunkStrategy::Recursive, ChunkStrategy::Markdown] {
        let format = if strategy == ChunkStrategy::Markdown {
            DocumentFormat::Markdown
        } else {
            DocumentFormat::Text
        };
        let document = Document {
            format,
            content: "# 中文\n\n第一段🙂。第二段中文。\n\n结尾。".into(),
            ..document.clone()
        };
        let old: ChunkOptions =
            serde_json::from_value(json!({"max_chars":8,"overlap_chars":2,"strategy":strategy}))
                .unwrap();
        let current = ChunkOptions {
            max_size: 8,
            overlap: 2,
            strategy,
        };
        assert_eq!(
            chunk_document(&document, old).unwrap(),
            chunk_document(&document, current).unwrap()
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), Registry::new())
        .await
        .unwrap();
    let mut results = Vec::new();
    for options in [old, current] {
        let thread = runtime.create_thread(None, None).await.unwrap();
        let scope = MemoryScope {
            resource_id: thread.resource_id,
            thread_id: Some(thread.id),
        };
        assert_eq!(
            runtime
                .ingest_keyword_document(&scope, &document, options)
                .await
                .unwrap(),
            1
        );
        let first = runtime.search_keywords(&scope, "中", 20).await.unwrap();
        assert!(!first.is_empty());
        assert!(first.iter().all(|h| h.version == 1));
        assert_eq!(
            runtime
                .ingest_keyword_document(&scope, &document, options)
                .await
                .unwrap(),
            2
        );
        let next = runtime.search_keywords(&scope, "中", 20).await.unwrap();
        assert!(next.iter().all(|h| h.version == 2));
        results.push((first, next));
    }
    assert_eq!(results[0], results[1]);
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}
