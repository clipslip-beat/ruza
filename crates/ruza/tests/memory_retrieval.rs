#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::{
    Registry, Runtime,
    memory::{ContextWindow, MemoryScope},
    retrieval::Embedder,
};

struct FakeEmbedding;
impl Embedder for FakeEmbedding {
    fn model_id(&self) -> &str {
        "fake-v1"
    }
    fn embed<'a>(
        &'a self,
        text: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ruza::Result<Vec<f64>>> + Send + 'a>>
    {
        Box::pin(async move {
            // A two-character marker is exactly one chunk at chunk size 2.
            if text == "ER" {
                return Err(ruza::Error::Internal("simulated failure".into()));
            }
            Ok(if text.contains('猫') {
                vec![1.0, 0.1]
            } else {
                vec![0.1, 1.0]
            })
        })
    }
}

#[tokio::test]
async fn memory_cas_scope_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    let thread = runtime
        .create_thread(None, Some("alice".into()))
        .await
        .unwrap();
    let scope = MemoryScope {
        resource_id: "alice".into(),
        thread_id: Some(thread.id.clone()),
    };
    let wrong = MemoryScope {
        resource_id: "bob".into(),
        thread_id: Some(thread.id.clone()),
    };
    assert!(runtime.get_working_memory(&wrong).await.is_err());
    assert_eq!(
        runtime
            .update_working_memory(&scope, 0, "first")
            .await
            .unwrap()
            .revision,
        1
    );
    assert!(
        runtime
            .update_working_memory(&scope, 0, "lost")
            .await
            .is_err()
    );
    assert_eq!(
        runtime
            .update_working_memory(&scope, 1, "second")
            .await
            .unwrap()
            .revision,
        2
    );
    assert!(
        runtime
            .context_messages(
                &scope,
                ContextWindow {
                    last_messages: 2,
                    max_chars: 10
                }
            )
            .await
            .unwrap()
            .is_empty()
    );
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    let memory = runtime.get_working_memory(&scope).await.unwrap().unwrap();
    assert_eq!((memory.revision, memory.content.as_str()), (2, "second"));
}

#[tokio::test]
async fn retrieval_is_atomic_scoped_persistent_and_deletable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    let a = runtime.create_thread(None, Some("a".into())).await.unwrap();
    let b = runtime.create_thread(None, Some("b".into())).await.unwrap();
    let scope = MemoryScope {
        resource_id: "a".into(),
        thread_id: Some(a.id),
    };
    let other = MemoryScope {
        resource_id: "b".into(),
        thread_id: Some(b.id),
    };
    assert_eq!(
        runtime
            .ingest_text(&scope, "source", "猫咪狗狗", 2, &FakeEmbedding)
            .await
            .unwrap(),
        1
    );
    assert!(
        runtime
            .ingest_text(&scope, "source", "ER", 2, &FakeEmbedding)
            .await
            .is_err()
    );
    let hits = runtime
        .search(&scope, "猫", 1, &FakeEmbedding)
        .await
        .unwrap();
    assert_eq!(
        (&hits[0].source_id, hits[0].version, &hits[0].text),
        (&"source".to_string(), 1, &"猫咪".to_string())
    );
    assert!(
        runtime
            .search(&other, "猫", 10, &FakeEmbedding)
            .await
            .unwrap()
            .is_empty()
    );
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    assert_eq!(
        runtime
            .search(&scope, "猫", 1, &FakeEmbedding)
            .await
            .unwrap()[0]
            .version,
        1
    );
    assert!(runtime.delete_document(&scope, "source").await.unwrap());
    assert!(
        runtime
            .search(&scope, "猫", 1, &FakeEmbedding)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(runtime.list_documents(&scope).await.unwrap().is_empty());
    assert_eq!(
        runtime
            .search_version(&scope, "猫", 1, &FakeEmbedding, Some(("source", 1)))
            .await
            .unwrap()[0]
            .text,
        "猫咪"
    );
    assert_eq!(
        runtime
            .ingest_text(&scope, "source", "新猫", 2, &FakeEmbedding)
            .await
            .unwrap(),
        3
    );
    assert_eq!(runtime.list_documents(&scope).await.unwrap()[0].version, 3);
}

#[tokio::test]
async fn experiment_resources_reject_memory_and_document_writes() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), Registry::new())
        .await
        .unwrap();
    let thread = runtime
        .create_thread(None, Some("experiment:example".into()))
        .await
        .unwrap();
    for thread_id in [None, Some(thread.id)] {
        let scope = MemoryScope {
            resource_id: "experiment:example".into(),
            thread_id,
        };
        assert!(matches!(
            runtime.update_working_memory(&scope, 0, "content").await,
            Err(ruza::Error::Conflict(_))
        ));
        assert!(matches!(
            runtime
                .ingest_text(&scope, "source", "text", 4, &FakeEmbedding)
                .await,
            Err(ruza::Error::Conflict(_))
        ));
        assert!(matches!(
            runtime
                .ingest_keyword_text(&scope, "source", "text", 4)
                .await,
            Err(ruza::Error::Conflict(_))
        ));
        assert!(matches!(
            runtime.delete_document(&scope, "source").await,
            Err(ruza::Error::Conflict(_))
        ));
    }
}

#[tokio::test]
async fn keyword_search_unicode_scope_versions_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    let a = runtime.create_thread(None, Some("a".into())).await.unwrap();
    let b = runtime.create_thread(None, Some("b".into())).await.unwrap();
    let scope = MemoryScope {
        resource_id: "a".into(),
        thread_id: Some(a.id),
    };
    let other = MemoryScope {
        resource_id: "b".into(),
        thread_id: Some(b.id),
    };
    runtime
        .ingest_keyword_text(&scope, "doc", "中文检索支持引号 \"quoted\" 和 Rust", 100)
        .await
        .unwrap();
    runtime
        .ingest_keyword_text(&other, "doc", "中文检索其他资源", 100)
        .await
        .unwrap();
    let hits = runtime
        .search_keywords(&scope, "中文检索", 1)
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].score_kind, "fts5_bm25");
    assert!(hits[0].text.contains("Rust"));
    assert_eq!(
        runtime.search_keywords(&scope, "中文", 2).await.unwrap()[0].score_kind,
        "keyword_substring"
    );
    assert_eq!(
        runtime
            .search_keywords(&scope, "\"quoted\"", 2)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        runtime
            .search_keywords(&other, "Rust", 2)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        runtime.list_documents(&scope).await.unwrap()[0].model_id,
        None
    );
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    assert_eq!(
        runtime
            .search_keywords(&scope, "中文检索", 2)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(runtime.delete_document(&scope, "doc").await.unwrap());
    assert!(
        runtime
            .search_keywords(&scope, "中文检索", 2)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        runtime
            .ingest_keyword_text(&scope, "doc", "新的中文检索", 100)
            .await
            .unwrap(),
        3
    );
}

#[tokio::test]
async fn suspended_run_blocks_thread_and_resource_memory_updates() {
    use ruza::{RunStatus, StartRun, Target, TargetKind, Workflow, WorkflowNode};
    use serde_json::json;
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_workflow(Workflow::new(
            "wait",
            "1",
            WorkflowNode::wait_input::<String>("input", "Please enter input"),
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime
        .create_thread(None, Some("owner".into()))
        .await
        .unwrap();
    let run = runtime
        .start(StartRun::new(
            "request",
            &thread.id,
            Target::new(TargetKind::Workflow, "wait"),
            json!("input"),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if runtime.get_run(&run.id).await.unwrap().status == RunStatus::Suspended {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    for thread_id in [None, Some(thread.id)] {
        let scope = MemoryScope {
            resource_id: "owner".into(),
            thread_id,
        };
        assert!(matches!(
            runtime.update_working_memory(&scope, 0, "blocked").await,
            Err(ruza::Error::Conflict(_))
        ));
        assert!(runtime.get_working_memory(&scope).await.unwrap().is_none());
    }
}

fn memory_tool_registry(
    target: ruza::memory::WorkingMemoryTarget,
    agent_input: Option<serde_json::Value>,
) -> Registry {
    use ruza::{AgentDefinition, AgentModel, Workflow, WorkflowNode};
    let mut registry = Registry::new();
    registry.register_working_memory_tool(target, true).unwrap();
    registry
        .register_workflow(Workflow::new(
            "memory-flow",
            "1",
            WorkflowNode::tool("update", "ruza_memory_update"),
        ))
        .unwrap();
    if let Some(input) = agent_input {
        use ruza::ScriptedTurn;
        let turn = |content: Vec<ScriptedTurn>| content.into_iter().collect::<ScriptedTurn>();
        let call = ScriptedTurn::tool_call("memory-call", "ruza_memory_update", input);
        let mut agent = AgentDefinition::new(
            "memory-agent",
            "1",
            AgentModel::Scripted {
                turns: vec![turn(vec![call]), turn(vec![ScriptedTurn::text("done")])],
            },
        );
        agent.tools = vec!["ruza_memory_update".into()];
        registry.register_agent(agent).unwrap();
    }
    registry
}

async fn await_memory_status(
    runtime: &Runtime,
    id: &ruza::RunId,
    desired: ruza::RunStatus,
) -> ruza::Run {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == desired {
                break run;
            }
            assert!(
                !matches!(
                    run.status,
                    ruza::RunStatus::Failed | ruza::RunStatus::OutcomeUnknown
                ),
                "unexpected: {:?}",
                run.error
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn builtin_memory_tool_workflow_approval_and_reopen_apply_once() {
    use ruza::{RunStatus, StartRun, Target, TargetKind};
    use serde_json::json;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let runtime = Runtime::open(
        &path,
        memory_tool_registry(ruza::memory::WorkingMemoryTarget::Thread, None),
    )
    .await
    .unwrap();
    let thread = runtime
        .create_thread(None, Some("owner".into()))
        .await
        .unwrap();
    let scope = MemoryScope {
        resource_id: "owner".into(),
        thread_id: Some(thread.id.clone()),
    };
    runtime
        .update_working_memory(&scope, 0, "original")
        .await
        .unwrap();
    let input = json!({"expected_revision":1,"content":"updated"});
    let run = runtime
        .start(StartRun::new(
            "memory-workflow",
            &thread.id,
            Target::new(TargetKind::Workflow, "memory-flow"),
            input,
        ))
        .await
        .unwrap();
    let waiting = await_memory_status(&runtime, &run.id, RunStatus::Suspended).await;
    let approval = &waiting.pending_approvals[0].call_id;
    runtime.approve_tool_call(&run.id, approval).await.unwrap();
    runtime.approve_tool_call(&run.id, approval).await.unwrap();
    await_memory_status(&runtime, &run.id, RunStatus::Success).await;
    let snapshot: String =
        sqlx::query_scalar("SELECT memory_snapshot FROM run_contexts WHERE run_id=?")
            .bind(&run.id)
            .fetch_one(
                &sqlx::SqlitePool::connect(&format!("sqlite://{}", path.display()))
                    .await
                    .unwrap(),
            )
            .await
            .unwrap();
    assert!(snapshot.contains("original"));
    assert!(!snapshot.contains("updated"));
    assert_eq!(
        runtime
            .get_working_memory(&scope)
            .await
            .unwrap()
            .unwrap()
            .revision,
        2
    );
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(
        &path,
        memory_tool_registry(ruza::memory::WorkingMemoryTarget::Thread, None),
    )
    .await
    .unwrap();
    let saved = runtime.get_working_memory(&scope).await.unwrap().unwrap();
    assert_eq!((saved.revision, saved.content.as_str()), (2, "updated"));
    let resource = MemoryScope {
        resource_id: "owner".into(),
        thread_id: None,
    };
    assert!(
        runtime
            .get_working_memory(&resource)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn builtin_memory_tool_agent_updates_owned_resource() {
    use ruza::{RunStatus, StartRun, Target, TargetKind};
    use serde_json::json;
    let dir = tempfile::tempdir().unwrap();
    let scope = MemoryScope {
        resource_id: "owner".into(),
        thread_id: None,
    };
    let input = json!({"expected_revision":1,"content":"agent updated"});
    let runtime = Runtime::open(
        dir.path().join("db.sqlite"),
        memory_tool_registry(ruza::memory::WorkingMemoryTarget::Resource, Some(input)),
    )
    .await
    .unwrap();
    let thread = runtime
        .create_thread(None, Some("owner".into()))
        .await
        .unwrap();
    runtime
        .update_working_memory(&scope, 0, "original")
        .await
        .unwrap();
    let run = runtime
        .start(StartRun::new(
            "memory-agent",
            &thread.id,
            Target::new(TargetKind::Agent, "memory-agent"),
            json!("update"),
        ))
        .await
        .unwrap();
    let waiting = await_memory_status(&runtime, &run.id, RunStatus::Suspended).await;
    runtime
        .approve_tool_call(&waiting.id, &waiting.pending_approvals[0].call_id)
        .await
        .unwrap();
    await_memory_status(&runtime, &run.id, RunStatus::Success).await;
    let memory = runtime.get_working_memory(&scope).await.unwrap().unwrap();
    assert_eq!(
        (memory.revision, memory.content.as_str()),
        (2, "agent updated")
    );
    let thread_scope = MemoryScope {
        resource_id: "owner".into(),
        thread_id: Some(thread.id),
    };
    assert!(
        runtime
            .get_working_memory(&thread_scope)
            .await
            .unwrap()
            .is_none()
    );
}

#[test]
fn builtin_memory_schema_rejects_model_scope_override() {
    use ruza::memory::{MemoryUpdateInput, WorkingMemoryTarget};
    use serde_json::json;
    let input = json!({"scope":{"resource_id":"other","thread_id":null},"expected_revision":0,"content":"bad"});
    assert!(serde_json::from_value::<MemoryUpdateInput>(input.clone()).is_err());
    let registry = memory_tool_registry(WorkingMemoryTarget::Thread, None);
    let catalog = registry.catalog();
    let tool = catalog
        .tools
        .iter()
        .find(|tool| tool.id == "ruza_memory_update")
        .unwrap();
    let validator = jsonschema::validator_for(&tool.input_schema).unwrap();
    assert!(!validator.is_valid(&input));
    assert!(validator.is_valid(&json!({"expected_revision":0,"content":"ok"})));
}

#[tokio::test]
async fn builtin_memory_agent_reports_stale_revision_without_mutation() {
    use ruza::{RunStatus, StartRun, Target, TargetKind};
    use serde_json::json;
    let input = json!({"expected_revision":0,"content":"bad"});
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(
        dir.path().join("db.sqlite"),
        memory_tool_registry(ruza::memory::WorkingMemoryTarget::Resource, Some(input)),
    )
    .await
    .unwrap();
    let thread = runtime
        .create_thread(None, Some("owner".into()))
        .await
        .unwrap();
    let scope = MemoryScope {
        resource_id: "owner".into(),
        thread_id: None,
    };
    runtime
        .update_working_memory(&scope, 0, "original")
        .await
        .unwrap();
    let run = runtime
        .start(StartRun::new(
            "agent-error",
            &thread.id,
            Target::new(TargetKind::Agent, "memory-agent"),
            json!("update"),
        ))
        .await
        .unwrap();
    let waiting = await_memory_status(&runtime, &run.id, RunStatus::Suspended).await;
    runtime
        .approve_tool_call(&waiting.id, &waiting.pending_approvals[0].call_id)
        .await
        .unwrap();
    await_memory_status(&runtime, &run.id, RunStatus::Success).await;
    let memory = runtime.get_working_memory(&scope).await.unwrap().unwrap();
    assert_eq!((memory.revision, memory.content.as_str()), (1, "original"));
    let events = runtime.events(&run.id, 0, 100).await.unwrap();
    assert!(
        events
            .events
            .iter()
            .any(|event| event.event_type == "tool-result"
                && event.payload["error"]["code"] == "memory_revision_conflict")
    );
}

#[tokio::test]
async fn agent_memory_update_is_denied_for_experiment_resources() {
    use ruza::{RunStatus, StartRun, Target, TargetKind};
    use serde_json::json;
    let dir = tempfile::tempdir().unwrap();
    let input = json!({"expected_revision":0,"content":"forbidden"});
    let runtime = Runtime::open(
        dir.path().join("db.sqlite"),
        memory_tool_registry(ruza::memory::WorkingMemoryTarget::Resource, Some(input)),
    )
    .await
    .unwrap();
    let thread = runtime
        .create_thread(None, Some("experiment:case".into()))
        .await
        .unwrap();
    let scope = MemoryScope {
        resource_id: "experiment:case".into(),
        thread_id: None,
    };
    let run = runtime
        .start(StartRun::new(
            "experiment-agent",
            &thread.id,
            Target::new(TargetKind::Agent, "memory-agent"),
            json!("update"),
        ))
        .await
        .unwrap();
    let waiting = await_memory_status(&runtime, &run.id, RunStatus::Suspended).await;
    runtime
        .approve_tool_call(&waiting.id, &waiting.pending_approvals[0].call_id)
        .await
        .unwrap();
    await_memory_status(&runtime, &run.id, RunStatus::Success).await;
    assert!(runtime.get_working_memory(&scope).await.unwrap().is_none());
    let events = runtime.events(&run.id, 0, 100).await.unwrap();
    assert!(
        events
            .events
            .iter()
            .any(|event| event.event_type == "tool-result"
                && event.payload["error"]["code"] == "memory_scope_denied")
    );
}

#[tokio::test]
async fn documents_are_converted_chunked_ingested_and_retrieved() {
    use ruza::retrieval::{
        ChunkOptions, ChunkStrategy, Document, DocumentFormat, chunk_document, document_text,
    };
    let options = ChunkOptions {
        max_size: 18,
        overlap: 4,
        strategy: ChunkStrategy::Recursive,
    };
    let markdown = Document {
        source_id: "manual".into(),
        metadata: Default::default(),
        format: DocumentFormat::Markdown,
        content: "# 标题\n\n中文检索说明第一段。\n\n第二段包含边界信息。".into(),
    };
    let chunks = chunk_document(&markdown, options).unwrap();
    assert!(chunks[0].contains("标题"));
    assert!(chunks.len() > 1);
    for pair in chunks.windows(2) {
        // The last `overlap` characters of the previous chunk must match the start of the next chunk.
        let mut tail = pair[0].chars().rev().take(4).collect::<Vec<_>>();
        tail.reverse();
        assert_eq!(tail, pair[1].chars().take(4).collect::<Vec<_>>());
    }
    let plain = Document {
        source_id: "plain".into(),
        metadata: Default::default(),
        format: DocumentFormat::Text,
        content: "中文🙂text".into(),
    };
    assert_eq!(document_text(&plain).unwrap(), "中文🙂text");
    let html = Document {
        source_id: "html".into(),
        metadata: Default::default(),
        format: DocumentFormat::Html,
        content: "<h1>网页标题</h1><p>安全 &amp; 正确</p>".into(),
    };
    let html_text = document_text(&html).unwrap();
    assert!(html_text.contains("网页标题") && html_text.contains("安全 & 正确"));
    let json = Document {
        source_id: "json".into(),
        metadata: Default::default(),
        format: DocumentFormat::Json,
        content: "{\"name\":\"中文\"}".into(),
    };
    assert!(document_text(&json).unwrap().contains("中文"));
    assert!(
        document_text(&Document {
            content: "{".into(),
            ..json.clone()
        })
        .is_err()
    );
    assert!(
        chunk_document(
            &markdown,
            ChunkOptions {
                max_size: 4,
                overlap: 4,
                strategy: ChunkStrategy::Character
            }
        )
        .is_err()
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    let thread = runtime
        .create_thread(None, Some("owner".into()))
        .await
        .unwrap();
    let scope = MemoryScope {
        resource_id: "owner".into(),
        thread_id: Some(thread.id),
    };
    assert_eq!(
        runtime
            .ingest_keyword_document(&scope, &markdown, options)
            .await
            .unwrap(),
        1
    );
    let hits = runtime
        .search_keywords(&scope, "中文检索", 3)
        .await
        .unwrap();
    assert_eq!(hits[0].source_id, "manual");
    assert_eq!(hits[0].version, 1);
    assert_eq!(
        runtime
            .ingest_document(&scope, &html, options, &FakeEmbedding)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        runtime
            .search(&scope, "网页", 3, &FakeEmbedding)
            .await
            .unwrap()[0]
            .source_id,
        "html"
    );
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    assert_eq!(
        runtime
            .search_keywords(&scope, "中文检索", 3)
            .await
            .unwrap()[0]
            .version,
        1
    );
}

#[test]
fn chunk_strategies_respect_boundaries_and_are_deterministic() {
    use ruza::retrieval::{ChunkOptions, ChunkStrategy, Document, DocumentFormat, chunk_document};
    let text = Document {
        source_id: "text".into(),
        metadata: Default::default(),
        format: DocumentFormat::Text,
        content: "第一句说明检索。第二句继续说明🙂。第三句结束".into(),
    };
    let options = |strategy| ChunkOptions {
        max_size: 12,
        overlap: 2,
        strategy,
    };
    // Character mode uses a fixed window: every chunk except the last has exactly 12 characters.
    let fixed = chunk_document(&text, options(ChunkStrategy::Character)).unwrap();
    assert!(
        fixed[..fixed.len() - 1]
            .iter()
            .all(|c| c.chars().count() == 12)
    );
    // Recursive mode prefers splitting after a CJK full stop, and the result is deterministic.
    let recursive = chunk_document(&text, options(ChunkStrategy::Recursive)).unwrap();
    assert!(recursive[0].ends_with('。'), "{recursive:?}");
    assert_eq!(
        recursive,
        chunk_document(&text, options(ChunkStrategy::Recursive)).unwrap()
    );
    for chunks in [&fixed, &recursive] {
        // Joining the chunks without their overlap restores the full text: nothing truncated, nothing dropped.
        let mut rebuilt: Vec<char> = chunks[0].chars().collect();
        for chunk in &chunks[1..] {
            rebuilt.extend(chunk.chars().skip(2));
        }
        assert_eq!(rebuilt.into_iter().collect::<String>(), text.content);
    }
    let markdown = Document {
        source_id: "md".into(),
        metadata: Default::default(),
        format: DocumentFormat::Markdown,
        content: "# 安装\n\n先安装依赖。\n\n```sh\n# 不是标题\nmake\n```\n\n## 使用\n\n运行命令。"
            .into(),
    };
    let sections = chunk_document(
        &markdown,
        ChunkOptions {
            max_size: 200,
            overlap: 0,
            strategy: ChunkStrategy::Markdown,
        },
    )
    .unwrap();
    // A `#` inside a code block does not start a new section; chunks never cross headings.
    assert_eq!(sections.len(), 2, "{sections:?}");
    assert!(sections[0].starts_with("# 安装") && sections[0].contains("# 不是标题"));
    assert!(sections[1].starts_with("## 使用") && !sections[1].contains("安装"));
    // Oversized sections are split further with Recursive mode, still without crossing sections.
    let small = chunk_document(
        &markdown,
        ChunkOptions {
            max_size: 8,
            overlap: 1,
            strategy: ChunkStrategy::Markdown,
        },
    )
    .unwrap();
    assert!(small.iter().all(|chunk| chunk.chars().count() <= 8));
    assert!(
        !small
            .iter()
            .any(|chunk| chunk.contains("命令") && chunk.contains("make"))
    );
    assert!(matches!(
        chunk_document(&text, options(ChunkStrategy::Markdown)),
        Err(ruza::Error::Invalid(_))
    ));
}
