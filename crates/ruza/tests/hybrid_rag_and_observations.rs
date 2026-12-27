//! Integration tests for semantic document chunking (`Code`, `Sentence`, `Json`),
//! hybrid vector + FTS5 retrieval with offline lexical reranking, bounded `MessageRecallPolicy`
//! candidate windows, and durable `Observation` lifecycle management.

use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use ruza::{
    AgentDefinition, AgentModel, Error, Registry, RunStatus, Runtime, ScriptedTurn, StartRun,
    Target, TargetKind,
    memory::{
        ContextWindow, MemoryScope, MessageRecallPolicy, MessageRecallSnapshot, NewObservation,
        ObservationQuery, ObservationStatus, WorkingMemoryTarget,
    },
    retrieval::{
        ChunkOptions, ChunkStrategy, Document, DocumentFormat, Embedder, HybridFusion,
        HybridSearchQuery, LexicalReranker, chunk_document,
    },
};
use serde_json::{Value, json};

struct DeterministicHybridEmbedder;

impl Embedder for DeterministicHybridEmbedder {
    fn model_id(&self) -> &str {
        "mock/hybrid-4d"
    }

    fn embed<'a>(
        &'a self,
        text: &'a str,
    ) -> Pin<Box<dyn Future<Output = ruza::Result<Vec<f64>>> + Send + 'a>> {
        Box::pin(async move {
            // Distractor chunk gets an exact [1,0,0,0] match to the identifier query vector so
            // vector-only ranking places it ahead of the real code chunk ([0.8,0.6,0,0]),
            // proving hybrid keyword fusion + lexical reranking promote the exact identifier match.
            if text.contains("distractor_vector_only") || text == "reconcile_orphan_ledger_v2" {
                Ok(vec![1.0, 0.0, 0.0, 0.0])
            } else if text.contains("reconcile_orphan_ledger_v2") {
                Ok(vec![0.8, 0.6, 0.0, 0.0])
            } else if text.contains("FrameHeader") {
                Ok(vec![0.1, 0.9, 0.0, 0.0])
            } else if text.contains("Crash recovery") || text.contains("Sentence chunking") {
                Ok(vec![0.0, 0.2, 0.9, 0.0])
            } else if text.contains("poll_interval_ms") || text.contains("dispatcher") {
                Ok(vec![0.0, 0.0, 0.2, 0.9])
            } else {
                Ok(vec![0.25, 0.25, 0.25, 0.75])
            }
        })
    }
}

#[tokio::test]
async fn code_sentence_json_ingestion_and_hybrid_reranked_retrieval() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("hybrid_rag.sqlite"), Registry::new())
        .await
        .unwrap();
    let scope = MemoryScope {
        resource_id: "repo-index".into(),
        thread_id: None,
    };
    let embedder = DeterministicHybridEmbedder;

    // 1. Ingest a distractor code document and a multi-item Rust file using ChunkStrategy::Code.
    let distractor_doc = Document {
        source_id: "distractor.rs".into(),
        format: DocumentFormat::Text,
        content: "/// Unrelated helper.\npub fn distractor_vector_only() -> usize {\n    1\n}\n"
            .into(),
        metadata: json!({"kind": "code"}).as_object().unwrap().clone(),
    };
    runtime
        .ingest_document(
            &scope,
            &distractor_doc,
            ChunkOptions {
                max_size: 120,
                overlap: 0,
                strategy: ChunkStrategy::Code,
            },
            &embedder,
        )
        .await
        .unwrap();

    let code_doc = Document {
        source_id: "ledger.rs".into(),
        format: DocumentFormat::Text,
        content: concat!(
            "/// Header frame.\n",
            "pub struct FrameHeader {\n    pub version: u16,\n}\n\n",
            "/// Reconciles unfinished ledger calls.\n",
            "pub fn reconcile_orphan_ledger_v2(limit: usize) -> bool {\n    limit > 0\n}\n",
        )
        .into(),
        metadata: json!({"kind": "code", "lang": "rust"})
            .as_object()
            .unwrap()
            .clone(),
    };
    let code_options = ChunkOptions {
        max_size: 120,
        overlap: 0,
        strategy: ChunkStrategy::Code,
    };
    let preview_code_chunks = chunk_document(&code_doc, code_options).unwrap();
    assert_eq!(preview_code_chunks.len(), 2);
    assert!(preview_code_chunks[0].contains("pub struct FrameHeader"));
    assert!(preview_code_chunks[1].starts_with("/// Reconciles unfinished ledger calls."));
    assert!(preview_code_chunks[1].contains("pub fn reconcile_orphan_ledger_v2"));

    let code_ver = runtime
        .ingest_document(&scope, &code_doc, code_options, &embedder)
        .await
        .unwrap();
    assert_eq!(code_ver, 1);

    // 2. Ingest multi-paragraph prose using ChunkStrategy::Sentence.
    let sentence_doc = Document {
        source_id: "architecture.txt".into(),
        format: DocumentFormat::Text,
        content: concat!(
            "Durable runtimes persist tool state before side effects. ",
            "Crash recovery marks unfinished calls safely!\n\n",
            "Sentence chunking preserves paragraph boundaries? ",
            "Yes, punctuation boundaries remain intact.",
        )
        .into(),
        metadata: json!({"kind": "prose"}).as_object().unwrap().clone(),
    };
    let sentence_options = ChunkOptions {
        max_size: 95,
        overlap: 0,
        strategy: ChunkStrategy::Sentence,
    };
    let sentence_chunks = chunk_document(&sentence_doc, sentence_options).unwrap();
    assert_eq!(sentence_chunks.len(), 3);
    runtime
        .ingest_document(&scope, &sentence_doc, sentence_options, &embedder)
        .await
        .unwrap();

    // 3. Ingest structured configuration using DocumentFormat::Json.
    let json_doc = Document {
        source_id: "settings.json".into(),
        format: DocumentFormat::Json,
        content: concat!(
            r#"{"dispatcher":{"poll_interval_ms":100,"mode":"fifo"},"#,
            r#""flags":["hybrid_rrf","rerank"]}"#,
        )
        .into(),
        metadata: json!({"kind": "config"}).as_object().unwrap().clone(),
    };
    let json_options = ChunkOptions {
        max_size: 70,
        overlap: 4,
        strategy: ChunkStrategy::Recursive,
    };
    let json_chunks = chunk_document(&json_doc, json_options).unwrap();
    assert_eq!(json_chunks.len(), 2);
    assert!(json_chunks.iter().any(|c| c.starts_with("$.dispatcher:")));
    assert!(json_chunks.iter().any(|c| c.starts_with("$.flags:")));
    runtime
        .ingest_document(&scope, &json_doc, json_options, &embedder)
        .await
        .unwrap();

    let summaries = runtime.list_documents(&scope).await.unwrap();
    assert_eq!(summaries.len(), 4);
    assert!(
        summaries
            .iter()
            .all(|d| d.mode == "vector" && d.dimensions == Some(4))
    );

    // Pure vector search ranks distractor.rs first because of the mock cosine tie-breaker setup.
    let pure_vec_hits = runtime
        .search(&scope, "reconcile_orphan_ledger_v2", 3, &embedder)
        .await
        .unwrap();
    assert_eq!(pure_vec_hits[0].source_id, "distractor.rs");

    // Hybrid search with RRF fuses vector + FTS5 rankings so the exact code identifier surfaces at rank 1!
    let rrf_hits = runtime
        .search_hybrid(
            &embedder,
            &HybridSearchQuery::new(scope.clone(), "reconcile_orphan_ledger_v2", 3)
                .with_fusion(HybridFusion::Rrf { k: 60 }),
        )
        .await
        .unwrap();
    assert!(!rrf_hits.is_empty());
    assert_eq!(rrf_hits[0].source_id, "ledger.rs");
    assert_eq!(rrf_hits[0].chunk_index, 1);
    assert_eq!(rrf_hits[0].score_kind, "hybrid_rrf");
    assert!(rrf_hits[0].text.contains("reconcile_orphan_ledger_v2"));

    // Hybrid search with Weighted fusion also promotes the exact identifier match on vector-ingested code.
    let weighted_fusion = HybridFusion::Weighted {
        vector_weight: 0.4,
        keyword_weight: 0.6,
    };
    let weighted_query = HybridSearchQuery::new(scope.clone(), "reconcile_orphan_ledger_v2", 3)
        .with_fusion(weighted_fusion);
    let weighted_hits = runtime
        .search_hybrid(&embedder, &weighted_query)
        .await
        .unwrap();
    assert_eq!(weighted_hits[0].source_id, "ledger.rs");
    assert_eq!(weighted_hits[0].chunk_index, 1);
    assert_eq!(weighted_hits[0].score_kind, "hybrid_weighted");

    // Second-stage offline LexicalReranker surfaces the exact code identifier at rank 1 with rerank_lexical score_kind.
    let reranker = LexicalReranker::new();
    let reranked_code = runtime
        .search_hybrid_reranked(
            &embedder,
            &reranker,
            &HybridSearchQuery::new(scope.clone(), "reconcile_orphan_ledger_v2", 2),
            8,
        )
        .await
        .unwrap();
    assert_eq!(reranked_code.len(), 2);
    assert_eq!(reranked_code[0].source_id, "ledger.rs");
    assert_eq!(reranked_code[0].chunk_index, 1);
    assert_eq!(reranked_code[0].score_kind, "rerank_lexical");

    // Verify JSON field identifier and Sentence prose retrieval via hybrid + reranker.
    let json_hits = runtime
        .search_hybrid_reranked(
            &embedder,
            &reranker,
            &HybridSearchQuery::new(scope.clone(), "poll_interval_ms", 2),
            8,
        )
        .await
        .unwrap();
    assert_eq!(json_hits[0].source_id, "settings.json");
    assert!(json_hits[0].text.contains("poll_interval_ms"));

    let prose_hits = runtime
        .search_hybrid_reranked(
            &embedder,
            &reranker,
            &HybridSearchQuery::new(scope, "Crash recovery marks unfinished", 2),
            8,
        )
        .await
        .unwrap();
    assert_eq!(prose_hits[0].source_id, "architecture.txt");

    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

struct RecallWindowEmbedder {
    calls: Arc<AtomicUsize>,
}

impl Embedder for RecallWindowEmbedder {
    fn model_id(&self) -> &str {
        "mock/recall-window-v1"
    }

    fn embed<'a>(
        &'a self,
        text: &'a str,
    ) -> Pin<Box<dyn Future<Output = ruza::Result<Vec<f64>>> + Send + 'a>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if text.contains("secret") {
                Ok(vec![1.0, 0.0])
            } else {
                Ok(vec![0.0, 1.0])
            }
        })
    }
}

#[tokio::test]
async fn message_recall_policy_bounds_candidate_window_when_thread_exceeds_max_messages() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("message_recall_window.sqlite");
    let embedder_calls = Arc::new(AtomicUsize::new(0));

    let mut registry = Registry::new();
    registry
        .register_agent(AgentDefinition::new(
            "chat_agent",
            "1",
            AgentModel::Scripted {
                turns: vec![ScriptedTurn::text("ack")],
            },
        ))
        .unwrap();
    registry
        .register_message_recall(
            MessageRecallPolicy {
                id: "bounded-thread-recall".into(),
                version: "1".into(),
                model_id: "mock/recall-window-v1".into(),
                target: WorkingMemoryTarget::Thread,
                top_k: 2,
                max_chars: 4_000,
                max_messages: 4,
            },
            Arc::new(RecallWindowEmbedder {
                calls: embedder_calls.clone(),
            }),
        )
        .unwrap();

    let runtime = Runtime::open(&path, registry).await.unwrap();
    let thread = runtime
        .create_thread(Some("Long History".into()), Some("acct-1".into()))
        .await
        .unwrap();

    // Commit 10 full user/assistant turns (20 committed messages total, well past max_messages = 4).
    // Turn 1 contains an old "secret" message that will scroll out of the 4-message candidate window;
    // Turn 9 contains a recent "secret" message inside the last 4 messages ([#17, #18, #19, #20]).
    for turn in 1..=10 {
        let prompt = match turn {
            1 => "legacy-secret-alpha-001".to_owned(),
            9 => "recent-secret-omega-999".to_owned(),
            n => format!("chatter-turn-{n}"),
        };
        let run = runtime
            .generate_agent(StartRun::new(
                format!("seed-turn-{turn}"),
                &thread.id,
                Target::new(TargetKind::Agent, "chat_agent"),
                json!(prompt),
            ))
            .await
            .unwrap();
        assert_eq!(run.status, RunStatus::Success);
    }

    assert_eq!(runtime.messages(&thread.id).await.unwrap().len(), 20);

    // Run 11 uses last_messages = 1 so only message #20 ("ack") is in the direct history window,
    // leaving [#17, #18, #19] eligible for semantic recall within the max_messages = 4 candidate cap.
    let recall_run = runtime
        .generate_agent(
            StartRun::new(
                "query-turn-11",
                &thread.id,
                Target::new(TargetKind::Agent, "chat_agent"),
                json!("find secret token"),
            )
            .with_context_window(ContextWindow {
                last_messages: 1,
                max_chars: 4_000,
            }),
        )
        .await
        .unwrap();
    assert_eq!(recall_run.status, RunStatus::Success);

    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&path)
            .read_only(true),
    )
    .await
    .unwrap();
    let raw_recall: String =
        sqlx::query_scalar("SELECT recall_snapshot FROM run_contexts WHERE run_id=?")
            .bind(&recall_run.id)
            .fetch_one(&pool)
            .await
            .unwrap();
    pool.close().await;

    let audit: Value = serde_json::from_str(&raw_recall).unwrap();
    let msg_val = audit["message"].clone();
    let snapshot: MessageRecallSnapshot = serde_json::from_value(msg_val).unwrap();
    assert_eq!(snapshot.policy.max_messages, 4);
    assert!(embedder_calls.load(Ordering::SeqCst) > 0);
    assert!(!snapshot.hits.is_empty());
    assert_eq!(
        snapshot.hits[0].message.content,
        json!("recent-secret-omega-999")
    );
    assert!(
        snapshot
            .hits
            .iter()
            .all(|hit| hit.message.content != json!("legacy-secret-alpha-001")),
        "messages older than the recent max_messages window must not be recalled"
    );

    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn observation_lifecycle_supersede_prune_and_reserved_scope_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("observations.sqlite"), Registry::new())
        .await
        .unwrap();

    let thread = runtime
        .create_thread(Some("Session".into()), Some("developer-42".into()))
        .await
        .unwrap();
    let resource_scope = MemoryScope {
        resource_id: "developer-42".into(),
        thread_id: None,
    };
    let thread_scope = MemoryScope {
        resource_id: "developer-42".into(),
        thread_id: Some(thread.id.clone()),
    };

    // 1. Add initial observation and verify active status.
    let obs_initial = runtime
        .add_observation(
            NewObservation::new(resource_scope.clone(), "style", "Uses 2-space indentation")
                .with_importance(45)
                .with_source_run_id("run_seed_1"),
        )
        .await
        .unwrap();
    assert!(obs_initial.id.starts_with("obs_"));
    assert_eq!(obs_initial.status, ObservationStatus::Active);
    assert_eq!(obs_initial.importance, 45);

    // 2. Atomically supersede obs_initial and verify old/new state transitions.
    let obs_v2 = runtime
        .supersede_observation(
            &obs_initial.id,
            NewObservation::new(
                resource_scope.clone(),
                "style",
                "Uses standard rustfmt 4-space indentation",
            )
            .with_importance(90)
            .with_source_run_id("run_seed_2"),
        )
        .await
        .unwrap();
    assert_eq!(obs_v2.status, ObservationStatus::Active);

    // Re-superseding an already superseded observation must fail with Conflict.
    assert!(matches!(
        runtime
            .supersede_observation(
                &obs_initial.id,
                NewObservation::new(resource_scope.clone(), "style", "duplicate"),
            )
            .await,
        Err(Error::Conflict(_))
    ));

    // Superseding across mismatched scopes must fail with NotFound.
    assert!(matches!(
        runtime
            .supersede_observation(
                &obs_v2.id,
                NewObservation::new(thread_scope.clone(), "style", "wrong-scope"),
            )
            .await,
        Err(Error::NotFound(_))
    ));

    // 3. Add multiple active observations and prune down to max_keep = 2.
    let obs_low = runtime
        .add_observation(
            NewObservation::new(resource_scope.clone(), "note", "Temporary scratch note")
                .with_importance(15),
        )
        .await
        .unwrap();
    let obs_mid_older = runtime
        .add_observation(
            NewObservation::new(resource_scope.clone(), "env", "macOS arm64 workstation")
                .with_importance(60),
        )
        .await
        .unwrap();
    let obs_mid_newer = runtime
        .add_observation(
            NewObservation::new(resource_scope.clone(), "env", "SQLite WAL mode enabled")
                .with_importance(60),
        )
        .await
        .unwrap();

    // Thread-scoped observation remains isolated from resource-scoped pruning.
    let thread_obs = runtime
        .add_observation(
            NewObservation::new(thread_scope.clone(), "task", "Debugging hybrid query")
                .with_importance(20),
        )
        .await
        .unwrap();

    let active_before = runtime
        .list_observations(&ObservationQuery::new(resource_scope.clone()))
        .await
        .unwrap();
    assert_eq!(active_before.len(), 4);
    assert_eq!(active_before[0].id, obs_v2.id);

    let pruned_count = runtime
        .prune_observations(&resource_scope, 2)
        .await
        .unwrap();
    assert_eq!(pruned_count, 2);

    let active_after = runtime
        .list_observations(&ObservationQuery::new(resource_scope.clone()))
        .await
        .unwrap();
    assert_eq!(active_after.len(), 2);
    assert_eq!(active_after[0].id, obs_v2.id);
    assert_eq!(active_after[1].id, obs_mid_newer.id);

    let pruned_query =
        ObservationQuery::new(resource_scope.clone()).with_status(Some(ObservationStatus::Pruned));
    let pruned_list = runtime.list_observations(&pruned_query).await.unwrap();
    assert_eq!(pruned_list.len(), 2);
    assert!(pruned_list.iter().any(|o| o.id == obs_low.id));
    assert!(pruned_list.iter().any(|o| o.id == obs_mid_older.id));

    let superseded_query = ObservationQuery::new(resource_scope.clone())
        .with_status(Some(ObservationStatus::Superseded));
    let superseded_list = runtime.list_observations(&superseded_query).await.unwrap();
    assert_eq!(superseded_list.len(), 1);
    assert_eq!(superseded_list[0].id, obs_initial.id);
    assert_eq!(
        superseded_list[0].superseded_by.as_deref(),
        Some(obs_v2.id.as_str())
    );

    // Thread scope observation was untouched by resource scope pruning.
    let thread_active = runtime
        .list_observations(&ObservationQuery::new(thread_scope))
        .await
        .unwrap();
    assert_eq!(thread_active.len(), 1);
    assert_eq!(thread_active[0].id, thread_obs.id);

    // 4. Reject experiment:* and preview:* scopes on add, supersede, and prune.
    for forbidden_resource in ["experiment:exp_100", "preview:thr_200"] {
        let forbidden_scope = MemoryScope {
            resource_id: forbidden_resource.into(),
            thread_id: None,
        };
        assert!(matches!(
            runtime
                .add_observation(NewObservation::new(
                    forbidden_scope.clone(),
                    "fact",
                    "disallowed",
                ))
                .await,
            Err(Error::Conflict(_))
        ));
        assert!(matches!(
            runtime
                .supersede_observation(
                    &obs_v2.id,
                    NewObservation::new(forbidden_scope.clone(), "fact", "disallowed"),
                )
                .await,
            Err(Error::Conflict(_))
        ));
        assert!(matches!(
            runtime.prune_observations(&forbidden_scope, 1).await,
            Err(Error::Conflict(_))
        ));
    }

    for forbidden_thread_id in ["experiment:thr_1", "preview:thr_2"] {
        let bad_thread_scope = MemoryScope {
            resource_id: "developer-42".into(),
            thread_id: Some(forbidden_thread_id.into()),
        };
        assert!(matches!(
            runtime
                .add_observation(NewObservation::new(
                    bad_thread_scope.clone(),
                    "fact",
                    "disallowed",
                ))
                .await,
            Err(Error::Conflict(_))
        ));
        assert!(matches!(
            runtime.prune_observations(&bad_thread_scope, 1).await,
            Err(Error::Conflict(_))
        ));
    }

    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}
