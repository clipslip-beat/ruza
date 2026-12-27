use ruza::{
    Error, Registry, Runtime,
    memory::MemoryScope,
    retrieval::{
        ChunkOptions, ChunkStrategy, Document, DocumentFormat, DocumentMetadata, Embedder,
        MAX_METADATA_BYTES,
    },
};
use serde_json::json;
use std::{future::Future, pin::Pin};

struct LocalEmbedding;

impl Embedder for LocalEmbedding {
    fn model_id(&self) -> &str {
        "metadata-test-v1"
    }

    fn embed<'a>(
        &'a self,
        text: &'a str,
    ) -> Pin<Box<dyn Future<Output = ruza::Result<Vec<f64>>> + Send + 'a>> {
        Box::pin(async move {
            Ok(if text.contains("first") {
                vec![1.0, 0.1]
            } else {
                vec![0.1, 1.0]
            })
        })
    }
}

fn metadata(value: serde_json::Value) -> DocumentMetadata {
    value.as_object().unwrap().clone()
}

fn options() -> ChunkOptions {
    ChunkOptions {
        max_size: 100,
        overlap: 0,
        strategy: ChunkStrategy::Character,
    }
}

#[test]
fn document_metadata_defaults_to_object_and_rejects_other_json_types() {
    let old = json!({"source_id":"doc", "format":"text", "content":"text"});
    let document: Document = serde_json::from_value(old.clone()).unwrap();
    assert!(document.metadata.is_empty());
    for invalid in [
        json!(null),
        json!([]),
        json!("text"),
        json!(true),
        json!(12),
    ] {
        let mut value = old.clone();
        value["metadata"] = invalid;
        assert!(serde_json::from_value::<Document>(value).is_err());
    }
}

#[tokio::test]
async fn metadata_versions_are_immutable_and_cold_process_reads_them() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("metadata.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    let scope = MemoryScope {
        resource_id: "owner".into(),
        thread_id: None,
    };
    let mut document = Document {
        source_id: "versioned".into(),
        format: DocumentFormat::Text,
        content: "same text".into(),
        metadata: metadata(json!({"revision":"old", "details":{"language":"中文"}})),
    };
    assert_eq!(
        runtime
            .ingest_document(&scope, &document, options(), &LocalEmbedding)
            .await
            .unwrap(),
        1
    );
    document.metadata["revision"] = json!("new");
    assert_eq!(
        runtime
            .ingest_document(&scope, &document, options(), &LocalEmbedding)
            .await
            .unwrap(),
        2
    );
    // Same ingestion contract as before: even identical input creates a new immutable version.
    assert_eq!(
        runtime
            .ingest_document(&scope, &document, options(), &LocalEmbedding)
            .await
            .unwrap(),
        3
    );
    let old = runtime
        .search_version(&scope, "query", 1, &LocalEmbedding, Some(("versioned", 1)))
        .await
        .unwrap();
    assert_eq!(old[0].metadata["revision"], "old");
    assert!(
        runtime
            .search_filtered(
                &scope,
                "query",
                1,
                &LocalEmbedding,
                &metadata(json!({"revision":"old"}))
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        runtime.list_documents(&scope).await.unwrap()[0].metadata,
        document.metadata
    );
    drop(runtime);
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "metadata_cold_process_reader"])
        .env("RUZA_METADATA_REOPEN_PATH", &path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
#[ignore = "invoked in a separate process by metadata_versions_are_immutable_and_cold_process_reads_them"]
async fn metadata_cold_process_reader() {
    let Some(path) = std::env::var_os("RUZA_METADATA_REOPEN_PATH") else {
        return;
    };
    let runtime = Runtime::open(path, Registry::new()).await.unwrap();
    let scope = MemoryScope {
        resource_id: "owner".into(),
        thread_id: None,
    };
    let hits = runtime
        .search_filtered(
            &scope,
            "query",
            1,
            &LocalEmbedding,
            &metadata(json!({"revision":"new"})),
        )
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].version, 3);
    assert_eq!(hits[0].metadata["details"]["language"], "中文");
    let old = runtime
        .search_version_filtered(
            &scope,
            "query",
            1,
            &LocalEmbedding,
            Some(("versioned", 1)),
            &metadata(json!({"revision":"old"})),
        )
        .await
        .unwrap();
    assert_eq!(old.len(), 1);
    assert_eq!(old[0].version, 1);
}

#[tokio::test]
async fn metadata_filters_precede_limit_in_both_modes_and_respect_scopes() {
    let directory = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(directory.path().join("metadata.sqlite"), Registry::new())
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
    let resource = MemoryScope {
        resource_id: "owner".into(),
        thread_id: None,
    };
    let other = MemoryScope {
        resource_id: "other".into(),
        thread_id: None,
    };
    let wanted = metadata(
        json!({"team":"green", "missing":null, "count":2, "nested":{"x":true}, "tags":["a","b"], "a.b":"literal"}),
    );
    for target in [&scope, &resource, &other] {
        for mode in ["keyword", "vector"] {
            for (id, text, values) in [
                ("a-first", "first common", metadata(json!({"team":"red"}))),
                ("z-second", "second common", wanted.clone()),
            ] {
                let source = format!("{mode}-{id}");
                if mode == "keyword" {
                    runtime
                        .ingest_keyword_text_with_metadata(target, &source, text, 100, &values)
                        .await
                        .unwrap();
                } else {
                    runtime
                        .ingest_text_with_metadata(
                            target,
                            &source,
                            text,
                            100,
                            &values,
                            &LocalEmbedding,
                        )
                        .await
                        .unwrap();
                }
            }
        }
    }
    // Both short queries and the FTS5 path must fill `limit` from later candidates.
    for query in ["co", "common"] {
        let hits = runtime
            .search_keywords_filtered(&scope, query, 1, &wanted)
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].source_id, "keyword-z-second");
        assert_eq!(hits[0].metadata, wanted);
    }
    let hits = runtime
        .search_filtered(&scope, "first", 1, &LocalEmbedding, &wanted)
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].source_id, "vector-z-second");
    for mismatch in [
        json!({"absent":null}),
        json!({"count":"2"}),
        json!({"nested":{"x":true,"extra":false}}),
        json!({"tags":["b","a"]}),
        json!({"team":"green","count":3}),
    ] {
        assert!(
            runtime
                .search_keywords_filtered(&scope, "common", 10, &metadata(mismatch.clone()))
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            runtime
                .search_filtered(&scope, "first", 10, &LocalEmbedding, &metadata(mismatch))
                .await
                .unwrap()
                .is_empty()
        );
    }
    let forged = MemoryScope {
        resource_id: "other".into(),
        thread_id: Some(thread.id),
    };
    assert!(matches!(
        runtime
            .search_keywords_filtered(&forged, "common", 10, &wanted)
            .await,
        Err(Error::NotFound(_))
    ));
    assert_eq!(runtime.list_documents(&scope).await.unwrap().len(), 4);
    assert_eq!(
        runtime
            .search_keywords_filtered(&scope, "common", 10, &metadata(json!({"missing":null})))
            .await
            .unwrap()
            .len(),
        1
    );
    runtime
        .delete_document(&scope, "keyword-z-second")
        .await
        .unwrap();
    assert!(
        runtime
            .search_keywords_filtered(&scope, "common", 10, &wanted)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn metadata_size_is_bounded_before_publication() {
    let directory = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(directory.path().join("metadata.sqlite"), Registry::new())
        .await
        .unwrap();
    let scope = MemoryScope {
        resource_id: "owner".into(),
        thread_id: None,
    };
    let boundary = metadata(json!({"x":"a".repeat(MAX_METADATA_BYTES - 8)}));
    assert_eq!(
        serde_json::to_vec(&boundary).unwrap().len(),
        MAX_METADATA_BYTES
    );
    runtime
        .ingest_keyword_text_with_metadata(&scope, "doc", "common", 100, &boundary)
        .await
        .unwrap();
    let mut large = boundary.clone();
    large.insert("x".into(), json!("中".repeat(MAX_METADATA_BYTES / 3)));
    assert!(matches!(
        runtime
            .ingest_keyword_text_with_metadata(&scope, "doc", "common", 100, &large)
            .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        runtime
            .ingest_text_with_metadata(&scope, "doc", "common", 100, &large, &LocalEmbedding)
            .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        runtime
            .search_keywords_filtered(&scope, "common", 0, &large)
            .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        runtime
            .search_filtered(&scope, "common", 0, &LocalEmbedding, &large)
            .await,
        Err(Error::Invalid(_))
    ));
    let listed = runtime.list_documents(&scope).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].version, 1);
    assert_eq!(listed[0].metadata, boundary);
}
