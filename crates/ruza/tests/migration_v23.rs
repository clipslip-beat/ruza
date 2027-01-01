//! Version 23 stores embeddings as binary instead of JSON text; upgrading backs up the database
//! first, and what was indexed before is found as before, without calling the embedding model. It
//! also adds the table of the response cache.

#[path = "support/workspace.rs"]
mod workspace_support;

use ruza::{Registry, Runtime, memory::MemoryScope, retrieval::Embedder};
use sqlx::{SqlitePool, sqlite::SqliteConnectOptions};
use std::{future::Future, path::Path, pin::Pin, time::Duration};

struct Axes;
impl Embedder for Axes {
    fn model_id(&self) -> &str {
        "test/axes"
    }
    fn embed<'a>(
        &'a self,
        text: &'a str,
    ) -> Pin<Box<dyn Future<Output = ruza::Result<Vec<f64>>> + Send + 'a>> {
        let vector = match text {
            "cats" => vec![1.0, 0.0],
            "dogs" => vec![0.0, 1.0],
            other => panic!("unexpected text to embed: {other}"),
        };
        Box::pin(async move { Ok(vector) })
    }
}

async fn pool(path: &Path) -> SqlitePool {
    sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(SqliteConnectOptions::new().filename(path))
        .await
        .unwrap()
}

async fn close(runtime: Runtime, path: &Path) {
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(path).await;
}

async fn types(pool: &SqlitePool) -> Vec<(String, i64)> {
    sqlx::query_as(
        "SELECT typeof(embedding),length(embedding) FROM retrieval_chunks \
         UNION ALL SELECT typeof(embedding),length(embedding) FROM message_embeddings",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn upgrade_converts_stored_embeddings_and_searches_as_before() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let scope = MemoryScope {
        resource_id: "account".into(),
        thread_id: None,
    };
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    for source in ["cats", "dogs"] {
        runtime
            .ingest_text(&scope, source, source, 100, &Axes)
            .await
            .unwrap();
    }
    runtime
        .ingest_keyword_text(&scope, "words", "no embedding", 100)
        .await
        .unwrap();
    close(runtime, &path).await;

    // What version 22 wrote.
    let old = pool(&path).await;
    for sql in [
        "UPDATE retrieval_chunks SET embedding='[0.8,0.6]' WHERE source_id='cats'",
        "UPDATE retrieval_chunks SET embedding='[0.0,1.0]' WHERE source_id='dogs'",
        "INSERT INTO message_embeddings VALUES('message','test/axes','1','[0.1,-2.5e-1]')",
        "DROP TABLE agent_messages",
        "DROP INDEX runs_open",
        "DROP TABLE channel_deliveries",
        "DROP TABLE channel_threads",
        "DROP TABLE model_replies",
        "PRAGMA user_version=22",
    ] {
        sqlx::query(sql).execute(&old).await.unwrap();
    }
    old.close().await;

    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    let hits = runtime.search(&scope, "cats", 2, &Axes).await.unwrap();
    let found: Vec<_> = hits.iter().map(|hit| hit.source_id.as_str()).collect();
    assert_eq!(found, ["cats", "dogs"]);
    assert!((hits[0].score - 0.8).abs() < 1e-6, "{}", hits[0].score);
    close(runtime, &path).await;

    let blob = || ("blob".to_owned(), 8);
    let upgraded = pool(&path).await;
    let mut stored = types(&upgraded).await;
    stored.sort();
    assert_eq!(stored, [blob(), blob(), blob(), ("null".into(), 0)]);
    let message: Vec<u8> = sqlx::query_scalar("SELECT embedding FROM message_embeddings")
        .fetch_one(&upgraded)
        .await
        .unwrap();
    assert_eq!(message, [0.1_f32, -0.25].map(f32::to_le_bytes).concat());
    let version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&upgraded)
        .await
        .unwrap();
    assert_eq!(version, 25);
    let replies: i64 = sqlx::query_scalar("SELECT count(*) FROM model_replies")
        .fetch_one(&upgraded)
        .await
        .unwrap();
    assert_eq!(replies, 0);
    upgraded.close().await;

    let backups: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_string_lossy().contains(".pre-v23-"))
        .collect();
    let [backup] = &backups[..] else {
        panic!("one backup expected: {backups:?}");
    };
    let backup = pool(backup).await;
    assert!(types(&backup).await.iter().any(|(kind, _)| kind == "text"));
    backup.close().await;
}
