//! Version 24 adds the tables of channels; upgrading backs up the database first.

#[path = "support/workspace.rs"]
mod workspace_support;

use ruza::{Registry, Runtime};
use sqlx::{SqlitePool, sqlite::SqliteConnectOptions};
use std::{path::Path, time::Duration};

async fn pool(path: &Path) -> SqlitePool {
    SqlitePool::connect_with(SqliteConnectOptions::new().filename(path))
        .await
        .unwrap()
}

async fn close(runtime: Runtime, path: &Path) {
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(path).await;
}

async fn run(path: &Path, statements: &[&'static str]) {
    let pool = pool(path).await;
    for sql in statements {
        sqlx::query(*sql).execute(&pool).await.unwrap();
    }
    pool.close().await;
}

#[tokio::test]
async fn version_23_gains_the_channel_tables_and_a_damaged_24_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v23.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    let thread = runtime
        .create_thread(Some("kept".into()), None)
        .await
        .unwrap();
    close(runtime, &path).await;
    run(
        &path,
        &[
            "DROP TABLE agent_messages",
            "DROP INDEX runs_open",
            "DROP TABLE channel_deliveries",
            "DROP TABLE channel_threads",
            "PRAGMA user_version=23",
        ],
    )
    .await;

    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    assert_eq!(runtime.get_thread(&thread.id).await.unwrap().title, "kept");
    assert_eq!(runtime.channel_thread("chat", "room").await.unwrap(), None);
    close(runtime, &path).await;
    let upgraded = pool(&path).await;
    let version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&upgraded)
        .await
        .unwrap();
    assert_eq!(version, 25);
    upgraded.close().await;
    let backups = std::fs::read_dir(dir.path())
        .unwrap()
        .filter(|entry| {
            let name = entry.as_ref().unwrap().file_name();
            name.to_string_lossy().contains(".pre-v24-")
        })
        .count();
    assert_eq!(backups, 1);

    run(&path, &["DROP TABLE channel_deliveries"]).await;
    assert!(Runtime::open(&path, Registry::new()).await.is_err());
}
