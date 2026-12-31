//! Version 22 adds the background thread job queue; upgrading from 21 backs up the database
//! first, keeps existing data, and refuses a corrupt compaction table instead of rewriting it.

#[path = "support/schema_fixture.rs"]
mod schema_fixture;
#[path = "support/workspace.rs"]
mod workspace_support;

use ruza::{Error, Registry, Runtime};
use sqlx::{SqlitePool, sqlite::SqliteConnectOptions};
use std::{path::Path, time::Duration};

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

/// A workspace written by version 21: the current schema without the compaction queue.
async fn version_21(path: &Path) -> ruza::ThreadId {
    let runtime = Runtime::open(path, Registry::new()).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    close(runtime, path).await;
    let pool = pool(path).await;
    schema_fixture::strip_v22(&pool).await;
    sqlx::query("PRAGMA user_version=21")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    thread.id
}

fn backups(dir: &Path) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_string_lossy().contains(".pre-v22-"))
        .collect()
}

#[tokio::test]
async fn upgrade_adds_the_queue_keeps_threads_and_backs_up() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let thread = version_21(&path).await;

    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    assert_eq!(runtime.get_thread(&thread).await.unwrap().id, thread);
    close(runtime, &path).await;

    let pool = pool(&path).await;
    let version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version, 24);
    let tables: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='thread_jobs'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(tables, 1);
    pool.close().await;

    let backups = backups(dir.path());
    assert_eq!(backups.len(), 1, "{backups:?}");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&backups[0]).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    // Reopening an upgraded workspace neither migrates again nor writes another backup.
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    close(runtime, &path).await;
    assert_eq!(self::backups(dir.path()).len(), 1);
}

#[tokio::test]
async fn corrupt_thread_job_table_is_refused_without_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    close(runtime, &path).await;
    let pool = pool(&path).await;
    schema_fixture::strip_v22(&pool).await;
    sqlx::query("CREATE TABLE thread_jobs(sentinel TEXT)")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;

    let reopened = Runtime::open(&path, Registry::new()).await;
    assert!(matches!(reopened, Err(Error::Conflict(_))));
    let inspect = self::pool(&path).await;
    let sql: String = sqlx::query_scalar(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='thread_jobs'",
    )
    .fetch_one(&inspect)
    .await
    .unwrap();
    assert!(sql.contains("sentinel"));
}
