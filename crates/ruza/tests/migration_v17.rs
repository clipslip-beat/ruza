#[path = "support/schema_fixture.rs"]
mod schema_fixture;

use ruza::{Registry, Runtime};
use sqlx::sqlite::SqliteConnectOptions;
use std::time::Duration;

#[tokio::test]
async fn v16_upgrade_creates_jobs_selection_and_private_backup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    let identity = runtime.workspace_identity().await.unwrap();
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(runtime);
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(SqliteConnectOptions::new().filename(&path))
        .await
        .unwrap();
    schema_fixture::strip_v17(&pool).await;
    sqlx::query("PRAGMA user_version=16")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;

    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    assert_eq!(runtime.workspace_identity().await.unwrap(), identity);
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(runtime);
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(SqliteConnectOptions::new().filename(&path))
        .await
        .unwrap();
    let version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version, 22);
    let index: i64 = sqlx::query_scalar("SELECT count(*) FROM sqlite_master WHERE type='index' AND name='observation_jobs_status_updated'").fetch_one(&pool).await.unwrap();
    assert_eq!(index, 1);
    let selection: i64 = sqlx::query_scalar("SELECT count(*) FROM pragma_table_info('run_contexts') WHERE name='agent_selection' AND type='TEXT' AND [notnull]=0").fetch_one(&pool).await.unwrap();
    assert_eq!(selection, 1);
    pool.close().await;
    let backup = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.to_string_lossy().contains(".pre-v17-"))
        .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&backup).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let restored = Runtime::open(&backup, Registry::new()).await.unwrap();
    assert_eq!(restored.workspace_identity().await.unwrap(), identity);
    restored.shutdown(Duration::from_secs(2)).await.unwrap();
}
