//! v13 generates an identity for old workspaces and keeps a restorable pre-upgrade backup.
#[path = "support/schema_fixture.rs"]
mod schema_fixture;
#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::{Registry, Runtime};
use sqlx::sqlite::SqliteConnectOptions;
use std::time::Duration;

#[tokio::test]
async fn v12_upgrade_creates_stable_identity_and_private_backup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(SqliteConnectOptions::new().filename(&path))
        .await
        .unwrap();
    schema_fixture::strip_v15(&pool).await;
    for table in [
        "invocation_commands",
        "inbound_invocations",
        "child_invocations",
        "workspace_identity",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE {table}")))
            .execute(&pool)
            .await
            .unwrap();
    }
    sqlx::query("ALTER TABLE calls DROP COLUMN kind")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("PRAGMA user_version=12")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    let identity = runtime.workspace_identity().await.unwrap();
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    assert_eq!(identity, runtime.workspace_identity().await.unwrap());
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    let backup = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.to_string_lossy().contains(".pre-v13-"))
        .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&backup).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(SqliteConnectOptions::new().filename(&backup))
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap(),
        12
    );
    pool.close().await;
    let restored = Runtime::open(&backup, Registry::new()).await.unwrap();
    assert_ne!(identity, restored.workspace_identity().await.unwrap());
    restored.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn v13_missing_ledger_is_rejected_without_regenerating_identity() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(SqliteConnectOptions::new().filename(&path))
        .await
        .unwrap();
    sqlx::query("DROP TABLE inbound_invocations")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    assert!(Runtime::open(&path, Registry::new()).await.is_err());
}
