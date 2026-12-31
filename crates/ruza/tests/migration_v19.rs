#[path = "support/schema_fixture.rs"]
mod schema_fixture;
#[path = "support/workspace.rs"]
mod workspace_support;

use ruza::{Error, Registry, Runtime};
use sqlx::{SqlitePool, sqlite::SqliteConnectOptions};
use std::{path::Path, time::Duration};

async fn open_pool(path: &Path) -> SqlitePool {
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

#[tokio::test]
async fn v18_upgrade_preserves_history_and_private_backup_across_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    let identity = runtime.workspace_identity().await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    close(runtime, &path).await;
    let pool = open_pool(&path).await;
    schema_fixture::strip_v19(&pool).await;
    sqlx::query("PRAGMA user_version=18")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    for _ in 0..3 {
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        assert_eq!(runtime.workspace_identity().await.unwrap(), identity);
        close(runtime, &path).await;
        let pool = open_pool(&path).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&pool)
                .await
                .unwrap(),
            24
        );
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT id FROM threads")
                .fetch_one(&pool)
                .await
                .unwrap(),
            thread.id
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM code_mode_calls")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        pool.close().await;
    }
    let backups: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.to_string_lossy().contains(".pre-v19-")
                && path.extension().is_some_and(|ext| ext == "sqlite")
        })
        .collect();
    assert_eq!(backups.len(), 1);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&backups[0]).unwrap().permissions().mode() & 0o777,
            0o600
        );
        std::fs::set_permissions(&backups[0], std::fs::Permissions::from_mode(0o644)).unwrap();
        close(Runtime::open(&path, Registry::new()).await.unwrap(), &path).await;
        assert_eq!(
            std::fs::metadata(&backups[0]).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let pool = open_pool(&backups[0]).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap(),
        18
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM sqlite_master WHERE name='code_mode_calls'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        0
    );
    pool.close().await;
    let restored = Runtime::open(&backups[0], Registry::new()).await.unwrap();
    assert_eq!(restored.workspace_identity().await.unwrap(), identity);
    close(restored, &backups[0]).await;
}

#[tokio::test]
async fn v18_conflicting_code_table_preserves_version_and_data() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    close(Runtime::open(&path, Registry::new()).await.unwrap(), &path).await;
    let pool = open_pool(&path).await;
    schema_fixture::strip_v19(&pool).await;
    sqlx::query("CREATE TABLE code_mode_calls(sentinel TEXT)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO code_mode_calls VALUES ('preserved')")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("PRAGMA user_version=18")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    assert!(Runtime::open(&path, Registry::new()).await.is_err());
    let pool = open_pool(&path).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap(),
        18
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT sentinel FROM code_mode_calls")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "preserved"
    );
    pool.close().await;
}

#[tokio::test]
async fn v18_index_collision_rolls_back_new_table() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    close(Runtime::open(&path, Registry::new()).await.unwrap(), &path).await;
    let pool = open_pool(&path).await;
    schema_fixture::strip_v19(&pool).await;
    sqlx::query("CREATE TABLE retained(sentinel TEXT)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO retained VALUES ('preserved')")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("CREATE INDEX code_mode_calls_run ON retained(sentinel)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("PRAGMA user_version=18")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    assert!(Runtime::open(&path, Registry::new()).await.is_err());
    let pool = open_pool(&path).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap(),
        18
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='code_mode_calls'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT sentinel FROM retained")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "preserved"
    );
    pool.close().await;
}

#[tokio::test]
async fn v19_rejects_missing_index_or_relaxed_constraints() {
    for corrupt_table in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        close(Runtime::open(&path, Registry::new()).await.unwrap(), &path).await;
        let pool = open_pool(&path).await;
        schema_fixture::strip_v20(&pool).await;
        sqlx::query("PRAGMA user_version=19")
            .execute(&pool)
            .await
            .unwrap();
        if corrupt_table {
            let table: String =
                sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE name='code_mode_calls'")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            let index: String = sqlx::query_scalar(
                "SELECT sql FROM sqlite_master WHERE name='code_mode_calls_run'",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            sqlx::query("DROP TABLE code_mode_calls")
                .execute(&pool)
                .await
                .unwrap();
            let relaxed = table.replace("CHECK(ordinal>=0)", "CHECK(ordinal>=-1)");
            assert_ne!(relaxed, table);
            sqlx::query(sqlx::AssertSqlSafe(relaxed))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(sqlx::AssertSqlSafe(index))
                .execute(&pool)
                .await
                .unwrap();
        } else {
            sqlx::query("DROP INDEX code_mode_calls_run")
                .execute(&pool)
                .await
                .unwrap();
        }
        pool.close().await;
        assert!(
            matches!(Runtime::open(&path, Registry::new()).await, Err(Error::Conflict(message)) if message.contains("v19 code mode structure"))
        );
        let pool = open_pool(&path).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&pool)
                .await
                .unwrap(),
            19
        );
        pool.close().await;
    }
}

#[tokio::test]
async fn v19_rejects_orphaned_code_call_references() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    close(Runtime::open(&path, Registry::new()).await.unwrap(), &path).await;
    let pool = open_pool(&path).await;
    schema_fixture::strip_v20(&pool).await;
    sqlx::query("PRAGMA user_version=19")
        .execute(&pool)
        .await
        .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    sqlx::query("PRAGMA foreign_keys=OFF")
        .execute(&mut *connection)
        .await
        .unwrap();
    sqlx::query("INSERT INTO code_mode_calls(id,run_id,outer_call_id,ordinal,tool_id,input,status,created_at,updated_at) VALUES('orphan','missing','missing',0,'tool','{}','started','2026-11-21T00:00:00Z','2026-11-21T00:00:00Z')").execute(&mut *connection).await.unwrap();
    drop(connection);
    pool.close().await;
    assert!(
        matches!(Runtime::open(&path, Registry::new()).await, Err(Error::Conflict(message)) if message.contains("v19 code mode references"))
    );
}
