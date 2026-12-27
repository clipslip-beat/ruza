//! The v14 upgrade must not rewrite existing identities, runs or their frozen context, and the backup must be restorable on its own.
#[path = "support/schema_fixture.rs"]
mod schema_fixture;
use ruza::{
    AgentDefinition, AgentModel, Registry, RunStatus, Runtime, ScriptedTurn, StartRun, Target,
    TargetKind,
};
use serde_json::json;
use sqlx::{SqlitePool, sqlite::SqliteConnectOptions};
use std::{path::Path, time::Duration};

async fn inspect(path: &Path) -> SqlitePool {
    sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(SqliteConnectOptions::new().filename(path))
        .await
        .unwrap()
}
fn registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .register_agent(AgentDefinition::new(
            "agent",
            "1",
            AgentModel::Scripted {
                turns: vec![ScriptedTurn::text("saved")],
            },
        ))
        .unwrap();
    registry
}
async fn contexts(pool: &SqlitePool, id: &str) -> (String, Option<String>, Option<String>) {
    sqlx::query_as(
        "SELECT history,memory_snapshot,retrieval_snapshot FROM run_contexts WHERE run_id=?",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .unwrap()
}
#[tokio::test]
async fn v14_upgrade_preserves_completed_run_and_contexts_with_restorable_backup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    let identity = runtime.workspace_identity().await.unwrap();
    let thread = runtime
        .create_thread(Some("migration thread".into()), Some("owner".into()))
        .await
        .unwrap();
    let scope = ruza::memory::MemoryScope {
        resource_id: thread.resource_id.clone(),
        thread_id: Some(thread.id.clone()),
    };
    runtime
        .update_working_memory(&scope, 0, "frozen memory")
        .await
        .unwrap();
    let done = runtime
        .generate_agent(StartRun::new(
            "request",
            &thread.id,
            Target::new(TargetKind::Agent, "agent"),
            json!("你好"),
        ))
        .await
        .unwrap();
    assert_eq!(done.status, RunStatus::Success);
    let events = serde_json::to_value(runtime.events(&done.id, 0, 100).await.unwrap()).unwrap();
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(runtime);
    let pool = inspect(&path).await;
    let frozen = contexts(&pool, &done.id).await;
    schema_fixture::strip_v15(&pool).await;
    sqlx::query("PRAGMA user_version=14")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;

    let runtime = Runtime::open(&path, registry()).await.unwrap();
    assert_eq!(runtime.workspace_identity().await.unwrap(), identity);
    assert_eq!(runtime.get_thread(&thread.id).await.unwrap(), thread);
    assert_eq!(runtime.get_run(&done.id).await.unwrap(), done);
    assert_eq!(
        serde_json::to_value(runtime.events(&done.id, 0, 100).await.unwrap()).unwrap(),
        events
    );
    assert_eq!(
        runtime
            .get_working_memory(&scope)
            .await
            .unwrap()
            .unwrap()
            .revision,
        1
    );
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(runtime);
    let pool = inspect(&path).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap(),
        22
    );
    assert_eq!(contexts(&pool, &done.id).await, frozen);
    assert_eq!(
        sqlx::query_scalar::<_, Option<String>>(
            "SELECT recall_snapshot FROM run_contexts WHERE run_id=?"
        )
        .bind(&done.id)
        .fetch_one(&pool)
        .await
        .unwrap(),
        None
    );
    for table in ["workflow_states", "message_embeddings"] {
        assert_eq!(
            sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                "SELECT count(*) FROM {table}"
            )))
            .fetch_one(&pool)
            .await
            .unwrap(),
            0
        );
    }
    pool.close().await;
    let backup = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.to_string_lossy().contains(".pre-v15-"))
        .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&backup).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let pool = inspect(&backup).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap(),
        14
    );
    assert_eq!(contexts(&pool, &done.id).await, frozen);
    pool.close().await;
    let restored = Runtime::open(&backup, registry()).await.unwrap();
    assert_eq!(restored.workspace_identity().await.unwrap(), identity);
    assert_eq!(restored.get_run(&done.id).await.unwrap(), done);
    restored.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(restored);
    // Reopening after a completed migration leaves the existing backup set unchanged; WAL/SHM files do not count as backups.
    let backups = || {
        let mut paths: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "sqlite")
                    && path.to_string_lossy().contains(".pre-v15-")
            })
            .collect();
        paths.sort();
        paths
    };
    let before = backups();
    let reopened = Runtime::open(&path, registry()).await.unwrap();
    assert_eq!(reopened.get_run(&done.id).await.unwrap(), done);
    reopened.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(reopened);
    assert_eq!(backups(), before);
}

#[tokio::test]
async fn v15_incomplete_state_or_recall_schema_is_rejected() {
    for sql in [
        "DROP TABLE workflow_states",
        "DROP TABLE message_embeddings",
        "ALTER TABLE run_contexts DROP COLUMN recall_snapshot",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
        drop(runtime);
        let pool = inspect(&path).await;
        sqlx::query(sql).execute(&pool).await.unwrap();
        pool.close().await;
        assert!(
            Runtime::open(&path, Registry::new()).await.is_err(),
            "corrupted schema must be rejected: {sql}"
        );
        let pool = inspect(&path).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&pool)
                .await
                .unwrap(),
            22
        );
        pool.close().await;
    }
}
