//! Schema v16 migration verification: v15 -> v16 preserves runs, creates a restorable 0600 backup,
//! builds secondary performance indexes and extension tables, and rejects corrupted schemas.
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
                turns: vec![ScriptedTurn::text("preserved")],
            },
        ))
        .unwrap();
    registry
}

#[tokio::test]
async fn v15_upgrade_preserves_state_and_creates_restorable_v16_backup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    let identity = runtime.workspace_identity().await.unwrap();
    let thread = runtime
        .create_thread(Some("v15 thread".into()), Some("owner".into()))
        .await
        .unwrap();
    let done = runtime
        .generate_agent(StartRun::new(
            "req-v15",
            &thread.id,
            Target::new(TargetKind::Agent, "agent"),
            json!("hello"),
        ))
        .await
        .unwrap();
    assert_eq!(done.status, RunStatus::Success);
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(runtime);

    let pool = inspect(&path).await;
    schema_fixture::strip_v16(&pool).await;
    sqlx::query("PRAGMA user_version=15")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;

    let runtime = Runtime::open(&path, registry()).await.unwrap();
    assert_eq!(runtime.workspace_identity().await.unwrap(), identity);
    assert_eq!(runtime.get_run(&done.id).await.unwrap(), done);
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
    for table in [
        "schedules",
        "schedule_fires",
        "thread_inbox",
        "observations",
        "live_score_jobs",
        "run_budgets",
        "run_budget_members",
        "tool_suspensions",
    ] {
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
        .find(|path| path.to_string_lossy().contains(".pre-v16-"))
        .expect("expected .pre-v16 backup");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&backup).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let restored = Runtime::open(&backup, registry()).await.unwrap();
    assert_eq!(restored.get_run(&done.id).await.unwrap(), done);
    restored.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn v16_incomplete_extension_tables_are_rejected() {
    for sql in [
        "DROP TABLE schedules",
        "DROP TABLE observations",
        "DROP TABLE live_score_jobs",
        "DROP TABLE run_budgets",
        "DROP TABLE tool_suspensions",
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
            "corrupted v16 schema must be rejected: {sql}"
        );
    }
}
