#[path = "support/schema_fixture.rs"]
mod schema_fixture;
#[path = "support/workspace.rs"]
mod workspace_support;

use ruza::{Error, Registry, Runtime};
use serde_json::{Value, json};
use sqlx::{Row, SqlitePool, sqlite::SqliteConnectOptions};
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
async fn fixture(path: &Path) -> SqlitePool {
    let runtime = Runtime::open(path, Registry::new()).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    close(runtime, path).await;
    let pool = pool(path).await;
    schema_fixture::strip_v20(&pool).await;
    let run = ruza::Run {
        id: "run".into(),
        thread_id: thread.id.clone(),
        target: ruza::Target::new(ruza::TargetKind::Agent, "historical"),
        status: ruza::RunStatus::Success,
        last_seq: 0,
        input: Value::Null,
        output: Some(json!("historical")),
        error: None,
        pending_approvals: vec![],
        unknown_calls: vec![],
        finish_reason: None,
        suspended: vec![],
        suspend_payload: None,
        created_at: "2026-11-21T00:00:00Z".into(),
        updated_at: "2026-11-21T00:00:00Z".into(),
    };
    sqlx::query(
        "INSERT INTO runs(id,request_id,request,thread_id,data) VALUES('run','request','{}',?,?)",
    )
    .bind(thread.id)
    .bind(serde_json::to_string(&run).unwrap())
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO calls(id,run_id,step_index,tool_id,version,input,status,output) VALUES('outer','run',0,'code','1','{}','completed','42')").execute(&pool).await.unwrap();
    for (ordinal, status) in [
        "completed",
        "failed",
        "outcome_unknown",
        "rejected",
        "started",
    ]
    .iter()
    .enumerate()
    {
        sqlx::query("INSERT INTO code_mode_calls(id,run_id,outer_call_id,ordinal,tool_id,version,input,status,output,error,created_at,updated_at) VALUES(?,'run','outer',?,'read','frozen-v1',?,?,?,'private-error','2026-11-21T00:00:00Z','2026-11-21T00:00:00Z')")
            .bind(format!("nested-{ordinal}")).bind(ordinal as i64).bind("{\"original\":true}").bind(status).bind(if *status=="completed" { Some("{\"result\":7}") } else {None}).execute(&pool).await.unwrap();
    }
    sqlx::query("PRAGMA user_version=19")
        .execute(&pool)
        .await
        .unwrap();
    pool
}

#[tokio::test]
async fn v19_history_survives_upgrade_and_reopens_without_replay() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    fixture(&path).await.close().await;
    for _ in 0..3 {
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        let records = runtime
            .list_code_mode_calls(&"run".into(), None)
            .await
            .unwrap();
        assert_eq!(records.len(), 5);
        assert_eq!(
            runtime.get_run(&"run".into()).await.unwrap().output,
            Some(json!("historical"))
        );
        close(runtime, &path).await;
        let pool = pool(&path).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&pool)
                .await
                .unwrap(),
            24
        );
        let rows = sqlx::query(
            "SELECT version,input,status,output,error FROM code_mode_calls ORDER BY ordinal",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        for (index, row) in rows.iter().enumerate() {
            assert_eq!(row.get::<String, _>("version"), "frozen-v1");
            assert_eq!(row.get::<String, _>("input"), "{\"original\":true}");
            assert_eq!(row.get::<String, _>("error"), "private-error");
            assert_eq!(
                row.get::<String, _>("status"),
                [
                    "completed",
                    "failed",
                    "outcome_unknown",
                    "rejected",
                    "outcome_unknown"
                ][index]
            );
        }
        assert_eq!(rows[0].get::<String, _>("output"), "{\"result\":7}");
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM code_mode_executions")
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
            path.to_string_lossy().contains(".pre-v20-")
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
    let old = pool(&backups[0]).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&old)
            .await
            .unwrap(),
        19
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM code_mode_calls WHERE ordinal=4")
            .fetch_one(&old)
            .await
            .unwrap(),
        "started"
    );
    assert!(
        sqlx::query("UPDATE code_mode_calls SET status='pending' WHERE ordinal=0")
            .execute(&old)
            .await
            .is_err()
    );
    old.close().await;
}

#[tokio::test]
async fn v19_checkpoint_collision_rolls_back_table_rebuild_and_version() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let pool = fixture(&path).await;
    sqlx::query("CREATE TABLE code_mode_executions(sentinel TEXT)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO code_mode_executions VALUES('preserved')")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    assert!(Runtime::open(&path, Registry::new()).await.is_err());
    let pool = self::pool(&path).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap(),
        19
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM code_mode_calls")
            .fetch_one(&pool)
            .await
            .unwrap(),
        5
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM code_mode_calls WHERE ordinal=4")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "started"
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT sentinel FROM code_mode_executions")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "preserved"
    );
    assert!(
        sqlx::query("UPDATE code_mode_calls SET status='approved' WHERE ordinal=0")
            .execute(&pool)
            .await
            .is_err()
    );
    pool.close().await;
}

#[tokio::test]
async fn v20_rejects_relaxed_checkpoints_and_missing_index() {
    for checkpoint in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        close(Runtime::open(&path, Registry::new()).await.unwrap(), &path).await;
        let pool = pool(&path).await;
        if checkpoint {
            let original: String = sqlx::query_scalar(
                "SELECT sql FROM sqlite_master WHERE name='code_mode_executions'",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            let relaxed = original.replace("source TEXT NOT NULL", "source TEXT");
            assert_ne!(relaxed, original);
            sqlx::query("DROP TABLE code_mode_executions")
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(sqlx::AssertSqlSafe(relaxed))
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
            matches!(Runtime::open(&path,Registry::new()).await,Err(Error::Conflict(message)) if message.contains("v20 code mode structure"))
        );
    }
}

#[tokio::test]
async fn v20_rejects_orphaned_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    close(Runtime::open(&path, Registry::new()).await.unwrap(), &path).await;
    let pool = pool(&path).await;
    let mut connection = pool.acquire().await.unwrap();
    sqlx::query("PRAGMA foreign_keys=OFF")
        .execute(&mut *connection)
        .await
        .unwrap();
    sqlx::query("INSERT INTO code_mode_executions(outer_call_id,source,backend,tools,processors) VALUES('missing','return 1','historical','[]','[]')").execute(&mut *connection).await.unwrap();
    drop(connection);
    pool.close().await;
    assert!(
        matches!(Runtime::open(&path,Registry::new()).await,Err(Error::Conflict(message)) if message.contains("v20 code mode references"))
    );
}

#[tokio::test]
async fn v20_accepts_approval_states_and_keeps_ledger_constraints() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    fixture(&path).await.close().await;
    close(Runtime::open(&path, Registry::new()).await.unwrap(), &path).await;
    let pool = pool(&path).await;
    for state in ["pending", "approved", "denied"] {
        sqlx::query("UPDATE code_mode_calls SET status=? WHERE ordinal=0")
            .bind(state)
            .execute(&pool)
            .await
            .unwrap();
    }
    for update in [
        "UPDATE code_mode_calls SET status='invalid' WHERE ordinal=0",
        "UPDATE code_mode_calls SET ordinal=-1 WHERE ordinal=0",
        "UPDATE code_mode_calls SET ordinal=1 WHERE ordinal=0",
        "UPDATE code_mode_calls SET run_id='missing' WHERE ordinal=0",
        "UPDATE code_mode_calls SET outer_call_id='missing' WHERE ordinal=0",
    ] {
        assert!(
            sqlx::query(update).execute(&pool).await.is_err(),
            "{update}"
        );
    }
    sqlx::query("INSERT INTO code_mode_executions(outer_call_id,source,backend,tools,processors) VALUES('outer','return 7','frozen-backend','[]','[]')").execute(&pool).await.unwrap();
    assert!(
        sqlx::query("INSERT INTO code_mode_executions SELECT * FROM code_mode_executions")
            .execute(&pool)
            .await
            .is_err()
    );
    assert!(
        sqlx::query("UPDATE code_mode_executions SET source=NULL")
            .execute(&pool)
            .await
            .is_err()
    );
    assert!(
        sqlx::query("UPDATE code_mode_executions SET outer_call_id='missing'")
            .execute(&pool)
            .await
            .is_err()
    );
    pool.close().await;
}
