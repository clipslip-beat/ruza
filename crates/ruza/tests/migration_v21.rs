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
    schema_fixture::strip_v21(&pool).await;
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
        "pending",
        "approved",
        "denied",
    ]
    .iter()
    .enumerate()
    {
        sqlx::query("INSERT INTO code_mode_calls(id,run_id,outer_call_id,ordinal,tool_id,version,input,status,output,error,created_at,updated_at) VALUES(?,'run','outer',?,'read','frozen-v1',?,?,?,'private-error','2026-11-21T00:00:00Z','2026-11-21T00:00:00Z')")
            .bind(format!("nested-{ordinal}")).bind(ordinal as i64).bind("{\"original\":true}").bind(status).bind(if *status=="completed" { Some("{\"result\":7}") } else {None}).execute(&pool).await.unwrap();
    }
    sqlx::query("PRAGMA user_version=20")
        .execute(&pool)
        .await
        .unwrap();
    for (id, state) in [("waiting", "script_waiting"), ("ready", "script_ready")] {
        let node_status = if state == "script_waiting" {
            ruza::NodeStatus::Suspended
        } else {
            ruza::NodeStatus::Pending
        };
        sqlx::query("INSERT INTO node_instances(id,run_id,node_path,iteration_path,kind,status,input,created_at,updated_at) VALUES(?,'run',?,'[]','agent',?,'null','2026-11-21T00:00:00Z','2026-11-21T00:00:00Z')")
            .bind(id).bind(id).bind(serde_json::to_string(&node_status).unwrap()).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO calls(id,run_id,step_index,tool_id,version,input,status,node_instance_id) VALUES(?,'run',1,'code','1','{}',?,?)")
            .bind(id).bind(state).bind(id).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO code_mode_executions(outer_call_id,source,backend,tools,processors) VALUES(?,'await tools.write({secret: 1})','frozen-backend','[1]','[2]')")
            .bind(id).execute(&pool).await.unwrap();
    }
    let approval = ruza::Approval {
        id: "approval".into(),
        run_id: "run".into(),
        call_id: "nested-3".into(),
        tool_id: "write".into(),
        input: json!({"original": true}),
        definition_version: "frozen-v1".into(),
        status: ruza::ApprovalStatus::Pending,
        reason: None,
    };
    sqlx::query("INSERT INTO approvals VALUES('approval','run',?)")
        .bind(serde_json::to_string(&approval).unwrap())
        .execute(&pool)
        .await
        .unwrap();
    pool
}

async fn snapshot(pool: &SqlitePool) -> Vec<Vec<String>> {
    let mut tables = Vec::new();
    for table in [
        "runs",
        "calls",
        "code_mode_calls",
        "code_mode_executions",
        "approvals",
    ] {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT * FROM {table} ORDER BY rowid"
        )))
        .fetch_all(pool)
        .await
        .unwrap();
        tables.push(
            rows.iter()
                .map(|row| {
                    (0..row.len())
                        .map(|index| {
                            row.try_get::<Option<String>, _>(index)
                                .map(|value| format!("{value:?}"))
                                .unwrap_or_else(|_| format!("{}", row.get::<i64, _>(index)))
                        })
                        .collect::<Vec<_>>()
                        .join("|")
                })
                .collect::<Vec<_>>(),
        );
    }
    tables
}

#[tokio::test]
async fn v20_upgrade_preserves_approval_journals_and_restorable_private_backup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let original = fixture(&path).await;
    let before = snapshot(&original).await;
    original.close().await;
    for _ in 0..3 {
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        assert_eq!(
            runtime
                .list_code_mode_calls(&"run".into(), None)
                .await
                .unwrap()
                .len(),
            6
        );
        close(runtime, &path).await;
        let pool = pool(&path).await;
        assert_eq!(snapshot(&pool).await, before);
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&pool)
                .await
                .unwrap(),
            23
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM code_mode_resolutions")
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
            path.to_string_lossy().contains(".pre-v21-")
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
    let backup = pool(&backups[0]).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&backup)
            .await
            .unwrap(),
        20
    );
    assert_eq!(snapshot(&backup).await, before);
    backup.close().await;
    let restored = dir.path().join("restored.sqlite");
    std::fs::copy(&backups[0], &restored).unwrap();
    close(
        Runtime::open(&restored, Registry::new()).await.unwrap(),
        &restored,
    )
    .await;
    let restored = pool(&restored).await;
    assert_eq!(snapshot(&restored).await, before);
    restored.close().await;
}

#[tokio::test]
async fn v20_receipt_collision_preserves_version_and_original_journals() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let pool = fixture(&path).await;
    let before = snapshot(&pool).await;
    sqlx::query("CREATE TABLE code_mode_resolutions(sentinel TEXT)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO code_mode_resolutions VALUES('preserved')")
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
        20
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT sentinel FROM code_mode_resolutions")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "preserved"
    );
    assert_eq!(snapshot(&pool).await, before);
    pool.close().await;
}

#[tokio::test]
async fn v21_rejects_missing_or_relaxed_receipt_structure() {
    for relaxed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        close(Runtime::open(&path, Registry::new()).await.unwrap(), &path).await;
        let pool = pool(&path).await;
        let original: String =
            sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE name='code_mode_resolutions'")
                .fetch_one(&pool)
                .await
                .unwrap();
        sqlx::query("DROP TABLE code_mode_resolutions")
            .execute(&pool)
            .await
            .unwrap();
        if relaxed {
            let changed = original.replace("fingerprint TEXT NOT NULL", "fingerprint TEXT");
            assert_ne!(changed, original);
            sqlx::query(sqlx::AssertSqlSafe(changed))
                .execute(&pool)
                .await
                .unwrap();
        }
        pool.close().await;
        assert!(
            matches!(Runtime::open(&path, Registry::new()).await, Err(Error::Conflict(message)) if message.contains("v21 code mode structure"))
        );
    }
}

#[tokio::test]
async fn v21_rejects_orphaned_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    close(Runtime::open(&path, Registry::new()).await.unwrap(), &path).await;
    let pool = pool(&path).await;
    let mut connection = pool.acquire().await.unwrap();
    sqlx::query("PRAGMA foreign_keys=OFF")
        .execute(&mut *connection)
        .await
        .unwrap();
    sqlx::query("INSERT INTO code_mode_resolutions VALUES('missing','fingerprint','completed','2026-11-21T00:00:00Z')").execute(&mut *connection).await.unwrap();
    drop(connection);
    pool.close().await;
    assert!(
        matches!(Runtime::open(&path, Registry::new()).await, Err(Error::Conflict(message)) if message.contains("v21 code mode references"))
    );
}
