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
async fn v17_upgrade_preserves_identity_and_private_backup_across_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    let identity = runtime.workspace_identity().await.unwrap();
    close(runtime, &path).await;
    let pool = open_pool(&path).await;
    schema_fixture::strip_v18(&pool).await;
    sqlx::query("PRAGMA user_version=17")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;

    for _ in 0..2 {
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        assert_eq!(runtime.workspace_identity().await.unwrap(), identity);
        close(runtime, &path).await;
    }
    let pool = open_pool(&path).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap(),
        23
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM sqlite_master WHERE type='index' AND name='background_parent'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM pragma_foreign_key_list('background_tasks')"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        5
    );
    pool.close().await;
    let backups: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.to_string_lossy().contains(".pre-v18-")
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
    }
    let pool = open_pool(&backups[0]).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap(),
        17
    );
    pool.close().await;
    let restored = Runtime::open(&backups[0], Registry::new()).await.unwrap();
    assert_eq!(restored.workspace_identity().await.unwrap(), identity);
    close(restored, &backups[0]).await;
}

#[tokio::test]
async fn v17_conflicting_table_does_not_advance_or_replace_data() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    close(Runtime::open(&path, Registry::new()).await.unwrap(), &path).await;
    let pool = open_pool(&path).await;
    schema_fixture::strip_v18(&pool).await;
    sqlx::query("CREATE TABLE background_tasks(sentinel TEXT)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO background_tasks VALUES ('preserved')")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("PRAGMA user_version=17")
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
        17
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT sentinel FROM background_tasks")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "preserved"
    );
    pool.close().await;
}

#[tokio::test]
async fn v18_rejects_missing_index_and_relaxed_table_constraints() {
    for corrupt_table in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        close(Runtime::open(&path, Registry::new()).await.unwrap(), &path).await;
        let pool = open_pool(&path).await;
        if corrupt_table {
            let ddl: String =
                sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE name='background_tasks'")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            sqlx::query("DROP TABLE background_tasks")
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(sqlx::AssertSqlSafe(ddl.replace(
                "CHECK(cancel_requested IN (0,1))",
                "CHECK(cancel_requested IN (0,1,2))",
            )))
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query("CREATE INDEX background_parent ON background_tasks(parent_run_id)")
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("CREATE INDEX background_pending ON background_tasks(created_at,task_id) WHERE inbox_id IS NULL")
                .execute(&pool).await.unwrap();
        } else {
            sqlx::query("DROP INDEX background_parent")
                .execute(&pool)
                .await
                .unwrap();
        }
        pool.close().await;
        assert!(
            matches!(Runtime::open(&path, Registry::new()).await, Err(Error::Conflict(message)) if message.contains("v18 background task structure"))
        );
        let pool = open_pool(&path).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&pool)
                .await
                .unwrap(),
            23
        );
        pool.close().await;
    }
}

#[tokio::test]
async fn v18_rejects_orphaned_background_task_references() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    close(Runtime::open(&path, Registry::new()).await.unwrap(), &path).await;
    let pool = open_pool(&path).await;
    let mut conn = pool.acquire().await.unwrap();
    sqlx::query("PRAGMA foreign_keys=OFF")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("INSERT INTO background_tasks(task_id,parent_run_id,parent_call_id,parent_thread_id,completion_request,target_snapshot,created_at) VALUES ('missing-task','missing-run','missing-call','missing-thread','{}','{}','2026-11-21T00:00:00Z')").execute(&mut *conn).await.unwrap();
    drop(conn);
    pool.close().await;
    assert!(
        matches!(Runtime::open(&path, Registry::new()).await, Err(Error::Conflict(message)) if message.contains("v18 background task references"))
    );
}

#[tokio::test]
async fn older_extension_baselines_can_upgrade_and_reopen_repeatedly() {
    for version in [15, 16] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        let identity = runtime.workspace_identity().await.unwrap();
        close(runtime, &path).await;
        let pool = open_pool(&path).await;
        if version == 15 {
            schema_fixture::strip_v16(&pool).await;
        } else {
            schema_fixture::strip_v17(&pool).await;
        }
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "PRAGMA user_version={version}"
        )))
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
                23
            );
            assert_eq!(
                sqlx::query_scalar::<_, i64>("SELECT count(*) FROM background_tasks")
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
                0
            );
            pool.close().await;
        }
    }
}

#[tokio::test]
async fn v18_rejects_missing_or_nonpartial_pending_index() {
    for replacement in [
        None,
        Some("CREATE INDEX background_pending ON background_tasks(created_at,task_id)"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        close(Runtime::open(&path, Registry::new()).await.unwrap(), &path).await;
        let pool = open_pool(&path).await;
        sqlx::query("DROP INDEX background_pending")
            .execute(&pool)
            .await
            .unwrap();
        if let Some(ddl) = replacement {
            sqlx::query(ddl).execute(&pool).await.unwrap();
        }
        pool.close().await;
        assert!(
            matches!(Runtime::open(&path, Registry::new()).await, Err(Error::Conflict(message)) if message.contains("v18 background task structure"))
        );
    }
}

#[tokio::test]
async fn v17_reserved_prefix_runs_and_queues_recover_without_duplicate_execution() {
    use ruza::{
        DefinitionKind, DefinitionRef, RunStatus, StartRun, Target, TargetKind, Workflow,
        WorkflowNode, harness::TaskSpec,
    };
    use serde_json::{Value, json};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let calls = Arc::new(AtomicUsize::new(0));
    let registry = || {
        let mut registry = Registry::new();
        let calls = calls.clone();
        registry
            .register_tool::<Value, Value, _>("legacy_tool", "1", false, move |_, input| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(input)
            })
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "legacy_flow",
                "1",
                WorkflowNode::tool("step", "legacy_tool"),
            ))
            .unwrap();
        registry
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.sqlite");
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    let direct_thread = runtime.create_thread(None, None).await.unwrap();
    let queued_thread = runtime.create_thread(None, None).await.unwrap();
    let mut direct_request = StartRun::new(
        "legacy-direct",
        &direct_thread.id,
        Target::new(TargetKind::Workflow, "legacy_flow"),
        json!("direct"),
    );
    let direct = runtime.start(direct_request.clone()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while runtime.get_run(&direct.id).await.unwrap().status != RunStatus::Success {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let mut task_spec = TaskSpec::new(
        "legacy-task",
        DefinitionRef {
            kind: DefinitionKind::Workflow,
            id: "legacy_flow".into(),
            version: "1".into(),
        },
        json!("task"),
        chrono::Utc::now() + chrono::Duration::days(1),
    );
    let task = runtime.enqueue_task(task_spec.clone()).await.unwrap();
    close(runtime, &path).await;

    // Recreate the unrestricted request namespaces and queued records accepted by v17.
    direct_request.request_id = "background:legacy-direct".into();
    task_spec.request_id = "background:legacy-task".into();
    task_spec.due_at = chrono::Utc::now() - chrono::Duration::seconds(1);
    let queued_request = StartRun::new(
        "background-result:legacy-inbox",
        &queued_thread.id,
        Target::new(TargetKind::Workflow, "legacy_flow"),
        json!("inbox"),
    );
    let pool = open_pool(&path).await;
    sqlx::query(
        "UPDATE runs SET request_id=?,request=?,data=json_set(data,'$.request_id',?) WHERE id=?",
    )
    .bind(&direct_request.request_id)
    .bind(serde_json::to_string(&direct_request).unwrap())
    .bind(&direct_request.request_id)
    .bind(&direct.id)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("UPDATE tasks SET request_id=?,spec=?,due_at_s=?,due_at_ns=? WHERE id=?")
        .bind(&task_spec.request_id)
        .bind(serde_json::to_string(&task_spec).unwrap())
        .bind(task_spec.due_at.timestamp())
        .bind(i64::from(task_spec.due_at.timestamp_subsec_nanos()))
        .bind(&task.id)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO thread_inbox(id,thread_id,seq,request_id,status,data,created_at) VALUES('legacy-inbox',?,1,?,'queued',?,?)")
        .bind(&queued_thread.id).bind(&queued_request.request_id).bind(serde_json::to_string(&queued_request).unwrap()).bind(chrono::Utc::now().to_rfc3339()).execute(&pool).await.unwrap();
    schema_fixture::strip_v18(&pool).await;
    sqlx::query("PRAGMA user_version=17")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;

    let mut recovered_task_run = None;
    let mut recovered_inbox_run = None;
    for _ in 0..3 {
        let runtime = Runtime::open(&path, registry()).await.unwrap();
        assert_eq!(
            runtime.start(direct_request.clone()).await.unwrap().id,
            direct.id
        );
        let mut changed = direct_request.clone();
        changed.input = json!("changed");
        assert!(matches!(
            runtime.start(changed).await,
            Err(Error::Conflict(_))
        ));
        let (task_run, inbox_run) = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let task = runtime.get_task(&task.id).await.unwrap();
                let inbox = runtime.list_thread_inbox(&queued_thread.id).await.unwrap();
                if let (Some(task_run), Some(inbox_run)) = (task.run_id, inbox[0].run_id.clone())
                    && runtime.get_run(&task_run).await.unwrap().status == RunStatus::Success
                    && runtime.get_run(&inbox_run).await.unwrap().status == RunStatus::Success
                {
                    break (task_run, inbox_run);
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        if let Some(expected) = &recovered_task_run {
            assert_eq!(&task_run, expected);
        }
        if let Some(expected) = &recovered_inbox_run {
            assert_eq!(&inbox_run, expected);
        }
        recovered_task_run = Some(task_run);
        recovered_inbox_run = Some(inbox_run);
        assert_eq!(
            runtime.enqueue_task(task_spec.clone()).await.unwrap().id,
            task.id
        );
        assert_eq!(
            runtime
                .enqueue_thread_message(queued_request.clone())
                .await
                .unwrap()
                .id,
            "legacy-inbox"
        );
        assert_eq!(runtime.list_runs(None).await.unwrap().len(), 3);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        close(runtime, &path).await;
    }
}
