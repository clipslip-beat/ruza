#[path = "support/schema_fixture.rs"]
mod schema_fixture;
#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::{Registry, RunStatus, Runtime, Workflow, WorkflowNode};
use serde_json::{Value, json};
use sqlx::{Row, SqlitePool, sqlite::SqlitePoolOptions};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

// These ten tables come from the original `Runtime::open` DDL, which never set `user_version`.
async fn legacy(path: &Path, malformed: bool) {
    let pool = SqlitePoolOptions::new()
        .connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(path)
                .create_if_missing(true),
        )
        .await
        .unwrap();
    for sql in [
        "CREATE TABLE threads (id TEXT PRIMARY KEY, data TEXT NOT NULL)",
        "CREATE TABLE runs (id TEXT PRIMARY KEY, request_id TEXT NOT NULL UNIQUE, request TEXT NOT NULL, thread_id TEXT NOT NULL, data TEXT NOT NULL)",
        "CREATE TABLE events (run_id TEXT NOT NULL, seq INTEGER NOT NULL, data TEXT NOT NULL, PRIMARY KEY(run_id,seq))",
        "CREATE TABLE messages (id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, data TEXT NOT NULL)",
        "CREATE TABLE approvals (id TEXT PRIMARY KEY, run_id TEXT NOT NULL, data TEXT NOT NULL)",
        "CREATE TABLE definitions (run_id TEXT PRIMARY KEY, data TEXT NOT NULL)",
        "CREATE TABLE agent_snapshots (run_id TEXT PRIMARY KEY, rig_version TEXT NOT NULL, snapshot TEXT NOT NULL, turn INTEGER NOT NULL)",
        "CREATE TABLE agent_attempts (run_id TEXT PRIMARY KEY, attempt_id TEXT NOT NULL)",
        "CREATE TABLE agent_call_map (run_id TEXT NOT NULL, turn INTEGER NOT NULL, rig_call_id TEXT NOT NULL, call_id TEXT NOT NULL UNIQUE, PRIMARY KEY(run_id,turn,rig_call_id))",
        "CREATE TABLE calls (id TEXT PRIMARY KEY, run_id TEXT NOT NULL, step_index INTEGER NOT NULL, tool_id TEXT NOT NULL, version TEXT NOT NULL, input TEXT NOT NULL, status TEXT NOT NULL, output TEXT)",
    ] {
        sqlx::query(sql).execute(&pool).await.unwrap();
    }
    let timestamp = "2026-01-01T00:00:00Z";
    for (id, status, call_status) in [
        ("waiting", "waiting_approval", "pending"),
        ("done", "completed", "completed"),
        ("unknown", "outcome_unknown", "unknown"),
    ] {
        let approval = json!({"id":"approval-1", "run_id":id, "call_id":"call-waiting", "tool_id":"tool", "input":"input", "definition_version":"1", "status":"pending"});
        let target = json!({"kind":"workflow", "id":"flow"});
        let run = json!({"id":id,"thread_id":format!("thread-{id}"),"target":target,"status":status,"last_seq":0,"input":"input","output":if id == "done" { json!("output") } else { Value::Null },"error":null,"pending_approval":if id == "waiting" { approval.clone() } else { Value::Null },"created_at":timestamp,"updated_at":timestamp});
        let request = json!({"request_id":format!("request-{id}"),"thread_id":format!("thread-{id}"),"target":target,"input":"input"});
        sqlx::query("INSERT INTO runs VALUES (?,?,?,?,?)")
            .bind(id)
            .bind(format!("request-{id}"))
            .bind(request.to_string())
            .bind(format!("thread-{id}"))
            .bind(run.to_string())
            .execute(&pool)
            .await
            .unwrap();
        let schema = serde_json::to_value(schemars::schema_for!(String)).unwrap();
        let snapshot = json!({"workflow":{"id":"flow","version":"1","steps":[{"id":"step","tool_id":"tool"}]},"tools":[{"id":"tool","version":"1","input_schema":schema,"output_schema":schema,"requires_approval":true}]});
        sqlx::query("INSERT INTO definitions VALUES (?,?)")
            .bind(id)
            .bind(snapshot.to_string())
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO calls VALUES (?,?,?,?,?,?,?,?)")
            .bind(format!("call-{id}"))
            .bind(id)
            .bind(0)
            .bind("tool")
            .bind("1")
            .bind("\"input\"")
            .bind(call_status)
            .bind(if id == "done" {
                Some("\"output\"")
            } else {
                None
            })
            .execute(&pool)
            .await
            .unwrap();
        if id == "waiting" {
            sqlx::query("INSERT INTO approvals VALUES (?,?,?)")
                .bind("approval-1")
                .bind(id)
                .bind(approval.to_string())
                .execute(&pool)
                .await
                .unwrap();
        }
    }
    if malformed {
        let target = json!({"kind":"agent","id":"agent"});
        let run = json!({"id":"agent-run","thread_id":"agent-thread","target":target,"status":"completed","last_seq":0,"input":"input","output":null,"error":null,"pending_approval":null,"created_at":timestamp,"updated_at":timestamp});
        sqlx::query("INSERT INTO runs VALUES (?,?,?,?,?)")
            .bind("agent-run")
            .bind("agent-request")
            .bind("{}")
            .bind("agent-thread")
            .bind(run.to_string())
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO definitions VALUES (?,?)")
            .bind("agent-run")
            .bind("{\"tools\":[]}")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO calls VALUES (?,?,?,?,?,?,?,?)")
            .bind("agent-run:0:malformed")
            .bind("agent-run")
            .bind(0)
            .bind("tool")
            .bind("1")
            .bind("{} ")
            .bind("completed")
            .bind("{}")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO agent_call_map VALUES (?,?,?,?)")
            .bind("agent-run")
            .bind(0)
            .bind("wire")
            .bind("agent-run:0:malformed")
            .execute(&pool)
            .await
            .unwrap();
    }
    pool.close().await;
}
/// Restore the current `waits` table to its v6 shape to simulate an older database.
async fn strip_v7(pool: &SqlitePool) {
    for sql in [
        "DROP INDEX waits_timer_due",
        "DROP INDEX waits_created",
        "ALTER TABLE waits DROP COLUMN created_seq",
        "ALTER TABLE waits DROP COLUMN wake_at_s",
        "ALTER TABLE waits DROP COLUMN wake_at_ns",
    ] {
        sqlx::query(sql).execute(pool).await.unwrap();
    }
}

/// The downgrade fixture must drop the v12 columns; production migrations still strictly reject duplicate columns.
async fn strip_v12(pool: &SqlitePool) {
    schema_fixture::strip_v15(pool).await;
    // Revert the input fixture to the old schema; it must not keep the call-kind column added in later versions.
    let present: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM pragma_table_info('calls') WHERE name='kind'")
            .fetch_one(pool)
            .await
            .unwrap();
    if present != 0 {
        sqlx::query("ALTER TABLE calls DROP COLUMN kind")
            .execute(pool)
            .await
            .unwrap();
    }
    for table in [
        "invocation_commands",
        "inbound_invocations",
        "child_invocations",
        "workspace_identity",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
            .execute(pool)
            .await
            .unwrap();
    }
    let present: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pragma_table_info('retrieval_documents') WHERE name='metadata'",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    if present != 0 {
        sqlx::query("ALTER TABLE retrieval_documents DROP COLUMN metadata")
            .execute(pool)
            .await
            .unwrap();
    }
}

async fn inspect(path: &Path) -> SqlitePool {
    // The fault prototype repeatedly drops and recreates same-named tables; pin one connection so no other connection uses a stale schema cache.
    SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", path.display()))
        .await
        .unwrap()
}

#[tokio::test]
async fn legacy_migration_preserves_identifiers_states_and_backup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    legacy(&path, false).await;
    let effects = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let counter = effects.clone();
    registry
        .register_tool::<String, String, _>("tool", "1", true, move |_, input| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "flow".into(),
            version: "1".into(),
            root: WorkflowNode::Sequence {
                id: "root".into(),
                steps: vec![WorkflowNode::tool("step", "tool")],
            },
        })
        .unwrap();
    let runtime = Runtime::open(&path, registry).await.unwrap();
    let waiting = runtime.get_run(&"waiting".into()).await.unwrap();
    assert_eq!(waiting.status, RunStatus::Suspended);
    assert_eq!(waiting.pending_approvals[0].id, "approval-1");
    assert_eq!(waiting.pending_approvals[0].call_id, "call-waiting");
    assert_eq!(
        runtime.get_run(&"done".into()).await.unwrap().status,
        RunStatus::Success
    );
    assert_eq!(
        runtime.get_run(&"unknown".into()).await.unwrap().status,
        RunStatus::OutcomeUnknown
    );
    drop(runtime);
    let pool = inspect(&path).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap(),
        24
    );
    let rows = sqlx::query("SELECT c.id,n.node_path,n.status FROM calls c JOIN node_instances n ON n.id=c.node_instance_id ORDER BY c.id").fetch_all(&pool).await.unwrap();
    assert_eq!(rows.len(), 3);
    for (row, (id, status)) in rows.iter().zip([
        ("call-done", "success"),
        ("call-unknown", "outcome_unknown"),
        ("call-waiting", "suspended"),
    ]) {
        assert_eq!(row.get::<String, _>(0), id);
        assert_eq!(row.get::<String, _>(1), "[\"root\",\"step\"]");
        assert_eq!(row.get::<String, _>(2), format!("\"{status}\""));
    }
    let calls: Vec<(String, String)> = sqlx::query_as("SELECT id,status FROM calls ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(
        calls,
        vec![
            ("call-done".into(), "completed".into()),
            ("call-unknown".into(), "unknown".into()),
            ("call-waiting".into(), "pending".into()),
        ]
    );
    let snapshot: String =
        sqlx::query_scalar("SELECT data FROM definitions WHERE run_id='waiting'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let snapshot: Value = serde_json::from_str(&snapshot).unwrap();
    assert_eq!(snapshot["workflow"]["root"]["id"], "root");
    assert_eq!(snapshot["workflow"]["root"]["steps"][0]["id"], "step");
    assert!(std::fs::read_dir(dir.path()).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("workspace.sqlite.pre-m2-")
    }));
    pool.close().await;
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    let mut registry = Registry::new();
    let counter = effects.clone();
    registry
        .register_tool::<String, String, _>("tool", "1", true, move |_, input| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    let runtime = Runtime::open(&path, registry).await.unwrap();
    assert_eq!(
        runtime.get_run(&"done".into()).await.unwrap().status,
        RunStatus::Success
    );
    assert_eq!(
        runtime.get_run(&"unknown".into()).await.unwrap().status,
        RunStatus::OutcomeUnknown
    );
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    runtime
        .shutdown(std::time::Duration::from_secs(3))
        .await
        .unwrap();
    drop(runtime);
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "migration_cold_process",
            "--nocapture",
        ])
        .env("RUZA_MIGRATION_DB", &path)
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success());
            break;
        }
        if std::time::Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("cold recovery subprocess timed out");
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(!dir.path().join("effect").exists());
}

#[test]
#[ignore]
fn migration_cold_process() {
    let Ok(path) = std::env::var("RUZA_MIGRATION_DB") else {
        return;
    };
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let mut registry = Registry::new();
        let effect = Path::new(&path).parent().unwrap().join("effect");
        registry
            .register_tool::<String, String, _>("tool", "1", true, move |_, input| {
                std::fs::write(&effect, "executed").unwrap();
                Ok(input)
            })
            .unwrap();
        registry
            .register_workflow(Workflow {
                state: None,
                id: "flow".into(),
                version: "1".into(),
                root: WorkflowNode::Sequence {
                    id: "root".into(),
                    steps: vec![WorkflowNode::tool("step", "tool")],
                },
            })
            .unwrap();
        let runtime = Runtime::open(path, registry).await.unwrap();
        assert_eq!(
            runtime.get_run(&"done".into()).await.unwrap().status,
            RunStatus::Success
        );
        assert_eq!(
            runtime.get_run(&"unknown".into()).await.unwrap().status,
            RunStatus::OutcomeUnknown
        );
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
    });
}

#[tokio::test]
async fn invalid_agent_slot_rolls_back_all_changes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    legacy(&path, true).await;
    assert!(
        Runtime::open(&path, fixture_registry("root"))
            .await
            .is_err()
    );
    let pool = inspect(&path).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM sqlite_master WHERE name='node_instances'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        0
    );
    let data: String = sqlx::query_scalar("SELECT data FROM runs WHERE id='waiting'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let data: Value = serde_json::from_str(&data).unwrap();
    assert_eq!(data["pending_approval"]["id"], "approval-1");
    assert!(data.get("pending_approvals").is_none());
    let call: String = sqlx::query_scalar("SELECT id FROM calls WHERE run_id='agent-run'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(call, "agent-run:0:malformed");
}

fn fixture_registry(root: &str) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("tool", "1", true, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "flow",
            "1",
            WorkflowNode::sequence(root, vec![WorkflowNode::tool("step", "tool")]),
        ))
        .unwrap();
    registry
}

#[tokio::test]
async fn mismatched_root_rejects_migration_atomically() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    legacy(&path, false).await;
    assert!(matches!(
        Runtime::open(&path, fixture_registry("wrong-root")).await,
        Err(ruza::Error::Conflict(_))
    ));
    let pool = inspect(&path).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM sqlite_master WHERE name='node_instances'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        0
    );
    let run: String = sqlx::query_scalar("SELECT data FROM runs WHERE id='waiting'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let run: Value = serde_json::from_str(&run).unwrap();
    assert_eq!(run["pending_approval"]["id"], "approval-1");
    assert!(std::fs::read_dir(dir.path()).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("workspace.sqlite.pre-m2-")
    }));
}

#[tokio::test]
async fn version_two_upgrade_is_atomic_and_backed_up() {
    for conflicting in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workspace.sqlite");
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        let thread = runtime
            .create_thread(Some("preserve original data".into()), None)
            .await
            .unwrap();
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
        drop(runtime);
        let pool = inspect(&path).await;
        sqlx::query("DROP TABLE judge_reservations")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE signals")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE tasks")
            .execute(&pool)
            .await
            .unwrap();
        for table in [
            "agent_config_current",
            "agent_config_versions",
            "agent_config_drafts",
            "registered_models",
        ] {
            sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE {table}")))
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::query("DROP TABLE waits")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE agent_previews")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE resume_requests")
            .execute(&pool)
            .await
            .unwrap();
        strip_v12(&pool).await;
        sqlx::query("PRAGMA user_version=2")
            .execute(&pool)
            .await
            .unwrap();
        if conflicting {
            sqlx::query("CREATE TABLE waits (sentinel TEXT)")
                .execute(&pool)
                .await
                .unwrap();
        }
        pool.close().await;
        let upgraded = Runtime::open(&path, Registry::new()).await;
        if conflicting {
            assert!(upgraded.is_err());
        } else {
            let runtime = upgraded.unwrap();
            assert!(
                runtime
                    .list_threads()
                    .await
                    .unwrap()
                    .iter()
                    .any(|item| item.id == thread.id && item.title == "preserve original data")
            );
            runtime
                .shutdown(std::time::Duration::from_secs(2))
                .await
                .unwrap();
        }
        let pool = inspect(&path).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&pool)
                .await
                .unwrap(),
            if conflicting { 2 } else { 24 }
        );
        let data: String = sqlx::query_scalar("SELECT data FROM threads WHERE id=?")
            .bind(&thread.id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&data).unwrap()["title"],
            "preserve original data"
        );
        if conflicting {
            assert_eq!(
                sqlx::query_scalar::<_, i64>(
                    "SELECT count(*) FROM pragma_table_info('waits') WHERE name='sentinel'"
                )
                .fetch_one(&pool)
                .await
                .unwrap(),
                1
            );
            assert_eq!(
                sqlx::query_scalar::<_, i64>(
                    "SELECT count(*) FROM sqlite_master WHERE name='waits_run_status'"
                )
                .fetch_one(&pool)
                .await
                .unwrap(),
                0
            );
        } else {
            assert_eq!(
                sqlx::query_scalar::<_, i64>(
                    "SELECT count(*) FROM sqlite_master WHERE name='waits_run_status'"
                )
                .fetch_one(&pool)
                .await
                .unwrap(),
                1
            );
        }
        pool.close().await;
        let backup = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("workspace.sqlite.pre-v3-")
            })
            .expect("missing v2 consistency backup");
        let backup = inspect(&backup).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&backup)
                .await
                .unwrap(),
            2
        );
        let saved: String = sqlx::query_scalar("SELECT data FROM threads WHERE id=?")
            .bind(&thread.id)
            .fetch_one(&backup)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&saved).unwrap()["title"],
            "preserve original data"
        );
        backup.close().await;
    }
}

#[tokio::test]
async fn version_three_upgrade_is_atomic_and_backed_up() {
    for conflicting in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workspace.sqlite");
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        let thread = runtime
            .create_thread(Some("preserve v3 data".into()), None)
            .await
            .unwrap();
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
        drop(runtime);
        let pool = inspect(&path).await;
        sqlx::query("DROP TABLE judge_reservations")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE signals")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE tasks")
            .execute(&pool)
            .await
            .unwrap();
        for table in [
            "agent_config_current",
            "agent_config_versions",
            "agent_config_drafts",
            "registered_models",
        ] {
            sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE {table}")))
                .execute(&pool)
                .await
                .unwrap();
        }
        strip_v7(&pool).await;
        sqlx::query("DROP TABLE agent_previews")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE resume_requests")
            .execute(&pool)
            .await
            .unwrap();
        strip_v12(&pool).await;
        sqlx::query("PRAGMA user_version=3")
            .execute(&pool)
            .await
            .unwrap();
        if conflicting {
            sqlx::query("CREATE TABLE agent_config_versions (sentinel TEXT)")
                .execute(&pool)
                .await
                .unwrap();
        }
        pool.close().await;
        let upgraded = Runtime::open(&path, Registry::new()).await;
        if conflicting {
            assert!(upgraded.is_err());
        } else {
            let runtime = upgraded.unwrap();
            assert!(
                runtime
                    .list_threads()
                    .await
                    .unwrap()
                    .iter()
                    .any(|item| item.id == thread.id && item.title == "preserve v3 data")
            );
            runtime
                .shutdown(std::time::Duration::from_secs(2))
                .await
                .unwrap();
        }
        let pool = inspect(&path).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&pool)
                .await
                .unwrap(),
            if conflicting { 3 } else { 24 }
        );
        let data: String = sqlx::query_scalar("SELECT data FROM threads WHERE id=?")
            .bind(&thread.id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&data).unwrap()["title"],
            "preserve v3 data"
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM sqlite_master WHERE name='agent_config_drafts'"
            )
            .fetch_one(&pool)
            .await
            .unwrap(),
            if conflicting { 0 } else { 1 }
        );
        if conflicting {
            assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pragma_table_info('agent_config_versions') WHERE name='sentinel'").fetch_one(&pool).await.unwrap(), 1);
        }
        pool.close().await;
        let backup = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("workspace.sqlite.pre-v4-")
            })
            .expect("missing v3 consistency backup");
        let backup = inspect(&backup).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&backup)
                .await
                .unwrap(),
            3
        );
        let saved: String = sqlx::query_scalar("SELECT data FROM threads WHERE id=?")
            .bind(&thread.id)
            .fetch_one(&backup)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&saved).unwrap()["title"],
            "preserve v3 data"
        );
        backup.close().await;
    }
}

#[tokio::test]
async fn version_four_upgrade_is_atomic_and_backed_up() {
    for conflicting in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workspace.sqlite");
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        let thread = runtime
            .create_thread(Some("preserve v4 data".into()), None)
            .await
            .unwrap();
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
        drop(runtime);
        let pool = inspect(&path).await;
        sqlx::query("DROP TABLE judge_reservations")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE signals")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE tasks")
            .execute(&pool)
            .await
            .unwrap();
        strip_v7(&pool).await;
        sqlx::query("DROP TABLE agent_previews")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE resume_requests")
            .execute(&pool)
            .await
            .unwrap();
        strip_v12(&pool).await;
        sqlx::query("PRAGMA user_version=4")
            .execute(&pool)
            .await
            .unwrap();
        if conflicting {
            sqlx::query("CREATE INDEX tasks_due ON threads(id)")
                .execute(&pool)
                .await
                .unwrap();
        }
        pool.close().await;
        let upgraded = Runtime::open(&path, Registry::new()).await;
        if conflicting {
            assert!(upgraded.is_err());
        } else {
            let runtime = upgraded.unwrap();
            assert!(
                runtime
                    .list_threads()
                    .await
                    .unwrap()
                    .iter()
                    .any(|item| item.id == thread.id && item.title == "preserve v4 data")
            );
            runtime
                .shutdown(std::time::Duration::from_secs(2))
                .await
                .unwrap();
        }
        let pool = inspect(&path).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&pool)
                .await
                .unwrap(),
            if conflicting { 4 } else { 24 }
        );
        let data: String = sqlx::query_scalar("SELECT data FROM threads WHERE id=?")
            .bind(&thread.id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&data).unwrap()["title"],
            "preserve v4 data"
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='tasks'"
            )
            .fetch_one(&pool)
            .await
            .unwrap(),
            if conflicting { 0 } else { 1 }
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM sqlite_master WHERE type='index' AND name='tasks_due'"
            )
            .fetch_one(&pool)
            .await
            .unwrap(),
            1
        );
        pool.close().await;
        let backup = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("workspace.sqlite.pre-v5-")
            })
            .expect("missing v4 consistency backup");
        let backup = inspect(&backup).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&backup)
                .await
                .unwrap(),
            4
        );
        let saved: String = sqlx::query_scalar("SELECT data FROM threads WHERE id=?")
            .bind(&thread.id)
            .fetch_one(&backup)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&saved).unwrap()["title"],
            "preserve v4 data"
        );
        backup.close().await;
    }
}

#[tokio::test]
async fn version_five_upgrade_is_atomic_and_backed_up() {
    for conflicting in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workspace.sqlite");
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        let thread = runtime
            .create_thread(Some("preserve v5 data".into()), None)
            .await
            .unwrap();
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
        drop(runtime);
        let pool = inspect(&path).await;
        sqlx::query("DROP TABLE judge_reservations")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE signals")
            .execute(&pool)
            .await
            .unwrap();
        strip_v7(&pool).await;
        sqlx::query("DROP TABLE agent_previews")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE resume_requests")
            .execute(&pool)
            .await
            .unwrap();
        strip_v12(&pool).await;
        sqlx::query("PRAGMA user_version=5")
            .execute(&pool)
            .await
            .unwrap();
        if conflicting {
            sqlx::query("CREATE INDEX signals_pending ON threads(id)")
                .execute(&pool)
                .await
                .unwrap();
        }
        pool.close().await;
        let upgraded = Runtime::open(&path, Registry::new()).await;
        if conflicting {
            assert!(upgraded.is_err());
        } else {
            let runtime = upgraded.unwrap();
            assert!(
                runtime
                    .list_threads()
                    .await
                    .unwrap()
                    .iter()
                    .any(|item| item.id == thread.id && item.title == "preserve v5 data")
            );
            runtime
                .shutdown(std::time::Duration::from_secs(2))
                .await
                .unwrap();
        }
        let pool = inspect(&path).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&pool)
                .await
                .unwrap(),
            if conflicting { 5 } else { 24 }
        );
        let data: String = sqlx::query_scalar("SELECT data FROM threads WHERE id=?")
            .bind(&thread.id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&data).unwrap()["title"],
            "preserve v5 data"
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='signals'"
            )
            .fetch_one(&pool)
            .await
            .unwrap(),
            if conflicting { 0 } else { 1 }
        );
        pool.close().await;
        let backup = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("workspace.sqlite.pre-v6-")
            })
            .expect("missing v5 consistency backup");
        let backup = inspect(&backup).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&backup)
                .await
                .unwrap(),
            5
        );
        let saved: String = sqlx::query_scalar("SELECT data FROM threads WHERE id=?")
            .bind(&thread.id)
            .fetch_one(&backup)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&saved).unwrap()["title"],
            "preserve v5 data"
        );
        backup.close().await;
    }
}

#[tokio::test]
async fn version_six_upgrade_backfills_wait_order_and_timer_deadline() {
    use ruza::{StartRun, Target, TargetKind, Workflow, WorkflowNode};
    fn registry() -> Registry {
        let mut registry = Registry::new();
        registry
            .register_workflow(Workflow::new(
                "timer",
                "1",
                WorkflowNode::sleep_until("later", "2099-01-02T03:04:05.123456789+08:00"),
            ))
            .unwrap();
        registry
    }
    for corrupt in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workspace.sqlite");
        let runtime = Runtime::open(&path, registry()).await.unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "timer",
                thread.id,
                Target::new(TargetKind::Workflow, "timer"),
                serde_json::json!(null),
            ))
            .await
            .unwrap();
        let wait = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Some(wait) = runtime.waits(&run.id, true).await.unwrap().pop() {
                    break wait;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
        drop(runtime);
        let pool = inspect(&path).await;
        let requested_seq: i64 = sqlx::query_scalar("SELECT created_seq FROM waits WHERE id=?")
            .bind(&wait.id)
            .fetch_one(&pool)
            .await
            .unwrap();
        strip_v7(&pool).await;
        if corrupt {
            sqlx::query(
                "UPDATE waits SET condition=json_set(condition,'$.wake_at','bad') WHERE id=?",
            )
            .bind(&wait.id)
            .execute(&pool)
            .await
            .unwrap();
        }
        sqlx::query("DROP TABLE agent_previews")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE resume_requests")
            .execute(&pool)
            .await
            .unwrap();
        strip_v12(&pool).await;
        sqlx::query("PRAGMA user_version=6")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        let upgraded = Runtime::open(&path, registry()).await;
        let pool = inspect(&path).await;
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap();
        let columns: Vec<String> =
            sqlx::query_scalar("SELECT name FROM pragma_table_info('waits')")
                .fetch_all(&pool)
                .await
                .unwrap();
        if corrupt {
            // Single-transaction migration: on failure the database stays at v6 with no leftover columns.
            assert!(matches!(upgraded, Err(ruza::Error::Conflict(_))));
            assert_eq!(version, 6);
            assert!(!columns.iter().any(|c| c == "wake_at_s"));
            continue;
        }
        let runtime = upgraded.unwrap();
        assert_eq!(version, 24);
        let (created, seconds, nanos): (i64, i64, i64) =
            sqlx::query_as("SELECT created_seq,wake_at_s,wake_at_ns FROM waits WHERE id=?")
                .bind(&wait.id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(created, requested_seq);
        let due =
            chrono::DateTime::parse_from_rfc3339("2099-01-02T03:04:05.123456789+08:00").unwrap();
        assert_eq!((seconds, nanos), (due.timestamp(), 123_456_789));
        assert!(std::fs::read_dir(dir.path()).unwrap().any(|entry| {
            entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("workspace.sqlite.pre-v7-")
        }));
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn version_seven_upgrade_rewrites_events_to_public_codes() {
    use ruza::{StartRun, Target, TargetKind};
    fn registry() -> Registry {
        let mut registry = Registry::new();
        registry
            .register_tool::<String, String, _>("echo", "1", false, |_, input| Ok(input))
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "flow",
                "1",
                WorkflowNode::tool("step", "echo"),
            ))
            .unwrap();
        registry
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "flow",
            thread.id,
            Target::new(TargetKind::Workflow, "flow"),
            json!("x"),
        ))
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while runtime.get_run(&run.id).await.unwrap().status != RunStatus::Success {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    runtime
        .shutdown(std::time::Duration::from_secs(2))
        .await
        .unwrap();
    drop(runtime);
    // Rewrite two events back to the internal v7 encoding to simulate an old database.
    let pool = inspect(&path).await;
    let legacy = [
        (
            1_i64,
            json!({"run_id":run.id,"seq":1,"created_at":"t","type":"tool.started","data":{"call_id":"c1","tool_id":"echo","input":"x"}}),
        ),
        (
            2,
            json!({"run_id":run.id,"seq":2,"created_at":"t","type":"tool.completed","data":{"call_id":"c1","output":"x","error":null}}),
        ),
    ];
    for (seq, data) in &legacy {
        sqlx::query("UPDATE events SET data=? WHERE run_id=? AND seq=?")
            .bind(data.to_string())
            .bind(&run.id)
            .bind(seq)
            .execute(&pool)
            .await
            .unwrap();
    }
    sqlx::query("DROP TABLE agent_previews")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("DROP TABLE resume_requests")
        .execute(&pool)
        .await
        .unwrap();
    strip_v12(&pool).await;
    sqlx::query("PRAGMA user_version=7")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    let events = runtime.events(&run.id, 0, 2).await.unwrap().events;
    assert_eq!(events[0].event_type, "tool-call");
    assert_eq!(events[0].from, "WORKFLOW");
    assert_eq!(events[0].id, format!("evt_{}_1", run.id));
    assert_eq!(
        events[0].payload,
        json!({"tool_call_id":"c1","tool_name":"echo","args":"x"})
    );
    assert_eq!(events[1].event_type, "tool-result");
    assert_eq!(events[1].payload["result"], "x");
    assert_eq!(events[1].payload["is_error"], false);
    assert!(std::fs::read_dir(dir.path()).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("workspace.sqlite.pre-v8-")
    }));
    let pool = inspect(&path).await;
    let version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version, 24);
    runtime
        .shutdown(std::time::Duration::from_secs(2))
        .await
        .unwrap();
}

#[tokio::test]
async fn version_eight_upgrade_preserves_event_history_and_rolls_back() {
    use ruza::{StartRun, Target, TargetKind};
    for corrupt in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workspace.sqlite");
        let mut registry = Registry::new();
        registry
            .register_workflow(Workflow::new(
                "flow",
                "1",
                WorkflowNode::sleep_until("timer", "2099-01-01T00:00:00Z"),
            ))
            .unwrap();
        let runtime = Runtime::open(&path, registry).await.unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "v8",
                thread.id,
                Target::new(TargetKind::Workflow, "flow"),
                json!(null),
            ))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while runtime.waits(&run.id, true).await.unwrap().is_empty() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        runtime.cancel(&run.id).await.unwrap();
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
        drop(runtime);
        let pool = inspect(&path).await;
        sqlx::query("UPDATE runs SET data=json_set(data,'$.status','cancelled','$.input',json(?)) WHERE id=?")
            .bind(json!({"status":"completed","kind":"cancelled","input":{"status":"queued"}}).to_string())
            .bind(&run.id).execute(&pool).await.unwrap();
        sqlx::query("UPDATE run_controls SET stop_kind='\"cancelled\"' WHERE run_id=?")
            .bind(&run.id)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM events WHERE run_id=?")
            .bind(&run.id)
            .execute(&pool)
            .await
            .unwrap();
        let user =
            json!({"status":"completed","kind":"cancelled","output":{"status":"waiting_approval"}});
        let payloads = [
            ("start", json!({"run":{"status":"queued","input":user}})),
            (
                "workflow-step-suspended",
                json!({"wait":{"id":"input","condition":{"kind":"input"}}}),
            ),
            (
                "ruza-run-status",
                json!({"status":"suspended","output":user}),
            ),
            ("ruza-wait-resumed", json!({"wait_id":"input"})),
            (
                "workflow-step-waiting",
                json!({"wait":{"id":"timer","condition":{"kind":"timer"}}}),
            ),
            (
                "ruza-run-status",
                json!({"status":"suspended","output":user}),
            ),
            (
                "tool-call-approval",
                json!({"approval":{"id":"approval","status":"pending"}}),
            ),
            (
                "ruza-run-status",
                json!({"status":"waiting_approval","output":user}),
            ),
            (
                "ruza-run-status",
                json!({"status":"outcome_unknown","output":user}),
            ),
            (
                "ruza-stop-requested",
                json!({"kind":"cancelled","error":user}),
            ),
            (
                "ruza-run-status",
                json!({"status":"cancelled","output":user}),
            ),
        ];
        for (index, (kind, payload)) in payloads.into_iter().enumerate() {
            let seq = index as i64 + 1;
            let event = json!({"id":format!("evt_{}_{seq}",run.id),"run_id":run.id,"seq":seq,"created_at":"t","from":"SYSTEM","type":kind,"payload":payload});
            sqlx::query("INSERT INTO events(run_id,seq,data) VALUES(?,?,?)")
                .bind(&run.id)
                .bind(seq)
                .bind(event.to_string())
                .execute(&pool)
                .await
                .unwrap();
        }
        if corrupt {
            sqlx::query("UPDATE events SET data='invalid' WHERE run_id=? AND seq=11")
                .bind(&run.id)
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::query("DROP TABLE agent_previews")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE resume_requests")
            .execute(&pool)
            .await
            .unwrap();
        strip_v12(&pool).await;
        sqlx::query("PRAGMA user_version=8")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        let reopened = Runtime::open(&path, Registry::new()).await;
        assert_eq!(reopened.is_err(), corrupt);
        if let Ok(runtime) = reopened {
            runtime
                .shutdown(std::time::Duration::from_secs(2))
                .await
                .unwrap();
        }
        let pool = inspect(&path).await;
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(version, if corrupt { 8 } else { 24 });
        let raw: String = sqlx::query_scalar("SELECT data FROM runs WHERE id=?")
            .bind(&run.id)
            .fetch_one(&pool)
            .await
            .unwrap();
        let migrated: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(
            migrated["status"],
            if corrupt { "cancelled" } else { "canceled" }
        );
        assert_eq!(migrated["input"]["status"], "completed");
        let events: Vec<String> =
            sqlx::query_scalar("SELECT data FROM events WHERE run_id=? ORDER BY seq")
                .bind(&run.id)
                .fetch_all(&pool)
                .await
                .unwrap();
        let event = |i: usize| serde_json::from_str::<Value>(&events[i]).unwrap();
        assert_eq!(
            event(0)["payload"]["run"]["status"],
            if corrupt { "queued" } else { "waiting" }
        );
        assert_eq!(event(2)["payload"]["status"], "suspended");
        assert_eq!(
            event(5)["payload"]["status"],
            if corrupt { "suspended" } else { "waiting" }
        );
        assert_eq!(
            event(7)["payload"]["status"],
            if corrupt {
                "waiting_approval"
            } else {
                "suspended"
            }
        );
        assert_eq!(event(8)["payload"]["status"], "outcome_unknown");
        assert_eq!(
            event(9)["payload"]["kind"],
            if corrupt { "cancelled" } else { "canceled" }
        );
        assert_eq!(event(5)["payload"]["output"], user);
        let stop: String = sqlx::query_scalar("SELECT stop_kind FROM run_controls WHERE run_id=?")
            .bind(&run.id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            stop,
            if corrupt {
                "\"cancelled\""
            } else {
                "\"canceled\""
            }
        );
        pool.close().await;
        let backup = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("workspace.sqlite.pre-v9-")
            })
            .unwrap();
        let backup = inspect(&backup).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&backup)
                .await
                .unwrap(),
            8
        );
        backup.close().await;
    }
}

#[tokio::test]
async fn version_nine_upgrade_adds_resume_receipts_atomically_and_backs_up() {
    for collision in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workspace.sqlite");
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        let thread = runtime
            .create_thread(Some("preserve migration original".into()), None)
            .await
            .unwrap();
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
        drop(runtime);
        let pool = inspect(&path).await;
        sqlx::query("DROP TABLE agent_previews")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE resume_requests")
            .execute(&pool)
            .await
            .unwrap();
        strip_v12(&pool).await;
        sqlx::query("PRAGMA user_version=9")
            .execute(&pool)
            .await
            .unwrap();
        if collision {
            sqlx::query("CREATE TABLE resume_requests(sentinel TEXT)")
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(
                "INSERT INTO resume_requests(sentinel) VALUES('preserve collision original')",
            )
            .execute(&pool)
            .await
            .unwrap();
        }
        pool.close().await;
        let upgraded = Runtime::open(&path, Registry::new()).await;
        assert_eq!(upgraded.is_err(), collision);
        if let Ok(runtime) = upgraded {
            assert_eq!(runtime.list_threads().await.unwrap()[0].id, thread.id);
            runtime
                .shutdown(std::time::Duration::from_secs(2))
                .await
                .unwrap();
        }
        let pool = inspect(&path).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&pool)
                .await
                .unwrap(),
            if collision { 9 } else { 24 }
        );
        if collision {
            assert_eq!(
                sqlx::query_scalar::<_, String>("SELECT sentinel FROM resume_requests")
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
                "preserve collision original"
            );
        } else {
            let keys: Vec<(String, i64)> = sqlx::query_as(
                "SELECT name,pk FROM pragma_table_info('resume_requests') ORDER BY cid",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
            assert_eq!(
                keys,
                vec![
                    ("run_id".into(), 1),
                    ("request_id".into(), 2),
                    ("wait_id".into(), 0),
                    ("request".into(), 0)
                ]
            );
            let references: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pragma_foreign_key_list('resume_requests')",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(references, 2);
        }
        pool.close().await;
        let backup = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("workspace.sqlite.pre-v10-")
            })
            .unwrap();
        let backup = inspect(&backup).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&backup)
                .await
                .unwrap(),
            9
        );
        let saved: String = sqlx::query_scalar("SELECT data FROM threads WHERE id=?")
            .bind(&thread.id)
            .fetch_one(&backup)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&saved).unwrap()["title"],
            "preserve migration original"
        );
        backup.close().await;
    }
}

#[tokio::test]
async fn version_ten_rejects_missing_primary_key_or_foreign_keys() {
    for ddl in [
        "CREATE TABLE resume_requests(run_id TEXT NOT NULL,request_id TEXT NOT NULL,wait_id TEXT NOT NULL,request TEXT NOT NULL,PRIMARY KEY(run_id,request_id))",
        "CREATE TABLE resume_requests(run_id TEXT NOT NULL REFERENCES runs(id),request_id TEXT NOT NULL,wait_id TEXT NOT NULL REFERENCES waits(id),request TEXT NOT NULL)",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workspace.sqlite");
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
        drop(runtime);
        let pool = inspect(&path).await;
        sqlx::query("DROP TABLE agent_previews")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE resume_requests")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(ddl).execute(&pool).await.unwrap();
        strip_v12(&pool).await;
        sqlx::query("PRAGMA user_version=10")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        assert!(matches!(
            Runtime::open(&path, Registry::new()).await,
            Err(ruza::Error::Conflict(_))
        ));
    }
}

#[tokio::test]
async fn version_ten_upgrade_adds_previews_atomically_and_preserves_openable_backup() {
    for collision in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workspace.sqlite");
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        let thread = runtime
            .create_thread(Some("preserve pre-migration preview data".into()), None)
            .await
            .unwrap();
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
        drop(runtime);
        assert!(!std::fs::read_dir(dir.path()).unwrap().any(|entry| {
            entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .contains(".pre-v11-")
        }));
        let pool = inspect(&path).await;
        sqlx::query("DROP TABLE agent_previews")
            .execute(&pool)
            .await
            .unwrap();
        strip_v12(&pool).await;
        sqlx::query("PRAGMA user_version=10")
            .execute(&pool)
            .await
            .unwrap();
        let original: String = sqlx::query_scalar("SELECT data FROM threads WHERE id=?")
            .bind(&thread.id)
            .fetch_one(&pool)
            .await
            .unwrap();
        if collision {
            sqlx::query("CREATE TABLE agent_previews(sentinel TEXT)")
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO agent_previews VALUES('preserve collision original')")
                .execute(&pool)
                .await
                .unwrap();
        }
        pool.close().await;
        let upgraded = Runtime::open(&path, Registry::new()).await;
        assert_eq!(upgraded.is_err(), collision);
        if let Ok(runtime) = upgraded {
            assert_eq!(runtime.list_threads().await.unwrap()[0].id, thread.id);
            runtime
                .shutdown(std::time::Duration::from_secs(2))
                .await
                .unwrap();
            drop(runtime);
            workspace_support::wait_for_release(&path).await;
            // Reopening at the current version runs schema validation only; it must not recreate tables or back up again.
            let reopened = Runtime::open(&path, Registry::new()).await.unwrap();
            reopened
                .shutdown(std::time::Duration::from_secs(2))
                .await
                .unwrap();
        }
        let pool = inspect(&path).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&pool)
                .await
                .unwrap(),
            if collision { 10 } else { 24 }
        );
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT data FROM threads WHERE id=?")
                .bind(&thread.id)
                .fetch_one(&pool)
                .await
                .unwrap(),
            original
        );
        if collision {
            assert_eq!(
                sqlx::query_scalar::<_, String>("SELECT sentinel FROM agent_previews")
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
                "preserve collision original"
            );
        } else {
            assert_eq!(
                sqlx::query_scalar::<_, i64>("SELECT count(*) FROM agent_previews")
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
                0
            );
        }
        pool.close().await;
        let backups = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("workspace.sqlite.pre-v11-")
            })
            .collect::<Vec<_>>();
        assert_eq!(backups.len(), 1);
        let backup = inspect(&backups[0]).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&backup)
                .await
                .unwrap(),
            10
        );
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT data FROM threads WHERE id=?")
                .bind(&thread.id)
                .fetch_one(&backup)
                .await
                .unwrap(),
            original
        );
        assert_eq!(
            sqlx::query_scalar::<_, String>("PRAGMA integrity_check")
                .fetch_one(&backup)
                .await
                .unwrap(),
            "ok"
        );
        if collision {
            assert_eq!(
                sqlx::query_scalar::<_, String>("SELECT sentinel FROM agent_previews")
                    .fetch_one(&backup)
                    .await
                    .unwrap(),
                "preserve collision original"
            );
        } else {
            assert_eq!(
                sqlx::query_scalar::<_, i64>(
                    "SELECT count(*) FROM sqlite_master WHERE name='agent_previews'"
                )
                .fetch_one(&backup)
                .await
                .unwrap(),
                0
            );
        }
        backup.close().await;
    }
}

#[tokio::test]
async fn version_eleven_rejects_corrupt_preview_structure_without_rewriting_it() {
    const DDL: &str = "CREATE TABLE agent_previews(id TEXT NOT NULL,version TEXT NOT NULL,source_revision INTEGER NOT NULL CHECK(source_revision>0),request_id TEXT NOT NULL UNIQUE,thread_id TEXT NOT NULL UNIQUE REFERENCES threads(id),config TEXT NOT NULL,request TEXT NOT NULL,created_at TEXT NOT NULL,PRIMARY KEY(id,version))";
    for damaged in [
        None,
        Some(DDL.replace("id TEXT NOT NULL,version", "id TEXT,version")),
        Some(DDL.replace("source_revision INTEGER", "source_revision TEXT")),
        Some(DDL.replace(" CHECK(source_revision>0)", "")),
        Some(DDL.replace("CHECK(source_revision>0)", "CHECK(source_revision>=0)")),
        Some(DDL.replace("CHECK(source_revision>0)", "CHECK(source_revision>0 OR 1)")),
        Some(DDL.replace(
            "request_id TEXT NOT NULL UNIQUE",
            "request_id TEXT NOT NULL",
        )),
        Some(DDL.replace("thread_id TEXT NOT NULL UNIQUE", "thread_id TEXT NOT NULL")),
        Some(DDL.replace(" REFERENCES threads(id)", "")),
        Some(DDL.replace("REFERENCES threads(id)", "REFERENCES runs(id)")),
        Some(DDL.replace(
            "REFERENCES threads(id)",
            "REFERENCES threads(id) ON DELETE CASCADE",
        )),
        Some(DDL.replace(",request TEXT NOT NULL", "")),
        Some(DDL.replace("PRIMARY KEY(id,version)", "PRIMARY KEY(version,id)")),
        Some(DDL.replace(
            "created_at TEXT NOT NULL",
            "created_at TEXT NOT NULL,extra TEXT",
        )),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workspace.sqlite");
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
        drop(runtime);
        let pool = inspect(&path).await;
        sqlx::query("DROP TABLE agent_previews")
            .execute(&pool)
            .await
            .unwrap();
        if let Some(ddl) = &damaged {
            sqlx::query(sqlx::AssertSqlSafe(ddl.as_str()))
                .execute(&pool)
                .await
                .unwrap();
        }
        pool.close().await;
        assert!(matches!(
            Runtime::open(&path, Registry::new()).await,
            Err(ruza::Error::Conflict(_))
        ));
        let pool = inspect(&path).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&pool)
                .await
                .unwrap(),
            24
        );
        let original: Option<String> =
            sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE name='agent_previews'")
                .fetch_optional(&pool)
                .await
                .unwrap();
        assert_eq!(original, damaged);
        pool.close().await;
        assert!(!std::fs::read_dir(dir.path()).unwrap().any(|entry| {
            entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .contains(".pre-v11-")
        }));
    }
}

#[tokio::test]
async fn version_eleven_still_validates_version_ten_receipt_constraints() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    runtime
        .shutdown(std::time::Duration::from_secs(2))
        .await
        .unwrap();
    drop(runtime);
    let pool = inspect(&path).await;
    sqlx::query("DROP TABLE resume_requests")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE resume_requests(run_id TEXT NOT NULL,request_id TEXT NOT NULL,wait_id TEXT NOT NULL,request TEXT NOT NULL,PRIMARY KEY(run_id,request_id))").execute(&pool).await.unwrap();
    pool.close().await;
    assert!(matches!(
        Runtime::open(&path, Registry::new()).await,
        Err(ruza::Error::Conflict(_))
    ));
    let pool = inspect(&path).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap(),
        24
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM pragma_foreign_key_list('resume_requests')"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM sqlite_master WHERE name='agent_previews'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    pool.close().await;
}

#[tokio::test]
async fn preview_constraints_reject_invalid_revisions_and_duplicate_bindings() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    let first = runtime.create_thread(None, None).await.unwrap();
    let second = runtime.create_thread(None, None).await.unwrap();
    runtime
        .shutdown(std::time::Duration::from_secs(2))
        .await
        .unwrap();
    drop(runtime);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&path)
                .foreign_keys(true),
        )
        .await
        .unwrap();
    let insert = "INSERT INTO agent_previews(id,version,source_revision,request_id,thread_id,config,request,created_at) VALUES(?,?,?,?,?,'{}','{}','2026-11-08T00:00:00Z')";
    sqlx::query(insert)
        .bind("preview")
        .bind("1")
        .bind(1_i64)
        .bind("first-request")
        .bind(&first.id)
        .execute(&pool)
        .await
        .unwrap();
    for (id, version, revision, request_id, thread_id) in [
        ("preview", "1", 1, "other-request", second.id.as_str()),
        ("other", "1", 1, "first-request", second.id.as_str()),
        ("other", "1", 1, "other-request", first.id.as_str()),
        ("other", "1", 0, "other-request", second.id.as_str()),
        ("other", "1", -1, "other-request", second.id.as_str()),
        ("other", "1", 1, "other-request", "missing-thread"),
    ] {
        assert!(
            sqlx::query(insert)
                .bind(id)
                .bind(version)
                .bind(revision)
                .bind(request_id)
                .bind(thread_id)
                .execute(&pool)
                .await
                .is_err()
        );
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM agent_previews")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    pool.close().await;
}

#[tokio::test]
async fn legacy_repeat_snapshots_resume_without_rewriting_frozen_definitions() {
    use ruza::{ResumeRequest, StartRun, Target, TargetKind};
    fn registry() -> Registry {
        let mut registry = Registry::new();
        registry
            .register_tool::<bool, bool, _>("condition", "1", false, |_, input| Ok(input))
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "loop",
                "1",
                WorkflowNode::dountil(
                    "loop",
                    WorkflowNode::wait_input::<bool>("input", "Continue?"),
                    WorkflowNode::tool("condition", "condition"),
                    3,
                ),
            ))
            .unwrap();
        registry
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "loop",
            thread.id,
            Target::new(TargetKind::Workflow, "loop"),
            json!(false),
        ))
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while runtime.waits(&run.id, true).await.unwrap().is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    runtime
        .shutdown(std::time::Duration::from_secs(2))
        .await
        .unwrap();
    drop(runtime);
    let pool = inspect(&path).await;
    let mut originals = Vec::new();
    for table in ["definitions", "registered_definitions"] {
        let (rowid, raw): (i64, String) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT rowid,data FROM {table} WHERE json_extract(data,'$.workflow.id')='loop'"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        let mut value: Value = serde_json::from_str(&raw).unwrap();
        let root = &mut value["workflow"]["root"];
        root["kind"] = json!("repeat");
        let condition = root.as_object_mut().unwrap().remove("condition").unwrap();
        root["until"] = condition;
        let original = value.to_string();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {table} SET data=? WHERE rowid=?"
        )))
        .bind(&original)
        .bind(rowid)
        .execute(&pool)
        .await
        .unwrap();
        originals.push((table, rowid, original));
    }
    sqlx::query(
        "UPDATE node_instances SET kind='\"repeat\"' WHERE run_id=? AND kind='\"dountil\"'",
    )
    .bind(&run.id)
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    runtime
        .resume(&run.id, ResumeRequest::new("resume-old-loop", json!(true)))
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while runtime.get_run(&run.id).await.unwrap().status != RunStatus::Success {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    runtime
        .shutdown(std::time::Duration::from_secs(2))
        .await
        .unwrap();
    drop(runtime);
    let pool = inspect(&path).await;
    for (table, rowid, original) in originals {
        let stored: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT data FROM {table} WHERE rowid=?"
        )))
        .bind(rowid)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored, original);
    }
    pool.close().await;
}

#[tokio::test]
async fn versions_nine_and_ten_reject_incomplete_baseline_before_upgrade() {
    for version in [9_i64, 10] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workspace.sqlite");
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
        drop(runtime);
        let pool = inspect(&path).await;
        sqlx::query("DROP TABLE agent_previews")
            .execute(&pool)
            .await
            .unwrap();
        if version == 9 {
            sqlx::query("DROP TABLE resume_requests")
                .execute(&pool)
                .await
                .unwrap();
            strip_v12(&pool).await;
            sqlx::query("PRAGMA user_version=9")
                .execute(&pool)
                .await
                .unwrap();
        }
        strip_v12(&pool).await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "PRAGMA user_version={version}"
        )))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("ALTER TABLE calls RENAME COLUMN next_retry_at TO missing_next_retry_at")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        assert!(matches!(
            Runtime::open(&path, Registry::new()).await,
            Err(ruza::Error::Conflict(_))
        ));
        let pool = inspect(&path).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&pool)
                .await
                .unwrap(),
            version
        );
        let receipts: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='resume_requests'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(receipts, if version == 9 { 0 } else { 1 });
        let original_column: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pragma_table_info('calls') WHERE name='missing_next_retry_at'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(original_column, 1);
        pool.close().await;
        assert!(!std::fs::read_dir(dir.path()).unwrap().any(|entry| {
            entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("workspace.sqlite.pre-v10-")
        }));
    }
}

#[tokio::test]
async fn version_seven_upgrade_preserves_public_and_unknown_event_payloads_on_reentry() {
    use ruza::{StartRun, Target, TargetKind};
    fn registry() -> Registry {
        let mut registry = Registry::new();
        registry
            .register_tool::<String, String, _>("echo", "1", false, |_, input| Ok(input))
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "flow",
                "1",
                WorkflowNode::tool("step", "echo"),
            ))
            .unwrap();
        registry
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "events",
            thread.id,
            Target::new(TargetKind::Workflow, "flow"),
            json!("x"),
        ))
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while runtime.get_run(&run.id).await.unwrap().status != RunStatus::Success {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    runtime
        .shutdown(std::time::Duration::from_secs(2))
        .await
        .unwrap();
    drop(runtime);
    let fake = json!({"call_id":"user-call","tool_id":"user-tool","input":{"status":"completed"},"output":"original","type":"tool.started","kind":"cancelled","status":"waiting_approval","wait":{"id":"fake-wait","condition":{"kind":"timer"}}});
    let fixtures = [
        json!({"type":"tool.started","data":{"call_id":"c","tool_id":"echo","input":"x"}}),
        json!({"type":"tool-call","from":"NETWORK","payload":fake}),
        json!({"id":"preserve-complete-id","type":"tool-result","from":"NETWORK","payload":fake}),
        json!({"type":"custom-array","data":[fake, "original", 9]}),
        json!({"type":"custom-scalar","data":"tool.started"}),
        json!({"type":"custom","data":fake}),
        json!({"type":"custom-number","payload":123,"from":"NETWORK"}),
        json!({"type":"error","payload":"public-error-scalar","from":"NETWORK"}),
    ];
    let pool = inspect(&path).await;
    sqlx::query("DELETE FROM events WHERE run_id=?")
        .bind(&run.id)
        .execute(&pool)
        .await
        .unwrap();
    for (index, fixture) in fixtures.iter().enumerate() {
        let seq = index as i64 + 1;
        let mut event = fixture.clone();
        event["run_id"] = json!(run.id);
        event["seq"] = json!(seq);
        event["created_at"] = json!("t");
        sqlx::query("INSERT INTO events(run_id,seq,data) VALUES(?,?,?)")
            .bind(&run.id)
            .bind(seq)
            .bind(event.to_string())
            .execute(&pool)
            .await
            .unwrap();
    }
    pool.close().await;
    let mut first_pass = None;
    for _ in 0..2 {
        let pool = inspect(&path).await;
        sqlx::query("DROP TABLE agent_previews")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE resume_requests")
            .execute(&pool)
            .await
            .unwrap();
        strip_v12(&pool).await;
        sqlx::query("PRAGMA user_version=7")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        let runtime = Runtime::open(&path, registry()).await.unwrap();
        let events = runtime.events(&run.id, 0, 100).await.unwrap().events;
        assert_eq!(events.len(), fixtures.len());
        assert_eq!(events[0].event_type, "tool-call");
        assert_eq!(
            events[0].payload,
            json!({"tool_call_id":"c","tool_name":"echo","args":"x"})
        );
        for index in [1_usize, 2, 5] {
            assert_eq!(events[index].payload, fake);
        }
        assert_eq!(events[1].event_type, "tool-call");
        assert_eq!(events[1].from, "NETWORK");
        assert_eq!(events[2].id, "preserve-complete-id");
        assert_eq!(events[2].from, "NETWORK");
        assert_eq!(events[0].kind(), Some(ruza::EventKind::ToolCall));
        assert!(events[3].kind().is_none());
        assert!(events[5].kind().is_none());
        assert_eq!(events[3].event_type, "custom-array");
        assert_eq!(events[3].payload, json!([fake, "original", 9]));
        assert_eq!(events[4].payload, "tool.started");
        assert_eq!(events[5].event_type, "custom");
        assert_eq!(events[6].payload, 123);
        assert_eq!(events[6].from, "NETWORK");
        assert_eq!(events[7].payload, "public-error-scalar");
        assert_eq!(events[7].from, "NETWORK");
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
        drop(runtime);
        let pool = inspect(&path).await;
        let stored: Vec<String> =
            sqlx::query_scalar("SELECT data FROM events WHERE run_id=? ORDER BY seq")
                .bind(&run.id)
                .fetch_all(&pool)
                .await
                .unwrap();
        if let Some(first) = &first_pass {
            assert_eq!(&stored, first);
        } else {
            first_pass = Some(stored);
        }
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&pool)
                .await
                .unwrap(),
            24
        );
        pool.close().await;
    }
}

#[tokio::test]
async fn legacy_tool_approval_snapshots_resume_root_and_nested_runs_without_rewrite() {
    use ruza::{AgentDefinition, AgentModel, ScriptedTurn, StartRun, Target, TargetKind};
    fn registry(effects: &Arc<AtomicUsize>) -> Registry {
        let mut registry = Registry::new();
        let effects = effects.clone();
        registry
            .register_tool::<Value, Value, _>("guarded", "1", true, move |_, input| {
                effects.fetch_add(1, Ordering::SeqCst);
                Ok(input)
            })
            .unwrap();
        registry
            .register_agent(
                AgentDefinition::new(
                    "agent",
                    "1",
                    AgentModel::Scripted {
                        turns: vec![
                            ScriptedTurn::tool_call("call", "guarded", json!({"value":"hello"})),
                            ScriptedTurn::text("done"),
                        ],
                    },
                )
                .with_tools(["guarded"]),
            )
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "direct",
                "1",
                WorkflowNode::tool("step", "guarded"),
            ))
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "inner",
                "1",
                WorkflowNode::Agent {
                    id: "agent-step".into(),
                    agent_id: "agent".into(),
                    version: "1".into(),
                },
            ))
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "outer",
                "1",
                WorkflowNode::Workflow {
                    id: "inner-step".into(),
                    workflow_id: "inner".into(),
                    version: "1".into(),
                },
            ))
            .unwrap();
        registry
    }
    fn use_legacy_tool_fields(value: &mut Value) {
        fn tool(value: &mut Value) {
            if let Some(approval) = value.as_object_mut().unwrap().remove("require_approval") {
                value["requires_approval"] = approval;
            }
        }
        if value.get("input_schema").is_some() && value.get("output_schema").is_some() {
            tool(value);
        }
        if let Some(tools) = value.get_mut("tools").and_then(Value::as_array_mut) {
            for value in tools {
                tool(value);
            }
        }
        if let Some(dependencies) = value.get_mut("dependencies").and_then(Value::as_object_mut) {
            for value in dependencies.values_mut() {
                use_legacy_tool_fields(value);
            }
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let effects = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&path, registry(&effects)).await.unwrap();
    let mut runs = Vec::new();
    for (id, kind, input) in [
        ("agent", TargetKind::Agent, json!("hello")),
        ("direct", TargetKind::Workflow, json!({"value":"hello"})),
        ("outer", TargetKind::Workflow, json!("hello")),
    ] {
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(id, thread.id, Target::new(kind, id), input))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while runtime
                .get_run(&run.id)
                .await
                .unwrap()
                .pending_approvals
                .is_empty()
            {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        runs.push(run.id);
    }
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    runtime
        .shutdown(std::time::Duration::from_secs(2))
        .await
        .unwrap();
    drop(runtime);
    let pool = inspect(&path).await;
    let mut originals = Vec::new();
    for table in ["registered_definitions", "definitions"] {
        let rows: Vec<(i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT rowid,data FROM {table}"
        )))
        .fetch_all(&pool)
        .await
        .unwrap();
        for (rowid, raw) in rows {
            let mut value: Value = serde_json::from_str(&raw).unwrap();
            use_legacy_tool_fields(&mut value);
            let original = value.to_string();
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {table} SET data=? WHERE rowid=?"
            )))
            .bind(&original)
            .bind(rowid)
            .execute(&pool)
            .await
            .unwrap();
            originals.push((table, rowid, original));
        }
    }
    pool.close().await;
    let runtime = Runtime::open(&path, registry(&effects)).await.unwrap();
    for run_id in runs {
        let run = runtime.get_run(&run_id).await.unwrap();
        assert_eq!(run.pending_approvals.len(), 1);
        runtime
            .approve_tool_call(&run_id, &run.pending_approvals[0].call_id)
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while runtime.get_run(&run_id).await.unwrap().status != RunStatus::Success {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }
    assert_eq!(effects.load(Ordering::SeqCst), 3);
    runtime
        .shutdown(std::time::Duration::from_secs(2))
        .await
        .unwrap();
    drop(runtime);
    let pool = inspect(&path).await;
    for (table, rowid, original) in originals {
        let stored: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT data FROM {table} WHERE rowid=?"
        )))
        .bind(rowid)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored, original);
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap(),
        24
    );
    pool.close().await;
}

#[tokio::test]
async fn legacy_tool_snapshot_permission_schema_and_unknown_changes_conflict() {
    fn registry() -> Registry {
        let mut registry = Registry::new();
        registry
            .register_tool::<Value, Value, _>("guarded", "1", true, |_, input| Ok(input))
            .unwrap();
        registry
    }
    for change in ["permission", "schema", "unknown"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workspace.sqlite");
        let runtime = Runtime::open(&path, registry()).await.unwrap();
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
        drop(runtime);
        let pool = inspect(&path).await;
        let raw: String =
            sqlx::query_scalar("SELECT data FROM registered_definitions WHERE id='guarded'")
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut value: Value = serde_json::from_str(&raw).unwrap();
        let approval = value
            .as_object_mut()
            .unwrap()
            .remove("require_approval")
            .unwrap();
        value["requires_approval"] = approval;
        match change {
            "permission" => value["requires_approval"] = json!(false),
            "schema" => value["input_schema"] = json!({"type":"string"}),
            "unknown" => value["unknown_extension"] = json!({"requires_approval":false}),
            _ => unreachable!(),
        }
        let original = value.to_string();
        sqlx::query("UPDATE registered_definitions SET data=? WHERE id='guarded'")
            .bind(&original)
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        assert!(
            matches!(
                Runtime::open(&path, registry()).await,
                Err(ruza::Error::Conflict(_))
            ),
            "{change}"
        );
        let pool = inspect(&path).await;
        assert_eq!(
            sqlx::query_scalar::<_, String>(
                "SELECT data FROM registered_definitions WHERE id='guarded'"
            )
            .fetch_one(&pool)
            .await
            .unwrap(),
            original
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                .fetch_one(&pool)
                .await
                .unwrap(),
            24
        );
        pool.close().await;
    }
}
