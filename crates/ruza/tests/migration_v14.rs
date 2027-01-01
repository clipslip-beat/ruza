//! Upgrading a v13 delegation ledger keeps identities and results and enforces uniqueness of old and new calls.
#[path = "support/schema_fixture.rs"]
mod schema_fixture;
use ruza::{Registry, Runtime};
use serde_json::{Value, json};
use sqlx::{Row, sqlite::SqliteConnectOptions};
use std::time::Duration;

#[tokio::test]
async fn v13_delegation_ledger_survives_v14_upgrade() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    let identity = runtime.workspace_identity().await.unwrap();
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(SqliteConnectOptions::new().filename(&path))
        .await
        .unwrap();
    schema_fixture::strip_v15(&pool).await;
    // Restore the real v13 table layout from a complete current database instead of using a simplified schema as migration input.
    for sql in [
        "DROP INDEX child_invocations_workflow_node",
        "DROP INDEX child_invocations_pending",
        "DROP TABLE child_invocations",
        "CREATE TABLE child_invocations(id TEXT PRIMARY KEY,parent_run_id TEXT NOT NULL REFERENCES runs(id),parent_node_id TEXT NOT NULL UNIQUE REFERENCES node_instances(id),applied INTEGER NOT NULL DEFAULT 0,data TEXT NOT NULL)",
        "CREATE INDEX child_invocations_pending ON child_invocations(applied,id)",
        "ALTER TABLE calls DROP COLUMN kind",
        "PRAGMA user_version=13",
    ] {
        sqlx::query(sql).execute(&pool).await.unwrap();
    }
    let time = "2026-01-01T00:00:00Z".to_string();
    let thread = ruza::Thread {
        id: "thread".into(),
        title: String::new(),
        archived: false,
        resource_id: "local".into(),
        created_at: time.clone(),
        updated_at: time.clone(),
    };
    let run = ruza::Run {
        id: "run".into(),
        thread_id: thread.id.clone(),
        target: ruza::Target::new(ruza::TargetKind::Workflow, "flow"),
        status: ruza::RunStatus::Success,
        last_seq: 0,
        input: Value::Null,
        output: None,
        error: None,
        pending_approvals: vec![],
        unknown_calls: vec![],
        finish_reason: None,
        suspended: vec![],
        suspend_payload: None,
        created_at: time.clone(),
        updated_at: time,
    };
    sqlx::query("INSERT INTO threads(id,data) VALUES(?,?)")
        .bind(&thread.id)
        .bind(serde_json::to_string(&thread).unwrap())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO runs(id,request_id,request,thread_id,data) VALUES('run','request','{}','thread',?)").bind(serde_json::to_string(&run).unwrap()).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO node_instances(id,run_id,node_path,iteration_path,kind,status,input,created_at,updated_at) VALUES('node','run','node','[]','\"delegate\"','\"success\"','null','2026-01-01','2026-01-01')").execute(&pool).await.unwrap();
    for id in ["call-1", "call-2"] {
        sqlx::query("INSERT INTO calls(id,run_id,step_index,tool_id,version,input,status,node_instance_id) VALUES(?,'run',0,'tool','1','{}','completed','node')").bind(id).execute(&pool).await.unwrap();
    }
    let agent = json!({"kind":"agent","id":"child","version":"1"});
    let caller = json!({"workspace_id":"caller","incarnation":"caller-inc"});
    let target = json!({"workspace_id":"target","incarnation":"target-inc"});
    let key = json!({"caller":caller,"invocation_id":"inv-1","target":target,"agent":agent});
    let hash = "a".repeat(64);
    let child = json!({"id":"child-1","parent_run_id":"run","parent_node_id":"node", "request":{"key":key,"parent_run_id":"run","parent_node_id":"node","binding":{"alias":"child","address":{"kind":"local","agent":agent},"definition_hash":hash,"max_steps":4},"input":"task"},"snapshot":{"receipt":{"key":key,"child_run_id":"child-run","child_thread_id":"child-thread","definition_hash":hash,"accepted_seq":2},"canceled_before_acceptance":false,"status":"success","output":null,"error":null,"approvals":[],"unknown_call_ids":[],"next_cursor":7,"has_more":false},"cursor":7,"observable":true,"history_lost":false,"cancel_requested":false,"applied":true,"may_have_submitted":true,"sender_peer":"peer-1","last_error":null});
    sqlx::query("INSERT INTO child_invocations VALUES('child-1','run','node',1,?)")
        .bind(child.to_string())
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;

    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    assert_eq!(runtime.workspace_identity().await.unwrap(), identity);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(SqliteConnectOptions::new().filename(&path))
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .unwrap(),
        25
    );
    let row = sqlx::query(
        "SELECT origin_kind,parent_call_id,applied,data FROM child_invocations WHERE id='child-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row.get::<String, _>(0), "workflow");
    assert_eq!(row.get::<Option<String>, _>(1), None);
    assert_eq!(row.get::<i64, _>(2), 1);
    let mut migrated: Value = serde_json::from_str(row.get::<&str, _>(3)).unwrap();
    assert_eq!(
        migrated.as_object_mut().unwrap().remove("origin"),
        Some(json!({"kind":"workflow_node"}))
    );
    assert_eq!(migrated, child);
    let kinds: Vec<String> = sqlx::query_scalar("SELECT kind FROM calls ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(kinds, ["tool", "tool"]);
    // Workflow nodes stay unique; agent calls on the same node may coexist, but a call can never be duplicated.
    let insert = "INSERT INTO child_invocations(id,parent_run_id,parent_node_id,origin_kind,parent_call_id,applied,data) VALUES(?,'run','node',?,?,0,'{}')";
    assert!(
        sqlx::query(insert)
            .bind("duplicate-workflow")
            .bind("workflow")
            .bind(Option::<String>::None)
            .execute(&pool)
            .await
            .is_err()
    );
    for (id, call) in [("agent-1", "call-1"), ("agent-2", "call-2")] {
        sqlx::query(insert)
            .bind(id)
            .bind("agent_tool")
            .bind(call)
            .execute(&pool)
            .await
            .unwrap();
    }
    assert!(
        sqlx::query(insert)
            .bind("duplicate-call")
            .bind("agent_tool")
            .bind("call-1")
            .execute(&pool)
            .await
            .is_err()
    );
    assert!(
        sqlx::query(insert)
            .bind("missing-call")
            .bind("agent_tool")
            .bind(Option::<String>::None)
            .execute(&pool)
            .await
            .is_err()
    );
    pool.close().await;
}
