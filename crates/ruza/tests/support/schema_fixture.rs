//! When restoring old migration fixtures from the current workspace, drop newer structures before restoring an older baseline.
#[allow(dead_code)]
pub async fn strip_v16(pool: &sqlx::SqlitePool) {
    strip_v17(pool).await;
    for table in [
        "tool_suspensions",
        "run_budget_members",
        "run_budgets",
        "live_score_jobs",
        "observations",
        "thread_inbox",
        "schedule_fires",
        "schedules",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
            .execute(pool)
            .await
            .unwrap();
    }
    for index in [
        "runs_thread",
        "calls_run_status",
        "calls_status",
        "approvals_run",
        "agent_snapshots_run",
        "agent_attempts_run",
        "child_invocations_parent_run_applied",
        "child_invocations_node_origin_applied",
        "threads_resource",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP INDEX IF EXISTS {index}")))
            .execute(pool)
            .await
            .unwrap();
    }
}

#[allow(dead_code)]
pub async fn strip_v17(pool: &sqlx::SqlitePool) {
    strip_v18(pool).await;
    sqlx::query("DROP TABLE IF EXISTS observation_jobs")
        .execute(pool)
        .await
        .unwrap();
    let present: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pragma_table_info('run_contexts') WHERE name='agent_selection'",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    if present != 0 {
        sqlx::query("ALTER TABLE run_contexts DROP COLUMN agent_selection")
            .execute(pool)
            .await
            .unwrap();
    }
}

#[allow(dead_code)]
pub async fn strip_v15(pool: &sqlx::SqlitePool) {
    strip_v16(pool).await;
    for table in ["workflow_states", "message_embeddings"] {
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
            .execute(pool)
            .await
            .unwrap();
    }
    let present: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pragma_table_info('run_contexts') WHERE name='recall_snapshot'",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    if present != 0 {
        sqlx::query("ALTER TABLE run_contexts DROP COLUMN recall_snapshot")
            .execute(pool)
            .await
            .unwrap();
    }
}

#[allow(dead_code)]
pub async fn strip_v18(pool: &sqlx::SqlitePool) {
    strip_v19(pool).await;
    sqlx::query("DROP TABLE IF EXISTS background_tasks")
        .execute(pool)
        .await
        .unwrap();
}

#[allow(dead_code)]
pub async fn strip_v19(pool: &sqlx::SqlitePool) {
    strip_v20(pool).await;
    sqlx::query("DROP TABLE IF EXISTS code_mode_calls")
        .execute(pool)
        .await
        .unwrap();
}

#[allow(dead_code)]
pub async fn strip_v20(pool: &sqlx::SqlitePool) {
    strip_v21(pool).await;
    sqlx::query("DROP TABLE IF EXISTS code_mode_executions")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DROP TABLE IF EXISTS code_mode_calls")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE code_mode_calls (id TEXT PRIMARY KEY,run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,outer_call_id TEXT NOT NULL REFERENCES calls(id) ON DELETE CASCADE,ordinal INTEGER NOT NULL CHECK(ordinal>=0),tool_id TEXT NOT NULL,version TEXT,input TEXT NOT NULL,status TEXT NOT NULL CHECK(status IN ('started','completed','failed','outcome_unknown','rejected')),output TEXT,error TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,UNIQUE(outer_call_id,ordinal))").execute(pool).await.unwrap();
    sqlx::query(
        "CREATE INDEX code_mode_calls_run ON code_mode_calls(run_id,outer_call_id,ordinal)",
    )
    .execute(pool)
    .await
    .unwrap();
}

#[allow(dead_code)]
pub async fn strip_v22(pool: &sqlx::SqlitePool) {
    // Version 23 added `model_replies`, version 24 the channel tables,
    // version 25 `agent_messages` and the index `runs_open`.
    sqlx::query("DROP INDEX IF EXISTS runs_open")
        .execute(pool)
        .await
        .unwrap();
    for table in [
        "agent_messages",
        "channel_deliveries",
        "channel_threads",
        "model_replies",
        "thread_jobs",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
            .execute(pool)
            .await
            .unwrap();
    }
}

#[allow(dead_code)]
pub async fn strip_v21(pool: &sqlx::SqlitePool) {
    strip_v22(pool).await;
    sqlx::query("DROP TABLE IF EXISTS code_mode_resolutions")
        .execute(pool)
        .await
        .unwrap();
}
