use crate::{Error, Result};
use serde_json::{Value, json};
use sqlx::{Row, SqlitePool};
use std::path::Path;

pub(crate) async fn migrate(
    pool: &SqlitePool,
    path: &Path,
    registry: &crate::Registry,
) -> Result<()> {
    let version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(pool)
        .await?;
    if (2..=25).contains(&version) {
        let columns: Vec<String> =
            sqlx::query_scalar("SELECT name FROM pragma_table_info('calls')")
                .fetch_all(pool)
                .await?;
        if [
            "node_instance_id",
            "turn_id",
            "call_index",
            "attempt_no",
            "current_attempt_id",
            "next_retry_at",
        ]
        .iter()
        .any(|name| !columns.iter().any(|column| column == name))
        {
            return Err(Error::Conflict(
                "database v2 schema is incomplete and cannot be safely recovered".into(),
            ));
        }
        for (table, required) in [
            (
                "agent_snapshots",
                &["node_instance_id", "agent_id", "agent_version"][..],
            ),
            ("agent_attempts", &["node_instance_id", "message_id"]),
            ("agent_call_map", &["node_instance_id", "call_index"]),
            (
                "run_contexts",
                &["run_id", "history", "memory_snapshot", "retrieval_snapshot"],
            ),
            ("retrieval_documents", &["mode", "deleted"]),
            ("retrieval_fts", &["text"]),
            (
                "tool_attempts",
                &[
                    "call_id",
                    "attempt_id",
                    "attempt_no",
                    "status",
                    "error",
                    "next_retry_at",
                ],
            ),
            (
                "run_controls",
                &["run_id", "stop_kind", "error", "requested_at"],
            ),
        ] {
            let columns: Vec<String> = sqlx::query_scalar("SELECT name FROM pragma_table_info(?)")
                .bind(table)
                .fetch_all(pool)
                .await?;
            if required
                .iter()
                .any(|name| !columns.iter().any(|column| column == name))
            {
                return Err(Error::Conflict(
                    "database v2 schema is incomplete and cannot be safely recovered".into(),
                ));
            }
        }
        if version == 2 {
            let mut backup = path.as_os_str().to_os_string();
            backup.push(format!(".pre-v3-{}.sqlite", crate::runtime::token()));
            let backup = std::path::PathBuf::from(backup);
            crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            migrate_v3(pool).await?;
        } else {
            let columns: Vec<String> =
                sqlx::query_scalar("SELECT name FROM pragma_table_info('waits')")
                    .fetch_all(pool)
                    .await?;
            if [
                "id",
                "run_id",
                "node_instance_id",
                "definition_ref",
                "condition",
                "prompt",
                "status",
                "payload",
                "created_at",
                "resumed_at",
            ]
            .iter()
            .any(|name| !columns.iter().any(|column| column == name))
            {
                return Err(Error::Conflict(
                    "database v3 schema is incomplete and cannot be safely recovered".into(),
                ));
            }
        }
        if version == 2 || version == 3 {
            if version == 3 {
                let mut backup = path.as_os_str().to_os_string();
                backup.push(format!(".pre-v4-{}.sqlite", crate::runtime::token()));
                let backup = std::path::PathBuf::from(backup);
                crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            }
            migrate_v4(pool).await?;
        } else {
            for table in [
                "agent_config_drafts",
                "agent_config_versions",
                "agent_config_current",
                "registered_models",
            ] {
                let count: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?",
                )
                .bind(table)
                .fetch_one(pool)
                .await?;
                if count != 1 {
                    return Err(Error::Conflict(
                        "database v4 schema is incomplete and cannot be safely recovered".into(),
                    ));
                }
            }
        }
        if version < 5 {
            if version == 4 {
                let mut backup = path.as_os_str().to_os_string();
                backup.push(format!(".pre-v5-{}.sqlite", crate::runtime::token()));
                let backup = std::path::PathBuf::from(backup);
                crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            }
            migrate_v5(pool).await?;
        } else {
            let columns: Vec<String> =
                sqlx::query_scalar("SELECT name FROM pragma_table_info('tasks')")
                    .fetch_all(pool)
                    .await?;
            if [
                "id",
                "request_id",
                "spec",
                "due_at_s",
                "due_at_ns",
                "run_id",
                "enqueue_state",
                "error",
                "created_at",
            ]
            .iter()
            .any(|name| !columns.iter().any(|column| column == name))
            {
                return Err(Error::Conflict(
                    "database v5 schema is incomplete and cannot be safely recovered".into(),
                ));
            }
        }
        if version < 6 {
            if version == 5 {
                let mut backup = path.as_os_str().to_os_string();
                backup.push(format!(".pre-v6-{}.sqlite", crate::runtime::token()));
                let backup = std::path::PathBuf::from(backup);
                crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            }
            migrate_v6(pool).await?;
        } else {
            for table in ["signals", "judge_reservations"] {
                let count: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?",
                )
                .bind(table)
                .fetch_one(pool)
                .await?;
                if count != 1 {
                    return Err(Error::Conflict(
                        "database v6 schema is incomplete and cannot be safely recovered".into(),
                    ));
                }
            }
        }
        if version < 7 {
            if version == 6 {
                let mut backup = path.as_os_str().to_os_string();
                backup.push(format!(".pre-v7-{}.sqlite", crate::runtime::token()));
                let backup = std::path::PathBuf::from(backup);
                crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            }
            migrate_v7(pool).await?;
        } else {
            let columns: Vec<String> =
                sqlx::query_scalar("SELECT name FROM pragma_table_info('waits')")
                    .fetch_all(pool)
                    .await?;
            if ["created_seq", "wake_at_s", "wake_at_ns"]
                .iter()
                .any(|name| !columns.iter().any(|column| column == name))
            {
                return Err(Error::Conflict(
                    "database v7 schema is incomplete and cannot be safely recovered".into(),
                ));
            }
        }
        if version < 8 {
            if version == 7 {
                let mut backup = path.as_os_str().to_os_string();
                backup.push(format!(".pre-v8-{}.sqlite", crate::runtime::token()));
                let backup = std::path::PathBuf::from(backup);
                crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            }
            migrate_v8(pool).await?;
        }
        if version == 8 {
            let mut backup = path.as_os_str().to_os_string();
            backup.push(format!(".pre-v9-{}.sqlite", crate::runtime::token()));
            crate::workspace_files::backup(pool, Path::new(&backup)).await?;
        }
        if version < 9 {
            migrate_v9(pool).await?;
        }
        if version < 10 {
            backup_v10(pool, path).await?;
            migrate_v10(pool).await?;
        }
        validate_v10(pool).await?;
        if version < 11 {
            backup_v11(pool, path).await?;
            migrate_v11(pool).await?;
        }
        validate_v11(pool).await?;
        if version < 12 {
            backup_v12(pool, path).await?;
            migrate_v12(pool).await?;
        }
        validate_v12(pool, version < 25).await?;
        if version < 13 {
            let mut backup = path.as_os_str().to_os_string();
            backup.push(format!(".pre-v13-{}.sqlite", crate::runtime::token()));
            crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            migrate_v13(pool).await?;
        }
        if version < 14 {
            let mut backup = path.as_os_str().to_os_string();
            backup.push(format!(".pre-v14-{}.sqlite", crate::runtime::token()));
            crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            migrate_v14(pool).await?;
        }
        validate_v13(pool, version < 25).await?;
        if version < 15 {
            let mut backup = path.as_os_str().to_os_string();
            backup.push(format!(".pre-v15-{}.sqlite", crate::runtime::token()));
            crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            migrate_v15(pool).await?;
        }
        validate_v15(pool).await?;
        if version < 16 {
            if version == 15 {
                let mut backup = path.as_os_str().to_os_string();
                backup.push(format!(".pre-v16-{}.sqlite", crate::runtime::token()));
                crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            }
            migrate_v16(pool).await?;
        }
        validate_v16(pool).await?;
        if version < 17 {
            if version == 16 {
                let mut backup = path.as_os_str().to_os_string();
                backup.push(format!(".pre-v17-{}.sqlite", crate::runtime::token()));
                crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            }
            migrate_v17(pool).await?;
        }
        validate_v17(pool).await?;
        if version < 18 {
            if version == 17 {
                let mut backup = path.as_os_str().to_os_string();
                backup.push(format!(".pre-v18-{}.sqlite", crate::runtime::token()));
                crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            }
            migrate_v18(pool).await?;
        }
        validate_v18(pool).await?;
        if version < 19 {
            if version == 18 {
                let mut backup = path.as_os_str().to_os_string();
                backup.push(format!(".pre-v19-{}.sqlite", crate::runtime::token()));
                crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            }
            migrate_v19(pool).await?;
        }
        if version < 20 {
            validate_v19(pool).await?;
            if version == 19 {
                let mut backup = path.as_os_str().to_os_string();
                backup.push(format!(".pre-v20-{}.sqlite", crate::runtime::token()));
                crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            }
            migrate_v20(pool).await?;
        }
        validate_v20(pool).await?;
        if version < 21 {
            if version == 20 {
                let mut backup = path.as_os_str().to_os_string();
                backup.push(format!(".pre-v21-{}.sqlite", crate::runtime::token()));
                crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            }
            migrate_v21(pool).await?;
        }
        validate_v21(pool).await?;
        if version < 22 {
            if version == 21 {
                let mut backup = path.as_os_str().to_os_string();
                backup.push(format!(".pre-v22-{}.sqlite", crate::runtime::token()));
                crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            }
            migrate_v22(pool).await?;
        }
        validate_v22(pool).await?;
        if version < 23 {
            if version == 22 {
                let mut backup = path.as_os_str().to_os_string();
                backup.push(format!(".pre-v23-{}.sqlite", crate::runtime::token()));
                crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            }
            migrate_v23(pool).await?;
        }
        validate_v23(pool).await?;
        if version < 24 {
            if version == 23 {
                let mut backup = path.as_os_str().to_os_string();
                backup.push(format!(".pre-v24-{}.sqlite", crate::runtime::token()));
                crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            }
            migrate_v24(pool).await?;
        }
        validate_v24(pool).await?;
        if version < 25 {
            if version == 24 {
                let mut backup = path.as_os_str().to_os_string();
                backup.push(format!(".pre-v25-{}.sqlite", crate::runtime::token()));
                crate::workspace_files::backup(pool, Path::new(&backup)).await?;
            }
            migrate_v25(pool).await?;
        }
        validate_v25(pool).await?;
        return Ok(());
    }
    if version != 0 {
        return Err(Error::Conflict("unsupported database version".into()));
    }
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'",
    )
    .fetch_all(pool)
    .await?;
    let legacy = !names.is_empty();
    let baseline = [
        "threads",
        "runs",
        "events",
        "messages",
        "approvals",
        "definitions",
        "agent_snapshots",
        "agent_attempts",
        "agent_call_map",
        "calls",
    ];
    if legacy
        && (names.len() != baseline.len()
            || baseline.iter().any(|name| !names.iter().any(|n| n == name)))
    {
        return Err(Error::Conflict(
            "unrecognized legacy database format".into(),
        ));
    }
    if legacy {
        for (table, expected) in [
            ("threads", &["id", "data"][..]),
            (
                "runs",
                &["id", "request_id", "request", "thread_id", "data"],
            ),
            ("events", &["run_id", "seq", "data"]),
            ("messages", &["id", "thread_id", "data"]),
            ("approvals", &["id", "run_id", "data"]),
            ("definitions", &["run_id", "data"]),
            (
                "agent_snapshots",
                &["run_id", "rig_version", "snapshot", "turn"],
            ),
            ("agent_attempts", &["run_id", "attempt_id"]),
            (
                "agent_call_map",
                &["run_id", "turn", "rig_call_id", "call_id"],
            ),
            (
                "calls",
                &[
                    "id",
                    "run_id",
                    "step_index",
                    "tool_id",
                    "version",
                    "input",
                    "status",
                    "output",
                ],
            ),
        ] {
            let columns: Vec<String> =
                sqlx::query_scalar("SELECT name FROM pragma_table_info(?) ORDER BY cid")
                    .bind(table)
                    .fetch_all(pool)
                    .await?;
            if columns.iter().map(String::as_str).collect::<Vec<_>>() != expected {
                return Err(Error::Conflict(
                    "unrecognized legacy database schema".into(),
                ));
            }
        }
        let mut backup = path.as_os_str().to_os_string();
        backup.push(format!(".pre-m2-{}.sqlite", crate::runtime::token()));
        let backup = std::path::PathBuf::from(backup);
        crate::workspace_files::backup(pool, Path::new(&backup)).await?;
    }
    let mut tx = pool.begin().await?;
    if !legacy {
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
            sqlx::query(sql).execute(&mut *tx).await?;
        }
    }
    for sql in [
        "ALTER TABLE agent_snapshots RENAME TO agent_snapshots_m1",
        "ALTER TABLE agent_attempts RENAME TO agent_attempts_m1",
        "ALTER TABLE agent_call_map RENAME TO agent_call_map_m1",
        "CREATE TABLE agent_snapshots(node_instance_id TEXT PRIMARY KEY,run_id TEXT NOT NULL,agent_id TEXT NOT NULL,agent_version TEXT NOT NULL,rig_version TEXT NOT NULL,snapshot TEXT NOT NULL,turn INTEGER NOT NULL)",
        "CREATE TABLE agent_attempts(node_instance_id TEXT PRIMARY KEY,run_id TEXT NOT NULL,attempt_id TEXT NOT NULL,message_id TEXT NOT NULL)",
        "CREATE TABLE agent_call_map(node_instance_id TEXT NOT NULL,run_id TEXT NOT NULL,turn INTEGER NOT NULL,call_index INTEGER NOT NULL,rig_call_id TEXT NOT NULL,call_id TEXT NOT NULL,PRIMARY KEY(node_instance_id,turn,call_index),UNIQUE(node_instance_id,turn,rig_call_id),UNIQUE(call_id))",
        "CREATE TABLE run_contexts(run_id TEXT PRIMARY KEY,history TEXT NOT NULL,memory_snapshot TEXT,retrieval_snapshot TEXT)",
        "CREATE INDEX messages_thread ON messages(thread_id)",
        "CREATE TABLE node_instances(id TEXT PRIMARY KEY,run_id TEXT NOT NULL,node_path TEXT NOT NULL,iteration_path TEXT NOT NULL,kind TEXT NOT NULL,status TEXT NOT NULL,revision INTEGER NOT NULL DEFAULT 0,input TEXT NOT NULL,output TEXT,error TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,UNIQUE(run_id,node_path,iteration_path))",
        "CREATE TABLE registered_definitions(kind TEXT NOT NULL,id TEXT NOT NULL,version TEXT NOT NULL,data TEXT NOT NULL,created_at TEXT NOT NULL,PRIMARY KEY(kind,id,version))",
        "CREATE TABLE current_definitions(kind TEXT NOT NULL,id TEXT NOT NULL,version TEXT NOT NULL,PRIMARY KEY(kind,id))",
        "CREATE TABLE run_controls(run_id TEXT PRIMARY KEY,stop_kind TEXT,error TEXT,requested_at TEXT)",
        "CREATE TABLE working_memory (scope_kind TEXT NOT NULL, scope_id TEXT NOT NULL, revision INTEGER NOT NULL, content TEXT NOT NULL, PRIMARY KEY(scope_kind,scope_id))",
        "CREATE TABLE retrieval_documents (scope_kind TEXT NOT NULL, scope_id TEXT NOT NULL, source_id TEXT NOT NULL, version INTEGER NOT NULL, model TEXT, dimensions INTEGER, mode TEXT NOT NULL DEFAULT 'vector', deleted INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(scope_kind,scope_id,source_id,version))",
        "CREATE TABLE retrieval_chunks (scope_kind TEXT NOT NULL, scope_id TEXT NOT NULL, source_id TEXT NOT NULL, version INTEGER NOT NULL, chunk_index INTEGER NOT NULL, text TEXT NOT NULL, embedding TEXT, PRIMARY KEY(scope_kind,scope_id,source_id,version,chunk_index))",
        "CREATE VIRTUAL TABLE retrieval_fts USING fts5(text, tokenize='trigram')",
        "CREATE TABLE eval_datasets (id TEXT NOT NULL, version INTEGER NOT NULL, data TEXT NOT NULL, PRIMARY KEY(id,version))",
        "CREATE TABLE eval_experiments (id TEXT PRIMARY KEY, request_id TEXT NOT NULL UNIQUE, spec TEXT NOT NULL, data TEXT NOT NULL)",
        "CREATE TABLE eval_cases (experiment_id TEXT NOT NULL, case_id TEXT NOT NULL, data TEXT NOT NULL, PRIMARY KEY(experiment_id,case_id))",
        "ALTER TABLE calls ADD COLUMN node_instance_id TEXT",
        "ALTER TABLE calls ADD COLUMN turn_id INTEGER",
        "ALTER TABLE calls ADD COLUMN call_index INTEGER",
        "ALTER TABLE calls ADD COLUMN attempt_no INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE calls ADD COLUMN current_attempt_id TEXT",
        "ALTER TABLE calls ADD COLUMN next_retry_at TEXT",
        "CREATE TABLE tool_attempts(call_id TEXT NOT NULL,attempt_id TEXT NOT NULL,attempt_no INTEGER NOT NULL,status TEXT NOT NULL,error TEXT,next_retry_at TEXT,PRIMARY KEY(call_id,attempt_id),UNIQUE(call_id,attempt_no))",
        "CREATE UNIQUE INDEX calls_node_identity ON calls(node_instance_id,turn_id,call_index)",
    ] {
        sqlx::query(sql).execute(&mut *tx).await?;
    }
    if legacy {
        let runs = sqlx::query("SELECT id,data FROM runs")
            .fetch_all(&mut *tx)
            .await?;
        for row in runs {
            let run_id: crate::RunId = row.get(0);
            let mut run: Value = serde_json::from_str(row.get(1))?;
            let approval = run
                .as_object_mut()
                .ok_or_else(|| Error::Conflict("invalid legacy run format".into()))?
                .remove("pending_approval")
                .unwrap_or(Value::Null);
            run["pending_approvals"] = if approval.is_null() {
                json!([])
            } else {
                json!([approval])
            };
            sqlx::query("UPDATE runs SET data=? WHERE id=?")
                .bind(serde_json::to_string(&run)?)
                .bind(&run_id)
                .execute(&mut *tx)
                .await?;
            let boundary: Option<i64> = sqlx::query_scalar(
                "SELECT MIN(rowid) FROM messages WHERE json_extract(data,'$.run_id')=?",
            )
            .bind(&run_id)
            .fetch_one(&mut *tx)
            .await?;
            let history_rows = sqlx::query("SELECT data FROM messages WHERE thread_id=? AND (? IS NULL OR rowid<?) ORDER BY rowid").bind(run["thread_id"].as_str().unwrap_or_default()).bind(boundary).bind(boundary).fetch_all(&mut *tx).await?;
            let history = history_rows
                .iter()
                .map(|row| serde_json::from_str::<Value>(row.get(0)).map_err(Error::from))
                .collect::<Result<Vec<_>>>()?;
            sqlx::query("INSERT INTO run_contexts(run_id,history,memory_snapshot,retrieval_snapshot) VALUES (?,?,NULL,NULL)").bind(&run_id).bind(serde_json::to_string(&history)?).execute(&mut *tx).await?;
            let row = sqlx::query("SELECT data FROM definitions WHERE run_id=?")
                .bind(&run_id)
                .fetch_one(&mut *tx)
                .await?;
            let mut snapshot: Value = serde_json::from_str(row.get(0))?;
            let version = match run["target"]["kind"].as_str() {
                Some("workflow") => snapshot["workflow"]["version"].as_str(),
                Some("agent") => snapshot["version"].as_str(),
                _ => None,
            }
            .ok_or_else(|| Error::Conflict("invalid legacy target version".into()))?
            .to_owned();
            run["target"]["version"] = json!(version);
            sqlx::query("UPDATE runs SET data=? WHERE id=?")
                .bind(serde_json::to_string(&run)?)
                .bind(&run_id)
                .execute(&mut *tx)
                .await?;
            if let Some(tools) = snapshot.get_mut("tools").and_then(Value::as_array_mut) {
                for tool in tools.iter_mut() {
                    let object = tool
                        .as_object_mut()
                        .ok_or_else(|| Error::Conflict("invalid legacy tool definition".into()))?;
                    object.entry("description").or_insert_with(|| json!(""));
                }
                if run["target"]["kind"] == "workflow" {
                    tools.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
                    tools.dedup_by(|a, b| a["id"] == b["id"]);
                }
            }
            if run["target"]["kind"] == "workflow" {
                snapshot["dependencies"] = json!({});
                let workflow = snapshot["workflow"]
                    .as_object_mut()
                    .ok_or_else(|| Error::Conflict("invalid legacy workflow snapshot".into()))?;
                let steps = workflow
                    .remove("steps")
                    .and_then(|s| s.as_array().cloned())
                    .ok_or_else(|| Error::Conflict("invalid legacy workflow step".into()))?;
                let mut ids = std::collections::HashSet::new();
                let mut nodes = Vec::new();
                for step in &steps {
                    let id = step["id"]
                        .as_str()
                        .ok_or_else(|| Error::Conflict("invalid legacy step ID".into()))?;
                    let tool_id = step["tool_id"]
                        .as_str()
                        .ok_or_else(|| Error::Conflict("invalid legacy tool ID".into()))?;
                    if id.is_empty() || !ids.insert(id.to_owned()) {
                        return Err(Error::Conflict("duplicate legacy step ID".into()));
                    }
                    nodes.push(json!({"kind":"tool","id":id,"tool_id":tool_id,"retry":{"max_attempts":1,"backoff_ms":0,"timeout_ms":null}}));
                }
                workflow.insert(
                    "root".into(),
                    json!({"kind":"sequence","id":"root","steps":nodes}),
                );
                let workflow_id = workflow
                    .get("id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| Error::Conflict("invalid legacy workflow ID".into()))?;
                let workflow_version = workflow
                    .get("version")
                    .and_then(Value::as_str)
                    .ok_or_else(|| Error::Conflict("invalid legacy workflow version".into()))?;
                let registered = registry
                    .workflow_version(workflow_id, workflow_version)
                    .ok_or_else(|| {
                        Error::Conflict(
                            "missing exact legacy workflow version, cannot migrate".into(),
                        )
                    })?;
                if serde_json::to_value(registered)? != Value::Object(workflow.clone()) {
                    return Err(Error::Conflict(
                        "legacy workflow upgrade requires root ID to be root, with matching steps, tools, and versions".into(),
                    ));
                }
                for tool in snapshot["tools"]
                    .as_array()
                    .ok_or_else(|| Error::Conflict("invalid legacy tool definition".into()))?
                {
                    let id = tool["id"]
                        .as_str()
                        .ok_or_else(|| Error::Conflict("invalid legacy tool ID".into()))?;
                    let version = tool["version"]
                        .as_str()
                        .ok_or_else(|| Error::Conflict("invalid legacy tool version".into()))?;
                    let registered = registry.tool_version(id, version).ok_or_else(|| {
                        Error::Conflict("missing exact legacy tool version, cannot migrate".into())
                    })?;
                    let mut expected = serde_json::to_value(&registered.definition)?;
                    let mut stored = tool.clone();
                    crate::options::normalize_tool_snapshot_fields(&mut expected)?;
                    crate::options::normalize_tool_snapshot_fields(&mut stored)?;
                    if expected != stored {
                        return Err(Error::Conflict(
                            "legacy tool version definition mismatch, cannot migrate".into(),
                        ));
                    }
                }
                sqlx::query("UPDATE definitions SET data=? WHERE run_id=?")
                    .bind(serde_json::to_string(&snapshot)?)
                    .bind(&run_id)
                    .execute(&mut *tx)
                    .await?;
                let calls = sqlx::query("SELECT id,step_index,input,status,output FROM calls WHERE run_id=? ORDER BY step_index").bind(&run_id).fetch_all(&mut *tx).await?;
                for call in calls {
                    let call_id: crate::CallId = call.get(0);
                    let index: i64 = call.get(1);
                    let step = steps
                        .get(
                            usize::try_from(index)
                                .map_err(|_| Error::Conflict("invalid legacy step index".into()))?,
                        )
                        .ok_or_else(|| Error::Conflict("legacy call is missing step".into()))?;
                    let node_id = crate::runtime::typed_id(crate::runtime::IdKind::Node);
                    let status: String = call.get(3);
                    let node_status = match status.as_str() {
                        "pending" => "waiting_approval",
                        "approved" => "pending",
                        "started" => "running",
                        "unknown" => "outcome_unknown",
                        "completed" => "completed",
                        "failed" | "rejected" => "failed",
                        _ => return Err(Error::Conflict("invalid legacy call status".into())),
                    };
                    sqlx::query("INSERT INTO node_instances VALUES (?,?,?,?,?,?,0,?,?,NULL,?,?)")
                        .bind(&node_id)
                        .bind(&run_id)
                        .bind(serde_json::to_string(&json!(["root", step["id"]]))?)
                        .bind("[]")
                        .bind("\"tool\"")
                        .bind(serde_json::to_string(node_status)?)
                        .bind(call.get::<String, _>(2))
                        .bind(call.get::<Option<String>, _>(4))
                        .bind(run["created_at"].as_str().unwrap_or_default())
                        .bind(run["updated_at"].as_str().unwrap_or_default())
                        .execute(&mut *tx)
                        .await?;
                    sqlx::query(
                        "UPDATE calls SET node_instance_id=?,turn_id=0,call_index=0 WHERE id=?",
                    )
                    .bind(node_id)
                    .bind(call_id)
                    .execute(&mut *tx)
                    .await?;
                }
            } else if run["target"]["kind"] == "agent" {
                let agent = snapshot
                    .as_object_mut()
                    .ok_or_else(|| Error::Conflict("invalid legacy agent definition".into()))?;
                agent.entry("output_schema").or_insert(Value::Null);
                agent.entry("max_output_retries").or_insert(json!(0));
                let agent_id = agent
                    .get("id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| Error::Conflict("invalid legacy agent ID".into()))?;
                let agent_version = agent
                    .get("version")
                    .and_then(Value::as_str)
                    .ok_or_else(|| Error::Conflict("invalid legacy agent version".into()))?;
                if crate::runtime::normalize_definition_snapshot(
                    registry.agent_definition_snapshot_version(agent_id, agent_version)?,
                )? != crate::runtime::normalize_definition_snapshot(snapshot.clone())?
                {
                    return Err(Error::Conflict(
                        "legacy agent exact version definition mismatch, cannot migrate".into(),
                    ));
                }
                let root_id = crate::runtime::typed_id(crate::runtime::IdKind::Node);
                let root_status = match run["status"].as_str() {
                    Some("queued") => "pending",
                    Some("running") => "running",
                    Some("waiting_approval") => "waiting_approval",
                    Some("outcome_unknown") => "outcome_unknown",
                    Some("completed") => "completed",
                    Some("failed") => "failed",
                    Some("cancelled") => "cancelled",
                    _ => return Err(Error::Conflict("invalid legacy agent status".into())),
                };
                sqlx::query("INSERT INTO node_instances VALUES (?,?,?,?,?,?,0,?,?,?,?,?)")
                    .bind(&root_id)
                    .bind(&run_id)
                    .bind("[\"root\"]")
                    .bind("[]")
                    .bind("\"agent\"")
                    .bind(serde_json::to_string(root_status)?)
                    .bind(serde_json::to_string(&run["input"])?)
                    .bind(if run["output"].is_null() {
                        None
                    } else {
                        Some(serde_json::to_string(&run["output"])?)
                    })
                    .bind(if run["error"].is_null() {
                        None
                    } else {
                        Some(serde_json::to_string(&run["error"])?)
                    })
                    .bind(run["created_at"].as_str().unwrap_or_default())
                    .bind(run["updated_at"].as_str().unwrap_or_default())
                    .execute(&mut *tx)
                    .await?;
                let checkpoint = sqlx::query(
                    "SELECT rig_version,snapshot,turn FROM agent_snapshots_m1 WHERE run_id=?",
                )
                .bind(&run_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| Error::Conflict("legacy agent checkpoint does not exist".into()))?;
                let agent_id = snapshot["id"]
                    .as_str()
                    .ok_or_else(|| Error::Conflict("invalid legacy agent definition".into()))?;
                let agent_version = snapshot["version"]
                    .as_str()
                    .ok_or_else(|| Error::Conflict("invalid legacy agent version".into()))?;
                sqlx::query("INSERT INTO agent_snapshots VALUES (?,?,?,?,?,?,?)")
                    .bind(&root_id)
                    .bind(&run_id)
                    .bind(agent_id)
                    .bind(agent_version)
                    .bind(checkpoint.get::<String, _>(0))
                    .bind(checkpoint.get::<String, _>(1))
                    .bind(checkpoint.get::<i64, _>(2))
                    .execute(&mut *tx)
                    .await?;
                let mappings = sqlx::query(
                    "SELECT turn,rig_call_id,call_id FROM agent_call_map_m1 WHERE run_id=?",
                )
                .bind(&run_id)
                .fetch_all(&mut *tx)
                .await?;
                for mapping in mappings {
                    let turn: i64 = mapping.get(0);
                    let wire: String = mapping.get(1);
                    let call_id: crate::CallId = mapping.get(2);
                    let prefix = format!("{run_id}:{turn}:");
                    let index: i64 = call_id
                        .strip_prefix(&prefix)
                        .and_then(|s| s.parse().ok())
                        .filter(|i| *i >= 0)
                        .ok_or_else(|| {
                            Error::Conflict("invalid legacy agent call sequence number".into())
                        })?;
                    sqlx::query("INSERT INTO agent_call_map VALUES (?,?,?,?,?,?)")
                        .bind(&root_id)
                        .bind(&run_id)
                        .bind(turn)
                        .bind(index)
                        .bind(wire)
                        .bind(call_id)
                        .execute(&mut *tx)
                        .await?;
                }
                sqlx::query("UPDATE definitions SET data=? WHERE run_id=?")
                    .bind(serde_json::to_string(&snapshot)?)
                    .bind(&run_id)
                    .execute(&mut *tx)
                    .await?;
                let calls = sqlx::query("SELECT c.id,c.input,c.status,c.output,m.turn,m.rig_call_id FROM calls c LEFT JOIN agent_call_map_m1 m ON m.call_id=c.id AND m.run_id=c.run_id WHERE c.run_id=? ORDER BY m.turn,c.rowid").bind(&run_id).fetch_all(&mut *tx).await?;
                for call in calls {
                    let call_id: crate::CallId = call.get(0);
                    let turn: i64 = call.get::<Option<i64>, _>(4).ok_or_else(|| {
                        Error::Conflict("legacy agent call is missing identity mapping".into())
                    })?;
                    let _wire_id: String = call.get::<Option<String>, _>(5).ok_or_else(|| {
                        Error::Conflict("legacy agent call is missing identity mapping".into())
                    })?;
                    let prefix = format!("{run_id}:{turn}:");
                    let call_index: i64 = call_id
                        .strip_prefix(&prefix)
                        .and_then(|value| value.parse().ok())
                        .filter(|value| *value >= 0)
                        .ok_or_else(|| {
                            Error::Conflict("invalid legacy agent call sequence number".into())
                        })?;
                    sqlx::query(
                        "UPDATE calls SET node_instance_id=?,turn_id=?,call_index=? WHERE id=?",
                    )
                    .bind(&root_id)
                    .bind(turn)
                    .bind(call_index)
                    .bind(call_id)
                    .execute(&mut *tx)
                    .await?;
                }
            } else {
                return Err(Error::Conflict("invalid legacy run target type".into()));
            }
        }
    }
    if legacy {
        let calls = sqlx::query("SELECT id,status FROM calls WHERE status IN ('started','unknown','completed','failed')").fetch_all(&mut *tx).await?;
        for call in calls {
            let call_id: crate::CallId = call.get(0);
            let status: String = call.get(1);
            let attempt_id = crate::runtime::typed_id(crate::runtime::IdKind::Attempt);
            sqlx::query("UPDATE calls SET attempt_no=1,current_attempt_id=? WHERE id=?")
                .bind(&attempt_id)
                .bind(&call_id)
                .execute(&mut *tx)
                .await?;
            sqlx::query("INSERT INTO tool_attempts(call_id,attempt_id,attempt_no,status,error,next_retry_at) VALUES (?,?,1,?,NULL,NULL)").bind(&call_id).bind(attempt_id).bind(status).execute(&mut *tx).await?;
        }
    }
    for table in [
        "agent_snapshots_m1",
        "agent_attempts_m1",
        "agent_call_map_m1",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE {table}")))
            .execute(&mut *tx)
            .await?;
    }
    sqlx::query("PRAGMA user_version = 2")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    migrate_v3(pool).await?;
    migrate_v4(pool).await?;
    migrate_v5(pool).await?;
    migrate_v6(pool).await?;
    migrate_v7(pool).await?;
    migrate_v8(pool).await?;
    migrate_v9(pool).await?;
    if legacy {
        backup_v10(pool, path).await?;
    }
    migrate_v10(pool).await?;
    if legacy {
        backup_v11(pool, path).await?;
    }
    migrate_v11(pool).await?;
    validate_v11(pool).await?;
    if legacy {
        backup_v12(pool, path).await?;
    }
    migrate_v12(pool).await?;
    validate_v12(pool, true).await?;
    migrate_v13(pool).await?;
    migrate_v14(pool).await?;
    validate_v13(pool, true).await?;
    migrate_v15(pool).await?;
    validate_v15(pool).await?;
    migrate_v16(pool).await?;
    validate_v16(pool).await?;
    migrate_v17(pool).await?;
    validate_v17(pool).await?;
    migrate_v18(pool).await?;
    validate_v18(pool).await?;
    migrate_v19(pool).await?;
    validate_v19(pool).await?;
    migrate_v20(pool).await?;
    validate_v20(pool).await?;
    migrate_v21(pool).await?;
    validate_v21(pool).await?;
    migrate_v22(pool).await?;
    validate_v22(pool).await?;
    migrate_v23(pool).await?;
    validate_v23(pool).await?;
    migrate_v24(pool).await?;
    validate_v24(pool).await?;
    migrate_v25(pool).await?;
    validate_v25(pool).await
}

async fn migrate_v3(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query("CREATE TABLE waits(id TEXT PRIMARY KEY,run_id TEXT NOT NULL,node_instance_id TEXT NOT NULL UNIQUE,definition_ref TEXT NOT NULL,condition TEXT NOT NULL,prompt TEXT NOT NULL,status TEXT NOT NULL,payload TEXT,created_at TEXT NOT NULL,resumed_at TEXT)").execute(&mut *tx).await?;
    sqlx::query("CREATE INDEX waits_run_status ON waits(run_id,status)")
        .execute(&mut *tx)
        .await?;
    sqlx::query("PRAGMA user_version = 3")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn migrate_v4(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin().await?;
    for sql in [
        "CREATE TABLE agent_config_drafts(id TEXT PRIMARY KEY,revision INTEGER NOT NULL CHECK(revision > 0),config TEXT NOT NULL,updated_at TEXT NOT NULL)",
        "CREATE TABLE agent_config_versions(id TEXT NOT NULL,version TEXT NOT NULL,source_revision INTEGER NOT NULL CHECK(source_revision > 0),config TEXT NOT NULL,created_at TEXT NOT NULL,PRIMARY KEY(id,version),UNIQUE(id,source_revision))",
        "CREATE TABLE agent_config_current(id TEXT PRIMARY KEY,version TEXT NOT NULL,FOREIGN KEY(id,version) REFERENCES agent_config_versions(id,version))",
        "CREATE TABLE registered_models(id TEXT NOT NULL,version TEXT NOT NULL,descriptor TEXT NOT NULL,PRIMARY KEY(id,version))",
    ] {
        sqlx::query(sql).execute(&mut *tx).await?;
    }
    sqlx::query("PRAGMA user_version = 4")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn migrate_v5(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin().await?;
    for statement in crate::harness::TASKS_DDL {
        sqlx::query(*statement).execute(&mut *tx).await?;
    }
    sqlx::query("PRAGMA user_version = 5")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn migrate_v6(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin().await?;
    for statement in crate::harness::signal::SIGNALS_DDL {
        sqlx::query(*statement).execute(&mut *tx).await?;
    }
    sqlx::query("CREATE TABLE judge_reservations(request_id TEXT PRIMARY KEY,thread_id TEXT NOT NULL UNIQUE,experiment_id TEXT NOT NULL,case_id TEXT NOT NULL,scorer_index INTEGER NOT NULL CHECK(scorer_index>=0),UNIQUE(experiment_id,case_id,scorer_index),FOREIGN KEY(experiment_id,case_id) REFERENCES eval_cases(experiment_id,case_id),FOREIGN KEY(thread_id) REFERENCES threads(id))").execute(&mut *tx).await?;
    sqlx::query("PRAGMA user_version = 6")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

/// v7: Wait gains a creation sequence and numeric deadlines so Signal FIFO and Timer expiry use indexes.
async fn migrate_v7(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin().await?;
    for sql in [
        "ALTER TABLE waits ADD COLUMN created_seq INTEGER",
        "ALTER TABLE waits ADD COLUMN wake_at_s INTEGER",
        "ALTER TABLE waits ADD COLUMN wake_at_ns INTEGER",
    ] {
        sqlx::query(sql).execute(&mut *tx).await?;
    }
    // wait.requested is a migration-only historical internal code; public codes use the unified enum.
    sqlx::query("UPDATE waits SET created_seq=(SELECT e.seq FROM events e WHERE e.run_id=waits.run_id AND json_extract(e.data,'$.type') IN ('wait.requested',?,?) AND COALESCE(json_extract(e.data,'$.data.wait.id'),json_extract(e.data,'$.payload.wait.id'))=waits.id)")
        .bind(crate::EventKind::WorkflowStepSuspended.as_str())
        .bind(crate::EventKind::WorkflowStepWaiting.as_str())
        .execute(&mut *tx)
        .await?;
    let timers: Vec<(String, String)> = sqlx::query_as(
        "SELECT id, json_extract(condition,'$.wake_at') FROM waits WHERE json_extract(condition,'$.kind')='timer'",
    )
    .fetch_all(&mut *tx)
    .await?;
    for (id, wake_at) in timers {
        let (seconds, nanos) = crate::suspension::timer_deadline(&wake_at).map_err(|_| {
            Error::Conflict("invalid durable timer wait duration, cannot upgrade".into())
        })?;
        sqlx::query("UPDATE waits SET wake_at_s=?, wake_at_ns=? WHERE id=?")
            .bind(seconds)
            .bind(nanos)
            .bind(id)
            .execute(&mut *tx)
            .await?;
    }
    for sql in [
        "CREATE INDEX waits_timer_due ON waits(status,wake_at_s,wake_at_ns,created_seq)",
        "CREATE INDEX waits_created ON waits(run_id,status,created_seq)",
        "PRAGMA user_version = 7",
    ] {
        sqlx::query(sql).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(())
}

/// v8: rewrites stored events into the public encoding (`id`, `type`, `from`, `payload`),
/// sharing [`crate::events::legacy_to_public`] with the write path; single transaction, stays at v7 on failure.
async fn migrate_v8(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin_with(crate::runtime::BEGIN_WRITE).await?;
    let runs: Vec<(crate::RunId, String)> = sqlx::query_as("SELECT id, data FROM runs")
        .fetch_all(&mut *tx)
        .await?;
    for (run_id, data) in runs {
        let run: Value = serde_json::from_str(&data).map_err(|_| {
            Error::Conflict("existing run record could not be parsed, cannot upgrade".into())
        })?;
        let workflow = run.pointer("/target/kind").and_then(Value::as_str) == Some("workflow");
        let rows: Vec<(i64, String)> =
            sqlx::query_as("SELECT seq, data FROM events WHERE run_id=? ORDER BY seq")
                .bind(&run_id)
                .fetch_all(&mut *tx)
                .await?;
        for (seq, raw) in rows {
            let mut stored: Value = serde_json::from_str(&raw).map_err(|_| {
                Error::Conflict("existing event could not be parsed, cannot upgrade".into())
            })?;
            let map = stored.as_object_mut().ok_or_else(|| {
                Error::Conflict("invalid existing event format, cannot upgrade".into())
            })?;
            if map.contains_key("payload") && map.contains_key("id") {
                continue;
            }
            let kind = map
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            // Some public envelopes may lack an id; their payload is already public and must not be converted from old data.
            let data = map
                .remove("payload")
                .or_else(|| map.remove("data"))
                .unwrap_or(Value::Null);
            let (code, from, payload) = crate::events::legacy_to_public(&kind, data, workflow);
            let seq_u = u64::try_from(seq)
                .map_err(|_| Error::Conflict("invalid event sequence number".into()))?;
            map.insert("id".into(), json!(crate::events::event_id(&run_id, seq_u)));
            map.insert("type".into(), json!(code));
            map.entry("from").or_insert_with(|| json!(from));
            map.insert("payload".into(), payload);
            sqlx::query("UPDATE events SET data=? WHERE run_id=? AND seq=?")
                .bind(serde_json::to_string(&stored)?)
                .bind(&run_id)
                .bind(seq)
                .execute(&mut *tx)
                .await?;
        }
    }
    sqlx::query("PRAGMA user_version = 8")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

/// v9: migrates only SDK-owned state fields; user input, output and independent state domains keep their values.
async fn migrate_v9(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin_with(crate::runtime::BEGIN_WRITE).await?;
    let runs: Vec<(String, String)> = sqlx::query_as("SELECT id,data FROM runs ORDER BY rowid")
        .fetch_all(&mut *tx)
        .await?;
    for (run_id, raw) in runs {
        let mut run: Value = serde_json::from_str(&raw)?;
        if !run.is_object() {
            return Err(Error::Conflict(
                "invalid existing run format, cannot upgrade state".into(),
            ));
        }
        let waits: Vec<(String, String)> =
            sqlx::query_as("SELECT status,condition FROM waits WHERE run_id=?")
                .bind(&run_id)
                .fetch_all(&mut *tx)
                .await?;
        let mut pending_kinds = Vec::new();
        for (status, condition) in waits {
            if serde_json::from_str::<Value>(&status)? == "pending" {
                let condition: Value = serde_json::from_str(&condition)?;
                pending_kinds.push(condition["kind"] == "timer");
            }
        }
        let no_approvals = run["pending_approvals"]
            .as_array()
            .is_some_and(Vec::is_empty);
        let timer_only =
            no_approvals && !pending_kinds.is_empty() && pending_kinds.iter().all(|timer| *timer);
        migrate_status(run.get_mut("status"), timer_only);
        serde_json::from_value::<crate::RunStatus>(run["status"].clone())
            .map_err(|_| Error::Conflict("invalid existing run status, cannot upgrade".into()))?;
        sqlx::query("UPDATE runs SET data=? WHERE id=?")
            .bind(serde_json::to_string(&run)?)
            .bind(&run_id)
            .execute(&mut *tx)
            .await?;

        let nodes: Vec<(String, String, bool)> = sqlx::query_as(
            "SELECT n.id,n.status,EXISTS(SELECT 1 FROM waits w WHERE w.node_instance_id=n.id AND w.status='\"pending\"' AND json_extract(w.condition,'$.kind')='timer') FROM node_instances n WHERE n.run_id=?",
        )
        .bind(&run_id)
        .fetch_all(&mut *tx)
        .await?;
        for (id, raw, timer) in nodes {
            let mut status: Value = serde_json::from_str(&raw)?;
            migrate_status(Some(&mut status), timer);
            serde_json::from_value::<crate::NodeStatus>(status.clone()).map_err(|_| {
                Error::Conflict("invalid existing node status, cannot upgrade".into())
            })?;
            sqlx::query("UPDATE node_instances SET status=? WHERE id=?")
                .bind(serde_json::to_string(&status)?)
                .bind(id)
                .execute(&mut *tx)
                .await?;
        }

        // Historical state depends on tickets that had appeared and were unconsumed at the time, not on current pending waits.
        // Without the request event timer-only cannot be proven, so suspended is conservatively kept.
        let mut active_waits = std::collections::HashMap::<String, bool>::new();
        let mut active_approvals = std::collections::HashSet::<String>::new();
        let rows: Vec<(i64, String)> =
            sqlx::query_as("SELECT seq,data FROM events WHERE run_id=? ORDER BY seq")
                .bind(&run_id)
                .fetch_all(&mut *tx)
                .await?;
        for (seq, raw) in rows {
            let mut event: Value = serde_json::from_str(&raw)?;
            let kind = event["type"].as_str().unwrap_or_default().to_owned();
            let payload = event.get_mut("payload").ok_or_else(|| {
                Error::Conflict(
                    "existing event is missing public payload, cannot upgrade state".into(),
                )
            })?;
            let event_kind = crate::EventKind::parse(&kind);
            match event_kind {
                Some(
                    crate::EventKind::WorkflowStepWaiting | crate::EventKind::WorkflowStepSuspended,
                ) => {
                    if let Some(id) = payload.pointer("/wait/id").and_then(Value::as_str) {
                        active_waits.insert(
                            id.to_owned(),
                            payload
                                .pointer("/wait/condition/kind")
                                .and_then(Value::as_str)
                                == Some("timer"),
                        );
                    }
                }
                Some(crate::EventKind::RuzaWaitResumed | crate::EventKind::RuzaWaitCanceled) => {
                    if let Some(id) = payload["wait_id"].as_str() {
                        active_waits.remove(id);
                    }
                }
                Some(crate::EventKind::ToolCallApproval) => {
                    if let Some(id) = payload.pointer("/approval/id").and_then(Value::as_str) {
                        active_approvals.insert(id.to_owned());
                    }
                }
                Some(crate::EventKind::RuzaApprovalDecided) => {
                    if let Some(id) = payload.pointer("/approval/id").and_then(Value::as_str) {
                        active_approvals.remove(id);
                    }
                }
                _ => {}
            }
            let historical_timer = active_approvals.is_empty()
                && !active_waits.is_empty()
                && active_waits.values().all(|timer| *timer);
            match event_kind {
                Some(crate::EventKind::Start) => {
                    // The start snapshot may come from an old protocol; still touch only reserved fields.
                    let snapshot = payload.get_mut("run");
                    if let Some(snapshot) = snapshot {
                        migrate_status(snapshot.get_mut("status"), false);
                    }
                }
                Some(crate::EventKind::RuzaRunStatus) => {
                    migrate_status(payload.get_mut("status"), historical_timer);
                }
                Some(crate::EventKind::RuzaStopRequested) if payload["kind"] == "cancelled" => {
                    payload["kind"] = json!("canceled");
                }
                _ => {}
            }
            sqlx::query("UPDATE events SET data=? WHERE run_id=? AND seq=?")
                .bind(serde_json::to_string(&event)?)
                .bind(&run_id)
                .bind(seq)
                .execute(&mut *tx)
                .await?;
        }
    }
    sqlx::query("UPDATE run_controls SET stop_kind='\"canceled\"' WHERE stop_kind='\"cancelled\"'")
        .execute(&mut *tx)
        .await?;
    sqlx::query("PRAGMA user_version = 9")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn backup_v10(pool: &SqlitePool, path: &Path) -> Result<()> {
    let mut backup = path.as_os_str().to_os_string();
    backup.push(format!(".pre-v10-{}.sqlite", crate::runtime::token()));
    crate::workspace_files::backup(pool, Path::new(&backup)).await?;
    Ok(())
}

/// Recovery receipts and ticket consumption share a transaction; table creation conflicts keep the v9 original.
async fn migrate_v10(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin_with(crate::runtime::BEGIN_WRITE).await?;
    for ddl in crate::suspension::RESUME_SCHEMA {
        sqlx::query(*ddl).execute(&mut *tx).await?;
    }
    sqlx::query("PRAGMA user_version = 10")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn validate_v10(pool: &SqlitePool) -> Result<()> {
    let columns: Vec<(String, String, i64, i64)> = sqlx::query_as(
        "SELECT name,type,\"notnull\",pk FROM pragma_table_info('resume_requests') ORDER BY cid",
    )
    .fetch_all(pool)
    .await?;
    let expected = vec![
        ("run_id".into(), "TEXT".into(), 1, 1),
        ("request_id".into(), "TEXT".into(), 1, 2),
        ("wait_id".into(), "TEXT".into(), 1, 0),
        ("request".into(), "TEXT".into(), 1, 0),
    ];
    let mut references: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT \"table\",\"from\",\"to\" FROM pragma_foreign_key_list('resume_requests')",
    )
    .fetch_all(pool)
    .await?;
    references.sort();
    if columns != expected
        || references
            != vec![
                ("runs".into(), "run_id".into(), "id".into()),
                ("waits".into(), "wait_id".into(), "id".into()),
            ]
    {
        return Err(Error::Conflict(
            "database v10 recovery receipt structure is incomplete, cannot recover safely".into(),
        ));
    }
    Ok(())
}

const PREVIEWS_SCHEMA: &str = "CREATE TABLE agent_previews(id TEXT NOT NULL,version TEXT NOT NULL,source_revision INTEGER NOT NULL CHECK(source_revision>0),request_id TEXT NOT NULL UNIQUE,thread_id TEXT NOT NULL UNIQUE REFERENCES threads(id),config TEXT NOT NULL,request TEXT NOT NULL,created_at TEXT NOT NULL,PRIMARY KEY(id,version))";

async fn backup_v12(pool: &SqlitePool, path: &Path) -> Result<()> {
    let mut backup = path.as_os_str().to_os_string();
    backup.push(format!(".pre-v12-{}.sqlite", crate::runtime::token()));
    crate::workspace_files::backup(pool, Path::new(&backup)).await?;
    Ok(())
}

/// Thread metadata and document metadata upgrade in one transaction; any error keeps the old version.
async fn migrate_v12(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin_with(crate::runtime::BEGIN_WRITE).await?;
    sqlx::query("ALTER TABLE retrieval_documents ADD COLUMN metadata TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(metadata) AND json_type(metadata)='object' AND length(CAST(metadata AS BLOB))<=16384)")
        .execute(&mut *tx).await?;
    let rows = sqlx::query("SELECT id,data FROM threads")
        .fetch_all(&mut *tx)
        .await?;
    for row in rows {
        let mut data: Value = serde_json::from_str(row.get(1))?;
        let object = data
            .as_object_mut()
            .ok_or_else(|| Error::Conflict("legacy thread metadata is not an object".into()))?;
        match object.get("archived") {
            None => {
                object.insert("archived".into(), Value::Bool(false));
            }
            Some(Value::Bool(_)) => continue,
            Some(_) => {
                return Err(Error::Conflict(
                    "invalid legacy thread archive status".into(),
                ));
            }
        }
        sqlx::query("UPDATE threads SET data=? WHERE id=?")
            .bind(serde_json::to_string(&data)?)
            .bind(row.get::<String, _>(0))
            .execute(&mut *tx)
            .await?;
    }
    sqlx::query("PRAGMA user_version = 12")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

/// Reads every thread and document only for an `upgrade`: at an ordinary start that would take longer
/// the more there is, and the rows have been checked before.
async fn validate_v12(pool: &SqlitePool, upgrade: bool) -> Result<()> {
    let metadata: Option<(String, i64, Option<String>)> = sqlx::query_as(
        "SELECT type,\"notnull\",dflt_value FROM pragma_table_info('retrieval_documents') WHERE name='metadata'",
    ).fetch_optional(pool).await?;
    if metadata != Some(("TEXT".into(), 1, Some("'{}'".into()))) {
        return Err(Error::Conflict(
            "database v12 document metadata structure is incomplete, cannot recover safely".into(),
        ));
    }
    let ddl: String = sqlx::query_scalar(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='retrieval_documents'",
    )
    .fetch_one(pool)
    .await?;
    let normalized: String = ddl
        .chars()
        .filter(|character| !character.is_whitespace())
        .flat_map(char::to_lowercase)
        .collect();
    if !normalized.contains("check(json_valid(metadata)andjson_type(metadata)='object'andlength(cast(metadataasblob))<=16384)") {
        return Err(Error::Conflict("database v12 document metadata constraints are incomplete, cannot recover safely".into()));
    }
    if !upgrade {
        return Ok(());
    }
    let invalid: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM threads WHERE json_type(data,'$.archived') IS NULL OR json_type(data,'$.archived') NOT IN ('true','false')",
    ).fetch_one(pool).await?;
    let invalid_metadata: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM retrieval_documents WHERE NOT json_valid(metadata) OR json_type(metadata)!='object' OR length(CAST(metadata AS BLOB))>16384",
    ).fetch_one(pool).await?;
    if invalid != 0 || invalid_metadata != 0 {
        return Err(Error::Conflict(
            "invalid database v12 metadata, cannot recover safely".into(),
        ));
    }
    Ok(())
}

async fn backup_v11(pool: &SqlitePool, path: &Path) -> Result<()> {
    let mut backup = path.as_os_str().to_os_string();
    backup.push(format!(".pre-v11-{}.sqlite", crate::runtime::token()));
    crate::workspace_files::backup(pool, Path::new(&backup)).await?;
    Ok(())
}

/// Preview bindings and the version bump share one write transaction; same-name table conflicts never overwrite old structures or advance the version.
async fn migrate_v11(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin_with(crate::runtime::BEGIN_WRITE).await?;
    sqlx::query(PREVIEWS_SCHEMA).execute(&mut *tx).await?;
    sqlx::query("PRAGMA user_version = 11")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn validate_v11(pool: &SqlitePool) -> Result<()> {
    let columns: Vec<(String, String, i64, i64)> = sqlx::query_as(
        "SELECT name,type,\"notnull\",pk FROM pragma_table_info('agent_previews') ORDER BY cid",
    )
    .fetch_all(pool)
    .await?;
    let expected = vec![
        ("id".into(), "TEXT".into(), 1, 1),
        ("version".into(), "TEXT".into(), 1, 2),
        ("source_revision".into(), "INTEGER".into(), 1, 0),
        ("request_id".into(), "TEXT".into(), 1, 0),
        ("thread_id".into(), "TEXT".into(), 1, 0),
        ("config".into(), "TEXT".into(), 1, 0),
        ("request".into(), "TEXT".into(), 1, 0),
        ("created_at".into(), "TEXT".into(), 1, 0),
    ];
    let references: Vec<(String, String, String, String, String)> = sqlx::query_as(
        "SELECT \"table\",\"from\",\"to\",on_update,on_delete FROM pragma_foreign_key_list('agent_previews')",
    )
    .fetch_all(pool)
    .await?;
    let indexes: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT name,origin,partial FROM pragma_index_list('agent_previews') WHERE \"unique\"=1",
    )
    .fetch_all(pool)
    .await?;
    let mut unique_keys = Vec::new();
    for (name, origin, partial) in indexes {
        let fields: Vec<Option<String>> =
            sqlx::query_scalar("SELECT name FROM pragma_index_info(?) ORDER BY seqno")
                .bind(name)
                .fetch_all(pool)
                .await?;
        unique_keys.push((origin, partial, fields));
    }
    unique_keys.sort();
    let sql: Option<String> = sqlx::query_scalar(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='agent_previews'",
    )
    .fetch_optional(pool)
    .await?;
    // PRAGMA does not expose CHECK expressions; compare with this project's DDL to catch missing, relaxed or extra conditions.
    let normalize = |sql: &str| {
        sql.chars()
            .filter(|character| !character.is_whitespace())
            .flat_map(char::to_lowercase)
            .collect::<String>()
    };
    if columns != expected
        || references
            != vec![(
                "threads".into(),
                "thread_id".into(),
                "id".into(),
                "NO ACTION".into(),
                "NO ACTION".into(),
            )]
        || unique_keys
            != vec![
                (
                    "pk".into(),
                    0,
                    vec![Some("id".into()), Some("version".into())],
                ),
                ("u".into(), 0, vec![Some("request_id".into())]),
                ("u".into(), 0, vec![Some("thread_id".into())]),
            ]
        || sql.is_none_or(|sql| normalize(&sql) != normalize(PREVIEWS_SCHEMA))
    {
        return Err(Error::Conflict(
            "database v11 agent preview structure is incomplete, cannot recover safely".into(),
        ));
    }
    Ok(())
}

fn migrate_status(status: Option<&mut Value>, timer_only: bool) {
    let Some(status) = status else { return };
    let next = match status.as_str() {
        Some("queued") => "waiting",
        Some("waiting_approval") if timer_only => "waiting",
        Some("waiting_approval") => "suspended",
        Some("suspended") if timer_only => "waiting",
        Some("completed") => "success",
        Some("cancelled") => "canceled",
        _ => return,
    };
    *status = json!(next);
}

async fn migrate_v13(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin_with(crate::runtime::BEGIN_WRITE).await?;
    for ddl in crate::delegation::store::DDL {
        if ddl.contains("child_invocations_workflow_node") {
            continue;
        }
        let ddl = if ddl.starts_with("CREATE TABLE child_invocations(") {
            "CREATE TABLE child_invocations(id TEXT PRIMARY KEY,parent_run_id TEXT NOT NULL REFERENCES runs(id),parent_node_id TEXT NOT NULL UNIQUE REFERENCES node_instances(id),applied INTEGER NOT NULL DEFAULT 0,data TEXT NOT NULL)"
        } else {
            ddl
        };
        sqlx::query(ddl).execute(&mut *tx).await?;
    }
    let identity = crate::delegation::WorkspaceIdentity {
        workspace_id: format!("wsp_{}", uuid::Uuid::new_v4().simple()),
        incarnation: format!("inc_{}", uuid::Uuid::new_v4().simple()),
    };
    sqlx::query("INSERT INTO workspace_identity(singleton,data) VALUES(1,?)")
        .bind(crate::runtime::encode(&identity)?)
        .execute(&mut *tx)
        .await?;
    sqlx::query("PRAGMA user_version=13")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

/// Checks the delegated calls that have not ended, which recovery relies on, and all for an `upgrade`.
async fn validate_v13(pool: &SqlitePool, upgrade: bool) -> Result<()> {
    for (table, columns) in [
        ("workspace_identity", &["singleton", "data", "peer"][..]),
        (
            "child_invocations",
            &[
                "id",
                "parent_run_id",
                "parent_node_id",
                "origin_kind",
                "parent_call_id",
                "applied",
                "data",
            ],
        ),
        ("inbound_invocations", &["scope", "peer", "run_id", "data"]),
        (
            "invocation_commands",
            &["scope", "command_id", "body", "response"],
        ),
    ] {
        let actual: Vec<String> = sqlx::query_scalar("SELECT name FROM pragma_table_info(?)")
            .bind(table)
            .fetch_all(pool)
            .await?;
        if actual.iter().map(String::as_str).collect::<Vec<_>>() != columns {
            return Err(Error::Conflict(
                "database v13 delegation structure is incomplete".into(),
            ));
        }
    }
    let kind: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pragma_table_info('calls') WHERE name='kind' AND [notnull]=1",
    )
    .fetch_one(pool)
    .await?;
    let index:i64=sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='child_invocations_workflow_node'").fetch_one(pool).await?;
    if kind != 1 || index != 1 {
        return Err(Error::Conflict(
            "database v14 call structure is incomplete".into(),
        ));
    }
    let (open_calls, open_children) = if upgrade {
        ("", "")
    } else {
        // Spelled out, because an index can answer this but not `NOT IN`.
        (
            " AND c.status IN ('pending','approved','started','waiting_child','unknown')",
            " AND ch.applied=0",
        )
    };
    let broken: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT (SELECT COUNT(*) FROM calls c LEFT JOIN child_invocations ch ON ch.parent_call_id=c.id WHERE c.kind='delegate'{open_calls} AND (ch.id IS NULL OR ch.origin_kind!='agent_tool' OR ch.parent_run_id!=c.run_id OR ch.parent_node_id!=c.node_instance_id)) + (SELECT COUNT(*) FROM child_invocations ch LEFT JOIN calls c ON c.id=ch.parent_call_id WHERE ch.origin_kind='agent_tool'{open_children} AND (c.id IS NULL OR c.kind!='delegate' OR json_extract(ch.data,'$.origin.kind') IS NOT 'agent_tool' OR json_extract(ch.data,'$.origin.call_id') IS NOT ch.parent_call_id))"
    )))
    .fetch_one(pool)
    .await?;
    if broken != 0 {
        return Err(Error::Conflict(
            "delegation call ledger association is incomplete".into(),
        ));
    }
    let data: Option<String> =
        sqlx::query_scalar("SELECT data FROM workspace_identity WHERE singleton=1")
            .fetch_optional(pool)
            .await?;
    let identity: crate::delegation::WorkspaceIdentity = crate::runtime::decode(
        &data.ok_or_else(|| Error::Conflict("workspace identity is missing".into()))?,
    )?;
    if identity.workspace_id.is_empty() || identity.incarnation.is_empty() {
        return Err(Error::Conflict("invalid workspace identity".into()));
    }
    Ok(())
}

async fn migrate_v14(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin_with(crate::runtime::BEGIN_WRITE).await?;
    sqlx::query("ALTER TABLE calls ADD COLUMN kind TEXT NOT NULL DEFAULT 'tool' CHECK(kind IN ('tool','delegate'))").execute(&mut *tx).await?;
    sqlx::query("ALTER TABLE child_invocations RENAME TO child_invocations_v13")
        .execute(&mut *tx)
        .await?;
    sqlx::query("DROP INDEX child_invocations_pending")
        .execute(&mut *tx)
        .await?;
    for ddl in crate::delegation::store::DDL {
        if ddl.contains("child_invocations") {
            sqlx::query(*ddl).execute(&mut *tx).await?;
        }
    }
    sqlx::query("INSERT INTO child_invocations(id,parent_run_id,parent_node_id,origin_kind,parent_call_id,applied,data) SELECT id,parent_run_id,parent_node_id,'workflow',NULL,applied,json_set(data,'$.origin',json('{\"kind\":\"workflow_node\"}')) FROM child_invocations_v13").execute(&mut *tx).await?;
    sqlx::query("DROP TABLE child_invocations_v13")
        .execute(&mut *tx)
        .await?;
    sqlx::query("PRAGMA user_version=14")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn migrate_v15(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin_with(crate::runtime::BEGIN_WRITE).await?;
    sqlx::query("CREATE TABLE workflow_states(run_id TEXT NOT NULL REFERENCES runs(id),scope_key TEXT NOT NULL,revision INTEGER NOT NULL CHECK(revision>=0),value TEXT NOT NULL,PRIMARY KEY(run_id,scope_key))").execute(&mut *tx).await?;
    sqlx::query("ALTER TABLE run_contexts ADD COLUMN recall_snapshot TEXT")
        .execute(&mut *tx)
        .await?;
    sqlx::query("CREATE TABLE message_embeddings(message_id TEXT NOT NULL,model_id TEXT NOT NULL,policy_version TEXT NOT NULL,embedding TEXT NOT NULL,PRIMARY KEY(message_id,model_id,policy_version))").execute(&mut *tx).await?;
    sqlx::query("PRAGMA user_version=15")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn validate_v15(pool: &SqlitePool) -> Result<()> {
    for (table, required) in [
        (
            "workflow_states",
            &["run_id", "scope_key", "revision", "value"][..],
        ),
        (
            "message_embeddings",
            &["message_id", "model_id", "policy_version", "embedding"][..],
        ),
        ("run_contexts", &["recall_snapshot"][..]),
    ] {
        let columns: Vec<String> = sqlx::query_scalar("SELECT name FROM pragma_table_info(?)")
            .bind(table)
            .fetch_all(pool)
            .await?;
        if required
            .iter()
            .any(|name| !columns.iter().any(|column| column == name))
        {
            return Err(Error::Conflict(
                "database v15 state or recall structure is incomplete".into(),
            ));
        }
    }
    Ok(())
}

pub(crate) const V16_DDL: &[&str] = &[
    "CREATE INDEX IF NOT EXISTS runs_thread ON runs(thread_id)",
    "CREATE INDEX IF NOT EXISTS calls_run_status ON calls(run_id,status)",
    "CREATE INDEX IF NOT EXISTS calls_status ON calls(status)",
    "CREATE INDEX IF NOT EXISTS approvals_run ON approvals(run_id)",
    "CREATE INDEX IF NOT EXISTS agent_snapshots_run ON agent_snapshots(run_id)",
    "CREATE INDEX IF NOT EXISTS agent_attempts_run ON agent_attempts(run_id)",
    "CREATE INDEX IF NOT EXISTS child_invocations_parent_run_applied ON child_invocations(parent_run_id,applied)",
    "CREATE INDEX IF NOT EXISTS child_invocations_node_origin_applied ON child_invocations(parent_node_id,origin_kind,applied)",
    "CREATE INDEX IF NOT EXISTS threads_resource ON threads(json_extract(data,'$.resource_id'))",
    "CREATE TABLE schedules(id TEXT PRIMARY KEY,revision INTEGER NOT NULL CHECK(revision>0),status TEXT NOT NULL CHECK(status IN ('active','paused')),next_fire_s INTEGER,next_fire_ns INTEGER,last_fired_at TEXT,spec TEXT NOT NULL,created_at TEXT NOT NULL,updated_at TEXT NOT NULL)",
    "CREATE INDEX schedules_due ON schedules(status,next_fire_s,next_fire_ns)",
    "CREATE TABLE schedule_fires(schedule_id TEXT NOT NULL REFERENCES schedules(id),scheduled_for_s INTEGER NOT NULL,scheduled_for_ns INTEGER NOT NULL,task_id TEXT,outcome TEXT NOT NULL,created_at TEXT NOT NULL,PRIMARY KEY(schedule_id,scheduled_for_s,scheduled_for_ns))",
    "CREATE TABLE thread_inbox(id TEXT PRIMARY KEY,thread_id TEXT NOT NULL REFERENCES threads(id),seq INTEGER NOT NULL,request_id TEXT NOT NULL UNIQUE,status TEXT NOT NULL CHECK(status IN ('queued','dispatched','cancelled')),run_id TEXT,data TEXT NOT NULL,created_at TEXT NOT NULL,UNIQUE(thread_id,seq))",
    "CREATE INDEX thread_inbox_pending ON thread_inbox(thread_id,status,seq)",
    "CREATE TABLE observations(id TEXT PRIMARY KEY,scope_kind TEXT NOT NULL CHECK(scope_kind IN ('thread','resource')),scope_id TEXT NOT NULL,status TEXT NOT NULL CHECK(status IN ('active','superseded','pruned')),category TEXT NOT NULL,importance INTEGER NOT NULL DEFAULT 50,content TEXT NOT NULL,source_run_id TEXT,superseded_by TEXT,embedding BLOB,created_at TEXT NOT NULL,updated_at TEXT NOT NULL)",
    "CREATE INDEX observations_scope ON observations(scope_kind,scope_id,status,created_at)",
    "CREATE TABLE live_score_jobs(run_id TEXT NOT NULL REFERENCES runs(id),scorer_id TEXT NOT NULL,scorer_version TEXT NOT NULL,status TEXT NOT NULL CHECK(status IN ('queued','running','completed','not_scorable','failed','outcome_unknown','canceled')),judge_thread_id TEXT,judge_run_id TEXT,data TEXT NOT NULL,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,PRIMARY KEY(run_id,scorer_id,scorer_version))",
    "CREATE INDEX live_score_jobs_status ON live_score_jobs(status,created_at)",
    "CREATE TABLE run_budgets(root_run_id TEXT PRIMARY KEY REFERENCES runs(id),spec TEXT NOT NULL,model_dispatches INTEGER NOT NULL DEFAULT 0,tool_attempts INTEGER NOT NULL DEFAULT 0,child_runs INTEGER NOT NULL DEFAULT 0,total_tokens INTEGER NOT NULL DEFAULT 0,unknown_tokens INTEGER NOT NULL DEFAULT 0,updated_at TEXT NOT NULL)",
    "CREATE TABLE run_budget_members(run_id TEXT PRIMARY KEY REFERENCES runs(id),root_run_id TEXT NOT NULL REFERENCES run_budgets(root_run_id))",
    "CREATE TABLE tool_suspensions(id TEXT PRIMARY KEY,run_id TEXT NOT NULL REFERENCES runs(id),node_instance_id TEXT NOT NULL,call_id TEXT NOT NULL UNIQUE REFERENCES calls(id),prompt TEXT NOT NULL,resume_schema TEXT NOT NULL,suspend_data TEXT NOT NULL,status TEXT NOT NULL CHECK(status IN ('pending','resumed','cancelled')),resume_payload TEXT,created_at TEXT NOT NULL,resumed_at TEXT)",
    "CREATE INDEX tool_suspensions_run_status ON tool_suspensions(run_id,status)",
];

async fn migrate_v16(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin_with(crate::runtime::BEGIN_WRITE).await?;
    for ddl in V16_DDL {
        sqlx::query(*ddl).execute(&mut *tx).await?;
    }
    sqlx::query("PRAGMA user_version=16")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn validate_v16(pool: &SqlitePool) -> Result<()> {
    let mut conn = pool.acquire().await?;
    for (table, required) in [
        (
            "schedules",
            &[
                "id",
                "revision",
                "status",
                "next_fire_s",
                "next_fire_ns",
                "spec",
            ][..],
        ),
        (
            "schedule_fires",
            &["schedule_id", "scheduled_for_s", "scheduled_for_ns"][..],
        ),
        (
            "thread_inbox",
            &["id", "thread_id", "seq", "request_id", "status", "data"][..],
        ),
        (
            "observations",
            &["id", "scope_kind", "scope_id", "status", "content"][..],
        ),
        (
            "live_score_jobs",
            &["run_id", "scorer_id", "scorer_version", "status", "data"][..],
        ),
        (
            "run_budgets",
            &[
                "root_run_id",
                "spec",
                "model_dispatches",
                "tool_attempts",
                "child_runs",
            ][..],
        ),
        ("run_budget_members", &["run_id", "root_run_id"][..]),
        (
            "tool_suspensions",
            &["id", "run_id", "call_id", "status", "resume_schema"][..],
        ),
    ] {
        let columns: Vec<String> = sqlx::query_scalar("SELECT name FROM pragma_table_info(?)")
            .bind(table)
            .fetch_all(&mut *conn)
            .await?;
        if required
            .iter()
            .any(|name| !columns.iter().any(|column| column == name))
        {
            return Err(Error::Conflict(
                "database v16 extension structure is incomplete".into(),
            ));
        }
    }
    Ok(())
}

async fn migrate_v17(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query("ALTER TABLE run_contexts ADD COLUMN agent_selection TEXT")
        .execute(&mut *tx)
        .await?;
    sqlx::query("CREATE TABLE observation_jobs(run_id TEXT PRIMARY KEY REFERENCES runs(id),thread_id TEXT NOT NULL,status TEXT NOT NULL,data TEXT NOT NULL,created_at TEXT NOT NULL,updated_at TEXT NOT NULL)").execute(&mut *tx).await?;
    sqlx::query(
        "CREATE INDEX observation_jobs_status_updated ON observation_jobs(status,updated_at)",
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query("PRAGMA user_version=17")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn validate_v17(pool: &SqlitePool) -> Result<()> {
    let has_selection: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pragma_table_info('run_contexts') WHERE name='agent_selection'",
    )
    .fetch_one(pool)
    .await?;
    let columns: Vec<String> =
        sqlx::query_scalar("SELECT name FROM pragma_table_info('observation_jobs')")
            .fetch_all(pool)
            .await?;
    if has_selection != 1
        || [
            "run_id",
            "thread_id",
            "status",
            "data",
            "created_at",
            "updated_at",
        ]
        .iter()
        .any(|name| !columns.iter().any(|column| column == name))
    {
        return Err(Error::Conflict(
            "database v17 extension structure is incomplete".into(),
        ));
    }
    Ok(())
}

async fn migrate_v18(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin_with(crate::runtime::BEGIN_WRITE).await?;
    for ddl in crate::harness::background::BACKGROUND_DDL {
        sqlx::query(*ddl).execute(&mut *tx).await?;
    }
    sqlx::query("PRAGMA user_version=18")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn validate_v18(pool: &SqlitePool) -> Result<()> {
    let normalize = |sql: &str| {
        sql.chars()
            .filter(|character| !character.is_whitespace())
            .flat_map(char::to_lowercase)
            .collect::<String>()
    };
    // Compare the canonical definitions to preserve foreign keys, uniqueness and CHECK constraints.
    for (kind, name, expected) in [
        (
            "table",
            "background_tasks",
            crate::harness::background::BACKGROUND_DDL[0],
        ),
        (
            "index",
            "background_parent",
            crate::harness::background::BACKGROUND_DDL[1],
        ),
        (
            "index",
            "background_pending",
            crate::harness::background::BACKGROUND_DDL[2],
        ),
    ] {
        let actual: Option<String> =
            sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE type=? AND name=?")
                .bind(kind)
                .bind(name)
                .fetch_optional(pool)
                .await?;
        if actual.is_none_or(|sql| normalize(&sql) != normalize(expected)) {
            return Err(Error::Conflict(
                "database v18 background task structure is incomplete, cannot recover safely"
                    .into(),
            ));
        }
    }
    let violation: Option<i64> =
        sqlx::query_scalar("SELECT 1 FROM pragma_foreign_key_check('background_tasks') LIMIT 1")
            .fetch_optional(pool)
            .await?;
    if violation.is_some() {
        return Err(Error::Conflict(
            "database v18 background task references are invalid, cannot recover safely".into(),
        ));
    }
    Ok(())
}

async fn migrate_v19(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin_with(crate::runtime::BEGIN_WRITE).await?;
    for ddl in crate::code_mode::CODE_MODE_V19_DDL {
        sqlx::query(*ddl).execute(&mut *tx).await?;
    }
    sqlx::query("PRAGMA user_version=19")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn validate_v19(pool: &SqlitePool) -> Result<()> {
    let normalize = |sql: &str| {
        sql.chars()
            .filter(|character| !character.is_whitespace())
            .flat_map(char::to_lowercase)
            .collect::<String>()
    };
    for (kind, name, expected) in [
        (
            "table",
            "code_mode_calls",
            crate::code_mode::CODE_MODE_V19_DDL[0],
        ),
        (
            "index",
            "code_mode_calls_run",
            crate::code_mode::CODE_MODE_V19_DDL[1],
        ),
    ] {
        let actual: Option<String> =
            sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE type=? AND name=?")
                .bind(kind)
                .bind(name)
                .fetch_optional(pool)
                .await?;
        if actual.is_none_or(|sql| normalize(&sql) != normalize(expected)) {
            return Err(Error::Conflict(
                "database v19 code mode structure is incomplete, cannot recover safely".into(),
            ));
        }
    }
    let violation: Option<i64> =
        sqlx::query_scalar("SELECT 1 FROM pragma_foreign_key_check('code_mode_calls') LIMIT 1")
            .fetch_optional(pool)
            .await?;
    if violation.is_some() {
        return Err(Error::Conflict(
            "database v19 code mode references are invalid, cannot recover safely".into(),
        ));
    }
    Ok(())
}

async fn migrate_v20(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin_with(crate::runtime::BEGIN_WRITE).await?;
    sqlx::query("ALTER TABLE code_mode_calls RENAME TO code_mode_calls_v19")
        .execute(&mut *tx)
        .await?;
    sqlx::query("DROP INDEX code_mode_calls_run")
        .execute(&mut *tx)
        .await?;
    for ddl in crate::code_mode::CODE_MODE_V20_DDL {
        sqlx::query(*ddl).execute(&mut *tx).await?;
    }
    sqlx::query("INSERT INTO code_mode_calls(id,run_id,outer_call_id,ordinal,tool_id,version,input,status,output,error,created_at,updated_at) SELECT id,run_id,outer_call_id,ordinal,tool_id,version,input,status,output,error,created_at,updated_at FROM code_mode_calls_v19")
        .execute(&mut *tx)
        .await?;
    sqlx::query("DROP TABLE code_mode_calls_v19")
        .execute(&mut *tx)
        .await?;
    sqlx::query("PRAGMA user_version=20")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn validate_v20(pool: &SqlitePool) -> Result<()> {
    let normalize = |sql: &str| {
        sql.chars()
            .filter(|character| !character.is_whitespace())
            .flat_map(char::to_lowercase)
            .collect::<String>()
    };
    for (kind, name, expected) in [
        (
            "table",
            "code_mode_calls",
            crate::code_mode::CODE_MODE_V20_DDL[0],
        ),
        (
            "index",
            "code_mode_calls_run",
            crate::code_mode::CODE_MODE_V20_DDL[1],
        ),
        (
            "table",
            "code_mode_executions",
            crate::code_mode::CODE_MODE_V20_DDL[2],
        ),
    ] {
        let actual: Option<String> =
            sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE type=? AND name=?")
                .bind(kind)
                .bind(name)
                .fetch_optional(pool)
                .await?;
        if actual.is_none_or(|sql| normalize(&sql) != normalize(expected)) {
            return Err(Error::Conflict(
                "database v20 code mode structure is incomplete, cannot recover safely".into(),
            ));
        }
    }
    for table in ["code_mode_calls", "code_mode_executions"] {
        let violation: Option<i64> =
            sqlx::query_scalar("SELECT 1 FROM pragma_foreign_key_check(?) LIMIT 1")
                .bind(table)
                .fetch_optional(pool)
                .await?;
        if violation.is_some() {
            return Err(Error::Conflict(
                "database v20 code mode references are invalid, cannot recover safely".into(),
            ));
        }
    }
    Ok(())
}

async fn migrate_v21(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin_with(crate::runtime::BEGIN_WRITE).await?;
    for ddl in crate::code_mode::CODE_MODE_V21_DDL {
        sqlx::query(*ddl).execute(&mut *tx).await?;
    }
    sqlx::query("PRAGMA user_version=21")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn validate_v21(pool: &SqlitePool) -> Result<()> {
    let normalize = |sql: &str| {
        sql.chars()
            .filter(|character| !character.is_whitespace())
            .flat_map(char::to_lowercase)
            .collect::<String>()
    };
    let actual: Option<String> = sqlx::query_scalar(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='code_mode_resolutions'",
    )
    .fetch_optional(pool)
    .await?;
    if actual.is_none_or(|sql| normalize(&sql) != normalize(crate::code_mode::CODE_MODE_V21_DDL[0]))
    {
        return Err(Error::Conflict(
            "database v21 code mode structure is incomplete, cannot recover safely".into(),
        ));
    }
    let violation: Option<i64> = sqlx::query_scalar(
        "SELECT 1 FROM pragma_foreign_key_check('code_mode_resolutions') LIMIT 1",
    )
    .fetch_optional(pool)
    .await?;
    if violation.is_some() {
        return Err(Error::Conflict(
            "database v21 code mode references are invalid, cannot recover safely".into(),
        ));
    }
    Ok(())
}

/// Background thread jobs (conversation compaction, titles): one row per request, independent of
/// any run.
pub(crate) const THREAD_JOBS_V22_DDL: [&str; 2] = [
    "CREATE TABLE thread_jobs(id TEXT PRIMARY KEY,thread_id TEXT NOT NULL,kind TEXT NOT NULL,status TEXT NOT NULL,data TEXT NOT NULL,created_at TEXT NOT NULL,updated_at TEXT NOT NULL)",
    "CREATE INDEX thread_jobs_queue ON thread_jobs(kind,status,thread_id)",
];

async fn migrate_v22(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin_with(crate::runtime::BEGIN_WRITE).await?;
    for ddl in THREAD_JOBS_V22_DDL {
        sqlx::query(ddl).execute(&mut *tx).await?;
    }
    sqlx::query("PRAGMA user_version=22")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

/// Whether the database has the table `name` exactly as `ddl` creates it.
async fn has_table(pool: &SqlitePool, name: &str, ddl: &str) -> Result<bool> {
    let normalize = |sql: &str| {
        sql.chars()
            .filter(|character| !character.is_whitespace())
            .flat_map(char::to_lowercase)
            .collect::<String>()
    };
    let actual: Option<String> =
        sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE type='table' AND name=?")
            .bind(name)
            .fetch_optional(pool)
            .await?;
    Ok(actual.is_some_and(|sql| normalize(&sql) == normalize(ddl)))
}

async fn validate_v22(pool: &SqlitePool) -> Result<()> {
    if !has_table(pool, "thread_jobs", THREAD_JOBS_V22_DDL[0]).await? {
        return Err(Error::Conflict(
            "database v22 thread job structure is incomplete, cannot recover safely".into(),
        ));
    }
    Ok(())
}

async fn validate_v25(pool: &SqlitePool) -> Result<()> {
    let ddl = crate::agent::checkpoint::AGENT_MESSAGES_V25_DDL;
    let index: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='runs_open' AND sql=?",
    )
    .bind(crate::runtime::OPEN_RUNS_V25_DDL)
    .fetch_one(pool)
    .await?;
    if index != 1 || !has_table(pool, "agent_messages", ddl).await? {
        return Err(Error::Conflict(
            "database v25 structure is incomplete, cannot recover safely".into(),
        ));
    }
    Ok(())
}

/// Messages of an agent run become rows. Runs that are under way are converted when they go on,
/// because their snapshots keep the older format until then.
async fn migrate_v25(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin_with(crate::runtime::BEGIN_WRITE).await?;
    for ddl in [
        crate::agent::checkpoint::AGENT_MESSAGES_V25_DDL,
        // A start looks for the runs to go on with. Without this it would read all there ever were.
        crate::runtime::OPEN_RUNS_V25_DDL,
    ] {
        sqlx::query(ddl).execute(&mut *tx).await?;
    }
    sqlx::query("PRAGMA user_version=25")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn validate_v24(pool: &SqlitePool) -> Result<()> {
    let [threads, _, deliveries, _] = crate::channels::CHANNELS_V24_DDL;
    if !has_table(pool, "channel_threads", threads).await?
        || !has_table(pool, "channel_deliveries", deliveries).await?
    {
        return Err(Error::Conflict(
            "database v24 channel structure is incomplete, cannot recover safely".into(),
        ));
    }
    Ok(())
}

async fn migrate_v24(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin_with(crate::runtime::BEGIN_WRITE).await?;
    for ddl in crate::channels::CHANNELS_V24_DDL {
        sqlx::query(ddl).execute(&mut *tx).await?;
    }
    sqlx::query("PRAGMA user_version=24")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn validate_v23(pool: &SqlitePool) -> Result<()> {
    let ddl = crate::agent::response_cache::RESPONSE_CACHE_V23_DDL[0];
    if !has_table(pool, "model_replies", ddl).await? {
        return Err(Error::Conflict(
            "database v23 response cache structure is incomplete, cannot recover safely".into(),
        ));
    }
    Ok(())
}

/// Embeddings were JSON text; they are now the 32-bit floats that the vector extension works with.
/// Also adds the response cache.
async fn migrate_v23(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin_with(crate::runtime::BEGIN_WRITE).await?;
    for ddl in crate::agent::response_cache::RESPONSE_CACHE_V23_DDL {
        sqlx::query(ddl).execute(&mut *tx).await?;
    }
    for sql in [
        "UPDATE message_embeddings SET embedding=vec_f32(embedding) WHERE typeof(embedding)='text'",
        "UPDATE retrieval_chunks SET embedding=vec_f32(embedding) WHERE typeof(embedding)='text'",
        "PRAGMA user_version=23",
    ] {
        sqlx::query(sql).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
mod status_tests {
    use super::*;

    async fn status_pool() -> SqlitePool {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        for ddl in [
            "CREATE TABLE runs(id TEXT PRIMARY KEY,data TEXT)",
            "CREATE TABLE node_instances(id TEXT PRIMARY KEY,run_id TEXT,status TEXT)",
            "CREATE TABLE waits(node_instance_id TEXT,run_id TEXT,status TEXT,condition TEXT)",
            "CREATE TABLE events(run_id TEXT,seq INTEGER,data TEXT)",
            "CREATE TABLE run_controls(stop_kind TEXT)",
        ] {
            sqlx::query(ddl).execute(&pool).await.unwrap();
        }
        pool
    }

    #[tokio::test]
    async fn status_migration_preserves_arbitrary_legacy_error_codes() {
        for code in [
            "",
            "future_host_code",
            " Provider_Error ",
            "host/error\n",
            "execution_error",
        ] {
            let pool = status_pool().await;
            let error = json!({"code":code,"message":"preserve historical error"});
            sqlx::query("INSERT INTO runs VALUES('run',?)")
                .bind(
                    json!({"status":"completed","pending_approvals":[],"error":error}).to_string(),
                )
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO events VALUES('run',1,?)")
                .bind(json!({"type":"ruza-run-status","payload":{"status":"completed","error":error}}).to_string())
                .execute(&pool).await.unwrap();
            migrate_v9(&pool).await.unwrap();
            let run: String = sqlx::query_scalar("SELECT data FROM runs")
                .fetch_one(&pool)
                .await
                .unwrap();
            let event: String = sqlx::query_scalar("SELECT data FROM events")
                .fetch_one(&pool)
                .await
                .unwrap();
            let run: Value = serde_json::from_str(&run).unwrap();
            let event: Value = serde_json::from_str(&event).unwrap();
            for stored in [&run["error"], &event["payload"]["error"]] {
                assert_eq!(*stored, error);
                let decoded: crate::ErrorBody = serde_json::from_value(stored.clone()).unwrap();
                assert_eq!(decoded.code.as_str(), code);
                assert_eq!(serde_json::to_value(decoded).unwrap(), error);
            }
        }
    }

    #[tokio::test]
    async fn v9_rejects_unknown_snapshot_status_before_commit() {
        for invalid_node in [false, true] {
            let pool = status_pool().await;
            sqlx::query("PRAGMA user_version=8")
                .execute(&pool)
                .await
                .unwrap();
            let original = json!({"status":if invalid_node {"queued"} else {"future_status"},"pending_approvals":[]}).to_string();
            sqlx::query("INSERT INTO runs VALUES('run',?)")
                .bind(&original)
                .execute(&pool)
                .await
                .unwrap();
            let node_status = json!(if invalid_node {
                "future_status"
            } else {
                "completed"
            })
            .to_string();
            sqlx::query("INSERT INTO node_instances VALUES('node','run',?)")
                .bind(&node_status)
                .execute(&pool)
                .await
                .unwrap();
            assert!(matches!(migrate_v9(&pool).await, Err(Error::Conflict(_))));
            assert_eq!(
                sqlx::query_scalar::<_, i64>("PRAGMA user_version")
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
                8
            );
            assert_eq!(
                sqlx::query_scalar::<_, String>("SELECT data FROM runs")
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
                original
            );
            assert_eq!(
                sqlx::query_scalar::<_, String>("SELECT status FROM node_instances")
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
                node_status
            );
        }
    }

    #[tokio::test]
    async fn v9_classifies_only_suspended_timer_snapshots() {
        let pool = status_pool().await;
        for (id, status, expected, input, approval) in [
            ("queued", "queued", "waiting", false, false),
            ("done", "completed", "success", false, false),
            ("cancel", "cancelled", "canceled", false, false),
            ("timer", "suspended", "waiting", false, false),
            ("legacy_timer", "waiting_approval", "waiting", false, false),
            ("mixed", "suspended", "suspended", true, false),
            ("approval", "waiting_approval", "suspended", false, true),
            (
                "unknown",
                "outcome_unknown",
                "outcome_unknown",
                false,
                false,
            ),
            ("running", "running", "running", false, false),
        ] {
            let run = json!({"status":status,"pending_approvals":if approval {json!([{"id":"a","status":"pending"}])} else {json!([])},"output":{"status":"completed"}});
            sqlx::query("INSERT INTO runs VALUES(?,?)")
                .bind(id)
                .bind(run.to_string())
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO node_instances VALUES(?,?,?)")
                .bind(id)
                .bind(id)
                .bind(json!(status).to_string())
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO waits VALUES(?,?,?,?)")
                .bind(id)
                .bind(id)
                .bind("\"pending\"")
                .bind(json!({"kind":"timer"}).to_string())
                .execute(&pool)
                .await
                .unwrap();
            if input {
                sqlx::query("INSERT INTO waits VALUES(?,?,?,?)")
                    .bind(format!("{id}-input"))
                    .bind(id)
                    .bind("\"pending\"")
                    .bind(json!({"kind":"input"}).to_string())
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            // Each run's expected values live in unrelated events, so verification does not recursively modify them.
            sqlx::query("INSERT INTO events VALUES(?,1,?)")
                .bind(id)
                .bind(
                    json!({"type":"custom","payload":{"expected":expected,"status":"completed"}})
                        .to_string(),
                )
                .execute(&pool)
                .await
                .unwrap();
        }
        migrate_v9(&pool).await.unwrap();
        let rows: Vec<(String, String, String)> =
            sqlx::query_as("SELECT r.id,r.data,e.data FROM runs r JOIN events e ON r.id=e.run_id")
                .fetch_all(&pool)
                .await
                .unwrap();
        for (id, run, event) in rows {
            let run: Value = serde_json::from_str(&run).unwrap();
            let event: Value = serde_json::from_str(&event).unwrap();
            assert_eq!(run["status"], event["payload"]["expected"], "{id}");
            assert_eq!(run["output"]["status"], "completed");
            assert_eq!(event["payload"]["status"], "completed");
            let node: String = sqlx::query_scalar("SELECT status FROM node_instances WHERE id=?")
                .bind(&id)
                .fetch_one(&pool)
                .await
                .unwrap();
            let node: Value = serde_json::from_str(&node).unwrap();
            if id == "mixed" || id == "approval" {
                // Nodes decide only by their own Wait; sibling approvals do not change the Timer.
                assert_eq!(node, "waiting");
            } else {
                assert_eq!(node, run["status"], "{id}");
            }
        }
        let pending: i64 =
            sqlx::query_scalar("SELECT count(*) FROM waits WHERE status='\"pending\"'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(pending, 10);
    }
}
