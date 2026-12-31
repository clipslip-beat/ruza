//! Durable background workflow ownership and atomic result delivery.
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{Row, SqliteConnection};

use crate::{Error, Result, RunStatus, StartRun};

pub(crate) const BACKGROUND_DDL: &[&str] = &[
    "CREATE TABLE background_tasks(task_id TEXT PRIMARY KEY REFERENCES tasks(id),parent_run_id TEXT NOT NULL REFERENCES runs(id),parent_call_id TEXT NOT NULL UNIQUE REFERENCES calls(id),parent_thread_id TEXT NOT NULL REFERENCES threads(id),completion_request TEXT NOT NULL,target_snapshot TEXT NOT NULL,cancel_requested INTEGER NOT NULL DEFAULT 0 CHECK(cancel_requested IN (0,1)),inbox_id TEXT UNIQUE REFERENCES thread_inbox(id),created_at TEXT NOT NULL)",
    "CREATE INDEX background_parent ON background_tasks(parent_run_id)",
    "CREATE INDEX background_pending ON background_tasks(created_at,task_id) WHERE inbox_id IS NULL",
];

/// Remote identity projected only for an internally registered background Agent carrier.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct BackgroundRemoteChildRecord {
    /// Local invocation identity, queryable through the carrier run's existing children endpoint.
    pub invocation_id: String,
    /// Remote run identity from an observable, verified acceptance receipt.
    pub run_id: Option<crate::RunId>,
    pub status: Option<RunStatus>,
    pub history_lost: bool,
}

impl From<&crate::delegation::ChildInvocation> for BackgroundRemoteChildRecord {
    fn from(child: &crate::delegation::ChildInvocation) -> Self {
        Self {
            invocation_id: child.id.clone(),
            run_id: child
                .snapshot
                .as_ref()
                .filter(|_| child.observable && !child.history_lost)
                .and_then(|s| s.receipt.as_ref())
                .map(|r| r.child_run_id.clone()),
            status: child.snapshot.as_ref().and_then(|s| {
                if child.history_lost || !child.observable {
                    None
                } else if s.canceled_before_acceptance {
                    Some(RunStatus::Canceled)
                } else {
                    s.status.clone()
                }
            }),
            history_lost: child.history_lost,
        }
    }
}

// The carrier is already terminal. A never-submitted child has only a local result;
// a potentially submitted child requires an observable, known remote outcome.
fn has_known_remote_outcome(child: &crate::delegation::ChildInvocation) -> bool {
    !child.history_lost
        && (!child.may_have_submitted
            || (child.observable
                && child.snapshot.as_ref().is_some_and(|snapshot| {
                    snapshot.canceled_before_acceptance
                        || snapshot
                            .status
                            .as_ref()
                            .is_some_and(crate::delegation::terminal)
                })))
}

/// Persistent launch identity and the current child/delivery state.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct BackgroundTaskRecord {
    pub task: super::TaskRecord,
    pub parent_run_id: crate::RunId,
    pub parent_call_id: crate::CallId,
    pub parent_thread_id: crate::ThreadId,
    pub child_status: Option<RunStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_child: Option<BackgroundRemoteChildRecord>,
    pub inbox_id: Option<String>,
    pub continuation_run_id: Option<crate::RunId>,
    pub continuation_status: Option<RunStatus>,
    pub inbox_status: Option<super::ThreadInboxStatus>,
    pub cancel_requested: bool,
    pub created_at: String,
}

const RECORD_SELECT: &str = "SELECT (SELECT ci.data FROM child_invocations ci WHERE ci.parent_run_id=t.run_id LIMIT 1) AS remote_child_data,t.*,b.parent_run_id,b.parent_call_id,b.parent_thread_id,b.inbox_id,b.cancel_requested,b.created_at AS background_created_at,json_extract(r.data,'$.status') AS child_status,i.run_id AS continuation_run_id,i.status AS inbox_status,json_extract(c.data,'$.status') AS continuation_status FROM background_tasks b JOIN tasks t ON t.id=b.task_id LEFT JOIN runs r ON r.id=t.run_id LEFT JOIN thread_inbox i ON i.id=b.inbox_id LEFT JOIN runs c ON c.id=i.run_id";

fn record_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<BackgroundTaskRecord> {
    let status = |name| -> Result<Option<RunStatus>> {
        row.get::<Option<String>, _>(name)
            .map(|s| serde_json::from_value(Value::String(s)).map_err(Error::from))
            .transpose()
    };
    let inbox_status = row
        .get::<Option<String>, _>("inbox_status")
        .map(|s| serde_json::from_value(Value::String(s)))
        .transpose()?;
    let task = super::from_row(row)?;
    let remote_child = if crate::registry::is_background_agent_workflow(&task.spec.target.id) {
        row.get::<Option<String>, _>("remote_child_data")
            .map(|raw| crate::runtime::decode::<crate::delegation::ChildInvocation>(&raw))
            .transpose()?
            .as_ref()
            .map(BackgroundRemoteChildRecord::from)
    } else {
        None
    };
    Ok(BackgroundTaskRecord {
        task,
        remote_child,
        parent_run_id: row.get("parent_run_id"),
        parent_call_id: row.get("parent_call_id"),
        parent_thread_id: row.get("parent_thread_id"),
        child_status: status("child_status")?,
        inbox_id: row.get("inbox_id"),
        continuation_run_id: row.get("continuation_run_id"),
        continuation_status: status("continuation_status")?,
        inbox_status,
        cancel_requested: row.get("cancel_requested"),
        created_at: row.get("background_created_at"),
    })
}

pub(crate) async fn cancel_parent_in_tx(
    db: &mut SqliteConnection,
    parent_run_id: &crate::RunId,
) -> Result<()> {
    sqlx::query("UPDATE thread_inbox SET status='cancelled' WHERE status='queued' AND id IN (SELECT inbox_id FROM background_tasks WHERE parent_run_id=?)")
        .bind(parent_run_id).execute(&mut *db).await?;
    sqlx::query(
        "UPDATE background_tasks SET cancel_requested=1 WHERE parent_run_id=? AND (inbox_id IS NULL OR inbox_id IN (SELECT id FROM thread_inbox WHERE status='cancelled'))",
    )
    .bind(parent_run_id)
    .execute(&mut *db)
    .await?;
    sqlx::query("UPDATE tasks SET enqueue_state='cancelled',error=NULL WHERE run_id IS NULL AND id IN (SELECT task_id FROM background_tasks WHERE parent_run_id=? AND cancel_requested=1)")
        .bind(parent_run_id).execute(&mut *db).await?;
    Ok(())
}

pub(crate) fn ensure_request_unreserved(request_id: &str) -> Result<()> {
    if request_id.starts_with("background-result:") || request_id.starts_with("background:") {
        return Err(Error::Conflict(
            "request_id uses a reserved background namespace".into(),
        ));
    }
    if request_id.starts_with(crate::channels::REQUEST_PREFIX) {
        return Err(Error::Conflict(
            "request_id uses a reserved channel namespace".into(),
        ));
    }
    Ok(())
}

#[cfg(feature = "test-hooks")]
pub(crate) async fn test_barrier(stage: &str) -> Result<()> {
    let Some(dir) = std::env::var_os("RUZA_TEST_BACKGROUND_BARRIER") else {
        return Ok(());
    };
    if std::env::var("RUZA_TEST_BACKGROUND_STAGE").as_deref() != Ok(stage) {
        return Ok(());
    }
    let dir = std::path::PathBuf::from(dir);
    std::fs::write(dir.join("background-ready"), stage)?;
    while !dir.join("background-release").exists() {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    Ok(())
}

impl crate::Runtime {
    /// Records the launch inside the transaction completing the originating tool call.
    pub(crate) async fn enqueue_background_workflow_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        parent: &crate::Run,
        call_id: &crate::CallId,
        target: &crate::DefinitionRef,
        target_snapshot: &Value,
        input: &Value,
    ) -> Result<String> {
        if let Some(id) =
            sqlx::query_scalar("SELECT task_id FROM background_tasks WHERE parent_call_id=?")
                .bind(call_id)
                .fetch_optional(&mut **tx)
                .await?
        {
            return Ok(id);
        }
        if parent.target.kind != crate::TargetKind::Agent
            || target.kind != crate::DefinitionKind::Workflow
        {
            return Err(Error::Invalid(
                "background workflows require an agent parent".into(),
            ));
        }
        let original: String = sqlx::query_scalar("SELECT request FROM runs WHERE id=?")
            .bind(&parent.id)
            .fetch_one(&mut **tx)
            .await?;
        let mut completion: StartRun = crate::runtime::decode(&original)?;
        let delegated: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM inbound_invocations WHERE run_id=?)")
                .bind(&parent.id)
                .fetch_one(&mut **tx)
                .await?;
        completion.request_id = format!("background-result:{call_id}");
        completion.target = parent.target.clone();
        completion.input = Value::Null;
        let restricted: i64 = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM agent_previews WHERE thread_id=? UNION ALL SELECT 1 FROM judge_reservations WHERE thread_id=? UNION ALL SELECT 1 FROM threads WHERE id=? AND json_extract(data,'$.resource_id') GLOB 'obsjob:*')")
            .bind(&parent.thread_id).bind(&parent.thread_id).bind(&parent.thread_id).fetch_one(&mut **tx).await?;
        if restricted != 0 || delegated {
            return Err(Error::KnownToolFailure {
                code: crate::ErrorCode::Invalid,
                message: "background launch requires a regular agent thread".into(),
                retryable: false,
            });
        }
        let collision: i64 = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM runs WHERE request_id=? UNION ALL SELECT 1 FROM tasks WHERE request_id=? UNION ALL SELECT 1 FROM thread_inbox WHERE request_id=? UNION ALL SELECT 1 FROM judge_reservations WHERE request_id=?)")
            .bind(&completion.request_id).bind(&completion.request_id).bind(&completion.request_id).bind(&completion.request_id).fetch_one(&mut **tx).await?;
        if collision != 0 {
            return Err(Error::KnownToolFailure {
                code: crate::ErrorCode::Conflict,
                message: "background completion request is already reserved".into(),
                retryable: false,
            });
        }
        let spec = super::TaskSpec::new(
            format!("background:{call_id}"),
            target.clone(),
            input.clone(),
            chrono::Utc::now(),
        );
        let task = super::enqueue_in_tx(tx, &spec).await?;
        sqlx::query("INSERT INTO background_tasks(task_id,parent_run_id,parent_call_id,parent_thread_id,completion_request,target_snapshot,created_at) VALUES(?,?,?,?,?,?,?)")
            .bind(&task.id).bind(&parent.id).bind(call_id).bind(&parent.thread_id)
            .bind(crate::runtime::encode(&completion)?).bind(crate::runtime::encode(target_snapshot)?)
            .bind(crate::runtime::now()).execute(&mut **tx).await?;
        self.inner
            .has_tasks
            .store(true, std::sync::atomic::Ordering::Release);
        self.inner
            .has_background
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(task.id)
    }

    pub async fn get_background_task(&self, task_id: &str) -> Result<BackgroundTaskRecord> {
        let query = format!("{RECORD_SELECT} WHERE b.task_id=?");
        let row = sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(task_id)
            .fetch_optional(&self.inner.pool)
            .await?
            .ok_or_else(|| Error::NotFound("background task does not exist".into()))?;
        record_from_row(&row)
    }

    pub async fn list_background_tasks(
        &self,
        parent_run_id: Option<&crate::RunId>,
    ) -> Result<Vec<BackgroundTaskRecord>> {
        let rows = if let Some(parent) = parent_run_id {
            let query =
                format!("{RECORD_SELECT} WHERE b.parent_run_id=? ORDER BY b.created_at,b.task_id");
            sqlx::query(sqlx::AssertSqlSafe(query))
                .bind(parent)
                .fetch_all(&self.inner.pool)
                .await?
        } else {
            let query = format!("{RECORD_SELECT} ORDER BY b.created_at,b.task_id");
            sqlx::query(sqlx::AssertSqlSafe(query))
                .fetch_all(&self.inner.pool)
                .await?
        };
        rows.iter().map(record_from_row).collect()
    }

    /// Processes only registered work with a known final result. Unknown outcomes stay untouched.
    pub(crate) async fn process_background_results(&self) -> Result<usize> {
        let cancel: Vec<crate::RunId> = sqlx::query_scalar("SELECT t.run_id FROM background_tasks b JOIN tasks t ON t.id=b.task_id JOIN runs r ON r.id=t.run_id WHERE b.cancel_requested=1 AND b.inbox_id IS NULL AND json_extract(r.data,'$.status') IN ('waiting','running','suspended') LIMIT 64")
            .fetch_all(&self.inner.pool).await?;
        for run in cancel {
            let _ = Box::pin(self.cancel(&run)).await;
        }
        let ids: Vec<String> = sqlx::query_scalar("SELECT b.task_id FROM background_tasks b JOIN tasks t ON t.id=b.task_id LEFT JOIN runs r ON r.id=t.run_id WHERE b.inbox_id IS NULL AND (json_extract(r.data,'$.status') IN ('success','failed','canceled','tripwire') OR (t.run_id IS NULL AND t.enqueue_state='cancelled')) ORDER BY b.created_at,b.task_id LIMIT 64")
            .fetch_all(&self.inner.pool).await?;
        let mut delivered = 0;
        for id in &ids {
            #[cfg(feature = "test-hooks")]
            test_barrier("result_before").await?;
            match self.deliver_background_result(id).await {
                Ok(true) => delivered += 1,
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(task_id = %id, error = %error, "background delivery deferred")
                }
            }
        }
        Ok(delivered)
    }

    async fn deliver_background_result(&self, task_id: &str) -> Result<bool> {
        let mut tx = self.write_tx().await?;
        let row =
            sqlx::query("SELECT * FROM background_tasks WHERE task_id=? AND inbox_id IS NULL")
                .bind(task_id)
                .fetch_optional(tx.db())
                .await?;
        let Some(row) = row else {
            return Ok(false);
        };
        let task = super::get(tx.db(), task_id)
            .await?
            .ok_or_else(|| Error::Internal("background task missing".into()))?;
        let result = if let Some(run_id) = &task.run_id {
            let run = tx.get_run(run_id).await?;
            if !crate::delegation::terminal(&run.status) {
                return Ok(false);
            }
            let mut result = json!({"type":"background_result","task_id":task_id,"run_id":run.id,"status":run.status,"output":run.output,"error":run.error});
            if crate::registry::is_background_agent_workflow(&task.spec.target.id) {
                let child_id: Option<String> =
                    sqlx::query_scalar("SELECT id FROM child_invocations WHERE parent_run_id=?")
                        .bind(run_id)
                        .fetch_optional(tx.db())
                        .await?;
                if let Some(child_id) = child_id {
                    let child = crate::delegation::store::child(tx.db(), &child_id).await?;
                    result["remote_child"] =
                        serde_json::to_value(BackgroundRemoteChildRecord::from(&child))?;
                    if !has_known_remote_outcome(&child) {
                        return Ok(false);
                    }
                    if let Some(snapshot) = &child.snapshot {
                        result["output"] = json!(snapshot.output);
                        if snapshot.error.is_some() {
                            result["error"] = json!(snapshot.error);
                        }
                    }
                }
            }
            result
        } else {
            if !matches!(task.enqueue_state, Some(super::EnqueueState::Cancelled)) {
                return Ok(false);
            }
            json!({"type":"background_result","task_id":task_id,"run_id":null,"status":task.enqueue_state,"output":null,"error":task.error})
        };
        let mut completion: StartRun = crate::runtime::decode(row.get("completion_request"))?;
        let mut result = result;
        result["parent_run_id"] = json!(row.get::<String, _>("parent_run_id"));
        result["parent_call_id"] = json!(row.get::<String, _>("parent_call_id"));
        let mut input = Value::String(crate::runtime::encode(&result)?);
        if crate::runtime::validate_agent_input(&input).is_err() {
            // Preserve the known outcome; the complete payload remains on the child run.
            result["output"] = Value::Null;
            result["output_omitted"] = json!(true);
            result["omission_reason"] = json!("agent_input_limit");
            if !result["error"].is_null() {
                result["error"] = Value::Null;
                result["error_omitted"] = json!(true);
            }
            input = Value::String(crate::runtime::encode(&result)?);
            crate::runtime::validate_agent_input(&input)?;
        }
        completion.input = input;
        let completion_data = crate::runtime::encode(&completion)?;
        let seq: i64 =
            sqlx::query_scalar("SELECT COALESCE(MAX(seq),0)+1 FROM thread_inbox WHERE thread_id=?")
                .bind(&completion.thread_id)
                .fetch_one(tx.db())
                .await?;
        let id = format!("inb_{}", uuid::Uuid::now_v7().simple());
        // Canceled parents never receive a new continuation, but the result remains auditable.
        let status = if row.get::<bool, _>("cancel_requested") {
            "cancelled"
        } else {
            "queued"
        };
        sqlx::query("INSERT INTO thread_inbox(id,thread_id,seq,request_id,status,data,created_at) VALUES(?,?,?,?,?,?,?)")
            .bind(&id).bind(&completion.thread_id).bind(seq).bind(&completion.request_id).bind(status)
            .bind(&completion_data).bind(crate::runtime::now()).execute(tx.db()).await?;
        sqlx::query("UPDATE background_tasks SET inbox_id=?,completion_request=? WHERE task_id=? AND inbox_id IS NULL")
            .bind(&id).bind(&completion_data).bind(task_id).execute(tx.db()).await?;
        self.inner
            .has_inbox
            .store(true, std::sync::atomic::Ordering::Release);
        tx.mark_scheduler_dirty();
        tx.commit().await?;
        #[cfg(feature = "test-hooks")]
        test_barrier("delivery_after").await?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn external_producers_cannot_claim_background_request_ids() {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = crate::Registry::new();
        registry
            .register_agent(crate::AgentDefinition::new(
                "agent",
                "1",
                crate::AgentModel::Scripted {
                    turns: vec![crate::ScriptedTurn::text("done")],
                },
            ))
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("reserved.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        for id in ["background:call", "background-result:call"] {
            let request = StartRun::new(
                id,
                &thread.id,
                crate::Target::new(crate::TargetKind::Agent, "agent"),
                json!("forged"),
            );
            assert!(matches!(
                runtime.enqueue_thread_message(request).await,
                Err(Error::Conflict(_))
            ));
            let spec = super::super::TaskSpec::new(
                id,
                crate::DefinitionRef {
                    kind: crate::DefinitionKind::Agent,
                    id: "agent".into(),
                    version: "1".into(),
                },
                json!("forged"),
                chrono::Utc::now(),
            );
            assert!(matches!(
                runtime.enqueue_task(spec).await,
                Err(Error::Conflict(_))
            ));
        }
        assert!(runtime.list_tasks().await.unwrap().is_empty());
        assert!(
            runtime
                .list_thread_inbox(&thread.id)
                .await
                .unwrap()
                .is_empty()
        );
        runtime
            .shutdown(std::time::Duration::from_secs(1))
            .await
            .unwrap();
    }
    #[tokio::test]
    async fn concurrent_and_late_result_callbacks_deliver_once() {
        result_callbacks(None).await;
    }

    #[tokio::test]
    async fn seventy_kib_result_is_delivered_in_full() {
        result_callbacks(Some(70 * 1024)).await;
    }

    #[tokio::test]
    async fn oversized_result_preserves_status_and_child_lookup() {
        result_callbacks(Some(4 * 1024 * 1024 + 1)).await;
    }

    async fn result_callbacks(output_bytes: Option<usize>) {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let effects = Arc::new(AtomicUsize::new(0));
        let mut registry = crate::Registry::new();
        registry
            .register_tool::<Value, Value, _>("noop", "1", false, |_, input| Ok(input))
            .unwrap();
        let counter = effects.clone();
        registry
            .register_tool::<Value, Value, _>("effect", "1", false, move |_, input| {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(input)
            })
            .unwrap();
        registry
            .register_workflow(crate::Workflow::new(
                "flow",
                "1",
                crate::WorkflowNode::tool("work", "effect"),
            ))
            .unwrap();
        registry
            .register_agent(
                crate::AgentDefinition::new(
                    "parent",
                    "1",
                    crate::AgentModel::Scripted {
                        turns: vec![
                            crate::ScriptedTurn::tool_call("noop-call", "noop", json!({})),
                            crate::ScriptedTurn::text("done"),
                        ],
                    },
                )
                .with_tools(["noop"]),
            )
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("callbacks.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let parent = runtime
            .start(StartRun::new(
                "parent",
                &thread.id,
                crate::Target::new(crate::TargetKind::Agent, "parent"),
                json!("start"),
            ))
            .await
            .unwrap();
        async fn completed(runtime: &crate::Runtime, id: &crate::RunId) {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if runtime.get_run(id).await.unwrap().status == RunStatus::Success {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
        }
        completed(&runtime, &parent.id).await;
        let parent = runtime.get_run(&parent.id).await.unwrap();
        let call: crate::CallId = sqlx::query_scalar("SELECT id FROM calls WHERE run_id=?")
            .bind(&parent.id)
            .fetch_one(&runtime.inner.pool)
            .await
            .unwrap();
        let target = crate::DefinitionRef {
            kind: crate::DefinitionKind::Workflow,
            id: "flow".into(),
            version: "1".into(),
        };
        let snapshot = runtime
            .workflow_definition_snapshot("flow", "1")
            .await
            .unwrap();
        let mut tx = runtime.write_tx().await.unwrap();
        let payload = output_bytes
            .map(|size| json!("x".repeat(size)))
            .unwrap_or_else(|| json!({"answer":42}));
        let task_id = runtime
            .enqueue_background_workflow_in_tx(
                tx.transaction(),
                &parent,
                &call,
                &target,
                &snapshot,
                &payload,
            )
            .await
            .unwrap();
        // Exercise the real callback directly; automatic delivery is disabled only for this runtime.
        runtime.inner.has_background.store(false, Ordering::Release);
        tx.commit().await.unwrap();
        let child = runtime.start_task(&task_id).await.unwrap();
        completed(&runtime, &child.id).await;
        let (one, two, three, four) = tokio::join!(
            runtime.deliver_background_result(&task_id),
            runtime.deliver_background_result(&task_id),
            runtime.deliver_background_result(&task_id),
            runtime.deliver_background_result(&task_id),
        );
        assert_eq!(
            [one.unwrap(), two.unwrap(), three.unwrap(), four.unwrap()]
                .into_iter()
                .filter(|delivered| *delivered)
                .count(),
            1
        );
        runtime.dispatch_thread_inbox(&thread.id).await.unwrap();
        let first = runtime.get_background_task(&task_id).await.unwrap();
        let continuation = first.continuation_run_id.clone().unwrap();
        completed(&runtime, &continuation).await;
        assert!(!runtime.deliver_background_result(&task_id).await.unwrap());
        assert!(!runtime.deliver_background_result(&task_id).await.unwrap());
        let final_record = runtime.get_background_task(&task_id).await.unwrap();
        assert_eq!(final_record.inbox_id, first.inbox_id);
        assert_eq!(
            final_record.continuation_run_id.as_deref(),
            Some(continuation.as_str())
        );
        assert_eq!(
            runtime.list_thread_inbox(&thread.id).await.unwrap().len(),
            1
        );
        assert_eq!(runtime.list_runs(Some(&thread.id)).await.unwrap().len(), 2);
        assert_eq!(
            runtime
                .list_runs(Some(&child.thread_id))
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(effects.load(Ordering::SeqCst), 1);
        assert!(matches!(
            runtime.enqueue_task(final_record.task.spec).await,
            Err(Error::Conflict(_))
        ));
        let internal = runtime
            .list_thread_inbox(&thread.id)
            .await
            .unwrap()
            .remove(0);
        let envelope: Value =
            serde_json::from_str(internal.request.input.as_str().unwrap()).unwrap();
        assert_eq!(envelope["parent_run_id"], parent.id);
        assert_eq!(envelope["parent_call_id"], call);
        assert_eq!(envelope["run_id"], child.id);
        assert_eq!(envelope["status"], "success");
        assert!(envelope["error"].is_null());
        if output_bytes.is_some_and(|size| size > 4 * 1024 * 1024) {
            assert!(envelope["output"].is_null());
            assert_eq!(envelope["output_omitted"], true);
            assert_eq!(envelope["omission_reason"], "agent_input_limit");
        } else {
            assert_eq!(envelope["output"], payload);
            assert!(envelope.get("output_omitted").is_none());
        }
        assert_eq!(
            runtime
                .get_run(&envelope["run_id"].as_str().unwrap().into())
                .await
                .unwrap()
                .output,
            Some(payload)
        );

        assert!(matches!(
            runtime.enqueue_thread_message(internal.request).await,
            Err(Error::Conflict(_))
        ));

        runtime.shutdown(Duration::from_secs(1)).await.unwrap();
    }
    #[tokio::test]
    async fn historical_reserved_prefix_requests_replay_only_the_original() {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = crate::Registry::new();
        registry
            .register_agent(crate::AgentDefinition::new(
                "agent",
                "1",
                crate::AgentModel::Scripted {
                    turns: vec![crate::ScriptedTurn::text("done")],
                },
            ))
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("legacy.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let spec = super::super::TaskSpec::new(
            "background:historical",
            crate::DefinitionRef {
                kind: crate::DefinitionKind::Agent,
                id: "agent".into(),
                version: "1".into(),
            },
            json!("original"),
            chrono::Utc::now() + chrono::Duration::days(1),
        );
        let request = StartRun::new(
            "background-result:historical",
            &thread.id,
            crate::Target::new(crate::TargetKind::Agent, "agent"),
            json!("original"),
        );
        let mut tx = runtime.write_tx().await.unwrap();
        let historical = super::super::enqueue_in_tx(tx.db(), &spec).await.unwrap();
        sqlx::query("INSERT INTO thread_inbox(id,thread_id,seq,request_id,status,data,created_at) VALUES('legacy-inbox',?,1,?,'cancelled',?,?)")
            .bind(&thread.id).bind(&request.request_id).bind(crate::runtime::encode(&request).unwrap()).bind(crate::runtime::now()).execute(tx.db()).await.unwrap();
        tx.commit().await.unwrap();
        assert_eq!(
            runtime.enqueue_task(spec.clone()).await.unwrap().id,
            historical.id
        );
        assert_eq!(
            runtime
                .enqueue_thread_message(request.clone())
                .await
                .unwrap()
                .id,
            "legacy-inbox"
        );
        let mut changed_spec = spec;
        changed_spec.input = json!("changed");
        assert!(matches!(
            runtime.enqueue_task(changed_spec).await,
            Err(Error::Conflict(_))
        ));
        let mut changed_request = request;
        changed_request.input = json!("changed");
        assert!(matches!(
            runtime.enqueue_thread_message(changed_request).await,
            Err(Error::Conflict(_))
        ));
        runtime
            .shutdown(std::time::Duration::from_secs(1))
            .await
            .unwrap();
    }
}
