use super::{decode, encode, project_run};
use crate::{Error, Resolution, Result, Run, RunStatus, Runtime};
use serde_json::{Value, json};
use sqlx::{Row, Sqlite, Transaction};

impl Runtime {
    /// The script driver must have exited before anything else may settle its calls.
    fn ensure_script_settled(&self, outer_id: &str) -> Result<()> {
        if self
            .inner
            .cancellations
            .lock()
            .unwrap()
            .contains_key(outer_id)
        {
            return Err(Error::Conflict(
                "script driver is still settling; retry after the active tool exits".into(),
            ));
        }
        Ok(())
    }

    async fn validate_script_reconciliation(
        &self,
        tx: &mut Transaction<'_, Sqlite>,
        run: &Run,
        call_id: &crate::CallId,
    ) -> Result<crate::CallId> {
        let outer = sqlx::query(
            "SELECT c.id, c.status, c.input, c.tool_id, c.version,
                    e.source, e.backend, e.tools, e.processors,
                    a.agent_id, a.agent_version, ctx.agent_selection
             FROM code_mode_calls cm
             JOIN calls c ON c.id=cm.outer_call_id AND c.run_id=cm.run_id
             JOIN code_mode_executions e ON e.outer_call_id=c.id
             JOIN agent_snapshots a ON a.node_instance_id=c.node_instance_id AND a.run_id=c.run_id
             JOIN run_contexts ctx ON ctx.run_id=c.run_id
             WHERE cm.id=? AND cm.run_id=?",
        )
        .bind(call_id)
        .bind(&run.id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| Error::Conflict("script execution checkpoint is unavailable".into()))?;
        let outer_id: crate::CallId = outer.get("id");
        self.ensure_script_settled(&outer_id)?;
        let input: Value = decode(outer.get("input"))?;
        let source: &str = outer.get("source");
        let tool = self
            .inner
            .registry
            .tool_version(outer.get("tool_id"), outer.get("version"))
            .ok_or_else(|| Error::Conflict("script tool version does not exist".into()))?;
        let backend = tool
            .code_mode_backend
            .as_ref()
            .ok_or_else(|| Error::Conflict("script backend does not exist".into()))?;
        let replay_identity = backend.resumable_identity().ok_or_else(|| {
            Error::Conflict("script backend cannot reconstruct approved calls".into())
        })?;
        let backend_identity = encode(&(backend.identity(), replay_identity))?;
        if outer.get::<&str, _>("status") != "unknown"
            || input.get("code").and_then(Value::as_str) != Some(source)
            || outer.get::<&str, _>("backend") != backend_identity
            || tool.execution != crate::registry::ToolExecution::CodeMode
            || !backend.supports_resumable_writes()
        {
            return Err(Error::Conflict(
                "script execution manifest no longer matches its frozen definition".into(),
            ));
        }
        let reference = crate::DefinitionRef {
            kind: crate::DefinitionKind::Agent,
            id: outer.get("agent_id"),
            version: outer.get("agent_version"),
        };
        let restored = self
            .restore_agent_tools(run, &reference, outer.get("agent_selection"))
            .await?;
        let expected_tools =
            crate::code_mode::script_tool_refs(&restored.tools, &restored.agent, true);
        let manifest_tools: Vec<crate::DefinitionRef> = decode(outer.get("tools"))?;
        let manifest_processors: Vec<crate::processors::ProcessorRef> =
            decode(outer.get("processors"))?;
        if manifest_tools != expected_tools
            || manifest_processors != restored.agent.tool_result_processors
        {
            return Err(Error::Conflict(
                "script manifest differs from its frozen agent authorization".into(),
            ));
        }
        Ok(outer_id)
    }

    pub(super) async fn resolve_code_mode_child(
        &self,
        mut tx: Transaction<'_, Sqlite>,
        run_id: &crate::RunId,
        call_id: &crate::CallId,
        resolution: Resolution,
    ) -> Result<Run> {
        // Reconciliation may finish while the old driver is unwinding. Its next
        // scheduling pass activates the checkpoint only after cleanup has exited.
        let driver_active = self.inner.scheduled.lock().unwrap().contains_key(run_id);
        let data: String = sqlx::query_scalar("SELECT data FROM runs WHERE id=?")
            .bind(run_id)
            .fetch_one(&mut *tx)
            .await?;
        let mut run: Run = decode(&data)?;
        project_run(&mut tx, &mut run).await?;
        if run.status != RunStatus::OutcomeUnknown {
            return Err(Error::Conflict("run has no unknown outcome".into()));
        }
        // A stopped run never replays the script, so its definition need not be registered any more.
        let stopped = Self::stop_requested(&mut tx, run_id).await?;
        let outer_id = if stopped {
            let outer_id: crate::CallId = sqlx::query_scalar(
                "SELECT outer_call_id FROM code_mode_calls WHERE id=? AND run_id=?",
            )
            .bind(call_id)
            .bind(run_id)
            .fetch_one(&mut *tx)
            .await?;
            self.ensure_script_settled(&outer_id)?;
            outer_id
        } else {
            self.check_definition(&run).await?;
            self.validate_script_reconciliation(&mut tx, &run, call_id)
                .await?
        };
        self.reconcile_code_mode_call(&mut tx, run_id, call_id, &resolution, stopped)
            .await?;
        let has_unsettled_child: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM code_mode_calls WHERE outer_call_id=? AND status IN ('started','outcome_unknown'))")
            .bind(&outer_id).fetch_one(&mut *tx).await?;
        if !has_unsettled_child {
            let status = if stopped { "cancelled" } else { "script_ready" };
            let changed = sqlx::query("UPDATE calls SET status=? WHERE id=? AND run_id=? AND status='unknown' AND current_attempt_id IS NOT NULL")
                .bind(status).bind(&outer_id).bind(run_id).execute(&mut *tx).await?;
            if changed.rows_affected() != 1 {
                return Err(Error::Conflict(
                    "script parent no longer has a reconcilable attempt".into(),
                ));
            }
            let changed = sqlx::query("UPDATE tool_attempts SET status=?,error=NULL WHERE call_id=? AND attempt_id=(SELECT current_attempt_id FROM calls WHERE id=?) AND status='unknown'")
                .bind(if stopped { "cancelled" } else { "started" }).bind(&outer_id).bind(&outer_id).execute(&mut *tx).await?;
            if changed.rows_affected() != 1 {
                return Err(Error::Conflict(
                    "script attempt no longer matches the unknown outcome".into(),
                ));
            }
            Self::sync_call_node(&mut tx, &outer_id, crate::NodeStatus::Pending, None, None)
                .await?;
        }
        // Nested results remain private to the script journal; publish receipt metadata only.
        Self::save(
            &mut tx,
            &mut run,
            crate::EventKind::RuzaScriptCallReconciled,
            json!({
                "reconciled": true,
                "tool_call_id": call_id,
                "outer_call_id": outer_id,
                "resolution": match resolution {
                    Resolution::Completed { .. } => "completed",
                    Resolution::Failed { .. } => "failed",
                },
            }),
        )
        .await?;
        let blocked = Self::reconcile_stop(&mut tx, &mut run).await?;
        let should_schedule = !blocked && !has_unsettled_child && !stopped;
        if should_schedule && !driver_active {
            run.status = RunStatus::Running;
            Self::save(
                &mut tx,
                &mut run,
                crate::EventKind::RuzaRunStatus,
                json!({"status":"running","output":null,"error":null}),
            )
            .await?;
        }
        #[cfg(feature = "test-hooks")]
        crate::code_mode::test_barrier("resolve_before_commit").await?;
        tx.commit().await?;
        #[cfg(feature = "test-hooks")]
        crate::code_mode::test_barrier("resolve_committed").await?;
        self.inner.hub.publish_watermark(run_id, run.last_seq);
        let _ = self.inner.notify.send(());
        self.wake_pending_deliveries();
        if should_schedule {
            self.schedule(run_id.to_owned());
        }
        self.get_run(run_id).await
    }
}
