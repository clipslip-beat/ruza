//! Durable call identification, Rig answer consumption, and parent state projection for in-model delegation.
//! All writes reuse the coordinator's active transaction; this module never invokes models or dispatches network requests.
use super::checkpoint::{read_agent_state, reads_checkpoints_of, store_agent_state};
use crate::{Error, Result};

pub(super) fn delegate_input_schema() -> serde_json::Value {
    serde_json::json!({"type":"object","properties":{"input":{"type":"string","minLength":1}},"required":["input"],"additionalProperties":false})
}

/// [`delegate_input_schema`] as the model gets it: every request carries it, so it is short.
pub(super) fn delegate_parameters() -> serde_json::Value {
    serde_json::json!({"type":"object","properties":{"input":{"type":"string"}},"required":["input"]})
}

/// Longest task one delegation carries.
pub(super) const MAX_TASK_BYTES: usize = 16 * 1024;

/// What is wrong with the arguments of a delegation, in words the model can act on.
pub(super) fn delegate_input_problem(input: &serde_json::Value) -> Option<String> {
    let reasons = crate::schema::describe_mismatch(&delegate_input_schema(), input);
    if !reasons.is_empty() {
        return Some(reasons);
    }
    let bytes = input["input"].as_str().map_or(0, str::len);
    (bytes > MAX_TASK_BYTES).then(|| {
        format!("/input: the task has {bytes} bytes, at most {MAX_TASK_BYTES} are possible")
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CallKind {
    Tool,
    Delegate,
}
impl CallKind {
    pub(crate) fn parse(value: &str) -> Result<Self> {
        match value {
            "tool" => Ok(Self::Tool),
            "delegate" => Ok(Self::Delegate),
            _ => Err(Error::Conflict(
                "durable call kind must be tool or delegate".into(),
            )),
        }
    }
}

impl crate::Runtime {
    /// Atomically folds a trusted child result into an existing Rig batch; a child's terminal state never directly terminates the parent agent.
    pub(crate) async fn apply_agent_child_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        child: &mut crate::delegation::ChildInvocation,
    ) -> Result<()> {
        use crate::runtime::{decode, encode};
        use rig_agent::run::{AgentRunStep, PendingToolCall};
        use rig_core::tool::{ToolExecutionError, ToolOutput, ToolResult};
        use sqlx::Row;
        let crate::delegation::ChildOrigin::AgentTool { call_id } = &child.origin else {
            return Err(Error::Conflict("child call source is not an agent".into()));
        };
        let row = sqlx::query("SELECT c.kind,c.status,c.input,c.tool_id,c.version,s.snapshot,m.rig_call_id,s.rig_version FROM calls c JOIN agent_call_map m ON m.call_id=c.id AND m.run_id=c.run_id AND m.node_instance_id=c.node_instance_id AND m.turn=c.turn_id AND m.call_index=c.call_index JOIN agent_snapshots s ON s.node_instance_id=m.node_instance_id AND s.run_id=m.run_id AND s.turn=m.turn JOIN child_invocations ch ON ch.parent_call_id=c.id WHERE c.id=? AND c.run_id=? AND c.node_instance_id=? AND ch.id=? AND ch.origin_kind='agent_tool'")
            .bind(call_id).bind(&child.parent_run_id).bind(&child.parent_node_id).bind(&child.id).fetch_optional(&mut **tx).await?
            .ok_or_else(|| Error::Conflict("invalid association between delegation call and checkpoint".into()))?;
        if CallKind::parse(row.get::<&str, _>(0))? != CallKind::Delegate
            || row.get::<String, _>(3) != format!("delegate_{}", child.request.binding.alias)
            || row.get::<String, _>(4) != child.request.binding.address.agent().version
            || decode::<serde_json::Value>(row.get(2))?
                != serde_json::json!({"input":child.request.input})
            || !reads_checkpoints_of(row.get(7))
        {
            return Err(Error::Conflict("delegation payload mismatch".into()));
        }
        let frozen = sqlx::query("SELECT d.data,s.agent_id,s.agent_version,r.data FROM definitions d JOIN agent_snapshots s ON s.run_id=d.run_id JOIN runs r ON r.id=d.run_id WHERE d.run_id=? AND s.node_instance_id=?")
            .bind(&child.parent_run_id).bind(&child.parent_node_id).fetch_one(&mut **tx).await?;
        let definition: serde_json::Value = decode(frozen.get(0))?;
        let reference = crate::DefinitionRef {
            kind: crate::DefinitionKind::Agent,
            id: frozen.get(1),
            version: frozen.get(2),
        };
        let parent: crate::Run = decode(frozen.get(3))?;
        let snapshot = if parent.target.kind == crate::TargetKind::Agent {
            &definition
        } else {
            let key = serde_json::to_string(&reference)?;
            definition
                .get("dependencies")
                .and_then(|dependencies| dependencies.get(&key))
                .ok_or_else(|| Error::Conflict("missing frozen delegation definition".into()))?
        };
        let bindings: Vec<crate::delegation::DelegateBinding> = serde_json::from_value(
            snapshot
                .get("delegates")
                .cloned()
                .unwrap_or_else(|| serde_json::json!([])),
        )?;
        if !bindings.contains(&child.request.binding) {
            return Err(Error::Conflict(
                "delegation binding does not match frozen definition".into(),
            ));
        }
        if child.applied {
            return Ok(());
        }
        if !matches!(row.get::<&str, _>(1), "waiting_child" | "unknown") {
            return Err(Error::Conflict("invalid delegation call state".into()));
        }
        let unknown = child.history_lost
            || child.last_error == Some(crate::delegation::DelegationFailure::Integrity)
            || child
                .snapshot
                .as_ref()
                .is_some_and(|s| s.status == Some(crate::RunStatus::OutcomeUnknown));
        if unknown {
            sqlx::query("UPDATE calls SET status='unknown' WHERE id=?")
                .bind(call_id)
                .execute(&mut **tx)
                .await?;
            if row.get::<&str, _>(1) != "unknown" {
                let data: String = sqlx::query_scalar("SELECT data FROM runs WHERE id=?")
                    .bind(&child.parent_run_id)
                    .fetch_one(&mut **tx)
                    .await?;
                let mut run: crate::Run = decode(&data)?;
                Self::save(tx,&mut run,crate::EventKind::RuzaToolOutcomeUnknown,serde_json::json!({"call_id":call_id,"kind":"delegate","tool_id":row.get::<String,_>(3),"reason":"child task outcome unknown"})).await?;
            }
            Self::persist_agent_child_projection(tx, child).await?;
            return Ok(());
        }
        let terminal = child
            .snapshot
            .as_ref()
            .filter(|s| !s.has_more)
            .and_then(|s| {
                if s.canceled_before_acceptance {
                    Some((
                        false,
                        serde_json::json!({"error":"child task was cancelled"}),
                    ))
                } else {
                    match s.status {
                        Some(crate::RunStatus::Success) => s.output.clone().map(|v| (true, v)),
                        Some(
                            crate::RunStatus::Failed
                            | crate::RunStatus::Canceled
                            | crate::RunStatus::Tripwire,
                        ) => Some((
                            false,
                            serde_json::json!({"error":"child task did not complete successfully"}),
                        )),
                        _ => None,
                    }
                }
            })
            .or_else(|| {
                (!child.may_have_submitted
                    && child.last_error == Some(crate::delegation::DelegationFailure::Rejected))
                .then(|| {
                    (
                        false,
                        serde_json::json!({"error":"child task was not admitted"}),
                    )
                })
            });
        let Some((success, output)) = terminal else {
            sqlx::query("UPDATE calls SET status='waiting_child' WHERE id=?")
                .bind(call_id)
                .execute(&mut **tx)
                .await?;
            Self::persist_agent_child_projection(tx, child).await?;
            return Ok(());
        };
        let mut state = read_agent_state(tx, &child.parent_node_id, row.get(5)).await?;
        let wire_id: String = row.get(6);
        let AgentRunStep::CallTools { calls } = state
            .next_step()
            .map_err(|_| Error::Conflict("agent checkpoint is not recoverable".into()))?
        else {
            return Err(Error::Conflict(
                "agent checkpoint has no pending delegation".into(),
            ));
        };
        let exec = calls
            .into_iter()
            .find_map(|p| match p {
                PendingToolCall::Execute(e) if e.tool_call().id.to_string() == wire_id => Some(e),
                _ => None,
            })
            .ok_or_else(|| {
                Error::Conflict("agent checkpoint is missing the specified delegation".into())
            })?;
        if exec.tool_call().function.name.as_str() != row.get::<&str, _>(3)
            || exec.tool_call().function.arguments_value()
                != serde_json::json!({"input":child.request.input})
        {
            return Err(Error::Conflict(
                "delegation does not match Rig pending call".into(),
            ));
        }
        let result = if success {
            ToolResult::success(ToolOutput::text(crate::registry::model_text(&output)?))
        } else {
            ToolResult::failed(ToolExecutionError::refused(
                "child task did not complete successfully",
            ))
        };
        state
            .answer(exec.answer(result))
            .map_err(|_| Error::Conflict("failed to write agent delegation answer".into()))?;
        sqlx::query("UPDATE agent_snapshots SET snapshot=? WHERE run_id=? AND node_instance_id=?")
            .bind(store_agent_state(tx, &child.parent_node_id, &state).await?)
            .bind(&child.parent_run_id)
            .bind(&child.parent_node_id)
            .execute(&mut **tx)
            .await?;
        sqlx::query("UPDATE calls SET status=?,output=? WHERE id=?")
            .bind(if success { "completed" } else { "failed" })
            .bind(encode(&output)?)
            .bind(call_id)
            .execute(&mut **tx)
            .await?;
        child.applied = true;
        // Child ledger and Rig answer are updated in the same transaction; projection reads the updated `applied` flag.
        Self::persist_agent_child_projection(tx, child).await?;
        let data: String = sqlx::query_scalar("SELECT data FROM runs WHERE id=?")
            .bind(&child.parent_run_id)
            .fetch_one(&mut **tx)
            .await?;
        let mut run: crate::Run = decode(&data)?;
        Self::save(tx,&mut run,crate::EventKind::ToolResult,serde_json::json!({"call_id":call_id,"kind":"delegate","output":output,"error":if success {None} else {Some("child task did not complete successfully")}})).await?;
        Ok(())
    }
}

impl crate::Runtime {
    /// Must persist `child.applied` before recomputing node and run state to avoid reading stale child status.
    async fn persist_agent_child_projection(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        child: &crate::delegation::ChildInvocation,
    ) -> Result<()> {
        crate::delegation::store::save_child(tx, child).await?;
        Self::reconcile_agent_scope(tx, &child.parent_run_id, &child.parent_node_id).await?;
        Self::reconcile_agent_child_run(tx, &child.parent_run_id).await
    }

    async fn reconcile_agent_child_run(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run_id: &crate::RunId,
    ) -> Result<()> {
        use crate::runtime::{decode, encode};
        let data: String = sqlx::query_scalar("SELECT data FROM runs WHERE id=?")
            .bind(run_id)
            .fetch_one(&mut **tx)
            .await?;
        let mut run: crate::Run = decode(&data)?;
        if Self::reconcile_stop(tx, &mut run).await? {
            return Ok(());
        }
        let active: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM node_instances WHERE run_id=? AND status IN (?,?)",
        )
        .bind(run_id)
        .bind(encode(&crate::NodeStatus::Running)?)
        .bind(encode(&crate::NodeStatus::Pending)?)
        .fetch_one(&mut **tx)
        .await?;
        let approvals: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM calls WHERE run_id=? AND status='pending'")
                .bind(run_id)
                .fetch_one(&mut **tx)
                .await?;
        let child_approvals:i64 = sqlx::query_scalar("SELECT COUNT(*) FROM child_invocations WHERE parent_run_id=? AND applied=0 AND json_extract(data,'$.snapshot.status')='suspended'").bind(run_id).fetch_one(&mut **tx).await?;
        let status = if active == 0 && (approvals > 0 || child_approvals > 0) {
            crate::RunStatus::Suspended
        } else {
            crate::RunStatus::Running
        };
        if run.status != status {
            run.status = status.clone();
            Self::save(
                tx,
                &mut run,
                crate::EventKind::RuzaRunStatus,
                serde_json::json!({"status":status,"output":null,"error":null}),
            )
            .await?;
        }
        Ok(())
    }
}
