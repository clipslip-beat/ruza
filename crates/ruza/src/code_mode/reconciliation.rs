#[cfg(feature = "code-mode")]
use crate::runtime::{decode, encode, now};
use crate::{Error, Resolution, Result, Runtime};
#[cfg(any(feature = "code-mode", test))]
use serde_json::Value;
use sqlx::{Row, Sqlite, Transaction};

fn fingerprint(resolution: &Resolution) -> Result<String> {
    let mut value = serde_json::to_value(resolution)?;
    value.sort_all_objects();
    let payload = serde_json::to_vec(&value)?;
    if payload.len() > super::MAX_RESULT_BYTES + 16 * 1024 {
        return Err(Error::Invalid("script resolution exceeds limit".into()));
    }
    Ok(crate::digest::sha256_hex(payload))
}

impl Runtime {
    // Check the receipt before current run state or definitions: replay never
    // processes output, dispatches a tool, or changes an already settled run.
    pub(crate) async fn code_mode_resolution_replay(
        &self,
        tx: &mut Transaction<'_, Sqlite>,
        run_id: &crate::RunId,
        call_id: &crate::CallId,
        resolution: &Resolution,
    ) -> Result<Option<bool>> {
        let row = sqlx::query("SELECT c.run_id,r.fingerprint FROM code_mode_calls c LEFT JOIN code_mode_resolutions r ON r.call_id=c.id WHERE c.id=?")
            .bind(call_id).fetch_optional(&mut **tx).await?;
        let Some(row) = row else { return Ok(None) };
        if row.get::<crate::RunId, _>("run_id") != run_id {
            return Err(Error::Conflict("script call belongs to another run".into()));
        }
        if let Some(saved) = row.get::<Option<String>, _>("fingerprint") {
            if saved != fingerprint(resolution)? {
                return Err(Error::Conflict(
                    "script call has a different resolution".into(),
                ));
            }
            return Ok(Some(true));
        }
        Ok(Some(false))
    }

    // The caller owns parent state, authorization, and scheduling. Child result,
    // receipt, and parent transition must commit in this same transaction.
    #[cfg(feature = "code-mode")]
    pub(crate) async fn reconcile_code_mode_call(
        &self,
        tx: &mut Transaction<'_, Sqlite>,
        run_id: &crate::RunId,
        call_id: &crate::CallId,
        resolution: &Resolution,
        stopped: bool,
    ) -> Result<()> {
        let receipt_fingerprint = fingerprint(resolution)?;
        let row = sqlx::query("SELECT cm.*,c.node_instance_id,e.tools,e.processors FROM code_mode_calls cm JOIN calls c ON c.id=cm.outer_call_id AND c.run_id=cm.run_id JOIN code_mode_executions e ON e.outer_call_id=c.id WHERE cm.id=? AND cm.run_id=?")
            .bind(call_id).bind(run_id).fetch_optional(&mut **tx).await?
            .ok_or_else(|| Error::Conflict("script execution manifest is unavailable".into()))?;
        if row.get::<String, _>("status") != "outcome_unknown" {
            return Err(Error::Conflict(
                "script call has no unknown write outcome".into(),
            ));
        }
        let tool_id: String = row.get("tool_id");
        let version: Option<String> = row.get("version");
        let version =
            version.ok_or_else(|| Error::Conflict("script tool version is missing".into()))?;
        let tools: Vec<crate::DefinitionRef> = decode(row.get("tools"))?;
        if !tools.iter().any(|item| {
            item.kind == crate::DefinitionKind::Tool
                && item.id == tool_id
                && item.version == version
        }) {
            return Err(Error::Conflict(
                "script tool is outside its frozen manifest".into(),
            ));
        }
        let tool = self.inner.registry.tool_version(&tool_id, &version);
        // Recording a failure in a stopped run needs nothing from the tool, which may be gone.
        if tool.is_none() && !(stopped && matches!(resolution, Resolution::Failed { .. })) {
            return Err(Error::Conflict("script tool version is unavailable".into()));
        }
        if tool.is_some_and(|tool| {
            tool.execution != crate::registry::ToolExecution::External
                || !tool.definition.require_approval
        }) {
            return Err(Error::Conflict(
                "only approved script calls can be reconciled".into(),
            ));
        }
        let input: Value = decode(row.get("input"))?;
        let approvals: Vec<String> = sqlx::query_scalar(
            "SELECT data FROM approvals WHERE run_id=? AND json_extract(data,'$.call_id')=?",
        )
        .bind(run_id)
        .bind(call_id)
        .fetch_all(&mut **tx)
        .await?;
        let mut approved = false;
        for data in approvals {
            let approval: crate::Approval = decode(&data)?;
            if approval.status == crate::ApprovalStatus::Approved
                && approval.run_id == run_id
                && approval.call_id == call_id
                && approval.tool_id == tool_id
                && approval.definition_version == version
                && approval.input == input
            {
                approved = true;
            }
        }
        if !approved {
            return Err(Error::Conflict(
                "script call has no matching approval".into(),
            ));
        }
        let (kind, output, error) = match (resolution, tool) {
            (Resolution::Completed { output }, Some(tool)) => {
                let request: String = sqlx::query_scalar("SELECT request FROM runs WHERE id=?")
                    .bind(run_id)
                    .fetch_one(&mut **tx)
                    .await?;
                let request: crate::StartRun = decode(&request)?;
                let processors: Vec<crate::processors::ProcessorRef> =
                    decode(row.get("processors"))?;
                let context = crate::processors::ProcessorContext {
                    run_id: run_id.into(),
                    node_instance_id: row.get("node_instance_id"),
                    stage: crate::processors::ProcessorStage::ToolResult,
                    request_context: request.request_context,
                };
                let limit = super::MAX_RESULT_BYTES;
                let output = self.project_code_mode_result(
                    tool,
                    &context,
                    &processors,
                    output.clone(),
                    limit,
                )?;
                let output = encode(&output)?;
                ("completed", Some(output), None)
            }
            (Resolution::Completed { .. }, None) => {
                return Err(Error::Conflict("script tool version is unavailable".into()));
            }
            (Resolution::Failed { .. }, _) => ("failed", None, Some("host tool failed")),
        };
        let timestamp = now();
        let changed = sqlx::query("UPDATE code_mode_calls SET status=?,output=?,error=?,updated_at=? WHERE id=? AND run_id=? AND status='outcome_unknown'")
            .bind(kind).bind(output).bind(error).bind(&timestamp).bind(call_id).bind(run_id).execute(&mut **tx).await?;
        if changed.rows_affected() != 1 {
            return Err(Error::Conflict("script resolution lost ownership".into()));
        }
        sqlx::query("INSERT INTO code_mode_resolutions(call_id,fingerprint,kind,created_at) VALUES (?,?,?,?)")
            .bind(call_id).bind(receipt_fingerprint).bind(kind).bind(timestamp).execute(&mut **tx).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receipt_fingerprint_is_order_independent_and_distinguishes_results() {
        let first = Resolution::Completed {
            output: serde_json::from_str(r#"{"b":{"y":2,"x":1},"a":null}"#).unwrap(),
        };
        let second = Resolution::Completed {
            output: serde_json::from_str(r#"{"a":null,"b":{"x":1,"y":2}}"#).unwrap(),
        };
        assert_eq!(fingerprint(&first).unwrap(), fingerprint(&second).unwrap());
        assert_ne!(
            fingerprint(&first).unwrap(),
            fingerprint(&Resolution::Completed {
                output: Value::Null
            })
            .unwrap()
        );
    }

    #[test]
    fn oversized_resolution_is_rejected_before_fingerprinting() {
        let resolution = Resolution::Completed {
            output: Value::String("x".repeat(super::super::MAX_RESULT_BYTES + 16 * 1024)),
        };
        assert!(matches!(fingerprint(&resolution), Err(Error::Invalid(_))));
    }
}
