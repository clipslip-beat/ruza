use crate::{Result, Runtime};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::Row;

/// Durable state of a single script-to-host invocation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum CodeModeCallStatus {
    Pending,
    Approved,
    Denied,
    Started,
    Completed,
    Failed,
    OutcomeUnknown,
    Rejected,
}

/// Private nested results are queryable without becoming model messages or events.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CodeModeCallRecord {
    pub id: crate::CallId,
    pub run_id: crate::RunId,
    pub outer_call_id: crate::CallId,
    pub ordinal: u64,
    pub tool_id: String,
    pub version: Option<String>,
    pub input: Value,
    pub status: CodeModeCallStatus,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_output"
    )]
    pub output: Option<Value>,
    pub error: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciled_at: Option<String>,
}

fn present_output<'de, D: serde::Deserializer<'de>>(
    payload: D,
) -> std::result::Result<Option<Value>, D::Error> {
    Value::deserialize(payload).map(Some)
}

impl Runtime {
    /// Lists nested host invocations, optionally restricted to one script call.
    pub async fn list_code_mode_calls(
        &self,
        run_id: &crate::RunId,
        outer_call_id: Option<&crate::CallId>,
    ) -> Result<Vec<CodeModeCallRecord>> {
        self.get_run(run_id).await?;
        let rows = sqlx::query("SELECT c.*,r.created_at AS reconciled_at FROM code_mode_calls c LEFT JOIN code_mode_resolutions r ON r.call_id=c.id WHERE c.run_id=? AND (? IS NULL OR c.outer_call_id=?) ORDER BY c.outer_call_id,c.ordinal")
            .bind(run_id).bind(outer_call_id).bind(outer_call_id).fetch_all(&self.inner.pool).await?;
        rows.into_iter()
            .map(|row| {
                let status: String = row.get("status");
                Ok(CodeModeCallRecord {
                    id: row.get("id"),
                    run_id: row.get("run_id"),
                    outer_call_id: row.get("outer_call_id"),
                    ordinal: row.get::<i64, _>("ordinal") as u64,
                    tool_id: row.get("tool_id"),
                    version: row.get("version"),
                    input: crate::runtime::decode(row.get("input"))?,
                    status: serde_json::from_value(Value::String(status))?,
                    output: row
                        .get::<Option<String>, _>("output")
                        .as_deref()
                        .map(crate::runtime::decode)
                        .transpose()?,
                    error: row.get("error"),
                    created_at: row.get("created_at"),
                    updated_at: row.get("updated_at"),
                    reconciled_at: row.get("reconciled_at"),
                })
            })
            .collect()
    }
}

#[cfg(feature = "code-mode")]
impl Runtime {
    pub(super) async fn freeze_code_mode(
        &self,
        context: &crate::ToolContext,
        source: &str,
        backend: &str,
        tools: &[crate::DefinitionRef],
        processors: &[crate::processors::ProcessorRef],
    ) -> Result<Vec<CodeModeCallRecord>> {
        use super::execution::failure;
        let tools = crate::runtime::encode(&tools)?;
        let processors = crate::runtime::encode(&processors)?;
        let mut tx = self.write_tx().await?;
        let saved = sqlx::query("SELECT source,backend,tools,processors FROM code_mode_executions WHERE outer_call_id=?")
            .bind(context.tool_call_id()).fetch_optional(tx.db()).await?;
        if let Some(saved) = saved {
            if saved.get::<String, _>("source") != source
                || saved.get::<String, _>("backend") != backend
                || saved.get::<String, _>("tools") != tools
                || saved.get::<String, _>("processors") != processors
            {
                return Err(failure("script execution definition changed"));
            }
        } else {
            let existing: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM code_mode_calls WHERE outer_call_id=?")
                    .bind(context.tool_call_id())
                    .fetch_one(tx.db())
                    .await?;
            if existing != 0 {
                return Err(crate::Error::Internal(
                    "script transcript has no execution manifest".into(),
                ));
            }
            sqlx::query("INSERT INTO code_mode_executions (outer_call_id,source,backend,tools,processors) VALUES (?,?,?,?,?)")
                .bind(context.tool_call_id()).bind(source).bind(backend).bind(tools).bind(processors)
                .execute(tx.db()).await?;
        }
        tx.commit().await?;
        self.list_code_mode_calls(context.run_id(), Some(context.tool_call_id()))
            .await
    }
}

#[cfg(feature = "code-mode")]
impl super::execution::Host {
    pub(super) async fn invoke(&self, name: String, input: Value) -> Result<Value> {
        use super::execution::failure;
        use crate::{Error, registry::ToolExecution};
        use futures::FutureExt;
        use std::sync::atomic::Ordering;
        if self.closed.load(Ordering::Acquire)
            || self.context.is_cancelled()
            || tokio::time::Instant::now() >= self.deadline
        {
            return Err(failure("script execution is closed"));
        }
        // Invalid wire-sized requests never enter the durable dispatch ledger.
        if name.len() > 256 {
            return Err(failure("host tool name exceeds limit"));
        }
        let encoded_input = crate::runtime::encode(&input)?;
        if encoded_input.len() > self.limits.max_arguments_bytes {
            return Err(failure("host arguments exceed limit"));
        }
        // Reject overlapping calls even when a custom backend clones the bridge.
        if self
            .active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            *self.output_failure.lock().unwrap() =
                Some(failure("concurrent host calls are forbidden"));
            return Err(failure("concurrent host calls are forbidden"));
        }
        struct Active<'a>(&'a std::sync::atomic::AtomicBool);
        impl Drop for Active<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _active = Active(&self.active);
        if self.paused.load(Ordering::Acquire) || self.output_failure.lock().unwrap().is_some() {
            return Err(failure("script execution is paused or rejected"));
        }
        let ordinal = self.ordinal.fetch_add(1, Ordering::AcqRel);
        if ordinal > u64::from(self.limits.max_tool_calls) {
            return Err(failure("script host call limit exceeded"));
        }
        let id = crate::CallId::from(format!("{}:code:{ordinal}", self.context.tool_call_id()));
        let reference = self
            .tools
            .iter()
            .find(|tool| tool.id == name && tool.kind == crate::DefinitionKind::Tool);
        let tool = reference
            .and_then(|reference| {
                self.runtime
                    .inner
                    .registry
                    .tool_version(&reference.id, &reference.version)
            })
            .cloned();
        let prior = self.replay.get(ordinal as usize);
        if let Some(prior) = prior {
            if prior.ordinal != ordinal
                || prior.tool_id != name
                || prior.input != input
                || prior.version.as_deref() != reference.map(|item| item.version.as_str())
            {
                *self.output_failure.lock().unwrap() = Some(failure("script transcript diverged"));
                return Err(failure("script transcript diverged"));
            }
            match prior.status {
                CodeModeCallStatus::Completed => {
                    return prior.output.clone().ok_or_else(|| {
                        Error::Internal("completed host call has no projection".into())
                    });
                }
                CodeModeCallStatus::Failed | CodeModeCallStatus::Rejected => {
                    return Err(failure("host tool failed"));
                }
                CodeModeCallStatus::Denied => {
                    *self.output_failure.lock().unwrap() = Some(Error::KnownToolFailure {
                        code: crate::ErrorCode::ApprovalRejected,
                        message: "script tool approval was rejected".into(),
                        retryable: false,
                    });
                    return Err(failure("script tool approval was rejected"));
                }
                CodeModeCallStatus::Pending => {
                    self.paused.store(true, Ordering::Release);
                    return Err(failure("script tool approval is pending"));
                }
                CodeModeCallStatus::Approved => {}
                CodeModeCallStatus::Started | CodeModeCallStatus::OutcomeUnknown => {
                    self.uncertain.store(true, Ordering::Release);
                    return Err(Error::Internal("host tool outcome is unknown".into()));
                }
            }
        }
        let validation = (|| {
            if self.uncertain.load(Ordering::Acquire)
                || self.output_failure.lock().unwrap().is_some()
            {
                return Err(failure("previous host invocation is unresolved"));
            }
            if ordinal >= self.limits.max_tool_calls as u64 {
                return Err(failure("script host call limit exceeded"));
            }
            let tool = tool
                .as_ref()
                .ok_or_else(|| failure("tool is not authorized for this script"))?;
            if tool.execution != ToolExecution::External
                || (!tool.definition.read_only && !tool.definition.require_approval)
            {
                return Err(failure(
                    "tool must be external and read-only or require approval",
                ));
            }
            tool.validate_input(&input)?;
            tool.validate_request_context(self.context.request_context())?;
            Ok(())
        })();
        let mut tx = self.runtime.write_tx().await?;
        if self.closed.load(Ordering::Acquire)
            || self.context.is_cancelled()
            || tokio::time::Instant::now() >= self.deadline
        {
            return Err(failure("script execution is closed"));
        }
        let node_id: String = sqlx::query_scalar(
            "SELECT c.node_instance_id FROM calls c WHERE c.id=? AND c.run_id=? AND c.status='started' \
             AND NOT EXISTS (SELECT 1 FROM run_controls rc WHERE rc.run_id=c.run_id AND rc.stop_kind IS NOT NULL)",
        )
        .bind(self.context.tool_call_id())
        .bind(self.context.run_id())
        .fetch_optional(tx.db())
        .await?
        .ok_or_else(|| failure("script execution is no longer active"))?;
        let timestamp = crate::runtime::now();
        let gated = tool
            .as_ref()
            .is_some_and(|tool| tool.definition.require_approval);
        if prior.is_none() && validation.is_ok() && gated {
            let version = &tool.as_ref().expect("validated tool").definition.version;
            sqlx::query("INSERT INTO code_mode_calls (id,run_id,outer_call_id,ordinal,tool_id,version,input,status,created_at,updated_at) VALUES (?,?,?,?,?,?,?,'pending',?,?)")
                .bind(&id).bind(self.context.run_id()).bind(self.context.tool_call_id()).bind(ordinal as i64)
                .bind(&name).bind(version).bind(&encoded_input).bind(&timestamp).bind(&timestamp).execute(tx.db()).await?;
            let approval = crate::Approval {
                id: crate::runtime::typed_id(crate::runtime::IdKind::Approval),
                run_id: self.context.run_id().into(),
                call_id: id,
                tool_id: name,
                input,
                definition_version: version.clone(),
                status: crate::ApprovalStatus::Pending,
                reason: None,
            };
            sqlx::query("INSERT INTO approvals VALUES (?,?,?)")
                .bind(&approval.id)
                .bind(self.context.run_id())
                .bind(crate::runtime::encode(&approval)?)
                .execute(tx.db())
                .await?;
            tx.commit().await?;
            self.paused.store(true, Ordering::Release);
            #[cfg(feature = "test-hooks")]
            super::test_barrier("child_pending").await?;
            return Err(failure("script tool approval is pending"));
        }
        let validation = match validation {
            Ok(()) => {
                self.runtime
                    .reserve_budget_in_tx(tx.db(), self.context.run_id(), 0, 1, 0, Some(0))
                    .await
            }
            Err(error) => Err(error),
        };
        // An approved replay uses only the immutable, persisted input.
        let input = if let Some(prior) = prior {
            let row =
                sqlx::query("SELECT input,tool_id,version,status FROM code_mode_calls WHERE id=?")
                    .bind(&id)
                    .fetch_one(tx.db())
                    .await?;
            let saved_input: Value = crate::runtime::decode(row.get("input"))?;
            if row.get::<String, _>("status") != "approved"
                || saved_input != prior.input
                || row.get::<String, _>("tool_id") != prior.tool_id
                || row.get::<Option<String>, _>("version") != prior.version
            {
                return Err(failure("approved host call changed"));
            }
            let changed = sqlx::query("UPDATE code_mode_calls SET status=?,error=?,updated_at=? WHERE id=? AND status='approved'")
                .bind(if validation.is_ok() { "started" } else { "rejected" })
                .bind(validation.as_ref().err().map(ToString::to_string)).bind(&timestamp).bind(&id)
                .execute(tx.db()).await?;
            if changed.rows_affected() != 1 {
                return Err(failure("host dispatch lost ownership"));
            }
            saved_input
        } else {
            sqlx::query("INSERT INTO code_mode_calls (id,run_id,outer_call_id,ordinal,tool_id,version,input,status,output,error,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,NULL,?,?,?)")
                .bind(&id).bind(self.context.run_id()).bind(self.context.tool_call_id()).bind(ordinal as i64).bind(&name)
                .bind(reference.map(|tool| tool.version.as_str())).bind(&encoded_input)
                .bind(if validation.is_ok() { "started" } else { "rejected" })
                .bind(validation.as_ref().err().map(ToString::to_string)).bind(&timestamp).bind(&timestamp).execute(tx.db()).await?;
            input
        };
        tx.commit().await?;
        #[cfg(feature = "test-hooks")]
        if validation.is_ok() {
            super::test_barrier("child_started").await?;
        }
        validation.map_err(|_| failure("host tool failed"))?;
        let tool = tool.expect("validated host tool");
        let mut context = self.context.clone();
        context.tool_call_id = id.clone();
        let future =
            std::panic::AssertUnwindSafe(async { tool.run(context, input).await }).catch_unwind();
        let result = tokio::select! {
            biased;
            _ = self.context.cancelled() => Err(Error::Internal("host tool cancelled after dispatch".into())),
            result = future => result.unwrap_or_else(|_| Err(Error::Internal("host tool panicked".into()))),
            _ = tokio::time::sleep_until(self.deadline) => Err(Error::Internal("host tool timed out after dispatch".into())),
        };
        #[cfg(feature = "test-hooks")]
        super::test_barrier("child_returned").await?;
        let result = match result {
            Ok(output) => {
                let context = crate::processors::ProcessorContext {
                    run_id: self.context.run_id().to_owned(),
                    node_instance_id: node_id,
                    stage: crate::processors::ProcessorStage::ToolResult,
                    request_context: self.context.request_context().clone(),
                };
                let projection = self.runtime.project_code_mode_result(
                    &tool,
                    &context,
                    &self.processors,
                    output,
                    self.limits.max_result_bytes,
                );
                match projection {
                    Ok(output) => Ok(output),
                    Err(error) => {
                        let error = match error {
                            Error::ProcessorAbort { .. } => error,
                            _ => Error::KnownToolFailure {
                                code: crate::ErrorCode::custom("code_mode_projection_failed"),
                                message: "host tool result processing failed".into(),
                                retryable: false,
                            },
                        };
                        if tool.definition.read_only {
                            *self.output_failure.lock().unwrap() = Some(error);
                            Err(failure("host tool result processing failed"))
                        } else {
                            self.uncertain.store(true, Ordering::Release);
                            Err(Error::Internal(
                                "write result processing failed after dispatch".into(),
                            ))
                        }
                    }
                }
            }
            result => result,
        };
        let status = match &result {
            Ok(_) => "completed",
            Err(Error::KnownToolFailure { .. }) => "failed",
            Err(_) => "outcome_unknown",
        };
        if status == "outcome_unknown" {
            self.uncertain.store(true, Ordering::Release);
        }
        let mut tx = self.runtime.write_tx().await?;
        let changed = sqlx::query("UPDATE code_mode_calls SET status=?,output=?,error=?,updated_at=? WHERE id=? AND status='started'")
            .bind(status).bind(result.as_ref().ok().map(crate::runtime::encode).transpose()?)
            .bind(result.as_ref().err().map(ToString::to_string)).bind(crate::runtime::now()).bind(&id).execute(tx.db()).await?;
        if changed.rows_affected() != 1 {
            self.uncertain.store(true, Ordering::Release);
            return Err(Error::Internal(
                "host tool completion lost ownership".into(),
            ));
        }
        tx.commit().await?;
        #[cfg(feature = "test-hooks")]
        super::test_barrier("child_committed").await?;
        match result {
            Ok(output) => Ok(output),
            Err(Error::KnownToolFailure { .. }) => Err(failure("host tool failed")),
            Err(_) => Err(Error::Internal("host tool outcome is unknown".into())),
        }
    }

    pub(super) async fn invoke_batch(&self, calls: Vec<(String, Value)>) -> Result<Vec<Value>> {
        use super::execution::failure;
        use crate::{Error, registry::ToolExecution};
        use futures::FutureExt;
        use std::sync::atomic::Ordering;

        const MAX_BATCH_CONCURRENCY: usize = 8;

        if calls.is_empty() {
            return Ok(Vec::new());
        }
        if calls.len() == 1 {
            let (name, input) = calls.into_iter().next().expect("single item");
            return Ok(vec![self.invoke(name, input).await?]);
        }
        if self.closed.load(Ordering::Acquire)
            || self.context.is_cancelled()
            || tokio::time::Instant::now() >= self.deadline
        {
            return Err(failure("script execution is closed"));
        }
        if self.paused.load(Ordering::Acquire)
            || self.uncertain.load(Ordering::Acquire)
            || self.output_failure.lock().unwrap().is_some()
        {
            return Err(failure("script execution is paused or rejected"));
        }

        // Pre-check whether every item in the batch qualifies for bounded concurrent read-only
        // execution. Mixed, gated, invalid, or non-completed-replay batches fall back to strict
        // sequential execution so approval, error, and replay contracts stay exact.
        let base_ordinal = self.ordinal.load(Ordering::Acquire);
        let batch_len = calls.len() as u64;
        let mut encoded_inputs = Vec::with_capacity(calls.len());
        let mut resolved = Vec::with_capacity(calls.len());
        let mut can_parallelize =
            base_ordinal.saturating_add(batch_len) <= u64::from(self.limits.max_tool_calls);

        if can_parallelize {
            for (index, (name, input)) in calls.iter().enumerate() {
                if name.len() > 256 {
                    can_parallelize = false;
                    break;
                }
                let encoded = crate::runtime::encode(input)?;
                if encoded.len() > self.limits.max_arguments_bytes {
                    can_parallelize = false;
                    break;
                }
                let reference = self
                    .tools
                    .iter()
                    .find(|tool| tool.id == *name && tool.kind == crate::DefinitionKind::Tool);
                let tool = reference
                    .and_then(|reference| {
                        self.runtime
                            .inner
                            .registry
                            .tool_version(&reference.id, &reference.version)
                    })
                    .cloned();
                let Some(tool) = tool else {
                    can_parallelize = false;
                    break;
                };
                if tool.execution != ToolExecution::External
                    || !tool.definition.read_only
                    || tool.definition.require_approval
                {
                    can_parallelize = false;
                    break;
                }
                let ordinal = base_ordinal + index as u64;
                if let Some(prior) = self.replay.get(ordinal as usize) {
                    if prior.ordinal != ordinal
                        || prior.tool_id != *name
                        || prior.input != *input
                        || prior.version.as_deref() != Some(tool.definition.version.as_str())
                        || prior.status != super::CodeModeCallStatus::Completed
                        || prior.output.is_none()
                    {
                        can_parallelize = false;
                        break;
                    }
                    encoded_inputs.push(encoded);
                    resolved.push((ordinal, tool, prior.output.clone()));
                } else {
                    if tool.validate_input(input).is_err()
                        || tool
                            .validate_request_context(self.context.request_context())
                            .is_err()
                    {
                        can_parallelize = false;
                        break;
                    }
                    encoded_inputs.push(encoded);
                    resolved.push((ordinal, tool, None));
                }
            }
        }

        if !can_parallelize {
            let mut outputs = Vec::with_capacity(calls.len());
            for (name, input) in calls {
                outputs.push(self.invoke(name, input).await?);
            }
            return Ok(outputs);
        }

        // Acquire the host overlap guard once for the whole batch.
        if self
            .active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            *self.output_failure.lock().unwrap() =
                Some(failure("concurrent host calls are forbidden"));
            return Err(failure("concurrent host calls are forbidden"));
        }
        struct Active<'a>(&'a std::sync::atomic::AtomicBool);
        impl Drop for Active<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let active_guard = Active(&self.active);

        let fresh_count = resolved
            .iter()
            .filter(|(_, _, cached)| cached.is_none())
            .count();
        if fresh_count == 0 {
            self.ordinal.fetch_add(batch_len, Ordering::AcqRel);
            return Ok(resolved
                .into_iter()
                .map(|(_, _, cached)| cached.expect("verified replay output"))
                .collect());
        }

        // Atomically check outer status, reserve budget for the batch, and persist all `started`
        // rows in deterministic ordinal order before dispatching any handler.
        let mut tx = self.runtime.write_tx().await?;
        if self.closed.load(Ordering::Acquire)
            || self.context.is_cancelled()
            || tokio::time::Instant::now() >= self.deadline
        {
            return Err(failure("script execution is closed"));
        }
        let node_id: String = sqlx::query_scalar(
            "SELECT c.node_instance_id FROM calls c WHERE c.id=? AND c.run_id=? AND c.status='started' \
             AND NOT EXISTS (SELECT 1 FROM run_controls rc WHERE rc.run_id=c.run_id AND rc.stop_kind IS NOT NULL)",
        )
        .bind(self.context.tool_call_id())
        .bind(self.context.run_id())
        .fetch_optional(tx.db())
        .await?
        .ok_or_else(|| failure("script execution is no longer active"))?;

        if self
            .runtime
            .reserve_budget_in_tx(
                tx.db(),
                self.context.run_id(),
                0,
                fresh_count as u64,
                0,
                Some(0),
            )
            .await
            .is_err()
        {
            // Fall back to sequential dispatch so partial remaining budget still executes prefix
            // calls and records the first over-budget call cleanly as `rejected`.
            drop(tx);
            drop(active_guard);
            let mut outputs = Vec::with_capacity(calls.len());
            for (name, input) in calls {
                outputs.push(self.invoke(name, input).await?);
            }
            return Ok(outputs);
        }

        self.ordinal.fetch_add(batch_len, Ordering::AcqRel);
        let timestamp = crate::runtime::now();
        let mut fresh_jobs = Vec::with_capacity(fresh_count);
        let mut results: Vec<Option<Value>> = vec![None; calls.len()];

        for (index, (((name, input), encoded), (ordinal, tool, cached))) in calls
            .into_iter()
            .zip(encoded_inputs)
            .zip(resolved)
            .enumerate()
        {
            if let Some(output) = cached {
                results[index] = Some(output);
                continue;
            }
            let id = crate::CallId::from(format!("{}:code:{ordinal}", self.context.tool_call_id()));
            sqlx::query("INSERT INTO code_mode_calls (id,run_id,outer_call_id,ordinal,tool_id,version,input,status,output,error,created_at,updated_at) VALUES (?,?,?,?,?,?,?,'started',NULL,NULL,?,?)")
                .bind(&id)
                .bind(self.context.run_id())
                .bind(self.context.tool_call_id())
                .bind(ordinal as i64)
                .bind(&name)
                .bind(&tool.definition.version)
                .bind(&encoded)
                .bind(&timestamp)
                .bind(&timestamp)
                .execute(tx.db())
                .await?;
            fresh_jobs.push((index, id, tool, input));
        }
        tx.commit().await?;

        // Execute all fresh read-only handlers concurrently with a hard concurrency cap.
        let mut outcomes: Vec<Option<Result<Value>>> =
            (0..fresh_jobs.len()).map(|_| None).collect();
        let deadline = self.deadline;
        let base_context = self.context.clone();
        let mut join_set = tokio::task::JoinSet::new();
        let mut next_idx = 0usize;
        while next_idx < fresh_jobs.len() || !join_set.is_empty() {
            while next_idx < fresh_jobs.len() && join_set.len() < MAX_BATCH_CONCURRENCY {
                let job_idx = next_idx;
                next_idx += 1;
                let (_, id, tool, input) = &fresh_jobs[job_idx];
                let mut context = base_context.clone();
                context.tool_call_id = id.clone();
                let tool = tool.clone();
                let input = input.clone();
                join_set.spawn(async move {
                    let future =
                        std::panic::AssertUnwindSafe(async { tool.run(context.clone(), input).await })
                            .catch_unwind();
                    let result = tokio::select! {
                        biased;
                        _ = context.cancelled() => Err(Error::Internal("host tool cancelled after dispatch".into())),
                        result = future => result.unwrap_or_else(|_| Err(Error::Internal("host tool panicked".into()))),
                        _ = tokio::time::sleep_until(deadline) => Err(Error::Internal("host tool timed out after dispatch".into())),
                    };
                    (job_idx, result)
                });
            }
            if let Some(joined) = join_set.join_next().await {
                match joined {
                    Ok((job_idx, outcome)) => outcomes[job_idx] = Some(outcome),
                    Err(_) => {
                        return Err(Error::Internal(
                            "host tool batch worker exited unexpectedly".into(),
                        ));
                    }
                }
            }
        }

        // Apply processors/formatters and commit every row in deterministic ordinal order.
        let mut first_error: Option<Error> = None;
        let mut tx = self.runtime.write_tx().await?;
        let finish_time = crate::runtime::now();
        for ((index, id, tool, _), outcome) in fresh_jobs.into_iter().zip(outcomes) {
            let outcome = outcome.unwrap_or_else(|| {
                Err(Error::Internal(
                    "host tool did not produce an outcome".into(),
                ))
            });
            let projected = match outcome {
                Ok(output) => {
                    let context = crate::processors::ProcessorContext {
                        run_id: self.context.run_id().to_owned(),
                        node_instance_id: node_id.clone(),
                        stage: crate::processors::ProcessorStage::ToolResult,
                        request_context: self.context.request_context().clone(),
                    };
                    match self.runtime.project_code_mode_result(
                        &tool,
                        &context,
                        &self.processors,
                        output,
                        self.limits.max_result_bytes,
                    ) {
                        Ok(output) => Ok(output),
                        Err(error) => {
                            let error = match error {
                                Error::ProcessorAbort { .. } => error,
                                _ => Error::KnownToolFailure {
                                    code: crate::ErrorCode::custom("code_mode_projection_failed"),
                                    message: "host tool result processing failed".into(),
                                    retryable: false,
                                },
                            };
                            let mut slot = self.output_failure.lock().unwrap();
                            if slot.is_none() {
                                *slot = Some(error);
                            }
                            Err(failure("host tool result processing failed"))
                        }
                    }
                }
                err => err,
            };
            let status = match &projected {
                Ok(_) => "completed",
                Err(Error::KnownToolFailure { .. }) => "failed",
                Err(_) => "outcome_unknown",
            };
            if status == "outcome_unknown" {
                self.uncertain.store(true, Ordering::Release);
            }
            let changed = sqlx::query("UPDATE code_mode_calls SET status=?,output=?,error=?,updated_at=? WHERE id=? AND status='started'")
                .bind(status)
                .bind(projected.as_ref().ok().map(crate::runtime::encode).transpose()?)
                .bind(projected.as_ref().err().map(ToString::to_string))
                .bind(&finish_time)
                .bind(&id)
                .execute(tx.db())
                .await?;
            if changed.rows_affected() != 1 {
                self.uncertain.store(true, Ordering::Release);
                return Err(Error::Internal(
                    "host tool completion lost ownership".into(),
                ));
            }
            match projected {
                Ok(output) => results[index] = Some(output),
                Err(Error::KnownToolFailure { .. }) => {
                    if first_error.is_none() {
                        first_error = Some(failure("host tool failed"));
                    }
                }
                Err(_) => {
                    first_error = Some(Error::Internal("host tool outcome is unknown".into()));
                }
            }
        }
        tx.commit().await?;
        drop(active_guard);

        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(results
            .into_iter()
            .map(|value| value.expect("every batch call produced a value"))
            .collect())
    }
}
