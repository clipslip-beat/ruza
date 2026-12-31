//! Candidate responses are persisted and reviewed first; only after all guardrails accept can they enter Rig and tool dispatch.
use super::{AgentCheckpoint, AgentDefinition, ModelTurn, decode_agent_state, encode_agent_state};
use crate::processors::{
    OutputStepContext, OutputStepDecision, OutputStepResponse, OutputStepToolCall, ProcessorStage,
};
use crate::{Error, Result, RunStatus};
use rig_core::message::{AssistantContent, Message};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;

const MAX_PRIVATE_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct GuardrailState {
    pub rejected_requests_total: usize,
    pub retry_count: usize,
    pub phase: ReviewPhase,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub(super) enum ReviewPhase {
    #[default]
    Ready,
    Reviewing(Box<ReviewState>),
    Terminated(Termination),
    /// Durable stop intent has settled candidate usage; does not indicate active guardrail rejection or alter the stop reason.
    Stopped,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct ReviewState {
    /// Original model request identity; the worker claim may change when resuming review.
    pub attempt_id: String,
    pub message_id: String,
    pub turn: usize,
    pub request_number: usize,
    pub candidate: ModelTurn,
    /// The model that answered; absent in checkpoints written before it was recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// The candidate was reused from the response cache.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cached: bool,
    pub next_processor: usize,
    pub revision: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Termination {
    processor_id: String,
    kind: TerminationKind,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum TerminationKind {
    Abort,
    RetryBudgetExhausted,
    ExecutionFailure,
}

impl Termination {
    pub(super) fn error(&self) -> Error {
        match self.kind {
            TerminationKind::Abort | TerminationKind::RetryBudgetExhausted => {
                Error::ProcessorAbort {
                    processor_id: self.processor_id.clone(),
                }
            }
            TerminationKind::ExecutionFailure => Error::Invalid(format!(
                "processor {} failed to execute candidate review",
                self.processor_id
            )),
        }
    }
}

pub(super) fn request_number(state: &AgentCheckpoint, turn: usize) -> Result<usize> {
    turn.checked_add(
        state
            .guardrail
            .as_ref()
            .map_or(0, |g| g.rejected_requests_total),
    )
    .ok_or_else(|| Error::Invalid("model request count overflow".into()))
}

pub(super) fn validate_candidate(candidate: &ModelTurn) -> Result<()> {
    if serde_json::to_vec(candidate)?.len() > MAX_PRIVATE_BYTES {
        return Err(Error::Invalid(
            "model candidate response exceeds size limit".into(),
        ));
    }
    Ok(())
}

pub(super) fn project(candidate: &ModelTurn) -> Result<OutputStepResponse> {
    let mut text = String::new();
    let mut tool_calls = Vec::new();
    for item in &candidate.choice {
        match item {
            AssistantContent::Text(part) => text.push_str(&part.text),
            AssistantContent::ToolCall(call) => tool_calls.push(OutputStepToolCall {
                id: call.id.to_string(),
                name: call.function.name.as_str().to_owned(),
                arguments: call.function.arguments_value(),
            }),
            _ => {}
        }
    }
    Ok(OutputStepResponse {
        text,
        tool_calls,
        finish_reason: super::public_finish_reason(candidate.finish_reason.as_ref()),
        usage: serde_json::to_value(candidate.usage)?,
    })
}

/// Feedback enters only the private request projection; Rig stays at the same `AwaitingModel`.
fn append_feedback(checkpoint: &mut AgentCheckpoint, feedback: String) -> Result<()> {
    let step = checkpoint
        .step
        .as_mut()
        .ok_or_else(|| Error::Conflict("candidate review is missing a valid request".into()))?;
    let effective = step
        .effective
        .as_mut()
        .ok_or_else(|| Error::Conflict("candidate review is missing a model request".into()))?;
    let message = Arc::new(Message::user(feedback));
    step.input.messages.push(message.clone());
    effective.messages.push(message);
    if serde_json::to_vec(&step.input)?.len() > MAX_PRIVATE_BYTES
        || serde_json::to_vec(effective)?.len() > MAX_PRIVATE_BYTES
    {
        return Err(Error::Invalid("retry request exceeds size limit".into()));
    }
    Ok(())
}

pub(super) fn text_batches(text: &str) -> Vec<&str> {
    let mut result = Vec::new();
    let mut start = 0;
    while start < text.len() {
        let mut end = (start + 4096).min(text.len());
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        result.push(&text[start..end]);
        start = end;
    }
    result
}

impl crate::Runtime {
    pub(crate) async fn recover_stopped_agent_candidates_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    ) -> Result<()> {
        // Scan the candidate index range only once instead of repeatedly scanning snapshot tables per historical stop record.
        let run_ids: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT a.run_id FROM agent_snapshots a JOIN run_controls c ON c.run_id=a.run_id WHERE json_extract(a.snapshot,'$.guardrail.phase.kind')='reviewing'",
        )
        .fetch_all(&mut **tx)
        .await?;
        for run_id in run_ids {
            let stored: String = sqlx::query_scalar("SELECT data FROM runs WHERE id=?")
                .bind(run_id)
                .fetch_one(&mut **tx)
                .await?;
            let mut run = crate::runtime::decode(&stored)?;
            Self::settle_stopped_agent_candidates_in_tx(tx, &mut run).await?;
        }
        Ok(())
    }

    /// Discards the candidate and records usage only when a durable stop intent exists; caller owns the write transaction and stop-state projection.
    /// Does not touch claim/token: live guardrails still exit under their own ownership, and cold recovery can call this independently.
    pub(crate) async fn settle_stopped_agent_candidates_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run: &mut crate::Run,
    ) -> Result<()> {
        let stopped: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM run_controls WHERE run_id=?)")
                .bind(&run.id)
                .fetch_one(&mut **tx)
                .await?;
        if !stopped {
            return Ok(());
        }
        let candidates: Vec<(String, String)> = sqlx::query_as(
            "SELECT a.node_instance_id,a.snapshot FROM node_instances n JOIN agent_snapshots a ON a.node_instance_id=n.id AND a.run_id=n.run_id WHERE n.run_id=? AND json_extract(a.snapshot,'$.guardrail.phase.kind')='reviewing'",
        )
        .bind(&run.id)
        .fetch_all(&mut **tx)
        .await?;
        for (node_id, stored) in candidates {
            let mut checkpoint = decode_agent_state(&stored)?;
            let Some(state) = checkpoint.guardrail.as_mut() else {
                return Err(Error::Conflict(
                    "candidate to stop is missing review state".into(),
                ));
            };
            let ReviewPhase::Reviewing(review) =
                std::mem::replace(&mut state.phase, ReviewPhase::Stopped)
            else {
                return Err(Error::Conflict("candidate to stop stage mismatch".into()));
            };
            let retry_count = state.retry_count;
            let changed = sqlx::query("UPDATE agent_snapshots SET snapshot=? WHERE node_instance_id=? AND run_id=? AND snapshot=?")
                .bind(encode_agent_state(&checkpoint)?).bind(&node_id).bind(&run.id).bind(&stored)
                .execute(&mut **tx).await?;
            if changed.rows_affected() != 1 {
                return Err(Error::Conflict(
                    "candidate to stop checkpoint has changed".into(),
                ));
            }
            Self::save(tx, run, crate::EventKind::StepFinish,
                json!({"turn":review.turn,"attempt_id":review.attempt_id,"message_id":review.message_id,
                    "model":review.model,"usage":super::step_usage(&review.candidate.usage, review.cached)?,"cached":review.cached,"finish_reason":super::public_finish_reason(review.candidate.finish_reason.as_ref()),
                    "node_instance_id":node_id,"decision":"stopped","request_number":review.request_number,
                    "retry_count":retry_count})).await?;
        }
        Ok(())
    }

    /// Oversized full responses must still be accounted for and saved with a failure fence so they cannot recover as unreceived requests.
    pub(super) async fn reject_agent_candidate(
        &self,
        run: &mut crate::Run,
        node_id: &str,
        agent: &AgentDefinition,
        checkpoint: &mut AgentCheckpoint,
        review: &ReviewState,
    ) -> Result<Error> {
        let references = self
            .inner
            .registry
            .processors
            .references_for_stage(&agent.output_processors, ProcessorStage::OutputStep)?;
        let reference = references
            .first()
            .ok_or_else(|| Error::Conflict("candidate review processor is missing".into()))?;
        let termination = Termination {
            processor_id: reference.id.clone(),
            kind: TerminationKind::ExecutionFailure,
        };
        let error = termination.error();
        checkpoint
            .guardrail
            .as_mut()
            .ok_or_else(|| Error::Conflict("candidate review state is missing".into()))?
            .phase = ReviewPhase::Terminated(termination);
        let mut tx = self
            .inner
            .pool
            .begin_with(crate::runtime::BEGIN_WRITE)
            .await?;
        sqlx::query("UPDATE agent_snapshots SET snapshot=? WHERE node_instance_id=? AND run_id=?")
            .bind(encode_agent_state(checkpoint)?)
            .bind(node_id)
            .bind(&run.id)
            .execute(&mut *tx)
            .await?;
        Self::save(&mut tx, run, crate::EventKind::StepFinish,
            json!({"turn":review.turn,"attempt_id":review.attempt_id,"message_id":review.message_id,
                "model":review.model,"usage":super::step_usage(&review.candidate.usage, review.cached)?,"cached":review.cached,"finish_reason":super::public_finish_reason(review.candidate.finish_reason.as_ref()),
                "node_instance_id":node_id,"decision":"terminated","request_number":review.request_number,
                "retry_count":checkpoint.guardrail.as_ref().map_or(0, |state| state.retry_count)})).await?;
        Self::record_guardrail_stop_in_tx(&mut tx, run, &reference.id, true).await?;
        sqlx::query(
            "DELETE FROM agent_attempts WHERE node_instance_id=? AND run_id=? AND attempt_id=?",
        )
        .bind(node_id)
        .bind(&run.id)
        .bind(&review.attempt_id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        self.wake();
        Ok(error)
    }

    /// Advances only one guardrail at a time; the next runs only after the cursor commits. Holds no locks or transactions while waiting.
    pub(super) async fn review_agent_candidate(
        &self,
        run_id: &crate::RunId,
        node_id: &str,
        agent: &AgentDefinition,
        owned_attempt: &std::sync::Mutex<Option<String>>,
    ) -> Result<bool> {
        use crate::runtime::{IdKind, decode, now, typed_id};
        let guard = self.inner.gate.lock().await;
        let mut run = self.get_run(run_id).await?;
        let stored: String = sqlx::query_scalar(
            "SELECT snapshot FROM agent_snapshots WHERE node_instance_id=? AND run_id=?",
        )
        .bind(node_id)
        .bind(run_id)
        .fetch_one(&self.inner.pool)
        .await?;
        let mut checkpoint = decode_agent_state(&stored)?;
        let state = checkpoint
            .guardrail
            .as_ref()
            .ok_or_else(|| Error::Conflict("review state is missing".into()))?;
        let ReviewPhase::Reviewing(review) = &state.phase else {
            return Ok(true);
        };
        let review = (**review).clone();
        let retry_count = state.retry_count;
        let references = self
            .inner
            .registry
            .processors
            .references_for_stage(&agent.output_processors, ProcessorStage::OutputStep)?;
        let reference = references.get(review.next_processor).ok_or_else(|| {
            Error::Conflict("review cursor does not match processor definition".into())
        })?;
        let stopped: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM run_controls WHERE run_id=?)")
                .bind(run_id)
                .fetch_one(&self.inner.pool)
                .await?;
        let node_status: String =
            sqlx::query_scalar("SELECT status FROM node_instances WHERE id=? AND run_id=?")
                .bind(node_id)
                .bind(run_id)
                .fetch_one(&self.inner.pool)
                .await?;
        let node_status: crate::NodeStatus = decode(&node_status)?;
        if self.inner.shutdown.is_cancelled()
            || stopped
            || !matches!(
                node_status,
                crate::NodeStatus::Pending | crate::NodeStatus::Running
            )
            || !matches!(
                run.status,
                RunStatus::Waiting | RunStatus::Running | RunStatus::Suspended
            )
        {
            let owned = owned_attempt.lock().unwrap().take();
            if let Some(claim) = owned {
                let mut tx = self
                    .inner
                    .pool
                    .begin_with(crate::runtime::BEGIN_WRITE)
                    .await?;
                let removed = sqlx::query("DELETE FROM agent_attempts WHERE node_instance_id=? AND run_id=? AND attempt_id=?")
                    .bind(node_id).bind(run_id).bind(claim).execute(&mut *tx).await?;
                if removed.rows_affected() == 1 {
                    self.finish_tool(&format!("model:{node_id}"));
                }
                Self::reconcile_agent_scope(&mut tx, run_id, node_id).await?;
                Self::reconcile_stop(&mut tx, &mut run).await?;
                tx.commit().await?;
                self.wake();
            }
            return Ok(false);
        }
        let existing: Option<String> = sqlx::query_scalar(
            "SELECT attempt_id FROM agent_attempts WHERE node_instance_id=? AND run_id=?",
        )
        .bind(node_id)
        .bind(run_id)
        .fetch_optional(&self.inner.pool)
        .await?;
        let owned = owned_attempt.lock().unwrap().clone();
        let claim = if let Some(existing) = existing {
            if owned.as_deref() != Some(existing.as_str()) {
                return Ok(false);
            }
            existing
        } else {
            let claim = typed_id(IdKind::Attempt);
            let mut tx = self
                .inner
                .pool
                .begin_with(crate::runtime::BEGIN_WRITE)
                .await?;
            sqlx::query("INSERT INTO agent_attempts(node_instance_id,run_id,attempt_id,message_id) VALUES (?,?,?,?)")
                .bind(node_id).bind(run_id).bind(&claim).bind(&review.message_id).execute(&mut *tx).await?;
            sqlx::query(
                "UPDATE node_instances SET status=?,revision=revision+1,updated_at=? WHERE id=?",
            )
            .bind(crate::runtime::encode(&crate::NodeStatus::Running)?)
            .bind(now())
            .bind(node_id)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            *owned_attempt.lock().unwrap() = Some(claim.clone());
            claim
        };
        let request: String = sqlx::query_scalar("SELECT request FROM runs WHERE id=?")
            .bind(run_id)
            .fetch_one(&self.inner.pool)
            .await?;
        let request: crate::StartRun = decode(&request)?;
        let context = OutputStepContext {
            run_id: run_id.into(),
            node_instance_id: node_id.into(),
            turn: review.turn,
            request_number: review.request_number,
            retry_count,
            request_context: request.request_context,
        };
        let response = project(&review.candidate)?;
        let model_key = format!("model:{node_id}");
        let cancelled = self.begin_model(&model_key);
        drop(guard);
        let decision = tokio::select! {
            biased;
            _ = cancelled.cancelled() => None,
            stopped = self.wait_agent_stop(run_id) => { stopped?; None },
            result = tokio::time::timeout(
                std::time::Duration::from_millis(agent.model_settings.timeout.step_ms),
                self.inner.registry.processors.process_output_step(reference, context, response),
            ) => Some(result.unwrap_or_else(|_| Err(Error::Invalid("candidate review timed out".into())))),
        };
        let guard = self.inner.gate.lock().await;
        let was_cancelled = cancelled.is_cancelled();
        let current_claim: Option<String> = sqlx::query_scalar(
            "SELECT attempt_id FROM agent_attempts WHERE node_instance_id=? AND run_id=?",
        )
        .bind(node_id)
        .bind(run_id)
        .fetch_optional(&self.inner.pool)
        .await?;
        if current_claim.as_deref() != Some(claim.as_str()) {
            return Ok(false);
        }
        self.finish_tool(&model_key);
        run = self.get_run(run_id).await?;
        let stopped: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM run_controls WHERE run_id=?)")
                .bind(run_id)
                .fetch_one(&self.inner.pool)
                .await?;
        let latest: String = sqlx::query_scalar(
            "SELECT snapshot FROM agent_snapshots WHERE node_instance_id=? AND run_id=?",
        )
        .bind(node_id)
        .bind(run_id)
        .fetch_one(&self.inner.pool)
        .await?;
        let node_status: String =
            sqlx::query_scalar("SELECT status FROM node_instances WHERE id=? AND run_id=?")
                .bind(node_id)
                .bind(run_id)
                .fetch_one(&self.inner.pool)
                .await?;
        let node_status: crate::NodeStatus = decode(&node_status)?;
        if decision.is_none()
            || was_cancelled
            || stopped
            || self.inner.shutdown.is_cancelled()
            || !matches!(
                run.status,
                RunStatus::Waiting | RunStatus::Running | RunStatus::Suspended
            )
            || latest != stored
            || node_status != crate::NodeStatus::Running
        {
            let mut tx = self
                .inner
                .pool
                .begin_with(crate::runtime::BEGIN_WRITE)
                .await?;
            sqlx::query("DELETE FROM agent_attempts WHERE node_instance_id=? AND attempt_id=?")
                .bind(node_id)
                .bind(&claim)
                .execute(&mut *tx)
                .await?;
            Self::reconcile_agent_scope(&mut tx, run_id, node_id).await?;
            Self::reconcile_stop(&mut tx, &mut run).await?;
            tx.commit().await?;
            *owned_attempt.lock().unwrap() = None;
            self.wake();
            return Ok(false);
        }
        let mut terminal = None;
        let mut accepted = false;
        let mut finished = true;
        let mut refused_calls = Vec::new();
        let phase;
        match decision.expect("review cancellation already handled") {
            Ok(OutputStepDecision::Accept) if review.next_processor + 1 < references.len() => {
                let state = checkpoint
                    .guardrail
                    .as_mut()
                    .expect("review state validated");
                let ReviewPhase::Reviewing(review) = &mut state.phase else {
                    unreachable!()
                };
                review.next_processor += 1;
                review.revision = review
                    .revision
                    .checked_add(1)
                    .ok_or_else(|| Error::Invalid("review revision overflow".into()))?;
                finished = false;
                phase = "processor_accept";
            }
            Ok(OutputStepDecision::Accept) => {
                let mut next = checkpoint.state.clone();
                if let Ok(refused) = super::accept_turn(&mut next, review.candidate.clone()) {
                    refused_calls = refused;
                    checkpoint.state = next;
                    let state = checkpoint
                        .guardrail
                        .as_mut()
                        .expect("review state validated");
                    state.phase = ReviewPhase::Ready;
                    state.retry_count = 0;
                    accepted = true;
                    phase = "accept";
                } else {
                    terminal = Some(TerminationKind::ExecutionFailure);
                    phase = "terminated";
                }
            }
            Ok(OutputStepDecision::Retry { feedback }) => {
                if retry_count >= agent.max_processor_retries
                    || review.request_number >= agent.max_steps
                {
                    terminal = Some(TerminationKind::RetryBudgetExhausted);
                    phase = "terminated";
                } else {
                    let mut next = checkpoint.clone();
                    if append_feedback(&mut next, feedback).is_err() {
                        terminal = Some(TerminationKind::ExecutionFailure);
                        phase = "terminated";
                    } else {
                        let state = next.guardrail.as_mut().expect("review state validated");
                        state.retry_count = retry_count
                            .checked_add(1)
                            .ok_or_else(|| Error::Invalid("review retry count overflow".into()))?;
                        state.rejected_requests_total = state
                            .rejected_requests_total
                            .checked_add(1)
                            .ok_or_else(|| {
                                Error::Invalid("total review retry count overflow".into())
                            })?;
                        state.phase = ReviewPhase::Ready;
                        checkpoint = next;
                        phase = "retry";
                    }
                }
            }
            Ok(OutputStepDecision::Abort) => {
                terminal = Some(TerminationKind::Abort);
                phase = "terminated";
            }
            Err(_) => {
                terminal = Some(TerminationKind::ExecutionFailure);
                phase = "terminated";
            }
        }
        if let Some(kind) = terminal {
            checkpoint
                .guardrail
                .as_mut()
                .expect("review state validated")
                .phase = ReviewPhase::Terminated(Termination {
                processor_id: reference.id.clone(),
                kind,
            });
        }
        let mut tx = self
            .inner
            .pool
            .begin_with(crate::runtime::BEGIN_WRITE)
            .await?;
        let changed = sqlx::query("UPDATE agent_snapshots SET snapshot=? WHERE node_instance_id=? AND run_id=? AND snapshot=?")
            .bind(encode_agent_state(&checkpoint)?).bind(node_id).bind(run_id).bind(&stored).execute(&mut *tx).await?;
        if changed.rows_affected() != 1 {
            return Err(Error::Conflict(
                "candidate review checkpoint has changed".into(),
            ));
        }
        if let Some(GuardrailState {
            phase: ReviewPhase::Terminated(termination),
            ..
        }) = &checkpoint.guardrail
        {
            Self::record_guardrail_stop_in_tx(
                &mut tx,
                &mut run,
                &termination.processor_id,
                matches!(termination.kind, TerminationKind::ExecutionFailure),
            )
            .await?;
        }
        if finished {
            // Final output transform retains veto power; raw text cannot be released early while Output processors exist.
            if accepted
                && !self
                    .inner
                    .registry
                    .processors
                    .has_stage(&agent.output_processors, ProcessorStage::Output)?
            {
                let text = project(&review.candidate)?.text;
                for text in text_batches(&text) {
                    Self::save(&mut tx, &mut run, crate::EventKind::TextDelta,
                        json!({"message_id":review.message_id,"attempt_id":review.attempt_id,"text":text})).await?;
                }
            }
            Self::save(&mut tx, &mut run, crate::EventKind::StepFinish,
                json!({"turn":review.turn,"attempt_id":review.attempt_id,"message_id":review.message_id,
                    "model":review.model,"usage":super::step_usage(&review.candidate.usage, review.cached)?,"cached":review.cached,"finish_reason":super::public_finish_reason(review.candidate.finish_reason.as_ref()),
                    "node_instance_id":node_id,"decision":phase,"request_number":review.request_number,"retry_count":retry_count})).await?;
            for refused in refused_calls {
                Self::save(
                    &mut tx,
                    &mut run,
                    crate::EventKind::RuzaToolInvalid,
                    refused,
                )
                .await?;
            }
            sqlx::query(
                "DELETE FROM agent_attempts WHERE node_instance_id=? AND run_id=? AND attempt_id=?",
            )
            .bind(node_id)
            .bind(run_id)
            .bind(&claim)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        if finished {
            *owned_attempt.lock().unwrap() = None;
        }
        self.wake();
        drop(guard);
        #[cfg(feature = "test-hooks")]
        test_barrier(phase, run_id, node_id).await?;
        if let Some(GuardrailState {
            phase: ReviewPhase::Terminated(termination),
            ..
        }) = &checkpoint.guardrail
        {
            return Err(termination.error());
        }
        Ok(true)
    }
}

#[cfg(feature = "test-hooks")]
pub(super) async fn test_barrier(phase: &str, run_id: &crate::RunId, node_id: &str) -> Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};
    static ENTERED: AtomicBool = AtomicBool::new(false);
    if std::env::var("RUZA_TEST_GUARDRAIL_PHASE").ok().as_deref() != Some(phase) {
        return Ok(());
    }
    let Some(dir) = std::env::var_os("RUZA_TEST_GUARDRAIL_BARRIER") else {
        return Ok(());
    };
    if ENTERED.swap(true, Ordering::SeqCst) {
        return Ok(());
    }
    let dir = std::path::PathBuf::from(dir);
    std::fs::write(
        dir.join("ready"),
        serde_json::to_vec(&json!({"phase":phase,"run_id":run_id,"node_id":node_id}))?,
    )?;
    while !dir.join("release").exists() {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::{AgentStepCheckpoint, EffectiveAgentRequest, ScriptedTurn};
    use rig_agent::run::{AgentRun, AgentRunStep, RunSpec, prepare_request};

    #[tokio::test]
    async fn stopped_candidate_usage_rolls_back_and_recovers_once_without_live_worker() {
        use crate::{AgentModel, Registry, Runtime, StartRun, Target, TargetKind};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;
        use tokio::sync::Notify;

        fn registry(entered: Arc<Notify>, checks: Arc<AtomicUsize>) -> Registry {
            let mut registry = Registry::new();
            registry
                .processors_mut()
                .register_output_step("review", "1", json!({}), move |_, _, _| {
                    entered.notify_one();
                    checks.fetch_add(1, Ordering::SeqCst);
                    std::future::pending::<Result<OutputStepDecision>>()
                })
                .unwrap();
            registry
                .register_agent(
                    AgentDefinition::new(
                        "reviewed",
                        "1",
                        AgentModel::Scripted {
                            turns: vec![ScriptedTurn::text("unaccepted private body")],
                        },
                    )
                    .with_output_processors(vec![
                        crate::processors::ProcessorRef::new("review", "1", json!({})),
                    ]),
                )
                .unwrap();
            registry
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stopped-usage.sqlite");
        let entered = Arc::new(Notify::new());
        let checks = Arc::new(AtomicUsize::new(0));
        let runtime = Runtime::open(&path, registry(entered.clone(), checks.clone()))
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "usage",
                thread.id,
                Target::new(TargetKind::Agent, "reviewed"),
                json!("check"),
            ))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
        let original: (String, String) =
            sqlx::query_as("SELECT node_instance_id,snapshot FROM agent_snapshots WHERE run_id=?")
                .bind(&run.id)
                .fetch_one(&runtime.inner.pool)
                .await
                .unwrap();
        assert!(matches!(
            decode_agent_state(&original.1)
                .unwrap()
                .guardrail
                .unwrap()
                .phase,
            ReviewPhase::Reviewing(_)
        ));
        let mut current = runtime.get_run(&run.id).await.unwrap();
        let before = current.last_seq;
        let mut tx = runtime
            .inner
            .pool
            .begin_with(crate::runtime::BEGIN_WRITE)
            .await
            .unwrap();
        // On pure shutdown without a stop intent, known candidates must still be retained for the next review.
        Runtime::settle_stopped_agent_candidates_in_tx(&mut tx, &mut current)
            .await
            .unwrap();
        assert_eq!(current.last_seq, before);
        let untouched: String =
            sqlx::query_scalar("SELECT snapshot FROM agent_snapshots WHERE node_instance_id=?")
                .bind(&original.0)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(untouched, original.1);
        sqlx::query(
            "INSERT INTO run_controls(run_id,stop_kind,error,requested_at) VALUES (?,?,NULL,?)",
        )
        .bind(&run.id)
        .bind(crate::runtime::encode(&crate::StopKind::Canceled).unwrap())
        .bind(crate::runtime::now())
        .execute(&mut *tx)
        .await
        .unwrap();
        sqlx::query("INSERT INTO agent_attempts(node_instance_id,run_id,attempt_id,message_id) VALUES (?,?,?,?)")
            .bind(&original.0).bind(&run.id).bind("another-owner").bind("message")
            .execute(&mut *tx).await.unwrap();
        Runtime::settle_stopped_agent_candidates_in_tx(&mut tx, &mut current)
            .await
            .unwrap();
        Runtime::settle_stopped_agent_candidates_in_tx(&mut tx, &mut current)
            .await
            .unwrap();
        assert_eq!(current.last_seq, before + 1);
        let claim: String =
            sqlx::query_scalar("SELECT attempt_id FROM agent_attempts WHERE node_instance_id=?")
                .bind(&original.0)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(claim, "another-owner");
        tx.rollback().await.unwrap();
        let rolled_back: String =
            sqlx::query_scalar("SELECT snapshot FROM agent_snapshots WHERE node_instance_id=?")
                .bind(&original.0)
                .fetch_one(&runtime.inner.pool)
                .await
                .unwrap();
        assert_eq!(rolled_back, original.1);
        assert_eq!(runtime.get_run(&run.id).await.unwrap().last_seq, before);
        // Simulate a process exit window where a stop intent is committed without a live worker settling it.
        sqlx::query(
            "INSERT INTO run_controls(run_id,stop_kind,error,requested_at) VALUES (?,?,NULL,?)",
        )
        .bind(&run.id)
        .bind(crate::runtime::encode(&crate::StopKind::Canceled).unwrap())
        .bind(crate::runtime::now())
        .execute(&runtime.inner.pool)
        .await
        .unwrap();
        drop(runtime);
        for _ in 0..2 {
            crate::workspace_files::wait_for_release(&path).await;
            let reopened = Runtime::open(&path, registry(entered.clone(), checks.clone()))
                .await
                .unwrap();
            let settled = reopened.get_run(&run.id).await.unwrap();
            assert_eq!(settled.status, RunStatus::Canceled);
            let events = reopened.events(&run.id, 0, 1000).await.unwrap().events;
            let finishes: Vec<_> = events
                .iter()
                .filter(|event| event.event_type == "step-finish")
                .collect();
            assert_eq!(finishes.len(), 1);
            assert_eq!(finishes[0].payload["decision"], "stopped");
            assert!(
                !serde_json::to_string(&events)
                    .unwrap()
                    .contains("unaccepted private body")
            );
            let saved: String =
                sqlx::query_scalar("SELECT snapshot FROM agent_snapshots WHERE node_instance_id=?")
                    .bind(&original.0)
                    .fetch_one(&reopened.inner.pool)
                    .await
                    .unwrap();
            assert!(matches!(
                decode_agent_state(&saved).unwrap().guardrail.unwrap().phase,
                ReviewPhase::Stopped
            ));
            assert!(!saved.contains("unaccepted private body"));
            assert_eq!(checks.load(Ordering::SeqCst), 1);
            reopened.shutdown(Duration::from_secs(5)).await.unwrap();
        }
    }

    fn pending_candidate() -> AgentCheckpoint {
        let mut state = AgentRun::new("user request").max_turns(4);
        assert!(matches!(
            state.next_step().unwrap(),
            AgentRunStep::CallModel { turn: 1, .. }
        ));
        let tools = vec![Arc::new(rig_core::completion::ToolDefinition::new(
            rig_core::message::ToolName::new("guarded").unwrap(),
            "review required",
            json!({"type":"object"}),
        ))];
        state.advertise_tools(1, tools.clone());
        let prepared = prepare_request(
            &RunSpec::new(),
            &Default::default(),
            "user request",
            &[],
            tools,
            None,
            None,
        )
        .unwrap();
        let mut candidate = ScriptedTurn::text("rejected body")
            .with_tool_call(
                "private-call",
                "guarded",
                json!({"value":"rejected tool arguments"}),
            )
            .into_model_turn(prepared.policy)
            .unwrap();
        candidate.raw = json!({"private_provider_data":{"signed":"non-projectable raw payload"}});
        candidate.identity.response_id = Some("provider-response".into());
        let input = EffectiveAgentRequest {
            instructions: "instructions".into(),
            messages: vec![Arc::new(Message::user("user request"))],
        };
        AgentCheckpoint {
            state,
            step: Some(AgentStepCheckpoint {
                turn: 1,
                rig_message_count: 1,
                input: input.clone(),
                effective: Some(input),
            }),
            guardrail: Some(GuardrailState {
                rejected_requests_total: 0,
                retry_count: 0,
                phase: ReviewPhase::Reviewing(Box::new(ReviewState {
                    attempt_id: "original-attempt".into(),
                    message_id: "candidate-message".into(),
                    turn: 1,
                    request_number: 1,
                    candidate,
                    model: Some("test/model".into()),
                    cached: false,
                    next_processor: 1,
                    revision: 7,
                })),
            }),
            context: None,
            unreviewed_input: None,
        }
    }

    #[test]
    fn checkpoint_keeps_private_candidate_and_committed_cursor_outside_rig() {
        let checkpoint = pending_candidate();
        let encoded = encode_agent_state(&checkpoint).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&encoded).unwrap()["format_version"],
            3
        );
        let mut restored = decode_agent_state(&encoded).unwrap();
        let ReviewPhase::Reviewing(review) = &restored.guardrail.as_ref().unwrap().phase else {
            panic!("missing candidate")
        };
        assert_eq!(review.next_processor, 1);
        assert_eq!(review.revision, 7);
        assert_eq!(
            review.candidate.identity.response_id.as_deref(),
            Some("provider-response")
        );
        assert_eq!(
            review.candidate.raw["private_provider_data"]["signed"],
            "non-projectable raw payload"
        );
        assert!(
            !serde_json::to_string(&project(&review.candidate).unwrap())
                .unwrap()
                .contains("non-projectable raw payload")
        );
        assert!(matches!(
            restored.next_step().unwrap(),
            AgentRunStep::CallModel { turn: 1, .. }
        ));
        assert!(restored.completion_calls().is_empty());
        assert!(
            !serde_json::to_string(restored.messages())
                .unwrap()
                .contains("rejected body")
        );
    }

    #[test]
    fn retry_feedback_survives_reopen_without_ingesting_rejected_turn() {
        let mut checkpoint = pending_candidate();
        append_feedback(&mut checkpoint, "please recheck the arguments".into()).unwrap();
        let state = checkpoint.guardrail.as_mut().unwrap();
        state.phase = ReviewPhase::Ready;
        state.retry_count = 1;
        state.rejected_requests_total = 1;
        let mut restored = decode_agent_state(&encode_agent_state(&checkpoint).unwrap()).unwrap();
        assert_eq!(request_number(&restored, 1).unwrap(), 2);
        assert!(matches!(
            restored.next_step().unwrap(),
            AgentRunStep::CallModel { turn: 1, .. }
        ));
        let step = restored.step.as_ref().unwrap();
        assert_eq!(step.rig_message_count, 1);
        assert_eq!(step.input.messages.len(), 2);
        let request = serde_json::to_string(step.effective.as_ref().unwrap()).unwrap();
        assert_eq!(request.matches("please recheck the arguments").count(), 1);
        assert!(!request.contains("rejected body"));
        assert!(!request.contains("rejected tool arguments"));
        assert!(!request.contains("non-projectable raw payload"));
        assert!(restored.completion_calls().is_empty());
    }

    #[test]
    fn candidate_limit_includes_provider_raw_and_utf8_batches_preserve_text() {
        let checkpoint = pending_candidate();
        let ReviewPhase::Reviewing(review) = &checkpoint.guardrail.as_ref().unwrap().phase else {
            panic!("missing candidate")
        };
        let mut candidate = review.candidate.clone();
        candidate.raw = json!({"raw":"x".repeat(MAX_PRIVATE_BYTES)});
        assert!(validate_candidate(&candidate).is_err());
        let text = "你好🌱".repeat(1300);
        let batches = text_batches(&text);
        assert!(
            batches
                .iter()
                .all(|part| !part.is_empty() && part.len() <= 4096)
        );
        assert_eq!(batches.concat(), text);
    }

    #[test]
    fn terminated_checkpoint_replays_decision_without_provider_body() {
        let mut checkpoint = pending_candidate();
        checkpoint.guardrail.as_mut().unwrap().phase = ReviewPhase::Terminated(Termination {
            processor_id: "review".into(),
            kind: TerminationKind::RetryBudgetExhausted,
        });
        let encoded = encode_agent_state(&checkpoint).unwrap();
        assert!(!encoded.contains("non-projectable raw payload"));
        let restored = decode_agent_state(&encoded).unwrap();
        let ReviewPhase::Terminated(termination) = &restored.guardrail.as_ref().unwrap().phase
        else {
            panic!("missing termination decision")
        };
        assert!(
            matches!(termination.error(), Error::ProcessorAbort { processor_id } if processor_id == "review")
        );
    }
}
