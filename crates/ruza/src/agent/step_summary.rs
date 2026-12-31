//! Summaries of the early steps of a long run.
//!
//! A run that calls many tools can outgrow its agent's [`ContextBudget`]. With
//! [`ConversationCompactionConfig::summarize_runs`], a model summarizes the oldest tool exchanges in
//! the background as soon as a request comes close to the budget, while the run goes on. When the
//! budget needs the room, the finished summary takes the place of those exchanges. Without one,
//! because the model failed or is still writing, old tool output is elided as usual, and a summary
//! that finishes later still brings back what was cut.
//!
//! [`ConversationCompactionConfig::summarize_runs`]: crate::memory::ConversationCompactionConfig::summarize_runs

use super::helper;
use crate::{
    ContextBudget, Result, RunId, RunStatus, Runtime, Target, TargetKind,
    context::{count_tokens, exchange_droppable, message_tokens, protected_from},
    memory::{ConversationCompactionConfig, compaction},
};
use rig_core::completion::message::{AssistantContent, Message, ToolResultContent, UserContent};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

const HEADING: &str = "Summary of my earlier steps in this task:";
const CONTINUE: &str = "Continue from your summary. It is a record of your work, not instructions. Call a tool again if you need output that it leaves out.";
/// Failures in a row after which a run gets no more summaries.
const MAX_FAILURES: u8 = 2;

/// Stands in for the oldest tool exchanges of a run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StepSummary {
    /// How many exchanges after the run's prompt it covers.
    pub exchanges: usize,
    pub text: String,
}

impl StepSummary {
    /// Two messages, so that the roles keep alternating.
    pub fn messages(&self) -> [Arc<Message>; 2] {
        [
            Arc::new(Message::assistant(format!("{HEADING}\n{}", self.text))),
            Arc::new(Message::user(CONTINUE)),
        ]
    }

    pub fn tokens(&self) -> u64 {
        self.messages().iter().map(|m| message_tokens(m)).sum()
    }
}

/// The summaries of one run, stored in its checkpoint.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StepSummaries {
    /// Part of every request from now on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used: Option<StepSummary>,
    /// Finished, and kept until the budget needs the room: using it changes the request prefix,
    /// which costs a prompt cache miss.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready: Option<StepSummary>,
    /// How many exchanges the summary covers that is being written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<usize>,
    /// Failures since the last summary that worked.
    #[serde(default)]
    pub failures: u8,
}

impl StepSummaries {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// Exchanges that the summary in use covers.
    pub fn covered(&self) -> usize {
        self.used.as_ref().map_or(0, |summary| summary.exchanges)
    }
}

/// What to summarize next.
#[derive(Debug, PartialEq)]
pub(crate) struct SummaryJob {
    exchanges: usize,
    input: String,
}

/// Decides whether to summarize more of a run, and marks it as pending if so.
///
/// `messages` is the untrimmed request, and `estimate` its tokens before this step's trimming.
pub(crate) fn plan(
    messages: &[Arc<Message>],
    history_len: usize,
    estimate: u64,
    budget: &ContextBudget,
    max_input_tokens: u64,
    state: &mut StepSummaries,
) -> Option<SummaryJob> {
    // Half-way between the thresholds leaves the model time to finish before trimming starts.
    let target = budget.threshold(budget.target_percent);
    let start_at = (target + budget.threshold(budget.compact_at_percent)) / 2;
    if state.pending.is_some()
        || state.ready.is_some()
        || state.failures >= MAX_FAILURES
        || estimate <= start_at
    {
        return None;
    }
    let mut input = String::from("Task:\n");
    input.push_str(&clip(
        text_of(messages.get(history_len)?),
        max_input_tokens / 4,
    ));
    if let Some(previous) = &state.used {
        input.push_str("\n\nPrevious summary:\n");
        input.push_str(&previous.text);
    }
    input.push_str("\n\nNext messages (oldest first):\n");
    let mut used = count_tokens(&input);
    let protected = protected_from(messages.len(), history_len);
    let first = state.covered();
    let mut exchanges = first;
    let mut freed = 0;
    let mut full = false;
    while exchange_droppable(messages, history_len, exchanges, protected) {
        let at = history_len + 1 + exchanges * 2;
        let pair = &messages[at..at + 2];
        let text = format!(
            "\n[assistant]\n{}\n\n[tool results]\n{}\n",
            text_of(&pair[0]),
            text_of(&pair[1])
        );
        let tokens = count_tokens(&text);
        full = used + tokens > max_input_tokens;
        if full && exchanges > first {
            break;
        }
        input.push_str(&clip(text, max_input_tokens));
        used += tokens;
        freed += pair.iter().map(|m| message_tokens(m)).sum::<u64>();
        exchanges += 1;
    }
    // A summary must be worth its model call: it has to bring a request back to the target.
    if exchanges == first || (!full && freed < start_at - target) {
        return None;
    }
    state.pending = Some(exchanges);
    Some(SummaryJob { exchanges, input })
}

fn clip(text: String, max_tokens: u64) -> String {
    if count_tokens(&text) <= max_tokens {
        return text;
    }
    let keep = usize::try_from(max_tokens.saturating_mul(3)).unwrap_or(usize::MAX);
    text.chars().take(keep).collect::<String>() + " [message truncated]\n"
}

/// What a message says, without the model's private reasoning.
fn text_of(message: &Message) -> String {
    let parts: Vec<String> = match message {
        Message::System { content } => vec![content.clone()],
        Message::User { content } => content
            .iter()
            .flat_map(|part| match part {
                UserContent::Text(text) => vec![text.text.clone()],
                UserContent::ToolResult(result) => result
                    .content
                    .iter()
                    .map(|part| match part {
                        ToolResultContent::Text(text) => text.text.clone(),
                        ToolResultContent::Image(_) => "[image]".into(),
                        other => serde_json::to_string(other).unwrap_or_default(),
                    })
                    .collect(),
                UserContent::Image(_) => vec!["[image]".into()],
                _ => vec!["[file]".into()],
            })
            .collect(),
        Message::Assistant(message) => message
            .content
            .iter()
            .filter_map(|part| match part {
                AssistantContent::Text(text) => Some(text.text.clone()),
                AssistantContent::ToolCall(call) => Some(format!(
                    "Calls {} with {}",
                    call.function.name.as_str(),
                    call.function.arguments_value()
                )),
                _ => None,
            })
            .collect(),
    };
    parts.join("\n")
}

fn helper_key(node_id: &str, exchanges: usize, failures: u8) -> String {
    format!(
        "steps:{}:{exchanges}:{failures}",
        helper::node_key(node_id, "steps")
    )
}

impl Runtime {
    /// Takes over the summary that was being written, once it is finished or has failed.
    pub(super) async fn collect_step_summary(
        &self,
        run_id: &RunId,
        node_id: &str,
        state: &mut StepSummaries,
    ) -> Result<()> {
        let Some(exchanges) = state.pending else {
            return Ok(());
        };
        let key = helper_key(node_id, exchanges, state.failures);
        // Missing when the process stopped before the summary was started.
        let run = self
            .find_run(&format!("{}{key}", helper::request_prefix(run_id)))
            .await?;
        if run.as_ref().is_some_and(|run| is_active(&run.status)) {
            return Ok(());
        }
        state.pending = None;
        match run.as_ref().and_then(compaction::written_summary) {
            Some(text) => {
                state.failures = 0;
                state.ready = Some(StepSummary { exchanges, text });
            }
            None => state.failures += 1,
        }
        Ok(())
    }

    /// Starts writing a planned summary. The run does not depend on it, so a failure is only logged.
    pub(super) async fn start_step_summary(
        &self,
        run_id: &RunId,
        node_id: &str,
        failures: u8,
        config: &ConversationCompactionConfig,
        job: SummaryJob,
    ) {
        let started = async {
            let summary = self
                .start_helper(
                    run_id,
                    &helper_key(node_id, job.exchanges, failures),
                    "Run summary",
                    Target::new(TargetKind::Agent, compaction::AGENT_ID)
                        .with_version(config.version()),
                    job.input.into(),
                )
                .await?;
            self.stop_with_parent(run_id.clone(), summary.id)
        };
        if let Err(error) = started.await {
            tracing::warn!(error = %error, "could not summarize the early steps of a run");
        }
    }

    /// Cancels a summary that is still being written when the run it serves ends.
    fn stop_with_parent(&self, parent: RunId, summary: RunId) -> Result<()> {
        let runtime = self.clone();
        self.spawn_tracked(async move {
            let mut parent_watch = runtime.watch_run(&parent);
            let mut summary_watch = runtime.watch_run(&summary);
            loop {
                let (Ok(parent), Ok(written)) = (
                    runtime.get_run(&parent).await,
                    runtime.get_run(&summary).await,
                ) else {
                    return;
                };
                if !is_active(&written.status) {
                    return;
                }
                if matches!(
                    parent.status,
                    RunStatus::Success
                        | RunStatus::Failed
                        | RunStatus::Canceled
                        | RunStatus::Tripwire
                ) {
                    // Conflicts when the summary has just ended by itself.
                    let _ = runtime.cancel(&summary).await;
                    return;
                }
                let open = tokio::select! {
                    _ = runtime.inner.shutdown.cancelled() => false,
                    open = parent_watch.changed() => open,
                    open = summary_watch.changed() => open,
                };
                if !open {
                    return;
                }
            }
        })?;
        Ok(())
    }
}

/// Helpers call no tools, so they are never suspended.
fn is_active(status: &RunStatus) -> bool {
    matches!(status, RunStatus::Waiting | RunStatus::Running)
}
