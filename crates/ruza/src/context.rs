//! Token accounting and context-window fitting for model requests.
//!
//! Token counts use the `o200k_base` byte-pair encoding as a provider-neutral estimate. When a
//! provider reports the input tokens of an earlier request in the same run, later estimates are
//! scaled by the observed ratio, so the budget follows the provider's own tokenizer closely.
//!
//! Fitting never edits the durable transcript. It rewrites only the request sent to the model, and
//! the rewritten request is checkpointed with the model attempt, so recovery replays exactly what
//! was sent. Elision is monotonic: once older tool output is elided it stays elided for the rest of
//! the run, which keeps the request prefix stable between steps for provider prompt caching.

use crate::{Error, Result, agent::step_summary::StepSummaries};
use rig_core::completion::message::{
    AssistantContent, Message, Text, ToolResultContent, UserContent,
};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, sync::Arc};

/// Texts longer than this are counted in pieces so a single huge word cannot make byte-pair
/// merging quadratic. Piece boundaries shift the count by at most a token per piece.
const COUNT_PIECE_BYTES: usize = 4096;
/// Fixed per-message cost for role markers and separators.
const MESSAGE_OVERHEAD_TOKENS: u64 = 4;
/// Images are billed by resolution, which is unknown here; this is a deliberately high estimate.
pub(crate) const IMAGE_TOKENS: u64 = 1_600;
/// Most recent messages that are never elided or dropped, so the model always sees its latest work.
const PROTECTED_TAIL_MESSAGES: usize = 4;
/// Tool output at or below this size is cheaper to keep than to replace with a notice.
const MIN_ELIDE_TOKENS: u64 = 64;
/// Typical size of a token in prose and code, for the estimate reported when nothing was counted.
const BYTES_PER_TOKEN: u64 = 4;

/// Token budget for the requests an agent sends to its model.
///
/// `max_input_tokens` is the model's context window minus the tokens reserved for its reply.
/// When a request would exceed `compact_at_percent` of it, the oldest tool output in the run is
/// replaced with short notices until the request is at most `target_percent`. If that is still
/// not enough to fit the hard limit, the oldest earlier conversation turns and complete tool
/// exchanges are removed, and the instructions note how many messages were left out.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ContextBudget {
    pub max_input_tokens: u64,
    #[serde(default = "default_compact_at_percent")]
    pub compact_at_percent: u8,
    #[serde(default = "default_target_percent")]
    pub target_percent: u8,
}

fn default_compact_at_percent() -> u8 {
    80
}

fn default_target_percent() -> u8 {
    50
}

impl ContextBudget {
    /// Creates a budget with the default thresholds (compact at 80%, trim down to 50%).
    pub fn new(max_input_tokens: u64) -> Self {
        Self {
            max_input_tokens,
            compact_at_percent: default_compact_at_percent(),
            target_percent: default_target_percent(),
        }
    }

    /// Overrides the compaction trigger and target, both as percentages of `max_input_tokens`.
    pub fn with_thresholds(mut self, compact_at_percent: u8, target_percent: u8) -> Self {
        self.compact_at_percent = compact_at_percent;
        self.target_percent = target_percent;
        self
    }

    pub fn validate(&self) -> Result<()> {
        if !(1_024..=100_000_000).contains(&self.max_input_tokens) {
            return Err(Error::Invalid(
                "context budget must be between 1024 and 100000000 input tokens".into(),
            ));
        }
        if !(1..=100).contains(&self.compact_at_percent)
            || self.target_percent == 0
            || self.target_percent >= self.compact_at_percent
        {
            return Err(Error::Invalid(
                "context budget needs 0 < target_percent < compact_at_percent <= 100".into(),
            ));
        }
        Ok(())
    }

    /// Where a run's early steps start to be summarized: half-way between the thresholds, which
    /// leaves the model time to finish before trimming starts.
    pub(crate) fn summarize_at(&self) -> u64 {
        (self.threshold(self.target_percent) + self.threshold(self.compact_at_percent)) / 2
    }

    pub(crate) fn threshold(&self, percent: u8) -> u64 {
        self.max_input_tokens.saturating_mul(u64::from(percent)) / 100
    }
}

/// Loads the encoding on another thread, so that the first count does not have to wait for it.
fn load_encoding_early() {
    static STARTED: std::sync::Once = std::sync::Once::new();
    STARTED.call_once(|| {
        // Without the thread, the first count loads it.
        let _ = std::thread::Builder::new()
            .name("ruza-tokens".into())
            .spawn(|| {
                tiktoken_rs::o200k_base_singleton();
            });
    });
}

/// Counts tokens in `text` with the `o200k_base` encoding.
pub fn count_tokens(text: &str) -> u64 {
    let bpe = tiktoken_rs::o200k_base_singleton();
    let mut total = 0u64;
    let mut rest = text;
    while !rest.is_empty() {
        let mut end = rest.len().min(COUNT_PIECE_BYTES);
        while !rest.is_char_boundary(end) {
            end -= 1;
        }
        let (piece, tail) = rest.split_at(end);
        total += bpe.count_ordinary(piece) as u64;
        rest = tail;
    }
    total
}

/// Byte offsets in `text` where each `o200k_base` token ends, in order.
///
/// Tokens never span a counting piece (see [`count_tokens`]), so the offsets are exact positions in
/// `text`; they may fall inside a multi-byte character when a token holds part of one.
pub(crate) fn token_end_offsets(text: &str) -> Vec<usize> {
    let bpe = tiktoken_rs::o200k_base_singleton();
    let mut ends = Vec::new();
    let mut base = 0usize;
    let mut rest = text;
    while !rest.is_empty() {
        let mut end = rest.len().min(COUNT_PIECE_BYTES);
        while !rest.is_char_boundary(end) {
            end -= 1;
        }
        let (piece, tail) = rest.split_at(end);
        let mut offset = base;
        for token in bpe.encode_ordinary(piece) {
            offset += bpe
                .decode_bytes(&[token])
                .map(|bytes| bytes.len())
                .unwrap_or(0);
            ends.push(offset);
        }
        // Defensive: the encoding is lossless, so the piece is fully covered.
        if offset != base + end {
            ends.push(base + end);
        }
        base += end;
        rest = tail;
    }
    ends
}

fn json_size(value: &serde_json::Value, text_size: fn(&str) -> u64) -> u64 {
    match value {
        serde_json::Value::String(text) => text_size(text),
        other => text_size(&other.to_string()),
    }
}

fn part_size(part: &impl Serialize, text_size: fn(&str) -> u64) -> u64 {
    serde_json::to_value(part)
        .map(|value| json_size(&value, text_size))
        .unwrap_or_default()
}

fn tool_result_size(content: &[ToolResultContent], text_size: fn(&str) -> u64) -> u64 {
    content
        .iter()
        .map(|part| match part {
            ToolResultContent::Text(text) => text_size(&text.text),
            ToolResultContent::Image(_) => IMAGE_TOKENS,
            other => part_size(other, text_size),
        })
        .sum()
}

fn tool_result_tokens(content: &[ToolResultContent]) -> u64 {
    tool_result_size(content, count_tokens)
}

/// Estimates the tokens one message adds to a request.
pub fn message_tokens(message: &Message) -> u64 {
    message_size(message, count_tokens)
}

fn message_size(message: &Message, text_size: fn(&str) -> u64) -> u64 {
    let content: u64 = match message {
        Message::System { content } => text_size(content),
        Message::User { content } => content
            .iter()
            .map(|part| match part {
                UserContent::Text(text) => text_size(&text.text),
                UserContent::ToolResult(result) => tool_result_size(&result.content, text_size),
                UserContent::Image(_) => IMAGE_TOKENS,
                other => part_size(other, text_size),
            })
            .sum(),
        Message::Assistant(message) => message
            .content
            .iter()
            .map(|part| match part {
                AssistantContent::Text(text) => text_size(&text.text),
                AssistantContent::ToolCall(call) => {
                    text_size(call.function.name.as_str())
                        + json_size(&call.function.arguments_value(), text_size)
                }
                other => part_size(other, text_size),
            })
            .sum(),
    };
    content + MESSAGE_OVERHEAD_TOKENS
}

/// A token holds at least one byte, so the length of a text is never below its token count. It costs
/// nothing to get, while the first count has to load a vocabulary of 200,000 entries.
fn byte_bound(text: &str) -> u64 {
    text.len() as u64
}

/// Durable fitting progress for one agent run, stored in the agent checkpoint.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ContextState {
    /// Tool results in messages before this index are elided.
    #[serde(default)]
    pub elided_before: usize,
    /// Earlier conversation messages (before the run's own prompt) that are left out.
    #[serde(default)]
    pub dropped_history: usize,
    /// Complete tool exchanges after the run's prompt that are left out, oldest first.
    #[serde(default)]
    pub dropped_exchanges: usize,
    #[serde(default, skip_serializing_if = "StepSummaries::is_empty")]
    pub summaries: StepSummaries,
    /// Calibrated estimate of the last request, kept to compare with the provider's report.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_estimate: Option<u64>,
    /// Provider-reported input tokens divided by the estimate, in thousandths.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scale_milli: Option<u64>,
    /// The last request, when it was too small to need counting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uncounted: Option<Uncounted>,
}

/// A request that was sent without counting its tokens.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Uncounted {
    pub messages: usize,
    pub message_bytes: u64,
    /// Bytes of the instructions, tool definitions and documents.
    pub fixed_bytes: u64,
}

/// Bounds of `ContextState::scale_milli`.
const SCALE_MILLI: std::ops::RangeInclusive<u64> = 500..=2_000;

impl ContextState {
    /// Updates the provider calibration with the input tokens reported for the previous request.
    pub fn calibrate(&mut self, reported_input_tokens: Option<u64>) {
        if let (Some(reported), Some(estimate)) = (reported_input_tokens, self.last_estimate)
            && reported > 0
            && estimate > 0
        {
            // A wildly different report usually means the provider counted cached or hosted
            // prompt parts differently; keep the scale within a sane band.
            self.scale_milli = Some(
                (reported.saturating_mul(1000) / estimate)
                    .clamp(*SCALE_MILLI.start(), *SCALE_MILLI.end()),
            );
        }
    }

    #[cfg(test)]
    fn scale(&self, tokens: u64) -> u64 {
        tokens.saturating_mul(self.scale_milli.unwrap_or(1000)) / 1000
    }
}

/// A message with its long tool results cut, and the tokens that saves.
type Shortened = (Arc<Message>, u64);

/// Token counts of one run's messages, so that each is counted once and not again at every step.
/// The messages are kept with their counts, which makes their addresses safe to use as keys.
#[derive(Default)]
pub(crate) struct MessageSizes {
    tokens: HashMap<*const Message, (Arc<Message>, u64)>,
    /// Messages without their tool output, and the tokens this saves.
    elided: HashMap<*const Message, (Arc<Message>, Option<Shortened>)>,
}

// SAFETY: the pointers are only compared, never followed, and the `Arc`s they come from are `Send`.
unsafe impl Send for MessageSizes {}

impl MessageSizes {
    fn tokens(&mut self, message: &Arc<Message>) -> u64 {
        self.tokens
            .entry(Arc::as_ptr(message))
            .or_insert_with(|| (message.clone(), message_tokens(message)))
            .1
    }

    /// Replaces large tool output in `message` with a notice; returns the tokens saved.
    fn elide(&mut self, message: &mut Arc<Message>) -> Option<u64> {
        let (_, elided) = self.elided.entry(Arc::as_ptr(message)).or_insert_with(|| {
            let mut short = message.clone();
            let saved = elide_tool_results(&mut short);
            (message.clone(), saved.map(|saved| (short, saved)))
        });
        let (short, saved) = elided.as_ref()?;
        *message = short.clone();
        Some(*saved)
    }
}

/// The parts of a request that stay the same from step to step.
pub(crate) struct FixedParts {
    pub tools: Vec<String>,
    pub documents: Vec<String>,
}

impl FixedParts {
    fn size(&self, instructions: &str, text_size: fn(&str) -> u64) -> u64 {
        text_size(instructions)
            + self
                .tools
                .iter()
                .chain(&self.documents)
                .map(|text| text_size(text))
                .sum::<u64>()
    }
}

/// Fits a request like [`fit`], after correcting the estimate with the input tokens that the provider
/// `reported` for the request before. Tokens are only counted when the size of the texts does not
/// already prove that nothing has to be trimmed or summarized.
#[allow(clippy::too_many_arguments)]
pub(crate) fn fit_step(
    instructions: &mut String,
    messages: &mut Vec<Arc<Message>>,
    history_len: usize,
    fixed: &FixedParts,
    budget: &ContextBudget,
    state: &mut ContextState,
    sizes: &mut MessageSizes,
    reported: Option<u64>,
) -> Result<FitReport> {
    budget.validate()?;
    let reported = reported.filter(|tokens| *tokens > 0);
    let untrimmed = ContextState {
        scale_milli: state.scale_milli,
        last_estimate: state.last_estimate,
        uncounted: state.uncounted.clone(),
        ..ContextState::default()
    };
    if *state == untrimmed && state.last_estimate.is_none() && !messages.is_empty() {
        let now = Uncounted {
            messages: messages.len(),
            message_bytes: messages
                .iter()
                .map(|message| message_size(message, byte_bound))
                .sum(),
            fixed_bytes: fixed.size(instructions, byte_bound),
        };
        let bytes = now.message_bytes + now.fixed_bytes;
        let last = state
            .uncounted
            .as_ref()
            .zip(reported)
            .map(|(last, reported)| {
                let added = now.message_bytes.saturating_sub(last.message_bytes)
                    + now.fixed_bytes.saturating_sub(last.fixed_bytes);
                (last.message_bytes + last.fixed_bytes, reported, added)
            });
        // The most that counting could make of this request.
        let most = match last {
            // The estimate of the last request was scaled to what the provider reported, unless that
            // was outside the limits; only what came after it is unknown.
            Some((last, reported, added)) => {
                reported.max(last.saturating_mul(*SCALE_MILLI.start()) / 1000)
                    + added.saturating_mul(*SCALE_MILLI.end()) / 1000
                    + 1
            }
            None if state.uncounted.is_some() => bytes.saturating_mul(*SCALE_MILLI.end()) / 1000,
            None => bytes.saturating_mul(state.scale_milli.unwrap_or(1000)) / 1000,
        };
        if most <= budget.summarize_at() {
            if most > budget.summarize_at() / 2 {
                load_encoding_early();
            }
            let rough = match last {
                Some((_, reported, added)) => reported + added / BYTES_PER_TOKEN,
                None => bytes / BYTES_PER_TOKEN,
            };
            state.uncounted = Some(now);
            return Ok(FitReport {
                estimated_input_tokens: rough,
                max_input_tokens: budget.max_input_tokens,
                untrimmed_tokens: rough,
                ..FitReport::default()
            });
        }
    }
    let fixed_tokens = fixed.size(instructions, count_tokens);
    if let Some(last) = state.uncounted.take() {
        let messages = messages.iter().take(last.messages);
        state.last_estimate =
            Some(fixed_tokens + messages.map(|message| sizes.tokens(message)).sum::<u64>());
    }
    state.calibrate(reported);
    fit(
        instructions,
        messages,
        history_len,
        fixed_tokens,
        budget,
        state,
        sizes,
    )
}

/// What fitting did to one request, reported in the step-start event.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct FitReport {
    pub estimated_input_tokens: u64,
    pub max_input_tokens: u64,
    pub elided_tool_results: usize,
    pub dropped_messages: usize,
    pub summarized_messages: usize,
    /// The estimate before this request was trimmed any further than the one before it.
    #[serde(skip)]
    pub untrimmed_tokens: u64,
}

/// Rewrites `messages` (the full request history ending with the current prompt) to fit `budget`.
///
/// `history_len` is the number of earlier conversation messages that precede the run's prompt.
/// `fixed_tokens` covers the instructions, tool definitions and static context. A finished summary
/// of the oldest tool exchanges takes their place before anything else is cut.
pub(crate) fn fit(
    instructions: &mut String,
    messages: &mut Vec<Arc<Message>>,
    history_len: usize,
    fixed_tokens: u64,
    budget: &ContextBudget,
    state: &mut ContextState,
    counts: &mut MessageSizes,
) -> Result<FitReport> {
    budget.validate()?;
    let original_len = messages.len();
    if original_len == 0 {
        return Err(Error::Conflict("model request has no messages".into()));
    }
    let history_len = history_len.min(original_len - 1);
    let mut sizes: Vec<u64> = messages.iter().map(|m| counts.tokens(m)).collect();
    let protected_from = protected_from(original_len, history_len);

    // Replay elision decided in earlier steps before measuring, so the trimmed prefix is stable.
    let mut elided = Vec::new();
    for index in 0..state.elided_before.min(protected_from) {
        if let Some(saved) = counts.elide(&mut messages[index]) {
            sizes[index] = sizes[index].saturating_sub(saved);
            elided.push(index);
        }
    }
    let scale = state.scale_milli.unwrap_or(1000);
    let dropped_before = |state: &ContextState| {
        let history_start = state.dropped_history.min(history_len);
        let exchange_end = history_len + 1 + state.dropped_exchanges * 2;
        move |index: usize| index < history_start || (index > history_len && index < exchange_end)
    };
    let estimate = |sizes: &[u64], state: &ContextState| {
        let skip = dropped_before(state);
        let body: u64 = sizes
            .iter()
            .enumerate()
            .filter(|(index, _)| !skip(*index))
            .map(|(_, size)| size)
            .sum();
        let summary = state
            .summaries
            .used
            .as_ref()
            .map_or(0, |used| used.tokens());
        (body + summary + fixed_tokens).saturating_mul(scale) / 1000
    };
    let mut current = estimate(&sizes, state);
    let untrimmed_tokens = current;
    let compact_at = budget.threshold(budget.compact_at_percent);
    let target = budget.threshold(budget.target_percent);

    // Use a finished summary when room is needed, or to bring back what was cut without it.
    let covered = state.summaries.covered();
    let cut =
        state.dropped_exchanges > covered || state.elided_before > history_len + 1 + covered * 2;
    if (current > compact_at || cut)
        && let Some(ready) = state.summaries.ready.take()
    {
        state.dropped_exchanges = state.dropped_exchanges.max(ready.exchanges);
        state.summaries.used = Some(ready);
        current = estimate(&sizes, state);
    }

    // Elide older tool output, oldest first, until the target is reached.
    if current > compact_at {
        let mut index = state.elided_before;
        while index < protected_from && current > target {
            if let Some(saved) = counts.elide(&mut messages[index]) {
                sizes[index] = sizes[index].saturating_sub(saved);
                elided.push(index);
                current = estimate(&sizes, state);
            }
            index += 1;
            state.elided_before = state.elided_before.max(index);
        }
    }

    // Still over the hard limit: leave out earlier conversation turns, then whole tool exchanges.
    let hard = budget.max_input_tokens;
    while current > hard && state.dropped_history < history_len {
        state.dropped_history = next_history_cut(messages, history_len, state.dropped_history);
        current = estimate(&sizes, state);
    }
    while current > hard
        && exchange_droppable(
            messages,
            history_len,
            state.dropped_exchanges,
            protected_from,
        )
    {
        state.dropped_exchanges += 1;
        current = estimate(&sizes, state);
    }
    if current > hard && state.summaries.used.take().is_some() {
        current = estimate(&sizes, state);
    }
    if current > hard {
        return Err(Error::ContextBudgetExceeded);
    }

    let skip = dropped_before(state);
    let left_out = (0..original_len).filter(|index| skip(*index)).count();
    let summarized = state.summaries.covered() * 2;
    let dropped = left_out - summarized;
    if left_out > 0 {
        for (index, message) in std::mem::take(messages).into_iter().enumerate() {
            if !skip(index) {
                messages.push(message);
            }
            if index == history_len
                && let Some(summary) = &state.summaries.used
            {
                messages.extend(summary.messages());
            }
        }
    }
    if dropped > 0 {
        instructions.push_str(&format!(
            "\n\nNote: {dropped} earlier messages of this conversation were left out to fit the model's context window."
        ));
    }
    // Keep the unscaled estimate so the next provider report recalibrates from scratch.
    state.last_estimate = Some(current.saturating_mul(1000) / scale.max(1));
    Ok(FitReport {
        estimated_input_tokens: current,
        max_input_tokens: hard,
        elided_tool_results: elided.iter().filter(|index| !skip(**index)).count(),
        dropped_messages: dropped,
        summarized_messages: summarized,
        untrimmed_tokens,
    })
}

/// Replaces every tool result in `message` with a short notice; returns the tokens saved.
fn elide_tool_results(message: &mut Arc<Message>) -> Option<u64> {
    let Message::User { content } = &**message else {
        return None;
    };
    let large = content.iter().any(|part| {
        matches!(part, UserContent::ToolResult(result)
            if tool_result_tokens(&result.content) > MIN_ELIDE_TOKENS)
    });
    if !large {
        return None;
    }
    let before = message_tokens(message);
    let Message::User { content } = Arc::make_mut(message) else {
        return None;
    };
    for part in content.iter_mut() {
        if let UserContent::ToolResult(result) = part {
            let tokens = tool_result_tokens(&result.content);
            if tokens > MIN_ELIDE_TOKENS {
                result.content = vec![ToolResultContent::Text(Text::new(format!(
                    "[Output of this earlier call (about {tokens} tokens) was removed to fit the context window. Call the tool again if you still need it.]"
                )))];
            }
        }
    }
    Some(before.saturating_sub(message_tokens(message)))
}

fn is_plain_user(message: &Message) -> bool {
    matches!(message, Message::User { content }
        if content.iter().all(|part| !matches!(part, UserContent::ToolResult(_))))
}

/// Next cut point in the earlier conversation that keeps the remainder starting at a plain user turn.
fn next_history_cut(messages: &[Arc<Message>], history_len: usize, from: usize) -> usize {
    (from + 1..history_len)
        .find(|index| is_plain_user(&messages[*index]))
        .unwrap_or(history_len)
}

/// Index of the first message that is never elided, dropped or summarized.
pub(crate) fn protected_from(message_count: usize, history_len: usize) -> usize {
    message_count
        .saturating_sub(PROTECTED_TAIL_MESSAGES)
        .max(history_len + 1)
}

/// Whether the next tool exchange (assistant turn plus its tool results) can be left out.
pub(crate) fn exchange_droppable(
    messages: &[Arc<Message>],
    history_len: usize,
    dropped: usize,
    protected_from: usize,
) -> bool {
    let assistant = history_len + 1 + dropped * 2;
    let results = assistant + 1;
    results < protected_from
        && matches!(&*messages[assistant], Message::Assistant(_))
        && matches!(&*messages[results], Message::User { .. })
        && !is_plain_user(&messages[results])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::step_summary::{self, StepSummary};
    use rig_core::completion::message::{
        AssistantMessage, CallId, ToolCall, ToolFunction, ToolName,
    };

    fn tool_round(id: &str, output: &str) -> [Arc<Message>; 2] {
        let name = ToolName::new("read_file").unwrap();
        let call = ToolCall::new(
            CallId::from_wire(id),
            ToolFunction::new(name.clone(), serde_json::json!({"path": id})),
        );
        let result =
            Message::tool_results(vec![call.result(vec![ToolResultContent::text(output)])]);
        let assistant =
            Message::Assistant(AssistantMessage::new(vec![AssistantContent::ToolCall(
                call,
            )]));
        [Arc::new(assistant), Arc::new(result)]
    }

    fn long_text(words: usize) -> String {
        (0..words).map(|i| format!("word{i} ")).collect()
    }

    #[test]
    fn counts_tokens_and_bounds_huge_words() {
        assert_eq!(count_tokens(""), 0);
        assert!(count_tokens("hello world") >= 2);
        let blob = "a".repeat(200_000);
        let started = std::time::Instant::now();
        assert!(count_tokens(&blob) > 0);
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }

    #[test]
    fn small_requests_are_left_alone() {
        let mut instructions = "be brief".to_owned();
        let mut messages = vec![Arc::new(Message::user("hi"))];
        let mut state = ContextState::default();
        let report = fit(
            &mut instructions,
            &mut messages,
            0,
            10,
            &ContextBudget::new(10_000),
            &mut state,
            &mut MessageSizes::default(),
        )
        .unwrap();
        assert_eq!(report.elided_tool_results, 0);
        assert_eq!(report.dropped_messages, 0);
        assert_eq!(instructions, "be brief");
        assert_eq!(state.elided_before, 0);
    }

    #[test]
    fn elides_oldest_tool_output_first_and_stays_monotonic() {
        let mut messages = vec![Arc::new(Message::user("fix the bug"))];
        for i in 0..6 {
            messages.extend(tool_round(&format!("call{i}"), &long_text(600)));
        }
        let budget = ContextBudget::new(8_000).with_thresholds(80, 50);
        let mut state = ContextState::default();
        let mut instructions = String::new();
        let mut first = messages.clone();
        let report = fit(
            &mut instructions,
            &mut first,
            0,
            0,
            &budget,
            &mut state,
            &mut MessageSizes::default(),
        )
        .unwrap();
        assert!(report.elided_tool_results > 0);
        assert!(report.estimated_input_tokens <= budget.threshold(50));
        assert_eq!(report.dropped_messages, 0);
        // The newest tool result is protected.
        let Message::User { content } = &**first.last().unwrap() else {
            panic!()
        };
        let UserContent::ToolResult(result) = &content[0] else {
            panic!()
        };
        let ToolResultContent::Text(text) = &result.content[0] else {
            panic!()
        };
        assert!(text.text.starts_with("word0"));
        // Pairing is intact: same number of messages, same roles.
        assert_eq!(first.len(), messages.len());

        // A later step with one more exchange replays the same elision before measuring.
        let elided_before = state.elided_before;
        messages.extend(tool_round("call6", "short"));
        let mut second = messages.clone();
        let again = fit(
            &mut instructions,
            &mut second,
            0,
            0,
            &budget,
            &mut state,
            &mut MessageSizes::default(),
        )
        .unwrap();
        assert!(state.elided_before >= elided_before);
        assert_eq!(again.elided_tool_results, report.elided_tool_results);
        assert_eq!(first[..first.len() - 1], second[..first.len() - 1]);
    }

    #[test]
    fn drops_history_then_exchanges_when_elision_is_not_enough() {
        let mut messages = Vec::new();
        for i in 0..4 {
            messages.push(Arc::new(Message::user(long_text(300))));
            messages.push(Arc::new(Message::assistant(format!("answer {i}"))));
        }
        let history_len = messages.len();
        messages.push(Arc::new(Message::user("now the real task")));
        for i in 0..4 {
            messages.extend(tool_round(&format!("call{i}"), "tiny"));
        }
        let budget = ContextBudget::new(1_024).with_thresholds(80, 50);
        let mut state = ContextState::default();
        let mut instructions = String::new();
        let report = fit(
            &mut instructions,
            &mut messages,
            history_len,
            0,
            &budget,
            &mut state,
            &mut MessageSizes::default(),
        )
        .unwrap();
        assert!(report.dropped_messages > 0);
        assert!(report.estimated_input_tokens <= budget.max_input_tokens);
        assert!(instructions.contains("were left out"));
        // The run's own prompt is never dropped, and the remainder starts at a plain user turn.
        assert!(messages.iter().any(|m| matches!(&**m, Message::User { content }
            if matches!(content.first(), Some(UserContent::Text(t)) if t.text == "now the real task"))));
        assert!(is_plain_user(&messages[0]));
    }

    fn ready(exchanges: usize, text: String) -> ContextState {
        let mut state = ContextState::default();
        state.summaries.ready = Some(StepSummary { exchanges, text });
        state
    }

    #[test]
    fn a_summary_waits_until_room_is_needed_and_then_stays() {
        let mut messages = vec![Arc::new(Message::user("fix the bug"))];
        for i in 0..4 {
            messages.extend(tool_round(&format!("call{i}"), &long_text(600)));
        }
        let budget = ContextBudget::new(4_000);
        let mut state = ready(2, "read two files".into());
        let mut run = |messages: &[Arc<Message>], budget: &ContextBudget| {
            let mut request = messages.to_vec();
            let mut instructions = String::new();
            let report = fit(
                &mut instructions,
                &mut request,
                0,
                0,
                budget,
                &mut state,
                &mut MessageSizes::default(),
            )
            .unwrap();
            assert_eq!(instructions, "", "nothing was left out");
            (request, report)
        };
        let (request, report) = run(&messages, &ContextBudget::new(40_000));
        assert_eq!((request.len(), report.summarized_messages), (9, 0));

        let (request, report) = run(&messages, &budget);
        assert_eq!(report.summarized_messages, 4);
        assert_eq!(report.elided_tool_results, 0);
        // The prompt, the summary, and the two exchanges it does not cover.
        assert_eq!(request.len(), 1 + 2 + 4);
        assert!(
            serde_json::to_string(&request[1])
                .unwrap()
                .contains("read two files")
        );
        assert_eq!(request[3..], messages[5..]);

        messages.extend(tool_round("call4", "short"));
        let (next, _) = run(&messages, &budget);
        assert_eq!(next[..request.len()], request[..], "the prefix is stable");
    }

    #[test]
    fn a_late_summary_brings_back_what_was_cut() {
        let mut messages = vec![Arc::new(Message::user("fix the bug"))];
        for i in 0..5 {
            messages.extend(tool_round(&format!("call{i}"), &long_text(600)));
        }
        let budget = ContextBudget::new(4_000);
        let mut state = ContextState::default();
        let run = |state: &mut ContextState| {
            fit(
                &mut String::new(),
                &mut messages.clone(),
                0,
                0,
                &budget,
                state,
                &mut MessageSizes::default(),
            )
            .unwrap()
        };
        assert!(run(&mut state).elided_tool_results > 0);
        state.summaries = ready(3, "read three files".into()).summaries;
        let report = run(&mut state);
        assert_eq!(
            (report.summarized_messages, report.elided_tool_results),
            (6, 0)
        );
    }

    #[test]
    fn a_summary_that_does_not_fit_is_left_out() {
        let mut messages = vec![Arc::new(Message::user("fix the bug"))];
        for i in 0..4 {
            messages.extend(tool_round(&format!("call{i}"), &long_text(200)));
        }
        let mut state = ready(2, long_text(1_000));
        let mut instructions = String::new();
        let budget = ContextBudget::new(1_500);
        let report = fit(
            &mut instructions,
            &mut messages,
            0,
            0,
            &budget,
            &mut state,
            &mut MessageSizes::default(),
        )
        .unwrap();
        assert_eq!(
            (report.summarized_messages, report.dropped_messages),
            (0, 4)
        );
        assert!(instructions.contains("4 earlier messages"));
        assert_eq!(state.summaries, StepSummaries::default());
    }

    #[test]
    fn a_summary_is_planned_only_when_it_is_worth_it() {
        let mut messages = vec![Arc::new(Message::user("fix the bug"))];
        for i in 0..6 {
            messages.extend(tool_round(&format!("call{i}"), &long_text(300)));
        }
        let budget = ContextBudget::new(8_000);
        let plan = |estimate: u64, max_input: u64, state: &mut StepSummaries| {
            step_summary::plan(&messages, 0, estimate, &budget, max_input, state).is_some()
        };
        let mut state = StepSummaries::default();
        assert!(
            !plan(5_200, 10_000, &mut state),
            "still far from the budget"
        );
        assert!(plan(5_201, 10_000, &mut state));
        assert_eq!(state.pending, Some(4), "all but the protected exchanges");
        assert!(!plan(8_000, 10_000, &mut state), "one at a time");

        let mut capped = StepSummaries::default();
        assert!(plan(8_000, 1_000, &mut capped));
        assert_eq!(capped.pending, Some(1), "as many as its model may read");

        // Only one more exchange than the summary in use covers, which would free too little.
        let mut state = ready(3, "read three files".into()).summaries;
        state.used = state.ready.take();
        assert!(!plan(8_000, 10_000, &mut state));
        let mut failing = StepSummaries {
            failures: 2,
            ..Default::default()
        };
        assert!(!plan(8_000, 10_000, &mut failing));
    }

    #[test]
    fn reports_when_nothing_more_can_be_removed() {
        let mut messages = vec![Arc::new(Message::user(long_text(5_000)))];
        let mut state = ContextState::default();
        let error = fit(
            &mut String::new(),
            &mut messages,
            0,
            0,
            &ContextBudget::new(1_024),
            &mut state,
            &mut MessageSizes::default(),
        )
        .unwrap_err();
        assert!(matches!(error, Error::ContextBudgetExceeded));
    }

    #[test]
    fn calibration_scales_later_estimates() {
        let mut state = ContextState {
            last_estimate: Some(1_000),
            ..Default::default()
        };
        state.calibrate(Some(1_500));
        assert_eq!(state.scale_milli, Some(1_500));
        assert_eq!(state.scale(100), 150);
        state.last_estimate = Some(1_000);
        state.calibrate(Some(100_000));
        assert_eq!(state.scale_milli, Some(2_000));
    }

    #[test]
    fn budget_validation() {
        assert!(ContextBudget::new(100).validate().is_err());
        assert!(
            ContextBudget::new(8_000)
                .with_thresholds(50, 60)
                .validate()
                .is_err()
        );
        assert!(ContextBudget::new(8_000).validate().is_ok());
    }

    fn text_message(role: usize, text: String) -> Arc<Message> {
        Arc::new(if role == 0 {
            Message::user(text)
        } else {
            Message::assistant(text)
        })
    }

    /// Runs the same growing conversation with and without counting, and with the token reports of
    /// providers whose tokenizers differ from ours by up to a factor of three.
    #[test]
    fn a_request_is_only_left_uncounted_when_counting_would_not_change_it() {
        let samples = [
            "let total = items.iter().map(|item| item.price).sum::<u64>();\n",
            "\u{4f60}\u{597d}\u{ff0c}\u{4e16}\u{754c}\u{3002}",
            "\u{1f600}\u{1f680}\u{e000}\u{e001}",
            "a b c d e f g h i j ",
        ];
        let budget = ContextBudget::new(4_000);
        let (mut skipped, mut counted) = (0, 0);
        for provider_percent in [0u64, 30, 60, 100, 180, 300] {
            for (index, sample) in samples.iter().enumerate() {
                let fixed = FixedParts {
                    tools: vec!["{\"name\":\"read_file\"}".into()],
                    documents: Vec::new(),
                };
                let mut messages: Vec<Arc<Message>> = Vec::new();
                let (mut quick, mut exact) = (ContextState::default(), ContextState::default());
                let mut sizes = MessageSizes::default();
                let mut reported = None;
                for step in 0..40 {
                    messages.push(text_message(
                        step % 2,
                        sample.repeat(1 + (step * 7 + index) % 5),
                    ));
                    if step % 2 == 1 {
                        continue;
                    }
                    let run = |state: &mut ContextState, sizes: &mut MessageSizes, quick: bool| {
                        let mut request = messages.clone();
                        let mut instructions = "Be brief.".to_owned();
                        let history = messages.len() - 1;
                        let report = if quick {
                            fit_step(
                                &mut instructions,
                                &mut request,
                                history,
                                &fixed,
                                &budget,
                                state,
                                sizes,
                                reported,
                            )
                        } else {
                            state.calibrate(reported);
                            let tokens = fixed.size(&instructions, count_tokens);
                            fit(
                                &mut instructions,
                                &mut request,
                                history,
                                tokens,
                                &budget,
                                state,
                                &mut MessageSizes::default(),
                            )
                        };
                        (instructions, request, report.unwrap())
                    };
                    let (instructions, request, exact_report) =
                        run(&mut exact, &mut MessageSizes::default(), false);
                    let (quick_instructions, quick_request, quick_report) =
                        run(&mut quick, &mut sizes, true);
                    assert_eq!(
                        (&instructions, &request),
                        (&quick_instructions, &quick_request)
                    );
                    if quick.uncounted.is_some() {
                        skipped += 1;
                        assert_eq!(quick_report.dropped_messages, 0);
                        assert!(exact_report.untrimmed_tokens <= budget.summarize_at());
                    } else {
                        counted += 1;
                        // Undoing the scale in `fit` can round the estimate down by one or two.
                        let near = |a: u64, b: u64| a.abs_diff(b) <= 4;
                        assert!(near(
                            quick_report.untrimmed_tokens,
                            exact_report.untrimmed_tokens
                        ));
                        assert_eq!(quick.elided_before, exact.elided_before);
                        assert_eq!(quick.dropped_history, exact.dropped_history);
                    }
                    let tokens = fixed.size(&instructions, count_tokens)
                        + request.iter().map(|m| message_tokens(m)).sum::<u64>();
                    reported = (provider_percent > 0).then(|| tokens * provider_percent / 100);
                }
            }
        }
        assert!(
            skipped > 100 && counted > 100,
            "{skipped} skipped, {counted} counted"
        );
    }
}
