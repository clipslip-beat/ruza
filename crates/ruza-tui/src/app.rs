//! Pure terminal application state.
//!
//! [`App::update`] consumes [`AppEvent`]s and returns [`Command`]s for the async worker. It never
//! performs I/O, which keeps every interaction testable without a terminal or a server.
//!
//! The transcript is rebuilt from durable run events, both live and when a session is resumed, so
//! what the user sees after a restart matches what they saw while the run was streaming.

use crate::composer::Composer;
use ratatui::{
    crossterm::event::{Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers},
    text::Line,
};
use ruza_client::{Approval, Catalog, Run, RunEvent, Thread};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::PathBuf,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

/// What a run is aimed at: an agent (free text input) or a workflow (JSON input).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TargetChoice {
    pub kind: &'static str,
    pub id: String,
}

/// Side effects requested by the state machine; executed by [`crate::worker`].
#[derive(Clone, Debug, PartialEq)]
pub enum Command {
    LoadThread {
        thread_id: String,
    },
    ListThreads,
    Send {
        thread_id: Option<String>,
        target: TargetChoice,
        input: Value,
    },
    Approve {
        run_id: String,
        call_id: String,
    },
    Decline {
        run_id: String,
        call_id: String,
        /// Shown to the model, e.g. what to do instead.
        reason: Option<String>,
    },
    /// Reconcile a tool call whose external outcome was left unconfirmed after an interruption.
    Resolve {
        run_id: String,
        call_id: String,
        completed: bool,
        value: Value,
        /// Record the result and end the run instead of continuing it.
        end: bool,
    },
    /// Rename an existing session thread.
    RenameThread {
        thread_id: String,
        title: String,
    },
    /// Continue in a copy of a session, without its last `back` messages.
    Fork {
        thread_id: String,
        back: usize,
    },
    Cancel {
        run_id: String,
    },
    /// Revert the file changes a run made (local sessions only).
    Undo {
        run_id: String,
    },
    /// Summarize `thread_id` with `target` and continue in a new session.
    Compact {
        thread_id: String,
        title: String,
        target: TargetChoice,
    },
    /// Measure how much history the session carries, for automatic compaction.
    MeasureHistory {
        thread_id: String,
    },
}

/// Prompt that asks the agent to summarize a session before it is compacted.
pub const COMPACT_PROMPT: &str = "Summarize our conversation so far so it can continue in a fresh session. \
Include the user's goals and requests, decisions made, files read or changed (with paths), commands run \
and their outcomes, open problems and the next steps. Be concise but complete. Do not call any tools; \
reply with the summary only.";
/// Private request-context key that marks a run's purpose for the server's agent selector.
pub const PURPOSE_CONTEXT_KEY: &str = "ruza_purpose";
/// Purpose of the summary run behind `/compact`; a server that recognizes it runs the agent
/// without tools, so summarizing can never read, edit or execute anything.
pub const SUMMARY_PURPOSE: &str = "summary";
/// Marks carried-over context at the start of a prompt; the interface shows only the user's text.
pub const CONTEXT_MARKER: &str = "[context]";
const CONTEXT_SEPARATOR: &str = "\n---\n";

/// A run replayed from durable history when a session is opened.
#[derive(Clone, Debug)]
pub struct RunHistory {
    pub run: Run,
    pub events: Vec<RunEvent>,
}

/// Results reported back by the worker, plus terminal input and timer ticks.
#[derive(Clone, Debug)]
pub enum AppEvent {
    Input(Event),
    Tick,
    Ready {
        catalog: Catalog,
        threads: Vec<Thread>,
    },
    Threads(Vec<Thread>),
    ThreadCreated(Thread),
    ThreadUpdated(Thread),
    /// The session shown is a copy now, or a new one when nothing was left to copy.
    Forked {
        empty: bool,
        /// The first message that was left out, to edit and send again.
        draft: Option<String>,
    },
    ThreadLoaded {
        thread: Thread,
        runs: Vec<RunHistory>,
    },
    RunStarted(Run),
    RunUpdated(Run),
    RunEvent(RunEvent),
    RunFinished {
        run_id: String,
        status: String,
        error: Option<String>,
    },
    ApprovalDecided(Approval),
    /// Live output of a running tool call; best-effort and never replayed.
    ToolProgress {
        run_id: String,
        call_id: String,
        text: String,
    },
    Undone {
        run_id: String,
        result: Result<Vec<String>, String>,
    },
    HistorySize {
        thread_id: String,
        chars: usize,
    },
    Compacted {
        thread: Thread,
        summary: String,
    },
    /// The server summarized the older part of the session; it continues in the same thread.
    CompactedInPlace {
        thread_id: String,
        status: String,
    },
    Error(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolState {
    Running,
    WaitingApproval,
    Done,
    Failed,
    Declined,
    Interrupted,
    Unknown,
}

/// Precomputed, tab-expanded preview lines for a finished tool call.
///
/// Equality always matches because the preview is deterministically derived from `name`, `output`,
/// and `state`.
#[derive(Clone, Debug, Default, Eq)]
pub struct ToolPreview(pub Vec<Line<'static>>);

impl PartialEq for ToolPreview {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Entry {
    User(String),
    Assistant {
        text: String,
        /// Stream identity of an in-flight message.
        stream_id: Option<String>,
    },
    Tool {
        call_id: String,
        run_id: String,
        name: String,
        args: Value,
        output: Option<String>,
        state: ToolState,
        /// Most recent live output lines while the call runs.
        live: Vec<String>,
        /// Precomputed preview lines built once when `output` arrives.
        preview: ToolPreview,
    },
    Notice(String),
    Error(String),
}

#[derive(Clone, Debug, PartialEq)]
pub struct PendingApproval {
    pub version: Option<String>,
    pub run_id: String,
    pub call_id: String,
    pub tool: String,
    pub args: Value,
}

#[derive(Clone, Debug, PartialEq)]
pub struct UnknownCallPrompt {
    pub run_id: String,
    pub call_id: String,
    pub tool: String,
    pub args: Value,
    pub reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Overlay {
    Help,
    Sessions { selected: usize },
    Models { selected: usize, filter: String },
}

/// How the TUI opens: a fresh session, the most recent one, or a specific thread.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum StartMode {
    #[default]
    New,
    Latest,
    Thread(String),
}

/// Shown when a model stopped because it had used up its output tokens.
pub const CUT_OFF: &str =
    "The reply stops here because it reached the output limit (max_output_tokens).";

/// Token and cost totals reported by `step-finish` events.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Usage {
    pub input: u64,
    /// The part of `input` read from the provider's prompt cache.
    pub cached: u64,
    pub output: u64,
    /// Estimated cost in US dollars of the calls with a known price.
    pub cost: f64,
    /// Whether some call has no known price, or only a partial one.
    pub unpriced: bool,
}

/// An estimated cost for people, such as `~$0.0123`. A `+` marks a sum that misses some calls.
pub fn cost_label(usd: f64, incomplete: bool) -> String {
    let more = if incomplete { "+" } else { "" };
    if usd > 0.0 && usd < 0.0001 {
        format!("<$0.0001{more}")
    } else {
        format!("~${usd:.4}{more}")
    }
}

pub struct SlashCommand {
    pub name: &'static str,
    pub help: &'static str,
}

pub const SLASH_COMMANDS: &[SlashCommand] = &[
    SlashCommand {
        name: "/new",
        help: "start a new session",
    },
    SlashCommand {
        name: "/clear",
        help: "clear the transcript and start a new session",
    },
    SlashCommand {
        name: "/resume",
        help: "pick a previous session",
    },
    SlashCommand {
        name: "/fork",
        help: "continue in a copy: /fork, or /fork 1 to edit your last message",
    },
    SlashCommand {
        name: "/rename",
        help: "rename the current session: /rename <title>",
    },
    SlashCommand {
        name: "/agent",
        help: "list agents, or switch with /agent <id>",
    },
    SlashCommand {
        name: "/model",
        help: "list agents and models, or switch with /model <id>",
    },
    SlashCommand {
        name: "/diff",
        help: "list files modified in this session",
    },
    SlashCommand {
        name: "/undo",
        help: "revert the file changes of the last turn",
    },
    SlashCommand {
        name: "/resolve",
        help: "reconcile an unconfirmed call: /resolve [failed|completed|end [output]]",
    },
    SlashCommand {
        name: "/image",
        help: "attach a picture to your next message: /image <path>",
    },
    SlashCommand {
        name: "/export",
        help: "save the session transcript to Markdown: /export [path]",
    },
    SlashCommand {
        name: "/compact",
        help: "summarize the session and continue with a smaller context",
    },
    SlashCommand {
        name: "/approvals",
        help: "show tools approved for this session; /approvals reset",
    },
    SlashCommand {
        name: "/status",
        help: "show connection, agent and session",
    },
    SlashCommand {
        name: "/help",
        help: "show keys and commands",
    },
    SlashCommand {
        name: "/quit",
        help: "exit",
    },
];

/// Live output lines kept per running tool call.
const LIVE_LINES: usize = 6;

/// The user's own text of a prompt that carries earlier context, if it does.
pub fn user_text(input: &str) -> Option<&str> {
    let rest = input.strip_prefix(CONTEXT_MARKER)?;
    rest.split_once(CONTEXT_SEPARATOR).map(|(_, prompt)| prompt)
}

const TERMINAL_STATUSES: &[&str] = &[
    "success",
    "completed",
    "failed",
    "canceled",
    "cancelled",
    "tripwire",
];

#[derive(Clone, Debug)]
pub(crate) struct WrappedCacheEntry {
    pub width: u16,
    pub is_assistant: bool,
    pub text_len: usize,
    pub text_hash: u64,
    pub lines: Vec<Line<'static>>,
}

pub struct App {
    /// Shown in the header: where the agent runs (for example `local · openai/gpt-5`).
    pub label: String,
    pub workspace: Option<String>,
    pub targets: Vec<TargetChoice>,
    /// Optional human-readable labels for targets (e.g. `provider/model` reported by `/v1/catalog`).
    pub target_labels: BTreeMap<String, String>,
    pub target: Option<TargetChoice>,
    preferred_agent: Option<String>,
    pub threads: Vec<Thread>,
    pub thread: Option<Thread>,
    pub transcript: Vec<Entry>,
    pub composer: Composer,
    pub approvals: VecDeque<PendingApproval>,
    pub unknown_calls: Vec<UnknownCallPrompt>,
    pub always_allow: BTreeSet<String>,
    /// Prompts typed while the agent was busy, sent in order when it finishes.
    pub queued: VecDeque<String>,
    /// Runs whose file changes were reverted.
    undone: BTreeSet<String>,
    pub active_run: Option<String>,
    pub status: String,
    pub overlay: Option<Overlay>,
    /// Lines scrolled up from the bottom of the transcript.
    pub scroll: usize,
    pub usage: Usage,
    pub ticks: u64,
    /// Tick at which the active run was attached, for the elapsed-time display.
    pub run_started_at: u64,
    pub ready: bool,
    /// Whether the list of sessions has arrived; it is loaded when it is needed.
    pub sessions_loaded: bool,
    pub quit: bool,
    quit_armed: bool,
    start: StartMode,
    /// Prompt sent as soon as the agent is ready, from the command line.
    initial: Option<String>,
    /// Selected row in the slash-command popup.
    pub popup: usize,
    /// The approval being declined while the user types a reason.
    pub declining: Option<PendingApproval>,
    /// The unknown tool call being reconciled as completed while the user types confirmed output.
    pub reconciling: Option<UnknownCallPrompt>,
    /// Prompt draft saved while a decline reason or reconciliation note is typed.
    stashed_draft: Option<String>,
    /// Whether file changes can be undone (local sessions).
    pub can_undo: bool,
    /// Characters of history the session carries, measured after each run.
    pub history_chars: usize,
    /// Compact automatically when history reaches this many characters.
    pub compact_at: Option<usize>,
    pub compacting: bool,
    /// Summary of an earlier session, attached to the next prompt.
    carry_summary: Option<String>,
    /// Note for the model attached to the next prompt (for example after an undo).
    pending_note: Option<String>,
    commands: Vec<crate::commands::PromptCommand>,
    /// Pictures for the next message.
    images: Vec<Value>,
    wrapped_cache: Mutex<Vec<Option<WrappedCacheEntry>>>,
    last_max_scroll: AtomicUsize,
}

impl App {
    pub fn new(label: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            workspace: None,
            targets: Vec::new(),
            target_labels: BTreeMap::new(),
            target: None,
            preferred_agent: None,
            threads: Vec::new(),
            thread: None,
            transcript: Vec::new(),
            composer: Composer::default(),
            approvals: VecDeque::new(),
            unknown_calls: Vec::new(),
            always_allow: BTreeSet::new(),
            queued: VecDeque::new(),
            undone: BTreeSet::new(),
            active_run: None,
            status: "connecting…".into(),
            overlay: None,
            scroll: 0,
            usage: Usage::default(),
            ticks: 0,
            run_started_at: 0,
            ready: false,
            sessions_loaded: false,
            quit: false,
            quit_armed: false,
            start: StartMode::New,
            initial: None,
            popup: 0,
            declining: None,
            reconciling: None,
            stashed_draft: None,
            can_undo: false,
            history_chars: 0,
            compact_at: None,
            compacting: false,
            carry_summary: None,
            pending_note: None,
            commands: Vec::new(),
            images: Vec::new(),
            wrapped_cache: Mutex::new(Vec::new()),
            last_max_scroll: AtomicUsize::new(usize::MAX),
        }
    }

    pub fn with_start(mut self, start: StartMode) -> Self {
        self.start = start;
        self
    }

    pub fn with_prompt(mut self, prompt: Option<String>) -> Self {
        self.initial = prompt.filter(|text| !text.trim().is_empty());
        self
    }

    pub fn with_undo(mut self, available: bool) -> Self {
        self.can_undo = available;
        self
    }

    pub fn with_compaction(mut self, at_chars: Option<usize>) -> Self {
        self.compact_at = at_chars;
        self
    }

    pub fn with_commands(mut self, commands: Vec<crate::commands::PromptCommand>) -> Self {
        self.commands = commands;
        self
    }

    pub fn with_notices(mut self, notices: Vec<String>) -> Self {
        self.transcript
            .extend(notices.into_iter().map(Entry::Notice));
        self
    }

    pub fn with_agent(mut self, agent: Option<String>) -> Self {
        self.preferred_agent = agent;
        self
    }

    pub fn with_workspace(mut self, workspace: Option<String>) -> Self {
        self.workspace = workspace;
        self
    }

    pub fn is_busy(&self) -> bool {
        self.active_run.is_some()
    }

    /// Whether periodic timer ticks require redrawing spinners or elapsed time.
    pub fn needs_tick(&self) -> bool {
        self.is_busy() || self.compacting
    }

    /// Records the maximum scrollable offset computed during transcript layout.
    pub fn record_max_scroll(&self, max_scroll: usize) {
        self.last_max_scroll.store(max_scroll, Ordering::Relaxed);
    }

    /// Last maximum scroll offset reported by transcript layout, if rendered at least once.
    pub fn last_max_scroll(&self) -> Option<usize> {
        let raw = self.last_max_scroll.load(Ordering::Relaxed);
        (raw != usize::MAX).then_some(raw)
    }

    pub(crate) fn cached_entry_lines(
        &self,
        index: usize,
        entry: &Entry,
        ticks: u64,
        width: usize,
    ) -> Vec<Line<'static>> {
        let cacheable = match entry {
            Entry::User(text) => Some((false, text.as_str())),
            Entry::Assistant {
                text,
                stream_id: None,
            } => Some((true, text.as_str())),
            _ => None,
        };
        let Some((is_assistant, text)) = cacheable else {
            return crate::ui::entry_lines(entry, ticks, width);
        };
        let Ok(width_u16) = u16::try_from(width) else {
            return crate::ui::entry_lines(entry, ticks, width);
        };
        let text_len = text.len();
        let text_hash = fnv1a_str(text);
        if let Ok(guard) = self.wrapped_cache.lock()
            && let Some(Some(hit)) = guard.get(index)
            && hit.width == width_u16
            && hit.is_assistant == is_assistant
            && hit.text_len == text_len
            && hit.text_hash == text_hash
        {
            return hit.lines.clone();
        }
        let lines = crate::ui::entry_lines(entry, ticks, width);
        if let Ok(mut guard) = self.wrapped_cache.lock() {
            if guard.len() <= index {
                guard.resize(index + 1, None);
            }
            guard[index] = Some(WrappedCacheEntry {
                width: width_u16,
                is_assistant,
                text_len,
                text_hash,
                lines: lines.clone(),
            });
        }
        lines
    }

    /// Seconds since the active run was attached, measured in 100 ms ticks.
    pub fn elapsed_secs(&self) -> u64 {
        self.ticks.saturating_sub(self.run_started_at) / 10
    }

    /// Slash commands matching the composer, shown while the user types a command name.
    pub fn slash_matches(&self) -> Vec<(&str, &str)> {
        let text = self.composer.text();
        if !text.starts_with('/') || text.contains(char::is_whitespace) {
            return Vec::new();
        }
        self.slash_commands()
            .filter(|(name, _)| name.starts_with(text))
            .collect()
    }

    /// The name and help of every slash command: those of the program, and prompts of the user.
    pub fn slash_commands(&self) -> impl Iterator<Item = (&str, &str)> {
        let own = SLASH_COMMANDS.iter().map(|it| (it.name, it.help));
        let prompts = self.commands.iter();
        own.chain(prompts.map(|it| (it.name.as_str(), it.help.as_str())))
    }

    fn composer_accepts_text(&self) -> bool {
        self.overlay.is_none()
            && (self.declining.is_some()
                || self.reconciling.is_some()
                || (self.approvals.is_empty()
                    && (self.unknown_calls.is_empty() || self.composer.text().starts_with('/'))))
    }

    pub fn update(&mut self, event: AppEvent) -> Vec<Command> {
        match event {
            AppEvent::Input(Event::Key(key)) if key.kind != KeyEventKind::Release => {
                self.on_key(key)
            }
            AppEvent::Input(Event::Paste(text)) => {
                if self.composer_accepts_text() {
                    self.composer.insert(&text);
                    self.popup = 0;
                }
                Vec::new()
            }
            AppEvent::Input(_) => Vec::new(),
            AppEvent::Tick => {
                self.ticks = self.ticks.wrapping_add(1);
                Vec::new()
            }
            AppEvent::Ready { catalog, threads } => self.on_ready(catalog, threads),
            AppEvent::Threads(threads) => {
                self.threads = threads;
                self.sessions_loaded = true;
                if let Some(Overlay::Sessions { selected }) = &mut self.overlay {
                    *selected = (*selected).min(self.threads.len().saturating_sub(1));
                }
                Vec::new()
            }
            AppEvent::ThreadCreated(thread) => {
                self.threads.retain(|item| item.id != thread.id);
                self.threads.insert(0, thread.clone());
                self.thread = Some(thread);
                Vec::new()
            }
            AppEvent::ThreadUpdated(thread) => {
                if let Some(existing) = self.threads.iter_mut().find(|item| item.id == thread.id) {
                    *existing = thread.clone();
                } else {
                    self.threads.insert(0, thread.clone());
                }
                if self
                    .thread
                    .as_ref()
                    .is_some_and(|current| current.id == thread.id)
                {
                    self.status = format!("renamed session to {}", thread.title);
                    self.thread = Some(thread);
                }
                Vec::new()
            }
            AppEvent::ThreadLoaded { thread, runs } => {
                self.reset_session();
                self.thread = Some(thread);
                let mut live = Vec::new();
                for history in runs {
                    self.push_user_input(&history.run.input);
                    let terminal = TERMINAL_STATUSES.contains(&history.run.status.as_str());
                    for event in history.events {
                        self.on_run_event(event, !terminal);
                    }
                    if terminal {
                        self.settle_tools();
                        self.finish_notice(&history.run.status, run_error(&history.run));
                    } else {
                        live.push(history.run);
                    }
                }
                self.status = "session resumed".into();
                for run in live {
                    self.attach(&run);
                }
                self.auto_approve()
            }
            AppEvent::Forked { empty, draft } => {
                if empty {
                    self.new_session();
                }
                if let Some(draft) = draft {
                    self.composer.set(draft);
                }
                self.status = "continuing in a copy · files stay as they are".into();
                Vec::new()
            }
            AppEvent::RunStarted(run) => {
                self.attach(&run);
                self.auto_approve()
            }
            AppEvent::RunUpdated(run) => {
                self.sync_unknown_calls(&run);
                if !TERMINAL_STATUSES.contains(&run.status.as_str()) {
                    if self.active_run.is_none()
                        || self.active_run.as_deref() == Some(run.id.as_str())
                    {
                        self.attach(&run);
                    }
                    return self.auto_approve();
                }
                self.unknown_calls.retain(|item| item.run_id != run.id);
                Vec::new()
            }
            AppEvent::RunEvent(event) => {
                if self.active_run.as_deref() != Some(event.run_id.as_str()) {
                    return Vec::new();
                }
                self.on_run_event(event, true);
                self.auto_approve()
            }
            AppEvent::RunFinished {
                run_id,
                status,
                error,
            } => {
                if self.active_run.as_deref() != Some(run_id.as_str()) {
                    return Vec::new();
                }
                if status == "outcome_unknown" {
                    for entry in &mut self.transcript {
                        if let Entry::Tool { live, .. } = entry {
                            live.clear();
                        }
                    }
                    self.status = "reconciliation needed".into();
                    return Vec::new();
                }
                self.active_run = None;
                self.approvals.retain(|approval| approval.run_id != run_id);
                self.unknown_calls
                    .retain(|unknown| unknown.run_id != run_id);
                if self
                    .declining
                    .as_ref()
                    .is_some_and(|approval| approval.run_id == run_id)
                {
                    self.declining = None;
                    if let Some(draft) = self.stashed_draft.take() {
                        self.composer.set(draft);
                    }
                }
                if self
                    .reconciling
                    .as_ref()
                    .is_some_and(|unknown| unknown.run_id == run_id)
                {
                    self.reconciling = None;
                    if let Some(draft) = self.stashed_draft.take() {
                        self.composer.set(draft);
                    }
                }
                self.settle_tools();
                self.finish_notice(&status, error);
                self.status = match status.as_str() {
                    "success" | "completed" => "ready".into(),
                    other => other.replace('_', " "),
                };
                let mut commands = Vec::new();
                if let Some(thread) = &self.thread
                    && self.compact_at.is_some()
                {
                    commands.push(Command::MeasureHistory {
                        thread_id: thread.id.clone(),
                    });
                }
                // A failed or interrupted run keeps queued prompts so the user can decide.
                if matches!(status.as_str(), "success" | "completed")
                    && let Some(next) = self.queued.pop_front()
                {
                    commands.extend(self.dispatch(next));
                }
                commands
            }
            AppEvent::ApprovalDecided(approval) => {
                self.approvals
                    .retain(|pending| pending.call_id != approval.call_id);
                self.status = if self.approvals.is_empty() {
                    "working…".into()
                } else {
                    "waiting for approval".into()
                };
                Vec::new()
            }
            AppEvent::ToolProgress {
                run_id,
                call_id,
                text,
            } => {
                if self.active_run.as_deref() == Some(run_id.as_str())
                    && let Some(Entry::Tool { state, live, .. }) = self.tool_mut(&call_id)
                    && *state == ToolState::Running
                {
                    live.extend(text.lines().map(str::to_owned));
                    let excess = live.len().saturating_sub(LIVE_LINES);
                    live.drain(..excess);
                }
                Vec::new()
            }
            AppEvent::Undone { run_id, result } => {
                match result {
                    Ok(files) if files.is_empty() => {
                        self.status = "nothing to undo".into();
                    }
                    Ok(files) => {
                        let list = files.join(", ");
                        self.transcript.push(Entry::Notice(format!(
                            "Reverted {} file{}: {list}",
                            files.len(),
                            if files.len() == 1 { "" } else { "s" }
                        )));
                        self.pending_note = Some(format!(
                            "The user reverted the file changes from your previous turn ({list}). \
                             Those files are back to their earlier content."
                        ));
                        self.undone.insert(run_id);
                        self.status = "changes reverted".into();
                    }
                    Err(error) => self
                        .transcript
                        .push(Entry::Error(format!("Undo failed: {error}"))),
                }
                Vec::new()
            }
            AppEvent::HistorySize { thread_id, chars } => {
                if self.thread.as_ref().is_some_and(|t| t.id == thread_id) {
                    self.history_chars = chars;
                }
                Vec::new()
            }
            AppEvent::CompactedInPlace { thread_id, status } => {
                self.compacting = false;
                if self.thread.as_ref().is_some_and(|t| t.id == thread_id) {
                    self.history_chars = 0;
                }
                self.transcript.push(Entry::Notice(match status.as_str() {
                    "summarized" => "Context compacted: older messages were summarized; the session continues with the summary.".into(),
                    "nothing_to_compact" => "Nothing to compact yet: the session only has recent messages.".into(),
                    _ => "Context was already compacted.".into(),
                }));
                self.status = "ready".into();
                match self.queued.pop_front() {
                    Some(next) => self.send(next),
                    None => Vec::new(),
                }
            }
            AppEvent::Compacted { thread, summary } => {
                self.compacting = false;
                self.threads.retain(|item| item.id != thread.id);
                self.threads.insert(0, thread.clone());
                self.thread = Some(thread);
                // The new session starts empty; it is measured again after its first run, so a long
                // summary can never trigger another compaction straight away.
                self.history_chars = 0;
                self.carry_summary = Some(summary);
                self.transcript.push(Entry::Notice(
                    "Context compacted: the earlier conversation was summarized and continues in a new session.".into(),
                ));
                self.status = "ready".into();
                match self.queued.pop_front() {
                    Some(next) => self.send(next),
                    None => Vec::new(),
                }
            }
            AppEvent::Error(message) => {
                self.status = "error".into();
                self.compacting = false;
                self.transcript.push(Entry::Error(message));
                Vec::new()
            }
        }
    }

    fn on_ready(&mut self, catalog: Catalog, threads: Vec<Thread>) -> Vec<Command> {
        self.target_labels.clear();
        for item in &catalog.agents {
            if item.unavailable_reason.is_none()
                && let Some(title) = item
                    .title
                    .as_deref()
                    .map(str::trim)
                    .filter(|title| !title.is_empty())
            {
                self.target_labels.insert(item.id.clone(), title.to_owned());
            }
        }
        self.targets = catalog
            .agents
            .iter()
            .filter(|item| item.unavailable_reason.is_none())
            .map(|item| TargetChoice {
                kind: "agent",
                id: item.id.clone(),
            })
            .chain(catalog.workflows.iter().map(|item| TargetChoice {
                kind: "workflow",
                id: item.id.clone(),
            }))
            .collect();
        let preferred = self.preferred_agent.clone();
        self.target = preferred
            .as_deref()
            .and_then(|id| self.targets.iter().find(|t| t.id == id))
            .or_else(|| self.targets.iter().find(|t| t.kind == "agent"))
            .or_else(|| self.targets.first())
            .cloned();
        self.threads = threads;
        self.ready = true;
        self.status = match (&self.target, preferred) {
            (None, _) => "the server exposes no agents".into(),
            (Some(target), Some(wanted)) if target.id != wanted => {
                format!("agent {wanted} is not available; using {}", target.id)
            }
            _ => "ready".into(),
        };
        match std::mem::take(&mut self.start) {
            StartMode::New => match self.initial.take() {
                Some(prompt) => {
                    self.composer.set(prompt);
                    self.submit()
                }
                None => Vec::new(),
            },
            StartMode::Latest => match self.threads.first() {
                Some(thread) => vec![Command::LoadThread {
                    thread_id: thread.id.clone(),
                }],
                None => {
                    self.status = "no previous session; starting a new one".into();
                    Vec::new()
                }
            },
            StartMode::Thread(thread_id) => vec![Command::LoadThread { thread_id }],
        }
    }

    fn on_key(&mut self, key: KeyEvent) -> Vec<Command> {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);
        let shift = key.modifiers.contains(KeyModifiers::SHIFT);
        if ctrl && key.code == KeyCode::Char('c') {
            return self.interrupt();
        }
        self.quit_armed = false;
        if ctrl && key.code == KeyCode::Char('d') && self.composer.is_empty() {
            self.quit = true;
            return Vec::new();
        }
        if let Some(overlay) = self.overlay.clone() {
            return self.on_overlay_key(overlay, key);
        }
        if let Some(approval) = self.declining.clone() {
            return self.on_reason_key(approval, key);
        }
        if let Some(unknown) = self.reconciling.clone() {
            return self.on_reconcile_note_key(unknown, key);
        }
        if let Some(approval) = self.approvals.front().cloned() {
            return self.on_approval_key(approval, key);
        }
        if let Some(unknown) = self.unknown_calls.first().cloned()
            && !self.composer.text().starts_with('/')
        {
            return self.on_unknown_key(unknown, key);
        }
        match key.code {
            KeyCode::Esc => {
                if !self.unknown_calls.is_empty() {
                    self.composer.clear();
                    self.popup = 0;
                    Vec::new()
                } else if let Some(run_id) = self.active_run.clone() {
                    self.status = "interrupting…".into();
                    vec![Command::Cancel { run_id }]
                } else {
                    self.composer.clear();
                    self.popup = 0;
                    Vec::new()
                }
            }
            KeyCode::Enter if shift || alt => {
                self.composer.insert("\n");
                Vec::new()
            }
            KeyCode::Char('j') if ctrl => {
                self.composer.insert("\n");
                Vec::new()
            }
            KeyCode::Enter => {
                // A trailing backslash continues the prompt on the next line.
                if self.composer.text().ends_with('\\') {
                    self.composer.backspace();
                    self.composer.insert("\n");
                    return Vec::new();
                }
                let matches = self.slash_matches();
                let index = self.popup.min(matches.len().saturating_sub(1));
                let chosen = matches.get(index).map(|(name, _)| (*name).to_owned());
                if let Some(name) = chosen {
                    if self.composer.text() == "/" {
                        self.composer.set(format!("{name} "));
                        self.popup = 0;
                        return Vec::new();
                    }
                    if self.composer.text() != name {
                        self.composer.set(name);
                    }
                }
                self.popup = 0;
                self.submit()
            }
            KeyCode::Tab => {
                let matches = self.slash_matches();
                let index = self.popup.min(matches.len().saturating_sub(1));
                if let Some(completed) = matches.get(index).map(|(name, _)| format!("{name} ")) {
                    self.composer.set(completed);
                    self.popup = 0;
                }
                Vec::new()
            }
            KeyCode::Up if shift => {
                self.scroll_up(3);
                Vec::new()
            }
            KeyCode::Down if shift => {
                self.scroll_down(3);
                Vec::new()
            }
            KeyCode::Up => {
                let matches = self.slash_matches();
                match matches.len() {
                    0 => self.composer.up(),
                    count => self.popup = self.popup.checked_sub(1).unwrap_or(count - 1),
                }
                Vec::new()
            }
            KeyCode::Down => {
                let matches = self.slash_matches();
                match matches.len() {
                    0 => self.composer.down(),
                    count => self.popup = (self.popup + 1) % count,
                }
                Vec::new()
            }
            KeyCode::PageUp => {
                self.scroll_up(15);
                Vec::new()
            }
            KeyCode::PageDown => {
                self.scroll_down(15);
                Vec::new()
            }
            KeyCode::Char('l') if ctrl => {
                self.scroll = 0;
                Vec::new()
            }
            _ => {
                self.edit_composer_key(key);
                Vec::new()
            }
        }
    }

    fn scroll_up(&mut self, amount: usize) {
        let next = self.scroll.saturating_add(amount);
        self.scroll = match self.last_max_scroll() {
            Some(max) => next.min(max),
            None => next,
        };
    }

    fn scroll_down(&mut self, amount: usize) {
        let base = match self.last_max_scroll() {
            Some(max) => self.scroll.min(max),
            None => self.scroll,
        };
        self.scroll = base.saturating_sub(amount);
    }

    fn edit_composer_key(&mut self, key: KeyEvent) -> bool {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);
        match key.code {
            KeyCode::Left if alt || ctrl => self.composer.move_word_left(),
            KeyCode::Right if alt || ctrl => self.composer.move_word_right(),
            KeyCode::Char('b' | 'B') if alt && !ctrl => self.composer.move_word_left(),
            KeyCode::Char('f' | 'F') if alt && !ctrl => self.composer.move_word_right(),
            KeyCode::Left => self.composer.left(),
            KeyCode::Right => self.composer.right(),
            KeyCode::Home => self.composer.home(),
            KeyCode::End => self.composer.end(),
            KeyCode::Char('a') if ctrl => self.composer.home(),
            KeyCode::Char('e') if ctrl => self.composer.end(),
            KeyCode::Char('k') if ctrl => self.composer.kill_to_line_end(),
            KeyCode::Char('u') if ctrl => self.composer.delete_to_line_start(),
            KeyCode::Char('w') if ctrl => self.composer.delete_word(),
            KeyCode::Backspace => {
                self.composer.backspace();
                self.popup = 0;
            }
            KeyCode::Delete => {
                self.composer.delete();
                self.popup = 0;
            }
            KeyCode::Char(c) if !ctrl && !alt => {
                let mut buffer = [0; 4];
                self.composer.insert(c.encode_utf8(&mut buffer));
                self.popup = 0;
            }
            _ => return false,
        }
        true
    }

    /// Ctrl+C: interrupt a run, clear the prompt, or exit when pressed twice on an idle prompt.
    fn interrupt(&mut self) -> Vec<Command> {
        if self.overlay.take().is_some() {
            return Vec::new();
        }
        if self.declining.take().is_some() {
            let draft = self.stashed_draft.take().unwrap_or_default();
            self.composer.set(draft);
            self.status = "waiting for approval".into();
            return Vec::new();
        }
        if self.reconciling.take().is_some() {
            let draft = self.stashed_draft.take().unwrap_or_default();
            self.composer.set(draft);
            self.status = "reconciliation needed".into();
            return Vec::new();
        }
        if !self.unknown_calls.is_empty() {
            if !self.composer.is_empty() {
                self.composer.clear();
                self.popup = 0;
                return Vec::new();
            }
            if self.quit_armed {
                self.quit = true;
            } else {
                self.quit_armed = true;
                self.status = "press Ctrl+C again to exit".into();
            }
            return Vec::new();
        }
        if let Some(run_id) = self.active_run.clone() {
            self.status = "interrupting…".into();
            return vec![Command::Cancel { run_id }];
        }
        if !self.composer.is_empty() {
            self.composer.clear();
            return Vec::new();
        }
        if self.quit_armed {
            self.quit = true;
        } else {
            self.quit_armed = true;
            self.status = "press Ctrl+C again to exit".into();
        }
        Vec::new()
    }

    /// Human-readable label for a target: its catalog model title if present, otherwise its ID.
    pub fn target_display(&self, target: &TargetChoice) -> String {
        self.target_labels
            .get(&target.id)
            .cloned()
            .unwrap_or_else(|| target.id.clone())
    }

    /// Targets matching the model/agent overlay filter (case-insensitive substring on ID or model).
    pub fn filtered_targets(&self, filter: &str) -> Vec<&TargetChoice> {
        let needle = filter.trim().to_ascii_lowercase();
        let mut items: Vec<&TargetChoice> = self
            .targets
            .iter()
            .filter(|target| {
                if needle.is_empty() {
                    return true;
                }
                target.id.to_ascii_lowercase().contains(&needle)
                    || self
                        .target_labels
                        .get(&target.id)
                        .is_some_and(|label| label.to_ascii_lowercase().contains(&needle))
            })
            .collect();
        // Keep the currently selected target or primary `ruza` agent near the top for convenience.
        items.sort_by_key(|target| {
            let rank = if target.id == "ruza" {
                0u8
            } else if target.kind == "agent"
                && !matches!(target.id.as_str(), "ruza-explorer" | "ruza-reviewer")
            {
                1
            } else if target.kind == "agent" {
                2
            } else {
                3
            };
            (rank, target.id.as_str())
        });
        items
    }

    fn find_target(&self, query: &str) -> Option<TargetChoice> {
        let query = query.trim();
        if query.is_empty() {
            return None;
        }
        if let Some(exact) = self.targets.iter().find(|t| t.id == query) {
            return Some(exact.clone());
        }
        if let Some(by_label) = self
            .targets
            .iter()
            .find(|t| self.target_labels.get(&t.id).map(String::as_str) == Some(query))
        {
            return Some(by_label.clone());
        }
        let lower = query.to_ascii_lowercase();
        let suffix = format!("/{lower}");
        self.targets
            .iter()
            .find(|t| {
                t.id.eq_ignore_ascii_case(query)
                    || self.target_labels.get(&t.id).is_some_and(|label| {
                        let label_lower = label.to_ascii_lowercase();
                        label_lower == lower || label_lower.ends_with(&suffix)
                    })
            })
            .cloned()
    }

    fn on_overlay_key(&mut self, overlay: Overlay, key: KeyEvent) -> Vec<Command> {
        match overlay {
            Overlay::Help => {
                if matches!(key.code, KeyCode::Esc | KeyCode::Enter | KeyCode::Char('q')) {
                    self.overlay = None;
                }
                Vec::new()
            }
            Overlay::Sessions { selected } => match key.code {
                KeyCode::Esc | KeyCode::Char('q') => {
                    self.overlay = None;
                    Vec::new()
                }
                KeyCode::Up | KeyCode::Char('k') => {
                    self.overlay = Some(Overlay::Sessions {
                        selected: selected.saturating_sub(1),
                    });
                    Vec::new()
                }
                KeyCode::Down | KeyCode::Char('j') => {
                    let last = self.threads.len().saturating_sub(1);
                    self.overlay = Some(Overlay::Sessions {
                        selected: (selected + 1).min(last),
                    });
                    Vec::new()
                }
                KeyCode::Enter => {
                    self.overlay = None;
                    match self.threads.get(selected) {
                        Some(thread) => {
                            self.status = "loading session…".into();
                            vec![Command::LoadThread {
                                thread_id: thread.id.clone(),
                            }]
                        }
                        None => Vec::new(),
                    }
                }
                _ => Vec::new(),
            },
            Overlay::Models {
                selected,
                mut filter,
            } => {
                let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
                let alt = key.modifiers.contains(KeyModifiers::ALT);
                match key.code {
                    KeyCode::Esc => {
                        self.overlay = None;
                        Vec::new()
                    }
                    KeyCode::Up | KeyCode::Char('p') if key.code == KeyCode::Up || ctrl => {
                        self.overlay = Some(Overlay::Models {
                            selected: selected.saturating_sub(1),
                            filter,
                        });
                        Vec::new()
                    }
                    KeyCode::Down | KeyCode::Char('n') if key.code == KeyCode::Down || ctrl => {
                        let count = self.filtered_targets(&filter).len();
                        let last = count.saturating_sub(1);
                        self.overlay = Some(Overlay::Models {
                            selected: (selected + 1).min(last),
                            filter,
                        });
                        Vec::new()
                    }
                    KeyCode::Backspace => {
                        filter.pop();
                        self.overlay = Some(Overlay::Models {
                            selected: 0,
                            filter,
                        });
                        Vec::new()
                    }
                    KeyCode::Enter => {
                        let chosen = self
                            .filtered_targets(&filter)
                            .get(selected)
                            .cloned()
                            .cloned();
                        self.overlay = None;
                        if let Some(target) = chosen {
                            let display = self.target_display(&target);
                            self.status = format!("using {display}");
                            self.target = Some(target);
                        }
                        Vec::new()
                    }
                    KeyCode::Char(c) if !ctrl && !alt => {
                        filter.push(c);
                        self.overlay = Some(Overlay::Models {
                            selected: 0,
                            filter,
                        });
                        Vec::new()
                    }
                    _ => Vec::new(),
                }
            }
        }
    }

    fn on_approval_key(&mut self, approval: PendingApproval, key: KeyEvent) -> Vec<Command> {
        let PendingApproval {
            run_id,
            call_id,
            tool,
            ..
        } = approval;
        match key.code {
            KeyCode::Char('y') | KeyCode::Char('Y') | KeyCode::Enter => {
                self.status = "approving…".into();
                vec![Command::Approve { run_id, call_id }]
            }
            KeyCode::Char('a') | KeyCode::Char('A') => {
                self.always_allow.insert(tool.clone());
                self.status = format!("{tool} is approved for the rest of this session");
                vec![Command::Approve { run_id, call_id }]
            }
            KeyCode::Char('n') | KeyCode::Char('N') | KeyCode::Esc => {
                self.status = "declining…".into();
                vec![Command::Decline {
                    run_id,
                    call_id,
                    reason: None,
                }]
            }
            KeyCode::Char('r') | KeyCode::Char('R') => {
                self.stashed_draft = Some(self.composer.text().to_owned());
                self.composer.clear();
                self.declining = self.approvals.front().cloned();
                self.status = "tell the agent what to do instead · Enter declines with it · Esc declines without".into();
                Vec::new()
            }
            KeyCode::PageUp => {
                self.scroll_up(15);
                Vec::new()
            }
            KeyCode::PageDown => {
                self.scroll_down(15);
                Vec::new()
            }
            _ => Vec::new(),
        }
    }

    /// Typing a reason for declining a call.
    fn on_reason_key(&mut self, approval: PendingApproval, key: KeyEvent) -> Vec<Command> {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);
        let shift = key.modifiers.contains(KeyModifiers::SHIFT);
        let reason = match key.code {
            KeyCode::Enter if shift || alt => {
                self.composer.insert("\n");
                return Vec::new();
            }
            KeyCode::Char('j') if ctrl => {
                self.composer.insert("\n");
                return Vec::new();
            }
            KeyCode::Enter => {
                Some(self.composer.text().trim().to_owned()).filter(|text| !text.is_empty())
            }
            KeyCode::Esc => None,
            _ => {
                self.edit_composer_key(key);
                return Vec::new();
            }
        };
        self.declining = None;
        let draft = self.stashed_draft.take().unwrap_or_default();
        self.composer.set(draft);
        self.status = "declining…".into();
        vec![Command::Decline {
            run_id: approval.run_id,
            call_id: approval.call_id,
            reason,
        }]
    }

    fn on_unknown_key(&mut self, unknown: UnknownCallPrompt, key: KeyEvent) -> Vec<Command> {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);
        let shift = key.modifiers.contains(KeyModifiers::SHIFT);
        match key.code {
            KeyCode::Char('f' | 'F') if !ctrl && !alt => self.resolve_call(
                &unknown.run_id,
                &unknown.call_id,
                false,
                serde_json::json!("aborted or failed after interruption"),
                false,
            ),
            KeyCode::Char('c' | 'C') if !ctrl && !alt => {
                self.stashed_draft = Some(self.composer.text().to_owned());
                self.composer.clear();
                self.reconciling = Some(unknown);
                self.status = "optional output · Enter marks completed · Esc cancels".into();
                Vec::new()
            }
            KeyCode::Char('/') if !ctrl && !alt => {
                self.composer.insert("/");
                self.popup = 0;
                Vec::new()
            }
            KeyCode::Char('?') if !ctrl && !alt => {
                self.overlay = Some(Overlay::Help);
                Vec::new()
            }
            KeyCode::PageUp => {
                self.scroll_up(15);
                Vec::new()
            }
            KeyCode::PageDown => {
                self.scroll_down(15);
                Vec::new()
            }
            KeyCode::Up if shift => {
                self.scroll_up(3);
                Vec::new()
            }
            KeyCode::Down if shift => {
                self.scroll_down(3);
                Vec::new()
            }
            _ => Vec::new(),
        }
    }

    /// Typing confirmed output or a note when marking an unknown call completed.
    fn on_reconcile_note_key(&mut self, unknown: UnknownCallPrompt, key: KeyEvent) -> Vec<Command> {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);
        let shift = key.modifiers.contains(KeyModifiers::SHIFT);
        match key.code {
            KeyCode::Esc => {
                self.reconciling = None;
                let draft = self.stashed_draft.take().unwrap_or_default();
                self.composer.set(draft);
                self.status = "reconciliation needed".into();
                Vec::new()
            }
            KeyCode::Enter if shift || alt => {
                self.composer.insert("\n");
                Vec::new()
            }
            KeyCode::Char('j') if ctrl => {
                self.composer.insert("\n");
                Vec::new()
            }
            KeyCode::Enter => {
                let raw = self.composer.text().trim().to_owned();
                self.reconciling = None;
                let draft = self.stashed_draft.take().unwrap_or_default();
                self.composer.set(draft);
                let value = parse_resolution_value(&raw);
                self.resolve_call(&unknown.run_id, &unknown.call_id, true, value, false)
            }
            _ => {
                self.edit_composer_key(key);
                Vec::new()
            }
        }
    }

    fn resolve_call(
        &mut self,
        run_id: &str,
        call_id: &str,
        completed: bool,
        value: Value,
        end: bool,
    ) -> Vec<Command> {
        self.clear_unknown_call(call_id);
        self.status = if self.unknown_calls.is_empty() {
            "resolving…".into()
        } else {
            "reconciliation needed".into()
        };
        vec![Command::Resolve {
            run_id: run_id.to_owned(),
            call_id: call_id.to_owned(),
            completed,
            value,
            end,
        }]
    }

    fn submit(&mut self) -> Vec<Command> {
        let text = self.composer.text().trim().to_owned();
        if text.is_empty() {
            return Vec::new();
        }
        let expanded = crate::commands::expand(&self.commands, &text);
        if text.starts_with('/') && expanded.is_none() {
            self.composer.submit();
            return self.run_slash(&text);
        }
        let text = expanded.unwrap_or(text);
        if !self.ready {
            self.status = "still connecting…".into();
            return Vec::new();
        }
        if self.active_run.is_some() || self.compacting {
            self.composer.submit();
            self.queued.push_back(text);
            self.status = "queued · sent when the agent finishes".into();
            return Vec::new();
        }
        self.composer.submit();
        self.dispatch(text)
    }

    /// Sends a prompt, compacting first when the session carries too much history.
    fn dispatch(&mut self, text: String) -> Vec<Command> {
        let over_limit = self
            .compact_at
            .is_some_and(|limit| self.history_chars >= limit);
        if over_limit && self.thread.is_some() {
            self.queued.push_front(text);
            return self.compact();
        }
        self.send(text)
    }

    fn new_session(&mut self) {
        self.reset_session();
        self.queued.clear();
        self.carry_summary = None;
        self.pending_note = None;
        self.images.clear();
        self.history_chars = 0;
        self.thread = None;
        self.status = "new session".into();
    }

    fn compact(&mut self) -> Vec<Command> {
        let (Some(thread), Some(target)) = (self.thread.clone(), self.target.clone()) else {
            self.status = "nothing to compact yet".into();
            return Vec::new();
        };
        if self.active_run.is_some() || self.compacting {
            self.status = "wait for the agent to finish before compacting".into();
            return Vec::new();
        }
        self.compacting = true;
        self.status = "compacting the conversation…".into();
        vec![Command::Compact {
            thread_id: thread.id,
            title: thread.title,
            target,
        }]
    }

    fn send(&mut self, text: String) -> Vec<Command> {
        let Some(target) = self.target.clone() else {
            self.status = "no agent to run".into();
            return Vec::new();
        };
        let input = if target.kind == "workflow" {
            serde_json::from_str::<Value>(&text).unwrap_or(Value::String(text.clone()))
        } else {
            let mut context = Vec::new();
            if let Some(summary) = self.carry_summary.take() {
                context.push(format!("Summary of the conversation so far:\n{summary}"));
            }
            if let Some(note) = self.pending_note.take() {
                context.push(format!("Note: {note}"));
            }
            if context.is_empty() {
                Value::String(text.clone())
            } else {
                Value::String(format!(
                    "{CONTEXT_MARKER}\n{}{CONTEXT_SEPARATOR}{text}",
                    context.join("\n\n")
                ))
            }
        };
        let images = std::mem::take(&mut self.images);
        let shown = "\n[image]".repeat(images.len());
        let input = match input {
            Value::String(text) => crate::image::prompt(text, images),
            input => input,
        };
        self.scroll = 0;
        self.transcript.push(Entry::User(text + &shown));
        self.status = "working…".into();
        vec![Command::Send {
            thread_id: self.thread.as_ref().map(|t| t.id.clone()),
            target,
            input,
        }]
    }

    fn run_slash(&mut self, line: &str) -> Vec<Command> {
        let trimmed = line.trim();
        let (name, rest) = match trimmed.find(char::is_whitespace) {
            Some(index) => (&trimmed[..index], trimmed[index..].trim()),
            None => (trimmed, ""),
        };
        let argument = rest.split_whitespace().collect::<Vec<_>>().join(" ");
        match name {
            "/quit" | "/exit" => {
                self.quit = true;
                Vec::new()
            }
            "/help" | "/?" => {
                self.overlay = Some(Overlay::Help);
                Vec::new()
            }
            "/new" | "/clear" => {
                if self.active_run.is_some() {
                    self.status = "interrupt the current run before starting a new session".into();
                    return Vec::new();
                }
                self.new_session();
                Vec::new()
            }
            "/resume" | "/sessions" => {
                if self.active_run.is_some() {
                    self.status = "interrupt the current run before switching sessions".into();
                    return Vec::new();
                }
                self.overlay = Some(Overlay::Sessions { selected: 0 });
                vec![Command::ListThreads]
            }
            "/fork" => {
                let Some(thread) = &self.thread else {
                    self.status = "no session yet · send a message first".into();
                    return Vec::new();
                };
                if self.active_run.is_some() {
                    self.status = "interrupt the current run before continuing in a copy".into();
                    return Vec::new();
                }
                let back = match argument.as_str() {
                    "" => Some(0),
                    count => count.parse().ok(),
                };
                let Some(back) = back else {
                    self.status = "usage: /fork [number of your messages to leave out]".into();
                    return Vec::new();
                };
                self.status = "copying the session…".into();
                vec![Command::Fork {
                    thread_id: thread.id.clone(),
                    back,
                }]
            }
            "/rename" => {
                if rest.is_empty() {
                    self.status = "usage: /rename <title>".into();
                    return Vec::new();
                }
                let Some(thread) = &self.thread else {
                    self.status = "no session yet · send a message first".into();
                    return Vec::new();
                };
                self.status = "renaming session…".into();
                vec![Command::RenameThread {
                    thread_id: thread.id.clone(),
                    title: rest.to_owned(),
                }]
            }
            "/model" => {
                if argument.is_empty() {
                    if self.targets.is_empty() {
                        self.transcript
                            .push(Entry::Notice("No agents or models are available.".into()));
                    } else {
                        let items = self.filtered_targets("");
                        let selected = self
                            .target
                            .as_ref()
                            .and_then(|current| items.iter().position(|t| *t == current))
                            .unwrap_or(0);
                        self.overlay = Some(Overlay::Models {
                            selected,
                            filter: String::new(),
                        });
                    }
                } else if let Some(target) = self.find_target(&argument) {
                    let display = self.target_display(&target);
                    self.status = format!("using {display}");
                    self.target = Some(target);
                } else {
                    self.status = format!("unknown model or agent {argument}");
                }
                Vec::new()
            }
            "/agent" => {
                if argument.is_empty() {
                    let list = self
                        .targets
                        .iter()
                        .map(|t| {
                            let marker = if Some(t) == self.target.as_ref() {
                                "●"
                            } else {
                                " "
                            };
                            match self.target_labels.get(&t.id) {
                                Some(label) => format!("{marker} {} ({}, {label})", t.id, t.kind),
                                None => format!("{marker} {} ({})", t.id, t.kind),
                            }
                        })
                        .collect::<Vec<_>>()
                        .join("\n");
                    self.transcript.push(Entry::Notice(if list.is_empty() {
                        "No agents are available.".into()
                    } else {
                        format!("Agents and workflows:\n{list}\nSwitch with /agent <id> or /model.")
                    }));
                } else if let Some(target) = self.find_target(&argument) {
                    let display = self.target_display(&target);
                    self.status = format!("using {display}");
                    self.target = Some(target);
                } else {
                    self.status = format!("unknown agent {argument}");
                }
                Vec::new()
            }
            "/diff" => {
                let touched = self.touched_files();
                if touched.is_empty() {
                    self.status = "no files modified".into();
                    self.transcript.push(Entry::Notice(
                        "No files have been modified in this session.".into(),
                    ));
                } else {
                    let lines = touched
                        .iter()
                        .map(|(path, detail)| match detail {
                            Some(info) => format!("  • {path} ({info})"),
                            None => format!("  • {path}"),
                        })
                        .collect::<Vec<_>>()
                        .join("\n");
                    self.status = format!(
                        "{} file{} modified",
                        touched.len(),
                        if touched.len() == 1 { "" } else { "s" }
                    );
                    self.transcript.push(Entry::Notice(format!(
                        "Files modified in this session ({}):\n{lines}",
                        touched.len()
                    )));
                }
                Vec::new()
            }
            "/undo" => {
                if self.active_run.is_some() {
                    self.status = "interrupt the agent before undoing changes".into();
                    return Vec::new();
                }
                if !self.can_undo {
                    self.status = "undo is only available for local sessions".into();
                    return Vec::new();
                }
                match self.last_editing_run() {
                    Some(run_id) => {
                        self.status = "reverting…".into();
                        vec![Command::Undo { run_id }]
                    }
                    None => {
                        self.status = "nothing to undo".into();
                        Vec::new()
                    }
                }
            }
            "/resolve" => self.run_resolve_slash(rest),
            "/image" => {
                if rest.is_empty() {
                    self.status = "usage: /image <path>".into();
                } else if self.active_run.is_some() {
                    self.status = "wait for the agent to finish before attaching a picture".into();
                } else {
                    let path = crate::image::typed_path(rest);
                    match crate::image::image_part(&path) {
                        Ok(image) => {
                            self.images.push(image);
                            let count = self.images.len();
                            self.status = format!("attached to your next message · {count} in all");
                        }
                        Err(error) => self.transcript.push(Entry::Error(error)),
                    }
                }
                Vec::new()
            }
            "/export" => {
                self.export_transcript(rest);
                Vec::new()
            }
            "/compact" => self.compact(),
            "/approvals" => {
                if argument == "reset" {
                    self.always_allow.clear();
                    self.status = "session approvals cleared".into();
                } else if self.always_allow.is_empty() {
                    self.transcript.push(Entry::Notice(
                        "Every tool that needs approval will ask. Press `a` on a prompt to stop asking for that tool in this session.".into(),
                    ));
                } else {
                    let tools = self
                        .always_allow
                        .iter()
                        .cloned()
                        .collect::<Vec<_>>()
                        .join(", ");
                    self.transcript.push(Entry::Notice(format!(
                        "Approved for this session without asking: {tools}. Clear with /approvals reset."
                    )));
                }
                Vec::new()
            }
            "/status" => {
                let session = self
                    .thread
                    .as_ref()
                    .map_or("new (created with the first message)".to_owned(), |t| {
                        format!("{} ({})", t.title, t.id)
                    });
                let target = self
                    .target
                    .as_ref()
                    .map_or("none".to_owned(), |t| format!("{} ({})", t.id, t.kind));
                let mut lines = vec![format!("Connection: {}", self.label)];
                if let Some(workspace) = &self.workspace {
                    lines.push(format!("Workspace: {workspace}"));
                }
                lines.push(format!("Agent: {target}"));
                lines.push(format!("Session: {session}"));
                lines.push(format!(
                    "Tokens: {} in ({} cached), {} out",
                    self.usage.input, self.usage.cached, self.usage.output
                ));
                if self.usage.cost > 0.0 {
                    lines.push(format!(
                        "Cost: {}",
                        cost_label(self.usage.cost, self.usage.unpriced)
                    ));
                }
                self.transcript.push(Entry::Notice(lines.join("\n")));
                Vec::new()
            }
            other => {
                self.status = format!("unknown command {other} · /help lists commands");
                Vec::new()
            }
        }
    }

    fn run_resolve_slash(&mut self, rest: &str) -> Vec<Command> {
        let Some(unknown) = self.unknown_calls.first().cloned() else {
            self.status = "no tool calls need reconciliation".into();
            return Vec::new();
        };
        let (mode, detail) = match rest.find(char::is_whitespace) {
            Some(index) => (&rest[..index], rest[index..].trim()),
            None => (rest, ""),
        };
        match mode {
            "" | "failed" | "fail" | "f" => {
                let message = if detail.is_empty() {
                    "aborted or failed after interruption"
                } else {
                    detail
                };
                self.resolve_call(
                    &unknown.run_id,
                    &unknown.call_id,
                    false,
                    Value::String(message.to_owned()),
                    false,
                )
            }
            "completed" | "complete" | "c" | "end" => {
                let value = parse_resolution_value(detail);
                let end = mode == "end";
                self.resolve_call(&unknown.run_id, &unknown.call_id, true, value, end)
            }
            _ => {
                self.status = "usage: /resolve [failed|completed|end [output]]".into();
                Vec::new()
            }
        }
    }

    /// Formats the current session transcript as clean Markdown.
    pub fn export_markdown(&self) -> String {
        let title = self
            .thread
            .as_ref()
            .map(|thread| thread.title.as_str())
            .filter(|title| !title.trim().is_empty())
            .unwrap_or("Ruza Session");
        let mut out = format!("# {title}\n");
        if let Some(thread) = &self.thread {
            out.push_str(&format!("\n_Session: `{}`_\n", thread.id));
        }
        for entry in &self.transcript {
            out.push('\n');
            match entry {
                Entry::User(text) => {
                    out.push_str("## User\n\n");
                    out.push_str(text.trim_end());
                    out.push('\n');
                }
                Entry::Assistant { text, .. } => {
                    out.push_str("## Assistant\n\n");
                    out.push_str(text.trim_end());
                    out.push('\n');
                }
                Entry::Tool {
                    name,
                    args,
                    output,
                    state,
                    ..
                } => {
                    let status = match state {
                        ToolState::Running => "running",
                        ToolState::WaitingApproval => "waiting for approval",
                        ToolState::Done => "done",
                        ToolState::Failed => "failed",
                        ToolState::Declined => "declined",
                        ToolState::Interrupted => "interrupted",
                        ToolState::Unknown => "outcome unknown",
                    };
                    let label = crate::ui::tool_label(name);
                    let summary = crate::ui::tool_summary(name, args);
                    out.push_str(&format!("### {label} `{summary}` ({status})\n"));
                    if let Some(output) = output
                        && !output.trim().is_empty()
                    {
                        out.push_str("\n````text\n");
                        out.push_str(output.trim_end());
                        out.push_str("\n````\n");
                    }
                }
                Entry::Notice(text) => {
                    for line in text.lines() {
                        out.push_str(&format!("> {line}\n"));
                    }
                }
                Entry::Error(text) => {
                    for (index, line) in text.lines().enumerate() {
                        if index == 0 {
                            out.push_str(&format!("> **Error:** {line}\n"));
                        } else {
                            out.push_str(&format!("> {line}\n"));
                        }
                    }
                }
            }
        }
        out
    }

    fn export_transcript(&mut self, raw_path: &str) {
        let path = if raw_path.is_empty() {
            let raw_id = self.thread.as_ref().map_or("new", |t| t.id.as_str());
            let safe_id: String = raw_id
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                        c
                    } else {
                        '-'
                    }
                })
                .collect();
            PathBuf::from(format!("ruza-session-{safe_id}.md"))
        } else {
            PathBuf::from(raw_path)
        };
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
            && let Err(error) = std::fs::create_dir_all(parent)
        {
            self.status = "export failed".into();
            self.transcript.push(Entry::Error(format!(
                "Cannot create {}: {error}",
                parent.display()
            )));
            return;
        }
        let markdown = self.export_markdown();
        match std::fs::write(&path, markdown) {
            Ok(()) => {
                let display = path.display().to_string();
                self.status = format!("exported to {display}");
                self.transcript.push(Entry::Notice(format!(
                    "Exported session transcript to {display}."
                )));
            }
            Err(error) => {
                self.status = "export failed".into();
                self.transcript.push(Entry::Error(format!(
                    "Cannot write {}: {error}",
                    path.display()
                )));
            }
        }
    }

    fn touched_files(&self) -> Vec<(String, Option<String>)> {
        let mut order: Vec<String> = Vec::new();
        let mut stats: std::collections::HashMap<String, (bool, usize, usize)> =
            std::collections::HashMap::new();
        for entry in &self.transcript {
            let Entry::Tool {
                run_id,
                name,
                args,
                output,
                state: ToolState::Done,
                ..
            } = entry
            else {
                continue;
            };
            if !matches!(name.as_str(), "write_file" | "edit_file" | "multi_edit")
                || self.undone.contains(run_id)
            {
                continue;
            }
            let Some(path) = args["path"].as_str().filter(|p| !p.is_empty()) else {
                continue;
            };
            if !stats.contains_key(path) {
                order.push(path.to_owned());
            }
            let entry_stat = stats.entry(path.to_owned()).or_insert((false, 0, 0));
            if let Some(out) = output {
                if out.starts_with("Created ") {
                    entry_stat.0 = true;
                }
                for line in out.lines() {
                    if line.starts_with('+') && !line.starts_with("+++") {
                        entry_stat.1 += 1;
                    } else if line.starts_with('-') && !line.starts_with("---") {
                        entry_stat.2 += 1;
                    }
                }
            }
        }
        order
            .into_iter()
            .map(|path| {
                let (created, added, removed) = stats.remove(&path).unwrap_or_default();
                let detail = if added > 0 || removed > 0 {
                    Some(format!("+{added} -{removed}"))
                } else if created {
                    Some("created".into())
                } else {
                    None
                };
                (path, detail)
            })
            .collect()
    }

    fn reset_session(&mut self) {
        self.transcript.clear();
        self.approvals.clear();
        self.unknown_calls.clear();
        self.declining = None;
        self.reconciling = None;
        self.stashed_draft = None;
        self.active_run = None;
        self.scroll = 0;
        self.usage = Usage::default();
        if let Ok(mut guard) = self.wrapped_cache.lock() {
            guard.clear();
        }
        self.last_max_scroll.store(usize::MAX, Ordering::Relaxed);
    }

    fn attach(&mut self, run: &Run) {
        if self.active_run.as_deref() != Some(run.id.as_str()) {
            self.run_started_at = self.ticks;
        }
        self.active_run = Some(run.id.clone());
        self.status = "working…".into();
        for approval in &run.pending_approvals {
            self.queue_approval(PendingApproval {
                run_id: run.id.clone(),
                call_id: approval.call_id.clone(),
                tool: approval.tool_id.clone(),
                version: Some(approval.definition_version.clone()),
                args: approval.input.clone(),
            });
        }
        self.sync_unknown_calls(run);
        if !self.unknown_calls.is_empty() || run.status == "outcome_unknown" {
            self.status = "reconciliation needed".into();
        } else if !self.approvals.is_empty() {
            self.status = "waiting for approval".into();
        }
    }

    fn sync_unknown_calls(&mut self, run: &Run) {
        if let Some(current) = self.reconciling.clone()
            && current.run_id == run.id
            && !run
                .unknown_calls
                .iter()
                .any(|unknown| unknown.call_id == current.call_id)
            && (!run.unknown_calls.is_empty() || run.status != "outcome_unknown")
        {
            self.clear_unknown_call(&current.call_id);
        }
        if run.unknown_calls.is_empty() && run.status != "outcome_unknown" {
            self.unknown_calls.retain(|item| item.run_id != run.id);
            return;
        }
        if !run.unknown_calls.is_empty() {
            self.unknown_calls.retain(|item| {
                item.run_id != run.id
                    || run
                        .unknown_calls
                        .iter()
                        .any(|unknown| unknown.call_id == item.call_id)
            });
        }
        for unknown in &run.unknown_calls {
            if let Some(Entry::Tool { state, live, .. }) = self.tool_mut(&unknown.call_id) {
                live.clear();
                *state = ToolState::Unknown;
            } else {
                self.transcript.push(Entry::Tool {
                    call_id: unknown.call_id.clone(),
                    run_id: run.id.clone(),
                    name: unknown.tool_id.clone(),
                    args: unknown.input.clone(),
                    output: None,
                    state: ToolState::Unknown,
                    live: Vec::new(),
                    preview: ToolPreview::default(),
                });
            }
            self.queue_unknown_call(UnknownCallPrompt {
                run_id: run.id.clone(),
                call_id: unknown.call_id.clone(),
                tool: unknown.tool_id.clone(),
                args: unknown.input.clone(),
                reason: None,
            });
        }
    }

    fn queue_unknown_call(&mut self, prompt: UnknownCallPrompt) {
        if let Some(existing) = self
            .unknown_calls
            .iter_mut()
            .find(|item| item.call_id == prompt.call_id)
        {
            if existing.reason.is_none() && prompt.reason.is_some() {
                existing.reason = prompt.reason;
            }
        } else {
            self.unknown_calls.push(prompt);
        }
        self.status = "reconciliation needed".into();
    }

    fn clear_unknown_call(&mut self, call_id: &str) {
        self.unknown_calls.retain(|item| item.call_id != call_id);
        if self
            .reconciling
            .as_ref()
            .is_some_and(|item| item.call_id == call_id)
        {
            self.reconciling = None;
            if let Some(draft) = self.stashed_draft.take() {
                self.composer.set(draft);
            }
        }
    }

    fn queue_approval(&mut self, approval: PendingApproval) {
        if self.approvals.iter().any(|a| a.call_id == approval.call_id) {
            return;
        }
        if let Some(Entry::Tool { state, .. }) = self.tool_mut(&approval.call_id) {
            *state = ToolState::WaitingApproval;
        } else {
            self.transcript.push(Entry::Tool {
                call_id: approval.call_id.clone(),
                run_id: approval.run_id.clone(),
                name: approval.tool.clone(),
                args: approval.args.clone(),
                output: None,
                state: ToolState::WaitingApproval,
                live: Vec::new(),
                preview: ToolPreview::default(),
            });
        }
        self.approvals.push_back(approval);
        self.status = "waiting for approval".into();
    }

    /// Approves queued calls for tools the user chose to always allow in this session.
    fn auto_approve(&mut self) -> Vec<Command> {
        let mut commands = Vec::new();
        for approval in &self.approvals {
            if self.always_allow.contains(&approval.tool) {
                commands.push(Command::Approve {
                    run_id: approval.run_id.clone(),
                    call_id: approval.call_id.clone(),
                });
            }
        }
        if !commands.is_empty() {
            let allowed = &self.always_allow;
            self.approvals
                .retain(|approval| !allowed.contains(&approval.tool));
            if self.approvals.is_empty() {
                self.status = "working…".into();
            }
        }
        commands
    }

    fn push_user_input(&mut self, input: &Value) {
        let text = match input {
            Value::Null => return,
            input => input_text(input),
        };
        if text == COMPACT_PROMPT {
            return;
        }
        match user_text(&text) {
            Some(prompt) => {
                self.transcript.push(Entry::Notice(
                    "Context from earlier in the session was attached.".into(),
                ));
                self.transcript.push(Entry::User(prompt.to_owned()));
            }
            None => self.transcript.push(Entry::User(text)),
        }
    }

    /// Applies one durable event. `live` is false while replaying a finished run, so stale
    /// approval prompts are not shown again.
    fn on_run_event(&mut self, event: RunEvent, live: bool) {
        let payload = &event.payload;
        match event.event_type.as_str() {
            "text-delta" => {
                let id = payload["id"].as_str().unwrap_or_default().to_owned();
                let text = payload["text"].as_str().unwrap_or_default();
                match self.stream_mut(&id) {
                    Some(existing) => existing.push_str(text),
                    None => self.transcript.push(Entry::Assistant {
                        text: text.to_owned(),
                        stream_id: Some(id),
                    }),
                }
            }
            "text-end" => {
                let id = payload["id"].as_str().unwrap_or_default().to_owned();
                let text = content_text(&payload["message"]["content"]);
                let found = self
                    .transcript
                    .iter_mut()
                    .rev()
                    .find_map(|entry| match entry {
                        Entry::Assistant {
                            text: current,
                            stream_id,
                        } if stream_id.as_deref() == Some(id.as_str()) => {
                            Some((current, stream_id))
                        }
                        _ => None,
                    });
                match found {
                    Some((current, stream_id)) => {
                        if !text.is_empty() {
                            *current = text;
                        }
                        *stream_id = None;
                    }
                    None if !text.trim().is_empty() => self.transcript.push(Entry::Assistant {
                        text,
                        stream_id: None,
                    }),
                    None => {}
                }
            }
            "tool-call" => {
                let call_id = payload["tool_call_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                let name = payload["tool_name"].as_str().unwrap_or("tool").to_owned();
                match self.tool_mut(&call_id) {
                    Some(Entry::Tool { state, .. }) => *state = ToolState::Running,
                    _ => self.transcript.push(Entry::Tool {
                        call_id,
                        run_id: event.run_id.clone(),
                        name,
                        args: payload["args"].clone(),
                        output: None,
                        state: ToolState::Running,
                        live: Vec::new(),
                        preview: ToolPreview::default(),
                    }),
                }
            }
            "ruza-script-call-reconciled" => {
                let call_id = payload["tool_call_id"].as_str().unwrap_or_default();
                self.clear_unknown_call(call_id);
                if let Some(outer) = payload["outer_call_id"].as_str() {
                    self.clear_unknown_call(outer);
                }
                if let Some(Entry::Tool { state, live, .. }) = self.tool_mut(call_id) {
                    live.clear();
                    *state = if payload["resolution"] == "failed" {
                        ToolState::Failed
                    } else {
                        ToolState::Done
                    };
                }
            }
            "tool-result" => {
                let call_id = payload["tool_call_id"].as_str().unwrap_or_default();
                self.clear_unknown_call(call_id);
                let failed = payload["is_error"].as_bool() == Some(true);
                let output = if failed {
                    payload["error"]["message"]
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| value_text(&payload["result"]))
                } else {
                    value_text(&payload["result"])
                };
                if let Some(Entry::Tool {
                    name,
                    output: slot,
                    state,
                    live,
                    preview,
                    ..
                }) = self.tool_mut(call_id)
                {
                    live.clear();
                    let is_failed = failed || output.starts_with("Error:");
                    let lines = crate::ui::build_output_preview(name, &output, is_failed);
                    *preview = ToolPreview(lines);
                    *slot = Some(output);
                    *state = if is_failed {
                        ToolState::Failed
                    } else {
                        ToolState::Done
                    };
                }
            }
            "tool-error" => {
                let call_id = payload["tool_call_id"].as_str().unwrap_or_default();
                self.clear_unknown_call(call_id);
                let message = payload["error"]["message"]
                    .as_str()
                    .or_else(|| payload["error"].as_str())
                    .unwrap_or("tool failed")
                    .to_owned();
                if let Some(Entry::Tool {
                    name,
                    output,
                    state,
                    live,
                    preview,
                    ..
                }) = self.tool_mut(call_id)
                {
                    live.clear();
                    *preview = ToolPreview(crate::ui::build_output_preview(name, &message, true));
                    *output = Some(message);
                    *state = ToolState::Failed;
                }
            }
            "tool-call-approval" => {
                let approval = PendingApproval {
                    version: payload["approval"]["definition_version"]
                        .as_str()
                        .map(str::to_owned),
                    run_id: event.run_id.clone(),
                    call_id: payload["tool_call_id"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned(),
                    tool: payload["tool_name"].as_str().unwrap_or("tool").to_owned(),
                    args: payload["args"].clone(),
                };
                if live {
                    self.queue_approval(approval);
                } else if self.tool_mut(&approval.call_id).is_none() {
                    self.transcript.push(Entry::Tool {
                        call_id: approval.call_id,
                        run_id: approval.run_id,
                        name: approval.tool,
                        args: approval.args,
                        output: None,
                        state: ToolState::WaitingApproval,
                        live: Vec::new(),
                        preview: ToolPreview::default(),
                    });
                }
            }
            "ruza-approval-decided" => {
                let call_id = payload["approval"]["call_id"].as_str().unwrap_or_default();
                let approved = payload["approval"]["status"].as_str() == Some("approved");
                self.approvals.retain(|pending| pending.call_id != call_id);
                if let Some(Entry::Tool { state, .. }) = self.tool_mut(call_id)
                    && *state == ToolState::WaitingApproval
                {
                    *state = if approved {
                        ToolState::Running
                    } else {
                        ToolState::Declined
                    };
                }
            }
            "tool-output-denied" => {
                let call_id = payload["tool_call_id"].as_str().unwrap_or_default();
                self.approvals.retain(|pending| pending.call_id != call_id);
                if let Some(Entry::Tool { state, .. }) = self.tool_mut(call_id) {
                    *state = ToolState::Declined;
                }
            }
            "ruza-tool-outcome-unknown" => {
                let call_id = payload["tool_call_id"]
                    .as_str()
                    .or_else(|| payload["call_id"].as_str())
                    .unwrap_or_default()
                    .to_owned();
                let tool = payload["tool_name"]
                    .as_str()
                    .or_else(|| payload["tool_id"].as_str())
                    .unwrap_or("tool")
                    .to_owned();
                let args = payload
                    .get("args")
                    .or_else(|| payload.get("input"))
                    .cloned()
                    .unwrap_or(Value::Null);
                let reason = payload["reason"].as_str().map(str::to_owned);
                if let Some(Entry::Tool { state, live, .. }) = self.tool_mut(&call_id) {
                    live.clear();
                    *state = ToolState::Unknown;
                } else if !call_id.is_empty() {
                    self.transcript.push(Entry::Tool {
                        call_id: call_id.clone(),
                        run_id: event.run_id.clone(),
                        name: tool.clone(),
                        args: args.clone(),
                        output: None,
                        state: ToolState::Unknown,
                        live: Vec::new(),
                        preview: ToolPreview::default(),
                    });
                }
                if live && !call_id.is_empty() {
                    self.queue_unknown_call(UnknownCallPrompt {
                        run_id: event.run_id.clone(),
                        call_id,
                        tool,
                        args,
                        reason,
                    });
                }
            }
            "step-finish" => {
                let usage = &payload["usage"];
                self.usage.input += usage["input_tokens"]
                    .as_u64()
                    .or_else(|| usage["inputTokens"].as_u64())
                    .unwrap_or(0);
                self.usage.output += usage["output_tokens"]
                    .as_u64()
                    .or_else(|| usage["outputTokens"].as_u64())
                    .unwrap_or(0);
                self.usage.cached += usage["cached_input_tokens"].as_u64().unwrap_or(0);
                let cost = &usage["cost"];
                self.usage.cost += cost["total"].as_f64().unwrap_or(0.0);
                // A reply reused from the response cache used nothing, so there is no price to miss.
                self.usage.unpriced |= payload["cached"] != true
                    && (cost["total"].is_null() || cost["incomplete"].as_bool() == Some(true));
                if payload["finish_reason"] == "length" {
                    self.transcript.push(Entry::Notice(CUT_OFF.into()));
                }
            }
            "workflow-step-result" => {
                let id = payload["id"].as_str().unwrap_or("step");
                self.transcript.push(Entry::Notice(format!(
                    "step {id} → {}",
                    compact(&payload["output"], 200)
                )));
            }
            "workflow-step-suspended" => {
                let prompt = payload["wait"]["prompt"]
                    .as_str()
                    .unwrap_or("input required");
                self.transcript
                    .push(Entry::Notice(format!("waiting for input: {prompt}")));
            }
            "error" if live => {
                let message = payload["message"].as_str().unwrap_or("run error");
                self.transcript.push(Entry::Error(message.to_owned()));
            }
            _ => {}
        }
    }

    /// Marks tools of a finished run that never reported a result.
    fn settle_tools(&mut self) {
        for entry in &mut self.transcript {
            if let Entry::Tool { state, live, .. } = entry {
                live.clear();
                if matches!(state, ToolState::Running | ToolState::WaitingApproval) {
                    *state = ToolState::Interrupted;
                }
            }
        }
        for entry in &mut self.transcript {
            if let Entry::Assistant { stream_id, .. } = entry {
                *stream_id = None;
            }
        }
    }

    fn finish_notice(&mut self, status: &str, error: Option<String>) {
        match status {
            "success" | "completed" => {}
            "canceled" | "cancelled" => self.transcript.push(Entry::Notice("Interrupted.".into())),
            "outcome_unknown" => self.transcript.push(Entry::Error(
                "A tool started but its result was never recorded. Verify external effects, then \
                 reconcile with f / c or /resolve; it is never retried automatically."
                    .into(),
            )),
            other => self.transcript.push(Entry::Error(match error {
                Some(message) => format!("Run {other}: {message}"),
                None => format!("Run {other}."),
            })),
        }
    }

    /// The most recent run that changed files and has not been undone yet.
    fn last_editing_run(&self) -> Option<String> {
        self.transcript.iter().rev().find_map(|entry| match entry {
            Entry::Tool {
                name,
                run_id,
                state: ToolState::Done,
                ..
            } if matches!(name.as_str(), "write_file" | "edit_file" | "multi_edit")
                && !self.undone.contains(run_id) =>
            {
                Some(run_id.clone())
            }
            _ => None,
        })
    }

    fn stream_mut(&mut self, id: &str) -> Option<&mut String> {
        self.transcript
            .iter_mut()
            .rev()
            .find_map(|entry| match entry {
                Entry::Assistant { text, stream_id } if stream_id.as_deref() == Some(id) => {
                    Some(text)
                }
                _ => None,
            })
    }

    fn tool_mut(&mut self, call_id: &str) -> Option<&mut Entry> {
        self.transcript
            .iter_mut()
            .rev()
            .find(|entry| matches!(entry, Entry::Tool { call_id: id, .. } if id == call_id))
    }
}

fn run_error(run: &Run) -> Option<String> {
    run.error.as_ref().map(|error| error.message.clone())
}

fn fnv1a_str(text: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn parse_resolution_value(raw: &str) -> Value {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Value::String("verified completed by user".into());
    }
    if let Ok(parsed) = serde_json::from_str::<Value>(trimmed) {
        return parsed;
    }
    Value::String(trimmed.to_owned())
}

/// Flattens message content (plain string, or a list of parts with `text`) into display text.
pub fn content_text(content: &Value) -> String {
    match content {
        Value::String(text) => text.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter_map(|part| match part["type"].as_str() {
                Some("image") => Some("[image]"),
                _ => part["text"].as_str().or_else(|| part.as_str()),
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

/// The input of a run as people read it: a prompt, with `[image]` for pictures, or JSON.
pub fn input_text(input: &Value) -> String {
    match input {
        Value::String(text) => text.clone(),
        Value::Array(parts) if parts.iter().all(|part| part["type"].is_string()) => {
            content_text(input)
        }
        other => other.to_string(),
    }
}

fn value_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Null => String::new(),
        other => serde_json::to_string_pretty(other).unwrap_or_else(|_| other.to_string()),
    }
}

/// Single-line rendering, truncated to `limit` characters.
pub fn compact(value: &Value, limit: usize) -> String {
    let text = match value {
        Value::String(text) => text.replace('\n', " "),
        other => other.to_string(),
    };
    if text.chars().count() > limit {
        let cut: String = text.chars().take(limit).collect();
        format!("{cut}…")
    } else {
        text
    }
}

#[cfg(test)]
mod tests;
