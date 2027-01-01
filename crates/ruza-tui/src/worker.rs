//! Executes [`Command`]s against the server and reports results as [`AppEvent`]s.
//!
//! Event streams are read-only observers: reconnecting resumes from the last durable cursor and
//! never resends a model or tool action. Every mutating request carries a fresh idempotency key.

use crate::app::{
    AppEvent, COMPACT_PROMPT, Command, PURPOSE_CONTEXT_KEY, RunHistory, SUMMARY_PURPOSE,
    TargetChoice, content_text, input_text, user_text,
};
use ruza_client::{
    ApiClient, ApiError, BudgetSpec, ContextWindow, Run, RunEvent, StartRequest, Target, Thread,
};
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc::UnboundedSender;

pub const TERMINAL: &[&str] = &[
    "success",
    "completed",
    "failed",
    "canceled",
    "cancelled",
    "tripwire",
    "outcome_unknown",
];
const MAX_RECONNECTS: u32 = 5;

/// Reverts the file changes of a run and returns the restored paths (local sessions only).
pub type UndoHook = Arc<dyn Fn(&str) -> Result<Vec<String>, String> + Send + Sync>;

#[derive(Clone)]
pub struct Worker {
    client: ApiClient,
    events: UnboundedSender<AppEvent>,
    context_window: Option<ContextWindow>,
    budget: Option<BudgetSpec>,
    undo: Option<UndoHook>,
}

impl Worker {
    pub fn new(client: ApiClient, events: UnboundedSender<AppEvent>) -> Self {
        Self {
            client,
            events,
            context_window: None,
            budget: None,
            undo: None,
        }
    }

    /// History window sent with every run; `None` uses the server default.
    pub fn with_context_window(mut self, window: Option<ContextWindow>) -> Self {
        self.context_window = window;
        self
    }

    /// Limits applied to each prompt's run and the runs it delegates; `None` sets no limit.
    pub fn with_budget(mut self, budget: Option<BudgetSpec>) -> Self {
        self.budget = budget;
        self
    }

    pub fn with_undo(mut self, undo: Option<UndoHook>) -> Self {
        self.undo = undo;
        self
    }

    fn emit(&self, event: AppEvent) {
        // The UI may already be gone during shutdown; dropping the event is fine then.
        let _ = self.events.send(event);
    }

    fn fail(&self, context: &str, error: ApiError) {
        self.emit(AppEvent::Error(format!("{context}: {error}")));
    }

    /// Loads what the server offers, and with `sessions` also the list of sessions, which takes
    /// longer the more there are.
    pub async fn bootstrap(self, sessions: bool) {
        let catalog = match self.client.catalog().await {
            Ok(catalog) => catalog,
            Err(error) => return self.fail("cannot load the catalog", error),
        };
        let threads = if sessions {
            self.threads().await
        } else {
            Ok(Vec::new())
        };
        match threads {
            Ok(threads) => self.emit(AppEvent::Ready { catalog, threads }),
            Err(error) => self.fail("cannot load sessions", error),
        }
    }

    async fn threads(&self) -> Result<Vec<ruza_client::Thread>, ApiError> {
        let mut threads = self.client.threads(false).await?;
        // Newest first.
        threads.reverse();
        Ok(threads)
    }

    pub fn spawn(&self, command: Command) {
        let worker = self.clone();
        tokio::spawn(async move { worker.run(command).await });
    }

    async fn run(self, command: Command) {
        match command {
            Command::LoadThread { thread_id } => self.load_thread(thread_id).await,
            Command::ListThreads => match self.threads().await {
                Ok(threads) => self.emit(AppEvent::Threads(threads)),
                Err(error) => self.fail("cannot load sessions", error),
            },
            Command::Send {
                thread_id,
                target,
                input,
            } => {
                let thread_id = match thread_id {
                    Some(id) => id,
                    None => match self.client.create_thread(&title_from(&input)).await {
                        Ok(thread) => {
                            let id = thread.id.clone();
                            self.emit(AppEvent::ThreadCreated(thread));
                            id
                        }
                        Err(error) => return self.fail("cannot create a session", error),
                    },
                };
                let request = StartRequest {
                    request_id: uuid::Uuid::now_v7().to_string(),
                    thread_id,
                    target: Target {
                        kind: target.kind.into(),
                        id: target.id,
                        version: None,
                    },
                    input,
                    retrieval_refs: Vec::new(),
                    context_window: self.context_window.clone(),
                    request_context: None,
                };
                let started = match self.budget.clone() {
                    Some(budget) => self.client.start_with_budget(request, budget).await,
                    None => self.client.start(request).await,
                };
                match started {
                    Ok(run) => {
                        self.emit(AppEvent::RunStarted(run.clone()));
                        self.watch(run, 0).await;
                    }
                    Err(error) => self.fail("cannot start the run", error),
                }
            }
            Command::Approve { run_id, call_id } => {
                match self.client.approve(&run_id, &call_id).await {
                    Ok(approval) => self.emit(AppEvent::ApprovalDecided(approval)),
                    Err(error) => self.fail("approval failed", error),
                }
            }
            Command::Decline {
                run_id,
                call_id,
                reason,
            } => {
                let reason = match reason {
                    Some(reason) => format!("The user declined this call and said: {reason}"),
                    None => "The user declined this call.".into(),
                };
                match self.client.decline(&run_id, &call_id, Some(&reason)).await {
                    Ok(approval) => self.emit(AppEvent::ApprovalDecided(approval)),
                    Err(error) => self.fail("decline failed", error),
                }
            }
            Command::Resolve {
                run_id,
                call_id,
                completed,
                value,
                end,
            } => {
                let current = self.client.run(&run_id).await;
                let after = current.map_or(0, |run| run.last_seq);
                let resolution = if completed {
                    ruza_client::Resolution::Completed { output: value }
                } else {
                    let message = value
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| value.to_string());
                    ruza_client::Resolution::Failed {
                        error: ruza_client::ErrorBody {
                            code: "tool_failure".into(),
                            message,
                        },
                    }
                };
                let resolved = match end {
                    // A durable stop first: the recorded result must not start the run again.
                    true => self.client.cancel(&run_id).await.map(drop),
                    false => Ok(()),
                };
                let resolved = match resolved {
                    Ok(()) => self.client.resolve(&run_id, &call_id, resolution).await,
                    Err(error) => Err(error),
                };
                let mut updated = match resolved {
                    Ok(run) => run,
                    Err(error) => {
                        // Offer the call again; it is still unresolved.
                        if let Ok(run) = self.client.run(&run_id).await {
                            self.emit(AppEvent::RunUpdated(run));
                        }
                        let changed = !end && matches!(error, ApiError::Http { status: 409, .. });
                        self.fail("reconciliation failed", error);
                        if changed {
                            self.emit(AppEvent::Error(
                                "If the agent or its instructions changed since this run started, it cannot continue. `/resolve end [output]` records the result and ends the run.".into(),
                            ));
                        }
                        return;
                    }
                };
                self.emit(AppEvent::RunUpdated(updated.clone()));
                let (cursor, seen_status) = match self.replay_events_after(&run_id, after).await {
                    Ok(replayed) => replayed,
                    Err(error) => return self.fail("cannot load run events", error),
                };
                if let Some(next) = seen_status {
                    updated.status = next;
                }
                if updated.unknown_calls.is_empty() {
                    if TERMINAL.contains(&updated.status.as_str()) {
                        if updated.status == "outcome_unknown"
                            && let Ok(refreshed) = self.client.run(&run_id).await
                        {
                            self.emit(AppEvent::RunUpdated(refreshed));
                        }
                        self.emit(AppEvent::RunFinished {
                            run_id: updated.id,
                            status: updated.status,
                            error: updated.error.map(|error| error.message),
                        });
                    } else {
                        self.watch(updated, cursor).await;
                    }
                }
            }
            Command::RenameThread { thread_id, title } => {
                let patch = ruza_client::ThreadPatch {
                    title: Some(title),
                    archived: None,
                };
                match self.client.update_thread(&thread_id, patch).await {
                    Ok(thread) => self.emit(AppEvent::ThreadUpdated(thread)),
                    Err(error) => self.fail("cannot rename the session", error),
                }
            }
            Command::Fork { thread_id, back } => match self.fork(&thread_id, back).await {
                Ok((copy, draft)) => {
                    let empty = copy.is_none();
                    if let Some(copy) = copy {
                        self.load_thread(copy.id).await;
                    }
                    self.emit(AppEvent::Forked { empty, draft });
                }
                Err(error) => self.fail("cannot copy the session", error),
            },
            Command::Cancel { run_id } => {
                if let Err(error) = self.client.cancel(&run_id).await {
                    self.fail("interrupt failed", error);
                }
            }
            Command::Undo { run_id } => {
                let result = match self.undo.clone() {
                    Some(undo) => {
                        let id = run_id.clone();
                        tokio::task::spawn_blocking(move || undo(&id))
                            .await
                            .unwrap_or_else(|error| Err(error.to_string()))
                    }
                    None => Err("undo is not available for this session".into()),
                };
                self.emit(AppEvent::Undone { run_id, result });
            }
            Command::MeasureHistory { thread_id } => match self.history_chars(&thread_id).await {
                Ok(chars) => self.emit(AppEvent::HistorySize { thread_id, chars }),
                Err(error) => self.fail("cannot measure the session", error),
            },
            Command::Compact {
                thread_id,
                title,
                target,
            } => match self.compact(thread_id, &title, target).await {
                Ok(event) => self.emit(event),
                Err(message) => self.emit(AppEvent::Error(format!("compaction failed: {message}"))),
            },
        }
    }

    async fn history_chars(&self, thread_id: &str) -> Result<usize, ApiError> {
        let mut total = 0;
        let mut before: Option<String> = None;
        loop {
            let page = self.client.messages(thread_id, before.as_deref()).await?;
            // Pages run from newest to oldest; a server-side summary replaces everything before it.
            for message in page.messages.iter().rev() {
                total += content_text(&message.content).chars().count();
                if message.role == "summary" {
                    return Ok(total);
                }
            }
            match (page.has_more, page.next_cursor) {
                (true, Some(cursor)) => before = Some(cursor),
                _ => return Ok(total),
            }
        }
    }

    /// Summarizes a session with a quiet run and opens a new session to continue in.
    async fn compact(
        &self,
        thread_id: String,
        title: &str,
        target: TargetChoice,
    ) -> Result<AppEvent, String> {
        // Prefer compacting on the server, which keeps the session in the same thread.
        match self.client.compact_thread(&thread_id).await {
            Ok(result) => {
                return Ok(AppEvent::CompactedInPlace {
                    thread_id,
                    status: result.status,
                });
            }
            // Servers without compaction (or without the route) fall back to a summary run.
            Err(ApiError::Http {
                status: 404 | 405 | 409,
                ..
            }) => {}
            Err(error) => return Err(error.to_string()),
        }
        let request = StartRequest {
            request_id: uuid::Uuid::now_v7().to_string(),
            thread_id,
            target: Target {
                kind: target.kind.into(),
                id: target.id,
                version: None,
            },
            input: serde_json::Value::String(COMPACT_PROMPT.into()),
            retrieval_refs: Vec::new(),
            context_window: self.context_window.clone(),
            // Servers that register a summary selector drop every tool for this run; the decline
            // loop below still protects servers that ignore the marker.
            request_context: Some(serde_json::json!({ PURPOSE_CONTEXT_KEY: SUMMARY_PURPOSE })),
        };
        let run = self
            .client
            .start(request)
            .await
            .map_err(|error| error.to_string())?;
        let finished = loop {
            let current = self
                .client
                .run(&run.id)
                .await
                .map_err(|error| error.to_string())?;
            for approval in &current.pending_approvals {
                // Summaries must not act; refuse anything that needs approval.
                let _ = self
                    .client
                    .decline(
                        &run.id,
                        &approval.call_id,
                        Some("Tools are not available while summarizing."),
                    )
                    .await;
            }
            if TERMINAL.contains(&current.status.as_str()) {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        };
        if finished.status != "success" {
            return Err(finished
                .error
                .map(|error| error.message)
                .unwrap_or_else(|| format!("the summary run ended as {}", finished.status)));
        }
        let summary = content_text(&finished.output);
        if summary.trim().is_empty() {
            return Err("the summary was empty".into());
        }
        let base = title.trim_end_matches(" (continued)");
        let thread = self
            .client
            .create_thread(&format!("{base} (continued)"))
            .await
            .map_err(|error| error.to_string())?;
        Ok(AppEvent::Compacted { thread, summary })
    }

    /// Forwards live tool output for a run until the returned handle is aborted.
    fn follow_progress(&self, run_id: String) -> tokio::task::JoinHandle<()> {
        let worker = self.clone();
        tokio::spawn(async move {
            let Ok(mut socket) = worker.client.progress_socket(&run_id).await else {
                return;
            };
            while let Ok(Some(item)) = socket.next().await {
                worker.emit(AppEvent::ToolProgress {
                    run_id: item.run_id,
                    call_id: item.call_id,
                    text: item.text,
                });
            }
        })
    }

    /// Replays every run of a session from durable events, then follows a run that is still active.
    /// The copy, unless it would be empty, and the text of the first message it leaves out.
    async fn fork(
        &self,
        thread_id: &str,
        back: usize,
    ) -> Result<(Option<Thread>, Option<String>), ApiError> {
        let mut through = None;
        let mut draft = None;
        if back > 0 {
            let runs = self.client.runs(Some(thread_id)).await?;
            let mut texts = runs.iter().enumerate().rev().filter_map(|(at, run)| {
                // Pictures stay out of the draft.
                let input = match &run.input {
                    serde_json::Value::Array(parts) => &parts.first()?["text"],
                    input => input,
                };
                let text = input.as_str().filter(|text| *text != COMPACT_PROMPT)?;
                Some((at, user_text(text).unwrap_or(text)))
            });
            // More than there are means all of them.
            let Some((at, text)) = texts.by_ref().take(back).last() else {
                return Ok((None, None));
            };
            draft = Some(text.to_owned());
            match at.checked_sub(1) {
                Some(before) => through = Some(runs[before].id.clone()),
                None => return Ok((None, draft)),
            }
        }
        let copy = self.client.fork_thread(thread_id, through.as_deref());
        Ok((Some(copy.await?), draft))
    }

    async fn load_thread(&self, thread_id: String) {
        let thread = match self.client.thread(&thread_id).await {
            Ok(thread) => thread,
            Err(error) => return self.fail("cannot open the session", error),
        };
        let runs = match self.client.runs(Some(&thread_id)).await {
            Ok(runs) => runs,
            Err(error) => return self.fail("cannot load the session's runs", error),
        };
        let mut histories = Vec::with_capacity(runs.len());
        for run in runs {
            match self.all_events(&run.id).await {
                Ok(events) => histories.push(RunHistory { run, events }),
                Err(error) => return self.fail("cannot load run history", error),
            }
        }
        let active: Vec<(Run, u64)> = histories
            .iter()
            .filter(|history| !TERMINAL.contains(&history.run.status.as_str()))
            .map(|history| {
                let after = history.events.last().map_or(0, |event| event.seq);
                (history.run.clone(), after)
            })
            .collect();
        self.emit(AppEvent::ThreadLoaded {
            thread,
            runs: histories,
        });
        for (run, after) in active {
            self.watch(run, after).await;
        }
    }

    async fn all_events(&self, run_id: &str) -> Result<Vec<RunEvent>, ApiError> {
        let mut events = Vec::new();
        let mut after = 0;
        loop {
            let page = self.client.events(run_id, after).await?;
            let more = page.has_more && page.next_seq > after;
            after = page.next_seq;
            events.extend(page.events);
            if !more {
                return Ok(events);
            }
        }
    }

    async fn replay_events_after(
        &self,
        run_id: &str,
        mut after: u64,
    ) -> Result<(u64, Option<String>), ApiError> {
        let mut status = None;
        loop {
            let page = self.client.events(run_id, after).await?;
            let more = page.has_more && page.next_seq > after;
            for event in page.events {
                after = after.max(event.seq);
                if event.event_type == "ruza-run-status"
                    && let Some(next) = event.payload["status"].as_str()
                {
                    status = Some(next.to_owned());
                } else if event.event_type == "ruza-tool-outcome-unknown" {
                    status = Some("outcome_unknown".to_owned());
                }
                self.emit(AppEvent::RunEvent(event));
            }
            after = after.max(page.next_seq);
            if !more {
                return Ok((after, status));
            }
        }
    }

    /// Follows a run's committed events until it reaches a terminal status.
    async fn watch(&self, run: Run, after: u64) {
        let progress = self.follow_progress(run.id.clone());
        self.follow_events(&run, after).await;
        progress.abort();
    }

    async fn follow_events(&self, run: &Run, after: u64) {
        let run = run.clone();
        let mut cursor = after;
        let mut status = run.status.clone();
        let mut reconnects = 0;
        while !TERMINAL.contains(&status.as_str()) {
            let mut socket = match self.client.socket(&run.id, cursor).await {
                Ok(socket) => socket,
                Err(_) if reconnects < MAX_RECONNECTS => {
                    reconnects += 1;
                    tokio::time::sleep(Duration::from_millis(250 * u64::from(reconnects))).await;
                    continue;
                }
                Err(error) => return self.fail("event stream lost", error),
            };
            // Closed or interrupted streams resume from the last contiguous cursor.
            while let Ok(Some(event)) = socket.next_event().await {
                reconnects = 0;
                cursor = socket.cursor();
                if event.event_type == "ruza-run-status"
                    && let Some(next) = event.payload["status"].as_str()
                {
                    status = next.to_owned();
                } else if event.event_type == "ruza-tool-outcome-unknown" {
                    status = "outcome_unknown".to_owned();
                }
                self.emit(AppEvent::RunEvent(event));
                if TERMINAL.contains(&status.as_str()) {
                    break;
                }
            }
            let _ = socket.close().await;
            if !TERMINAL.contains(&status.as_str()) {
                match self.client.run(&run.id).await {
                    Ok(current) => status = current.status,
                    Err(error) => return self.fail("cannot refresh the run", error),
                }
            }
        }
        let error = match self.client.run(&run.id).await {
            Ok(current) => {
                let err = current.error.clone().map(|e| e.message);
                status = current.status.clone();
                if current.last_seq > cursor {
                    let _ = self.replay_events_after(&run.id, cursor).await;
                }
                if status == "outcome_unknown" || !current.unknown_calls.is_empty() {
                    self.emit(AppEvent::RunUpdated(current));
                }
                err
            }
            Err(_) => None,
        };
        self.emit(AppEvent::RunFinished {
            run_id: run.id,
            status,
            error,
        });
    }
}

/// Session title from the first prompt: its first line, shortened.
pub fn title_from(input: &serde_json::Value) -> String {
    let text = input_text(input);
    let first = text
        .lines()
        .find(|line| !line.trim().is_empty())
        .unwrap_or_default()
        .trim();
    let mut title: String = first.chars().take(60).collect();
    if first.chars().count() > 60 {
        title.push('…');
    }
    if title.is_empty() {
        "New session".into()
    } else {
        title
    }
}
