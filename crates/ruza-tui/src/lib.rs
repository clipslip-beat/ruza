//! Terminal user interface for Ruza agents.
//!
//! The UI speaks only the public `/v1` protocol through [`ruza_client`]. Runs keep executing on
//! the server when the terminal closes; reopening a session replays its durable events and
//! reattaches to a run that is still waiting for approval.

pub mod app;
pub mod commands;
pub mod composer;
pub mod image;
pub mod markdown;
pub mod ui;
pub mod worker;

use app::{App, AppEvent, StartMode};
use ratatui::crossterm::{
    event::{
        self, DisableBracketedPaste, EnableBracketedPaste, KeyboardEnhancementFlags,
        PopKeyboardEnhancementFlags, PushKeyboardEnhancementFlags,
    },
    execute,
    terminal::supports_keyboard_enhancement,
};
use ruza_client::ApiClient;
use std::time::Duration;
use tokio::sync::mpsc;

/// How to open the interface.
#[derive(Clone, Default)]
pub struct Options {
    /// Shown in the header, for example `local · openai/gpt-5`.
    pub label: String,
    /// Workspace root shown to the user, when the agent works on local files.
    pub workspace: Option<String>,
    /// Agent to select when the catalog contains several.
    pub agent: Option<String>,
    pub start: StartMode,
    /// Prompt to send as soon as the session is ready.
    pub prompt: Option<String>,
    /// History window sent with each run; `None` uses the server default.
    pub context_window: Option<ruza_client::ContextWindow>,
    /// Compact automatically when the session history reaches this many characters.
    pub compact_at_chars: Option<usize>,
    /// Reverts a run's file changes; set for local sessions that keep checkpoints.
    pub undo: Option<worker::UndoHook>,
    /// Prompts that people send as slash commands, from [`commands::discover`].
    pub commands: Vec<commands::PromptCommand>,
    /// Messages shown when the interface opens, such as MCP servers that failed to start.
    pub notices: Vec<String>,
}

/// Runs the interactive interface until the user exits.
pub async fn run(client: ApiClient, options: Options) -> std::io::Result<()> {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let undo_available = options.undo.is_some();
    let worker = worker::Worker::new(client, tx.clone())
        .with_context_window(options.context_window.clone())
        .with_undo(options.undo.clone());
    tokio::spawn(worker.clone().bootstrap(options.start == StartMode::Latest));

    // Terminal input is blocking, so it lives on its own thread.
    let input = tx.clone();
    std::thread::spawn(move || {
        while let Ok(event) = event::read() {
            if input.send(AppEvent::Input(event)).is_err() {
                break;
            }
        }
    });
    let ticks = tx.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(100));
        loop {
            interval.tick().await;
            if ticks.send(AppEvent::Tick).is_err() {
                break;
            }
        }
    });

    let mut terminal = ratatui::init();
    let mut stdout = std::io::stdout();
    let _ = execute!(stdout, EnableBracketedPaste);
    // Lets terminals that support it report Shift+Enter distinctly from Enter.
    let enhanced = supports_keyboard_enhancement().unwrap_or(false)
        && execute!(
            stdout,
            PushKeyboardEnhancementFlags(KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES)
        )
        .is_ok();
    let mut app = App::new(options.label)
        .with_workspace(options.workspace)
        .with_agent(options.agent)
        .with_start(options.start)
        .with_prompt(options.prompt)
        .with_undo(undo_available)
        .with_compaction(options.compact_at_chars)
        .with_commands(options.commands)
        .with_notices(options.notices);
    let mut dirty = true;
    let result = loop {
        if dirty && let Err(error) = terminal.draw(|frame| ui::draw(frame, &app)) {
            break Err(error);
        }
        let Some(event) = rx.recv().await else {
            break Ok(());
        };
        let mut only_ticks = matches!(event, AppEvent::Tick);
        for command in app.update(event) {
            worker.spawn(command);
        }
        // Drain whatever else is queued before redrawing to keep streaming smooth.
        while let Ok(event) = rx.try_recv() {
            only_ticks &= matches!(event, AppEvent::Tick);
            for command in app.update(event) {
                worker.spawn(command);
            }
        }
        if app.quit {
            break Ok(());
        }
        dirty = !only_ticks || app.needs_tick();
    };
    if enhanced {
        let _ = execute!(stdout, PopKeyboardEnhancementFlags);
    }
    let _ = execute!(stdout, DisableBracketedPaste);
    ratatui::restore();
    if let Some(thread) = &app.thread {
        println!("Session saved. Resume it with: ruza resume {}", thread.id);
    }
    result
}
