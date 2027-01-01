use super::*;
use ratatui::crossterm::event::KeyEventState;
use ruza_client::Definition;
use serde_json::json;

fn key(code: KeyCode) -> AppEvent {
    AppEvent::Input(Event::Key(KeyEvent {
        code,
        modifiers: KeyModifiers::NONE,
        kind: KeyEventKind::Press,
        state: KeyEventState::NONE,
    }))
}

fn ctrl(c: char) -> AppEvent {
    AppEvent::Input(Event::Key(KeyEvent::new(
        KeyCode::Char(c),
        KeyModifiers::CONTROL,
    )))
}

fn alt(code: KeyCode) -> AppEvent {
    AppEvent::Input(Event::Key(KeyEvent::new(code, KeyModifiers::ALT)))
}

fn definition(id: &str) -> Definition {
    serde_json::from_value(json!({"id": id, "name": id})).unwrap()
}

fn thread(id: &str) -> Thread {
    serde_json::from_value(
        json!({"id": id, "title": id, "resource_id": "local", "archived": false}),
    )
    .unwrap()
}

fn run(id: &str, status: &str, approvals: Value) -> Run {
    run_with_unknowns(id, status, approvals, json!([]))
}

fn run_with_unknowns(id: &str, status: &str, approvals: Value, unknowns: Value) -> Run {
    serde_json::from_value(json!({
        "id": id, "thread_id": "thr-1", "target": {"kind": "agent", "id": "ruza", "version": "1"},
        "status": status, "last_seq": 3, "input": "hi", "output": null, "error": null,
        "pending_approvals": approvals, "unknown_calls": unknowns,
        "finish_reason": null, "suspended": [], "suspend_payload": null
    }))
    .unwrap()
}

fn event(run_id: &str, kind: &str, payload: Value) -> AppEvent {
    AppEvent::RunEvent(raw_event(run_id, kind, payload))
}

fn raw_event(run_id: &str, kind: &str, payload: Value) -> RunEvent {
    RunEvent {
        id: "evt".into(),
        run_id: run_id.into(),
        seq: 1,
        created_at: "now".into(),
        event_type: kind.into(),
        from: "AGENT".into(),
        payload,
    }
}

fn ready(app: &mut App, threads: Vec<Thread>) -> Vec<Command> {
    app.update(AppEvent::Ready {
        catalog: Catalog {
            agents: vec![definition("helper"), definition("ruza")],
            workflows: vec![definition("demo")],
            tools: vec![],
        },
        threads,
    })
}

fn type_text(app: &mut App, text: &str) {
    for c in text.chars() {
        app.update(key(KeyCode::Char(c)));
    }
}

fn approval_payload(call: &str, tool: &str) -> Value {
    json!({"tool_call_id": call, "tool_name": tool, "args": {"command": "cargo test"}})
}

#[test]
fn ready_prefers_the_requested_agent_and_starts_fresh() {
    let mut app = App::new("local").with_agent(Some("ruza".into()));
    assert!(ready(&mut app, vec![thread("thr-1")]).is_empty());
    assert_eq!(app.target.as_ref().unwrap().id, "ruza");
    assert!(app.thread.is_none());
    let mut latest = App::new("local").with_start(StartMode::Latest);
    assert_eq!(
        ready(&mut latest, vec![thread("thr-9")]),
        vec![Command::LoadThread {
            thread_id: "thr-9".into()
        }]
    );
    assert_eq!(latest.target.as_ref().unwrap().id, "helper");
}

#[test]
fn submitting_sends_text_and_keeps_history() {
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    type_text(&mut app, "fix the bug");
    let commands = app.update(key(KeyCode::Enter));
    assert_eq!(
        commands,
        vec![Command::Send {
            thread_id: None,
            target: TargetChoice {
                kind: "agent",
                id: "helper".into()
            },
            input: json!("fix the bug"),
        }]
    );
    assert_eq!(app.transcript, vec![Entry::User("fix the bug".into())]);
    app.update(key(KeyCode::Up));
    assert_eq!(app.composer.text(), "fix the bug");
}

#[test]
fn shift_enter_and_trailing_backslash_insert_newlines() {
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    type_text(&mut app, "line one\\");
    assert!(app.update(key(KeyCode::Enter)).is_empty());
    type_text(&mut app, "two");
    app.update(AppEvent::Input(Event::Key(KeyEvent::new(
        KeyCode::Enter,
        KeyModifiers::SHIFT,
    ))));
    type_text(&mut app, "three");
    assert_eq!(app.composer.text(), "line one\ntwo\nthree");
}

#[test]
fn streams_text_and_pairs_tool_results() {
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    app.update(AppEvent::RunStarted(run("run-1", "running", json!([]))));
    app.update(event(
        "run-1",
        "text-delta",
        json!({"id": "m1", "text": "Look"}),
    ));
    app.update(event(
        "run-1",
        "text-delta",
        json!({"id": "m1", "text": "ing"}),
    ));
    app.update(event(
        "run-1",
        "tool-call",
        json!({"tool_call_id": "c1", "tool_name": "read_file", "args": {"path": "a.rs"}}),
    ));
    app.update(event(
        "run-1",
        "tool-result",
        json!({"tool_call_id": "c1", "result": "     1\tfn main() {}", "is_error": false}),
    ));
    app.update(event(
        "run-1",
        "text-end",
        json!({"id": "m1", "message": {"content": "Looking done"}}),
    ));
    assert_eq!(
        app.transcript[0],
        Entry::Assistant {
            text: "Looking done".into(),
            stream_id: None
        }
    );
    assert!(matches!(
        &app.transcript[1],
        Entry::Tool { name, state: ToolState::Done, output: Some(out), .. } if name == "read_file" && out.contains("fn main")
    ));
    app.update(event(
        "run-1",
        "step-finish",
        json!({"usage": {"input_tokens": 120, "output_tokens": 30}}),
    ));
    assert_eq!(
        app.usage,
        Usage {
            input: 120,
            output: 30,
            unpriced: true,
            ..Usage::default()
        }
    );
    app.update(AppEvent::RunFinished {
        run_id: "run-1".into(),
        status: "success".into(),
        error: None,
    });
    assert!(!app.is_busy());
    assert_eq!(app.status, "ready");
}

#[test]
fn status_adds_up_tokens_and_marks_a_cost_that_is_not_complete() {
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    app.update(AppEvent::RunStarted(run("run", "running", json!([]))));
    let status = |app: &mut App| {
        type_text(app, "/status");
        app.update(key(KeyCode::Enter));
        match app.transcript.last() {
            Some(Entry::Notice(text)) => text.clone(),
            other => panic!("expected a notice: {other:?}"),
        }
    };
    let finish = |usage: Value| event("run", "step-finish", json!({"usage": usage}));
    // A model without a price, such as a local one, shows no cost at all.
    app.update(finish(json!({"input_tokens": 10, "output_tokens": 1})));
    let text = status(&mut app);
    assert!(text.contains("Tokens: 10 in (0 cached), 1 out"), "{text}");
    assert!(!text.contains("Cost"), "{text}");

    app.update(finish(json!({
        "input_tokens": 100, "cached_input_tokens": 90, "output_tokens": 3,
        "cost": {"total": 0.0125},
    })));
    let text = status(&mut app);
    assert!(text.contains("Tokens: 110 in (90 cached), 4 out"), "{text}");
    // The plus says that the first call is missing from the sum.
    assert!(text.ends_with("Cost: ~$0.0125+"), "{text}");
}

#[test]
fn a_reply_cut_off_by_the_output_limit_says_so() {
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    app.update(AppEvent::RunStarted(run("run", "running", json!([]))));
    let notices = |app: &App| {
        app.transcript
            .iter()
            .filter(|entry| matches!(entry, Entry::Notice(text) if text == CUT_OFF))
            .count()
    };
    for (reason, expected) in [("tool-calls", 0), ("length", 1), ("stop", 1)] {
        let payload = json!({"usage": {}, "finish_reason": reason});
        app.update(event("run", "step-finish", payload));
        assert_eq!(notices(&app), expected, "{reason}");
    }
}

#[test]
fn approvals_queue_in_order_and_always_allow_skips_prompts() {
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    app.update(AppEvent::RunStarted(run("run-1", "running", json!([]))));
    app.update(event(
        "run-1",
        "tool-call-approval",
        approval_payload("c1", "shell"),
    ));
    app.update(event(
        "run-1",
        "tool-call-approval",
        approval_payload("c2", "edit_file"),
    ));
    assert_eq!(app.approvals.len(), 2);
    // Typing goes to the prompt, not the composer, while an approval is pending.
    assert_eq!(
        app.update(key(KeyCode::Char('a'))),
        vec![Command::Approve {
            run_id: "run-1".into(),
            call_id: "c1".into()
        }]
    );
    app.update(AppEvent::ApprovalDecided(
        serde_json::from_value(json!({
            "id": "ap1", "run_id": "run-1", "call_id": "c1", "tool_id": "shell", "input": {},
            "definition_version": "1-approval", "status": "approved", "reason": null
        }))
        .unwrap(),
    ));
    assert_eq!(
        app.update(key(KeyCode::Char('n'))),
        vec![Command::Decline {
            run_id: "run-1".into(),
            call_id: "c2".into(),
            reason: None
        }]
    );
    assert!(app.composer.is_empty());
    // A later shell call is approved without asking.
    let commands = app.update(event(
        "run-1",
        "tool-call-approval",
        approval_payload("c3", "shell"),
    ));
    assert_eq!(
        commands,
        vec![Command::Approve {
            run_id: "run-1".into(),
            call_id: "c3".into()
        }]
    );
    assert!(app.approvals.iter().all(|a| a.call_id != "c3"));
    app.update(event(
        "run-1",
        "tool-output-denied",
        json!({"tool_call_id": "c2"}),
    ));
    assert!(app.transcript.iter().any(
        |e| matches!(e, Entry::Tool { call_id, state: ToolState::Declined, .. } if call_id == "c2")
    ));
}

#[test]
fn esc_and_ctrl_c_interrupt_then_exit() {
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    app.update(AppEvent::RunStarted(run("run-1", "running", json!([]))));
    assert_eq!(
        app.update(key(KeyCode::Esc)),
        vec![Command::Cancel {
            run_id: "run-1".into()
        }]
    );
    assert_eq!(
        app.update(ctrl('c')),
        vec![Command::Cancel {
            run_id: "run-1".into()
        }]
    );
    app.update(event(
        "run-1",
        "tool-call",
        json!({"tool_call_id": "c1", "tool_name": "shell", "args": {}}),
    ));
    app.update(AppEvent::RunFinished {
        run_id: "run-1".into(),
        status: "canceled".into(),
        error: None,
    });
    assert!(app.transcript.iter().any(|e| matches!(
        e,
        Entry::Tool {
            state: ToolState::Interrupted,
            ..
        }
    )));
    assert_eq!(
        app.transcript.last(),
        Some(&Entry::Notice("Interrupted.".into()))
    );
    type_text(&mut app, "draft");
    app.update(ctrl('c'));
    assert!(app.composer.is_empty() && !app.quit);
    app.update(ctrl('c'));
    assert!(!app.quit);
    app.update(ctrl('c'));
    assert!(app.quit);
}

#[test]
fn slash_popup_completes_and_runs_commands() {
    let mut app = App::new("local");
    ready(&mut app, vec![thread("thr-1"), thread("thr-2")]);
    app.transcript.push(Entry::User("keep me".into()));
    // Bare "/" + Enter autocompletes safely instead of immediately executing /new.
    type_text(&mut app, "/");
    assert!(app.update(key(KeyCode::Enter)).is_empty());
    assert_eq!(app.composer.text(), "/new ");
    assert_eq!(app.transcript.len(), 1);
    app.composer.clear();

    type_text(&mut app, "/re");
    assert_eq!(
        app.slash_matches()
            .iter()
            .map(|(name, _)| *name)
            .collect::<Vec<_>>(),
        vec!["/resume", "/rename", "/resolve"]
    );
    assert_eq!(app.update(key(KeyCode::Enter)), vec![Command::ListThreads]);
    assert_eq!(app.overlay, Some(Overlay::Sessions { selected: 0 }));
    app.update(key(KeyCode::Down));
    assert_eq!(
        app.update(key(KeyCode::Enter)),
        vec![Command::LoadThread {
            thread_id: "thr-2".into()
        }]
    );
    type_text(&mut app, "/ren");
    assert!(app.update(key(KeyCode::Tab)).is_empty());
    assert_eq!(app.composer.text(), "/rename ");
    app.composer.clear();
    type_text(&mut app, "/agent ruza");
    app.update(key(KeyCode::Enter));
    assert_eq!(app.target.as_ref().unwrap().id, "ruza");
    type_text(&mut app, "/clear");
    assert!(app.update(key(KeyCode::Enter)).is_empty());
    assert!(app.transcript.is_empty());
    assert_eq!(app.status, "new session");
    type_text(&mut app, "/bogus");
    app.update(key(KeyCode::Enter));
    assert!(app.status.contains("unknown command"));
}

#[test]
fn resuming_replays_runs_and_reattaches_pending_approvals() {
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    let done = RunHistory {
        run: run("run-1", "success", json!([])),
        events: vec![
            raw_event(
                "run-1",
                "tool-call-approval",
                approval_payload("c1", "shell"),
            ),
            raw_event(
                "run-1",
                "tool-call",
                json!({"tool_call_id": "c1", "tool_name": "shell", "args": {}}),
            ),
            raw_event(
                "run-1",
                "tool-result",
                json!({"tool_call_id": "c1", "result": "exit code 0", "is_error": false}),
            ),
            raw_event(
                "run-1",
                "text-end",
                json!({"id": "m1", "message": {"content": "Tests pass."}}),
            ),
        ],
    };
    let waiting = RunHistory {
        run: run(
            "run-2",
            "suspended",
            json!([{"id": "ap", "run_id": "run-2", "call_id": "c2", "tool_id": "write_file", "input": {"path": "a"},
                    "definition_version": "1-approval", "status": "pending", "reason": null}]),
        ),
        events: vec![raw_event(
            "run-2",
            "tool-call-approval",
            approval_payload("c2", "write_file"),
        )],
    };
    app.update(AppEvent::ThreadLoaded {
        thread: thread("thr-1"),
        runs: vec![done, waiting],
    });
    assert_eq!(app.transcript[0], Entry::User("hi".into()));
    assert!(matches!(
        &app.transcript[1],
        Entry::Tool {
            state: ToolState::Done,
            ..
        }
    ));
    assert_eq!(
        app.transcript[2],
        Entry::Assistant {
            text: "Tests pass.".into(),
            stream_id: None
        }
    );
    assert_eq!(app.approvals.len(), 1);
    assert_eq!(app.active_run.as_deref(), Some("run-2"));
    assert_eq!(app.thread.as_ref().unwrap().id, "thr-1");
}

#[test]
fn failures_are_reported_with_the_run_error() {
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    app.update(AppEvent::RunStarted(run("run-1", "running", json!([]))));
    app.update(AppEvent::RunFinished {
        run_id: "run-1".into(),
        status: "failed".into(),
        error: Some("missing OPENAI_API_KEY".into()),
    });
    assert_eq!(
        app.transcript.last(),
        Some(&Entry::Error("Run failed: missing OPENAI_API_KEY".into()))
    );
}

#[test]
fn a_command_line_prompt_is_sent_when_ready() {
    let mut app = App::new("local").with_prompt(Some("explain main.rs".into()));
    let commands = ready(&mut app, vec![]);
    assert!(
        matches!(&commands[..], [Command::Send { input, .. }] if input == &json!("explain main.rs"))
    );
    assert_eq!(app.transcript, vec![Entry::User("explain main.rs".into())]);
}

#[test]
fn prompts_typed_while_busy_are_queued_and_sent_after_success() {
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    app.update(AppEvent::RunStarted(run("run-1", "running", json!([]))));
    type_text(&mut app, "and add tests");
    assert!(app.update(key(KeyCode::Enter)).is_empty());
    assert_eq!(app.queued, VecDeque::from(["and add tests".to_owned()]));
    let commands = app.update(AppEvent::RunFinished {
        run_id: "run-1".into(),
        status: "success".into(),
        error: None,
    });
    assert!(
        matches!(&commands[..], [Command::Send { input, .. }] if input == &json!("and add tests"))
    );
    assert!(app.queued.is_empty());
    assert_eq!(
        app.transcript.last(),
        Some(&Entry::User("and add tests".into()))
    );
}

#[test]
fn r_declines_with_the_typed_reason_and_restores_the_draft() {
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    type_text(&mut app, "draft");
    app.update(AppEvent::RunStarted(run("run-1", "running", json!([]))));
    app.update(event(
        "run-1",
        "tool-call-approval",
        approval_payload("c1", "shell"),
    ));
    assert!(app.update(key(KeyCode::Char('r'))).is_empty());
    assert!(app.declining.is_some() && app.composer.is_empty());
    type_text(&mut app, "use cargo nextest");
    assert_eq!(
        app.update(key(KeyCode::Enter)),
        vec![Command::Decline {
            run_id: "run-1".into(),
            call_id: "c1".into(),
            reason: Some("use cargo nextest".into()),
        }]
    );
    assert!(app.declining.is_none());
    assert_eq!(app.composer.text(), "draft");
}

#[test]
fn live_output_shows_while_running_and_clears_with_the_result() {
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    app.update(AppEvent::RunStarted(run("run-1", "running", json!([]))));
    app.update(event(
        "run-1",
        "tool-call",
        json!({"tool_call_id": "c1", "tool_name": "shell", "args": {}}),
    ));
    for index in 0..8 {
        app.update(AppEvent::ToolProgress {
            run_id: "run-1".into(),
            call_id: "c1".into(),
            text: format!("line {index}"),
        });
    }
    let Entry::Tool { live, .. } = &app.transcript[0] else {
        panic!()
    };
    assert_eq!(live.first().map(String::as_str), Some("line 2"));
    assert_eq!(live.len(), 6);
    app.update(event(
        "run-1",
        "tool-result",
        json!({"tool_call_id": "c1", "result": "exit code 0", "is_error": false}),
    ));
    let Entry::Tool { live, .. } = &app.transcript[0] else {
        panic!()
    };
    assert!(live.is_empty());
}

#[test]
fn undo_reverts_the_last_editing_run_and_tells_the_model() {
    let mut app = App::new("local").with_undo(true);
    ready(&mut app, vec![]);
    app.update(AppEvent::RunStarted(run("run-1", "running", json!([]))));
    app.update(event(
        "run-1",
        "tool-call",
        json!({"tool_call_id": "c1", "tool_name": "edit_file", "args": {"path": "a.rs"}}),
    ));
    app.update(event(
        "run-1",
        "tool-result",
        json!({"tool_call_id": "c1", "result": "Edited a.rs", "is_error": false}),
    ));
    app.update(AppEvent::RunFinished {
        run_id: "run-1".into(),
        status: "success".into(),
        error: None,
    });
    type_text(&mut app, "/undo");
    assert_eq!(
        app.update(key(KeyCode::Enter)),
        vec![Command::Undo {
            run_id: "run-1".into()
        }]
    );
    app.update(AppEvent::Undone {
        run_id: "run-1".into(),
        result: Ok(vec!["a.rs".into()]),
    });
    assert_eq!(
        app.transcript.last(),
        Some(&Entry::Notice("Reverted 1 file: a.rs".into()))
    );
    type_text(&mut app, "/undo");
    app.update(key(KeyCode::Enter));
    assert_eq!(app.status, "nothing to undo");
    type_text(&mut app, "try again");
    let commands = app.update(key(KeyCode::Enter));
    let [Command::Send { input, .. }] = &commands[..] else {
        panic!("{commands:?}")
    };
    let input = input.as_str().unwrap();
    assert!(input.starts_with(CONTEXT_MARKER) && input.contains("reverted the file changes"));
    assert_eq!(user_text(input), Some("try again"));
    assert_eq!(
        app.transcript.last(),
        Some(&Entry::User("try again".into()))
    );
}

#[test]
fn sessions_over_the_limit_are_compacted_before_the_next_prompt() {
    let mut app = App::new("local").with_compaction(Some(1000));
    ready(&mut app, vec![]);
    app.update(AppEvent::ThreadCreated(thread("thr-1")));
    app.update(AppEvent::RunStarted(run("run-1", "running", json!([]))));
    let commands = app.update(AppEvent::RunFinished {
        run_id: "run-1".into(),
        status: "success".into(),
        error: None,
    });
    assert_eq!(
        commands,
        vec![Command::MeasureHistory {
            thread_id: "thr-1".into()
        }]
    );
    app.update(AppEvent::HistorySize {
        thread_id: "thr-1".into(),
        chars: 5000,
    });
    type_text(&mut app, "next step");
    let commands = app.update(key(KeyCode::Enter));
    assert!(matches!(&commands[..], [Command::Compact { thread_id, .. }] if thread_id == "thr-1"));
    assert!(app.compacting);
    let continued: Thread = serde_json::from_value(
        json!({"id": "thr-2", "title": "thr-1 (continued)", "resource_id": "local"}),
    )
    .unwrap();
    let commands = app.update(AppEvent::Compacted {
        thread: continued,
        summary: "We fixed the parser.".into(),
    });
    let [
        Command::Send {
            thread_id, input, ..
        },
    ] = &commands[..]
    else {
        panic!("{commands:?}")
    };
    assert_eq!(thread_id.as_deref(), Some("thr-2"));
    assert!(input.as_str().unwrap().contains("We fixed the parser."));
    assert_eq!(user_text(input.as_str().unwrap()), Some("next step"));
    assert!(!app.compacting);
}

#[test]
fn compact_command_needs_a_session() {
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    type_text(&mut app, "/compact");
    assert!(app.update(key(KeyCode::Enter)).is_empty());
    assert_eq!(app.status, "nothing to compact yet");
}

#[test]
fn alt_word_jumps_ctrl_k_and_reason_mode_paste_editing() {
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    type_text(&mut app, "alpha beta gamma");
    app.update(alt(KeyCode::Char('b')));
    assert_eq!(app.composer.text(), "alpha beta gamma");
    assert_eq!(app.composer.cursor(), 11);
    app.update(alt(KeyCode::Left));
    assert_eq!(app.composer.cursor(), 6);
    app.update(alt(KeyCode::Char('f')));
    assert_eq!(app.composer.cursor(), 10);
    app.update(alt(KeyCode::Char('x')));
    assert_eq!(app.composer.text(), "alpha beta gamma");
    app.update(ctrl('k'));
    assert_eq!(app.composer.text(), "alpha beta");

    // Decline-reason mode accepts bracketed paste and full cursor editing.
    app.update(AppEvent::RunStarted(run("run-1", "running", json!([]))));
    app.update(event(
        "run-1",
        "tool-call-approval",
        approval_payload("c1", "shell"),
    ));
    app.update(key(KeyCode::Char('r')));
    app.update(AppEvent::Input(Event::Paste("run clippy --all".into())));
    app.update(alt(KeyCode::Char('b')));
    app.update(ctrl('k'));
    assert_eq!(app.composer.text(), "run clippy --");
    let commands = app.update(key(KeyCode::Enter));
    assert_eq!(
        commands,
        vec![Command::Decline {
            run_id: "run-1".into(),
            call_id: "c1".into(),
            reason: Some("run clippy --".into()),
        }]
    );
    assert_eq!(app.composer.text(), "alpha beta");
}

#[test]
fn reconciles_outcome_unknown_calls_from_events_and_resumed_runs() {
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    app.update(AppEvent::RunStarted(run("run-1", "running", json!([]))));
    app.update(event(
        "run-1",
        "tool-call",
        json!({"tool_call_id": "c1", "tool_name": "shell", "args": {"command": "deploy.sh"}}),
    ));
    app.update(event(
        "run-1",
        "ruza-tool-outcome-unknown",
        json!({
            "tool_call_id": "c1",
            "tool_name": "shell",
            "args": {"command": "deploy.sh"},
            "reason": "connection lost"
        }),
    ));
    app.update(AppEvent::RunFinished {
        run_id: "run-1".into(),
        status: "outcome_unknown".into(),
        error: None,
    });
    assert_eq!(app.active_run.as_deref(), Some("run-1"));
    assert_eq!(app.unknown_calls.len(), 1);
    assert_eq!(
        app.update(key(KeyCode::Char('f'))),
        vec![Command::Resolve {
            run_id: "run-1".into(),
            call_id: "c1".into(),
            completed: false,
            value: json!("aborted or failed after interruption"),
            end: false,
        }]
    );
    assert!(app.unknown_calls.is_empty());

    // Resuming a session with Run.unknown_calls populates reconciliation state and supports `c` + note.
    let history = RunHistory {
        run: run_with_unknowns(
            "run-2",
            "outcome_unknown",
            json!([]),
            json!([{
                "call_id": "c2",
                "tool_id": "write_file",
                "definition_version": "1",
                "input": {"path": "out.txt"},
                "kind": "tool"
            }]),
        ),
        events: vec![],
    };
    app.update(AppEvent::ThreadLoaded {
        thread: thread("thr-1"),
        runs: vec![history],
    });
    assert_eq!(app.active_run.as_deref(), Some("run-2"));
    assert_eq!(app.unknown_calls.len(), 1);
    assert!(app.update(key(KeyCode::Char('c'))).is_empty());
    assert!(app.reconciling.is_some());
    type_text(&mut app, "Created out.txt (1 lines).");
    assert_eq!(
        app.update(key(KeyCode::Enter)),
        vec![Command::Resolve {
            run_id: "run-2".into(),
            call_id: "c2".into(),
            completed: true,
            value: json!("Created out.txt (1 lines)."),
            end: false,
        }]
    );
    assert!(app.reconciling.is_none());

    // Slash command `/resolve` also resolves an unknown call.
    app.update(AppEvent::RunUpdated(run_with_unknowns(
        "run-2",
        "outcome_unknown",
        json!([]),
        json!([{
            "call_id": "c3",
            "tool_id": "shell",
            "definition_version": "1",
            "input": {"command": "echo ok"},
            "kind": "tool"
        }]),
    )));
    assert_eq!(app.unknown_calls.len(), 1);
    type_text(&mut app, "/resolve completed");
    assert_eq!(
        app.update(key(KeyCode::Enter)),
        vec![Command::Resolve {
            run_id: "run-2".into(),
            call_id: "c3".into(),
            completed: true,
            value: json!("verified completed by user"),
            end: false,
        }]
    );

    // `end` records the result without continuing the run.
    app.update(AppEvent::RunUpdated(run_with_unknowns(
        "run-2",
        "outcome_unknown",
        json!([]),
        json!([{
            "call_id": "c3",
            "tool_id": "shell",
            "definition_version": "1",
            "input": {"command": "echo ok"},
            "kind": "tool"
        }]),
    )));
    type_text(&mut app, "/resolve end ran once");
    assert_eq!(
        app.update(key(KeyCode::Enter)),
        vec![Command::Resolve {
            run_id: "run-2".into(),
            call_id: "c3".into(),
            completed: true,
            value: json!("ran once"),
            end: true,
        }]
    );
}

#[test]
fn rename_diff_and_export_commands_work() {
    let dir = tempfile::tempdir().unwrap();
    let export_path = dir.path().join("transcript.md");
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    app.update(AppEvent::ThreadCreated(thread("thr-7")));
    type_text(&mut app, "/rename Auth refactor");
    assert_eq!(
        app.update(key(KeyCode::Enter)),
        vec![Command::RenameThread {
            thread_id: "thr-7".into(),
            title: "Auth refactor".into(),
        }]
    );
    let renamed: Thread = serde_json::from_value(json!({
        "id": "thr-7",
        "title": "Auth refactor",
        "resource_id": "local",
        "archived": false
    }))
    .unwrap();
    app.update(AppEvent::ThreadUpdated(renamed));
    assert_eq!(app.thread.as_ref().unwrap().title, "Auth refactor");

    app.update(AppEvent::RunStarted(run("run-1", "running", json!([]))));
    app.update(event(
        "run-1",
        "tool-call",
        json!({"tool_call_id": "c1", "tool_name": "multi_edit", "args": {"path": "src/auth.rs"}}),
    ));
    app.update(event(
        "run-1",
        "tool-result",
        json!({
            "tool_call_id": "c1",
            "result": "Edited src/auth.rs (2 edits, 2 replacements).\n--- a/src/auth.rs\n+++ b/src/auth.rs\n-old\n+new1\n+new2",
            "is_error": false
        }),
    ));
    app.update(AppEvent::RunFinished {
        run_id: "run-1".into(),
        status: "success".into(),
        error: None,
    });
    type_text(&mut app, "/diff");
    app.update(key(KeyCode::Enter));
    assert!(matches!(
        app.transcript.last(),
        Some(Entry::Notice(text)) if text.contains("src/auth.rs (+2 -1)")
    ));

    type_text(&mut app, &format!("/export {}", export_path.display()));
    app.update(key(KeyCode::Enter));
    let saved = std::fs::read_to_string(&export_path).unwrap();
    assert!(saved.contains("# Auth refactor"), "{saved}");
    assert!(saved.contains("src/auth.rs"), "{saved}");
}

#[test]
fn tick_guard_scroll_clamp_render_cache_and_http_error_display() {
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    assert!(!app.needs_tick());
    app.update(AppEvent::RunStarted(run("run-1", "running", json!([]))));
    assert!(app.needs_tick());
    app.update(AppEvent::RunFinished {
        run_id: "run-1".into(),
        status: "success".into(),
        error: None,
    });
    assert!(!app.needs_tick());

    app.record_max_scroll(12);
    for _ in 0..5 {
        app.update(key(KeyCode::PageUp));
    }
    assert_eq!(app.scroll, 12);
    app.update(AppEvent::Input(Event::Key(KeyEvent::new(
        KeyCode::Down,
        KeyModifiers::SHIFT,
    ))));
    assert_eq!(app.scroll, 9);

    app.transcript.push(Entry::Assistant {
        text: "alpha beta gamma delta".into(),
        stream_id: None,
    });
    let wide = app.cached_entry_lines(0, &app.transcript[0], 0, 80);
    let wide_again = app.cached_entry_lines(0, &app.transcript[0], 9, 80);
    assert_eq!(wide, wide_again);
    let narrow = app.cached_entry_lines(0, &app.transcript[0], 0, 12);
    assert!(narrow.len() > wide.len());

    let http_err = ruza_client::ApiError::Http {
        status: 409,
        code: Some("conflict".into()),
        message: Some("thread already has an active run".into()),
    };
    app.update(AppEvent::Error(http_err.to_string()));
    assert!(matches!(
        app.transcript.last(),
        Some(Entry::Error(msg)) if msg.contains("409") && msg.contains("conflict")
    ));
}

#[test]
fn code_mode_child_approval_keeps_concrete_tool_version_and_call_id() {
    for approved in [true, false] {
        let mut app = App::new("local");
        ready(&mut app, vec![]);
        app.update(AppEvent::RunStarted(run("run-1", "running", json!([]))));
        let call_id = "turn:0:code:2";
        let args = json!({"path":"derived.txt","content":"random-derived-result"});
        app.update(event("run-1", "tool-call-approval", json!({
            "tool_call_id":call_id,"tool_name":"write_file","args":args,
            "approval":{"call_id":call_id,"tool_id":"write_file","definition_version":"7","input":args}
        })));
        let pending = app.approvals.front().unwrap();
        assert_eq!(pending.call_id, call_id);
        assert_eq!(pending.tool, "write_file");
        assert_eq!(pending.version.as_deref(), Some("7"));
        assert_eq!(pending.args, args);
        let commands = app.update(key(KeyCode::Char(if approved { 'y' } else { 'n' })));
        assert_eq!(
            commands,
            vec![if approved {
                Command::Approve {
                    run_id: "run-1".into(),
                    call_id: call_id.into(),
                }
            } else {
                Command::Decline {
                    run_id: "run-1".into(),
                    call_id: call_id.into(),
                    reason: None,
                }
            }]
        );
    }
}

#[test]
fn reconciles_script_child_with_exact_json_and_no_new_run() {
    for output in [
        json!({"written": 42}),
        json!(null),
        json!(false),
        json!(79),
        json!("actual output"),
    ] {
        let mut app = App::new("local");
        ready(&mut app, vec![]);
        app.update(AppEvent::ThreadLoaded {
            thread: thread("thr-1"),
            runs: vec![RunHistory {
                run: run_with_unknowns(
                    "run-js",
                    "outcome_unknown",
                    json!([]),
                    json!([{
                        "call_id": "outer-js:child:1",
                        "tool_id": "write_file",
                        "definition_version": "1-approval",
                        "input": {"path":"derived.txt", "content":"42"}
                    }]),
                ),
                events: vec![],
            }],
        });
        assert_eq!(app.unknown_calls[0].call_id, "outer-js:child:1");
        assert_eq!(app.unknown_calls[0].tool, "write_file");
        assert_eq!(app.unknown_calls[0].args["content"], "42");
        assert!(app.update(key(KeyCode::Char('c'))).is_empty());
        type_text(&mut app, &output.to_string());
        assert_eq!(
            app.update(key(KeyCode::Enter)),
            vec![Command::Resolve {
                run_id: "run-js".into(),
                call_id: "outer-js:child:1".into(),
                completed: true,
                value: output,
                end: false,
            }]
        );
    }
}

#[test]
fn script_reconciliation_replaces_legacy_outer_and_preserves_siblings() {
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    app.update(AppEvent::RunStarted(run("run-js", "running", json!([]))));
    app.update(event(
        "run-js",
        "ruza-tool-outcome-unknown",
        json!({
            "tool_call_id":"outer-js", "tool_name":"execute_js", "args":{"code":"write"}
        }),
    ));
    assert!(app.update(key(KeyCode::Char('c'))).is_empty());
    assert_eq!(app.reconciling.as_ref().unwrap().call_id, "outer-js");
    app.update(AppEvent::RunUpdated(run_with_unknowns("run-js", "outcome_unknown", json!([]), json!([
        {"call_id":"child-1", "tool_id":"write_file", "definition_version":"7", "input":{"path":"first.txt"}},
        {"call_id":"child-2", "tool_id":"write_file", "definition_version":"7", "input":{"path":"second.txt"}}
    ]))));
    assert!(app.reconciling.is_none());
    assert_eq!(
        app.unknown_calls
            .iter()
            .map(|call| call.call_id.as_str())
            .collect::<Vec<_>>(),
        vec!["child-1", "child-2"]
    );
    assert!(app.update(key(KeyCode::Char('c'))).is_empty());
    assert_eq!(app.reconciling.as_ref().unwrap().call_id, "child-1");
    app.update(event("run-js", "ruza-script-call-reconciled", json!({
        "tool_call_id":"child-1", "outer_call_id":"outer-js", "resolution":"completed", "reconciled":true
    })));
    assert!(app.reconciling.is_none());
    assert_eq!(app.unknown_calls.len(), 1);
    assert_eq!(app.unknown_calls[0].call_id, "child-2");
    assert!(app.transcript.iter().any(|entry| matches!(entry, Entry::Tool {call_id, state:ToolState::Done, output:None, ..} if call_id == "child-1")));
    assert_eq!(
        app.update(key(KeyCode::Char('f'))),
        vec![Command::Resolve {
            run_id: "run-js".into(),
            call_id: "child-2".into(),
            completed: false,
            value: json!("aborted or failed after interruption"),
            end: false,
        }]
    );
}

#[test]
fn model_overlay_filters_and_switches_targets_by_label_and_suffix() {
    let mut app = App::new("local");
    let catalog: Catalog = serde_json::from_value(json!({
        "agents": [
            {"id": "ruza", "name": "ruza", "title": "openai-compatible/gpt-4o-mini"},
            {"id": "ruza-openai-compatible-claude-sonnet-4", "name": "ruza-openai-compatible-claude-sonnet-4", "title": "openai-compatible/claude-sonnet-4"},
            {"id": "ruza-openai-compatible-qwen3-coder", "name": "ruza-openai-compatible-qwen3-coder", "title": "openai-compatible/qwen3-coder"}
        ],
        "workflows": [],
        "tools": []
    }))
    .unwrap();
    app.update(AppEvent::Ready {
        catalog,
        threads: vec![],
    });
    assert_eq!(app.target.as_ref().unwrap().id, "ruza");

    // Bare `/model` opens the interactive filterable picker overlay.
    type_text(&mut app, "/model");
    assert!(app.update(key(KeyCode::Enter)).is_empty());
    assert_eq!(
        app.overlay,
        Some(Overlay::Models {
            selected: 0,
            filter: String::new(),
        })
    );

    // Typing inside the overlay narrows the list and Enter selects the filtered model.
    for c in "qwen3".chars() {
        app.update(key(KeyCode::Char(c)));
    }
    assert_eq!(
        app.overlay,
        Some(Overlay::Models {
            selected: 0,
            filter: "qwen3".into(),
        })
    );
    app.update(key(KeyCode::Enter));
    assert_eq!(app.overlay, None);
    assert_eq!(
        app.target.as_ref().unwrap().id,
        "ruza-openai-compatible-qwen3-coder"
    );
    assert_eq!(app.status, "using openai-compatible/qwen3-coder");

    // Direct `/model <suffix>` also switches without knowing the internal agent slug.
    type_text(&mut app, "/model claude-sonnet-4");
    app.update(key(KeyCode::Enter));
    assert_eq!(
        app.target.as_ref().unwrap().id,
        "ruza-openai-compatible-claude-sonnet-4"
    );
    assert_eq!(app.status, "using openai-compatible/claude-sonnet-4");
}

#[test]
fn a_picture_goes_with_the_next_message_only() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shot.png");
    std::fs::write(&path, b"\x89PNG").unwrap();
    let mut app = App::new("local");
    ready(&mut app, vec![]);
    type_text(&mut app, "/image missing.png");
    assert!(app.update(key(KeyCode::Enter)).is_empty());
    assert!(matches!(app.transcript.last(), Some(Entry::Error(_))));
    type_text(&mut app, &format!("/image {}", path.display()));
    assert!(app.update(key(KeyCode::Enter)).is_empty());
    assert!(app.status.contains("attached"), "{}", app.status);

    type_text(&mut app, "What is this?");
    let sent = app.update(key(KeyCode::Enter));
    let image = json!({"type": "image", "media_type": "image/png", "data": "iVBORw=="});
    let expected = json!([{"type": "text", "text": "What is this?"}, image]);
    assert!(matches!(&sent[0], Command::Send { input, .. } if *input == expected));
    assert_eq!(crate::worker::title_from(&expected), "What is this?");
    assert_eq!(crate::worker::title_from(&json!([1, 2])), "[1,2]");
    let shown = Entry::User("What is this?\n[image]".into());
    assert_eq!(app.transcript.last(), Some(&shown));
    // A resumed session shows the same, not the data.
    let mut history = run("run-1", "success", json!([]));
    history.input = expected;
    app.update(AppEvent::ThreadLoaded {
        thread: thread("thr-1"),
        runs: vec![RunHistory {
            run: history,
            events: vec![],
        }],
    });
    assert_eq!(app.transcript[0], shown);
    type_text(&mut app, "And now?");
    let sent = app.update(key(KeyCode::Enter));
    assert!(matches!(&sent[0], Command::Send { input, .. } if input == "And now?"));
}

#[test]
fn a_prompt_from_a_file_is_a_slash_command() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("review.md"), "Review $ARGUMENTS.").unwrap();
    let commands = crate::commands::discover(&[dir.path().to_owned()]);
    let mut app = App::new("local").with_commands(commands);
    ready(&mut app, vec![]);
    type_text(&mut app, "/rev");
    assert_eq!(app.slash_matches(), [("/review", "Review $ARGUMENTS.")]);
    app.update(key(KeyCode::Tab));
    assert_eq!(app.composer.text(), "/review ");
    type_text(&mut app, "src");
    let sent = app.update(key(KeyCode::Enter));
    assert!(matches!(&sent[0], Command::Send { input, .. } if input == "Review src."));
    assert_eq!(
        app.transcript.last(),
        Some(&Entry::User("Review src.".into()))
    );

    // While the agent works it waits like any other message.
    app.update(AppEvent::RunStarted(run("run-1", "running", json!([]))));
    type_text(&mut app, "/review docs");
    assert!(app.update(key(KeyCode::Enter)).is_empty());
    assert!(app.status.contains("queued"), "{}", app.status);
}
