//! `ruza exec`: run one prompt without the interactive interface.
//!
//! The reply streams to stdout; tool activity and errors go to stderr, so the output can be piped.
//! With `--json`, stdout carries every durable run event as one JSON object per line instead.
//! Calls that need approval are asked on the terminal (or `/dev/tty` on Unix when stdin carried
//! the prompt), or declined when no terminal is available.

use ruza_client::{ApiClient, BudgetSpec, ContextWindow, UsageTotals};
use ruza_tui::{
    app::{AppEvent, CUT_OFF, Command, TargetChoice},
    ui::{tool_label, tool_summary},
    worker::Worker,
};
use serde_json::Value;
use std::{
    collections::HashSet,
    io::{IsTerminal, Write},
    process::ExitCode,
    time::Duration,
};
use tokio::sync::mpsc;

pub struct ExecOptions {
    /// Text, or parts with pictures.
    pub prompt: Value,
    pub agent: Option<String>,
    pub json: bool,
    /// Whether the reply is JSON for a program, which is printed alone.
    pub structured: bool,
    /// Continue an existing session instead of starting a new one.
    pub thread_id: Option<String>,
    pub context_window: Option<ContextWindow>,
    pub notices: Vec<String>,
    pub timeout: Option<Duration>,
    /// Spending limit in millionths of a US dollar.
    pub max_cost_micro_usd: Option<u64>,
    /// Whether `stdin` was already consumed to read the prompt.
    pub stdin_consumed: bool,
}

#[derive(Clone, Copy)]
enum ApprovalInput {
    None,
    Stdin,
    #[cfg(unix)]
    Tty,
}

pub async fn run(client: ApiClient, options: ExecOptions) -> ExitCode {
    for notice in &options.notices {
        eprintln!("{}", dim(&format!("note: {notice}")));
    }
    let (tx, mut rx) = mpsc::unbounded_channel();
    let budget = options.max_cost_micro_usd.map(|limit| BudgetSpec {
        max_cost_micro_usd: Some(limit),
        ..Default::default()
    });
    let worker = Worker::new(client.clone(), tx)
        .with_context_window(options.context_window)
        .with_budget(budget);
    tokio::spawn(worker.clone().bootstrap(false));

    let approval_input = select_approval_input(options.stdin_consumed);
    let interactive = !matches!(approval_input, ApprovalInput::None);
    let deadline = options
        .timeout
        .map(|duration| tokio::time::Instant::now() + duration);

    let mut streamed: HashSet<String> = HashSet::new();
    let mut run_id: Option<String> = None;
    let mut ended_with_newline = true;
    let mut cut_off = false;
    let mut out = std::io::stdout();

    loop {
        let next = tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                if signal.is_ok() {
                    return interrupt_run(&client, run_id.as_deref(), options.json, ended_with_newline, &mut out).await;
                }
                rx.recv().await
            }
            _ = wait_deadline(deadline) => {
                return timeout_run(
                    &client,
                    run_id.as_deref(),
                    options.timeout.map_or(0, |d| d.as_secs()),
                    options.json,
                    ended_with_newline,
                    &mut out,
                )
                .await;
            }
            event = rx.recv() => event,
        };
        let Some(event) = next else {
            break;
        };
        match event {
            AppEvent::Ready { catalog, .. } => {
                let agents: Vec<&str> = catalog
                    .agents
                    .iter()
                    .filter(|agent| agent.unavailable_reason.is_none())
                    .map(|agent| agent.id.as_str())
                    .collect();
                let chosen = match &options.agent {
                    Some(wanted) if agents.contains(&wanted.as_str()) => wanted.clone(),
                    Some(wanted) => {
                        eprintln!(
                            "error: agent {wanted} is not available (available: {})",
                            agents.join(", ")
                        );
                        return ExitCode::FAILURE;
                    }
                    None => match agents
                        .iter()
                        .find(|id| **id == crate::local::AGENT_ID)
                        .or(agents.first())
                    {
                        Some(id) => (*id).to_owned(),
                        None => {
                            eprintln!("error: the server exposes no agents");
                            return ExitCode::FAILURE;
                        }
                    },
                };
                worker.spawn(Command::Send {
                    thread_id: options.thread_id.clone(),
                    target: TargetChoice {
                        kind: "agent",
                        id: chosen,
                    },
                    input: options.prompt.clone(),
                });
            }
            AppEvent::RunStarted(run) => run_id = Some(run.id),
            AppEvent::RunUpdated(run) if !options.json => {
                if run_id.as_deref() == Some(run.id.as_str()) {
                    for call in run.unknown_calls {
                        if call.tool_id != "execute_js" {
                            render(
                                &run.id,
                                "ruza-tool-outcome-unknown",
                                &serde_json::json!({
                                    "tool_call_id": call.call_id,
                                    "tool_name": call.tool_id,
                                    "args": call.input
                                }),
                                &mut streamed,
                                &mut ended_with_newline,
                                &mut out,
                            );
                        }
                    }
                }
            }
            AppEvent::ThreadCreated(thread) => {
                if !options.json {
                    eprintln!("{}", dim(&format!("session {}", thread.id)));
                }
            }
            AppEvent::RunEvent(event) => {
                if run_id.as_deref() != Some(event.run_id.as_str()) {
                    continue;
                }
                if options.json {
                    if let Ok(line) = serde_json::to_string(&event) {
                        let _ = writeln!(out, "{line}");
                    }
                } else if options.structured && event.event_type.starts_with("text-") {
                    // Only the checked reply at the end is for the program that reads it.
                } else {
                    render(
                        &event.run_id,
                        &event.event_type,
                        &event.payload,
                        &mut streamed,
                        &mut ended_with_newline,
                        &mut out,
                    );
                }
                if event.event_type == "step-finish" {
                    cut_off = event.payload["finish_reason"] == "length";
                }
                if event.event_type == "tool-call-approval" {
                    let call_id = event.payload["tool_call_id"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned();
                    let tool = event.payload["tool_name"]
                        .as_str()
                        .unwrap_or("tool")
                        .to_owned();
                    let args = event.payload["args"].clone();
                    let version = event.payload["approval"]["definition_version"]
                        .as_str()
                        .unwrap_or("unknown")
                        .to_owned();
                    let approved = if interactive {
                        let tool_for_prompt = tool.clone();
                        let call_for_prompt = call_id.clone();
                        let args_for_prompt = args.clone();
                        let mut prompt_task = tokio::task::spawn_blocking(move || {
                            ask(
                                approval_input,
                                &tool_for_prompt,
                                &version,
                                &call_for_prompt,
                                &args_for_prompt,
                            )
                        });
                        tokio::select! {
                            biased;
                            signal = tokio::signal::ctrl_c() => {
                                if signal.is_ok() {
                                    let _ = writeln!(std::io::stderr());
                                    return interrupt_run(&client, run_id.as_deref(), options.json, ended_with_newline, &mut out).await;
                                }
                                prompt_task.await.unwrap_or(false)
                            }
                            _ = wait_deadline(deadline) => {
                                let _ = writeln!(std::io::stderr());
                                return timeout_run(
                                    &client,
                                    run_id.as_deref(),
                                    options.timeout.map_or(0, |d| d.as_secs()),
                                    options.json,
                                    ended_with_newline,
                                    &mut out,
                                )
                                .await;
                            }
                            decision = &mut prompt_task => decision.unwrap_or(false),
                        }
                    } else {
                        eprintln!(
                            "declined {}: stdin is not a terminal, so nobody can approve it (local mode: --approval)",
                            tool_label(&tool)
                        );
                        false
                    };
                    let target_run_id = event.run_id.clone();
                    worker.spawn(if approved {
                        Command::Approve {
                            run_id: target_run_id,
                            call_id,
                        }
                    } else {
                        Command::Decline {
                            run_id: target_run_id,
                            call_id,
                            reason: (!interactive)
                                .then(|| "No one was available to approve this call.".into()),
                        }
                    });
                }
            }
            AppEvent::RunFinished { status, error, .. } => {
                if !options.json && !ended_with_newline {
                    let _ = writeln!(out);
                }
                let _ = out.flush();
                if !options.json {
                    if cut_off {
                        eprintln!("warning: {CUT_OFF}");
                    }
                    print_usage(&client, run_id.as_deref()).await;
                }
                return match status.as_str() {
                    "success" if options.structured && !options.json => {
                        print_reply(&client, run_id.as_deref(), &mut out).await
                    }
                    "success" => ExitCode::SUCCESS,
                    other => {
                        match error {
                            Some(message) => eprintln!("error: run {other}: {message}"),
                            None => eprintln!("error: run {other}"),
                        }
                        ExitCode::FAILURE
                    }
                };
            }
            AppEvent::Error(message) => {
                eprintln!("error: {message}");
                if message.contains("thread_busy") {
                    eprintln!(
                        "If an earlier command was interrupted, `ruza resolve` lists the calls that need your decision."
                    );
                }
                return ExitCode::FAILURE;
            }
            _ => {}
        }
    }
    ExitCode::FAILURE
}

async fn print_reply(client: &ApiClient, run_id: Option<&str>, out: &mut impl Write) -> ExitCode {
    let run = match run_id {
        Some(id) => client.run(id).await.map_err(|error| error.to_string()),
        None => Err("the run has no ID".into()),
    };
    match run {
        Ok(run) if writeln!(out, "{}", run.output).is_ok() => ExitCode::SUCCESS,
        Ok(_) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("error: cannot read the reply: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Prints what the run used. Older servers cannot say, which must not fail the command.
async fn print_usage(client: &ApiClient, run_id: Option<&str>) {
    let Some(id) = run_id else { return };
    let usage = tokio::time::timeout(Duration::from_secs(5), client.run_usage(id)).await;
    if let Ok(Ok(usage)) = usage
        && let Some(line) = usage_line(&usage.total)
    {
        eprintln!("{}", dim(&line));
    }
}

/// `usage: 2 model calls · 200 in (180 cached) · 6 out · ~$0.0002`, or `None` when no tokens were
/// reported. A `+` after the cost marks calls without a complete price.
fn usage_line(total: &UsageTotals) -> Option<String> {
    if total.input_tokens + total.output_tokens == 0 {
        return None;
    }
    let calls = if total.calls == 1 { "call" } else { "calls" };
    let mut line = format!(
        "usage: {} model {calls} · {} in ({} cached) · {} out",
        total.calls, total.input_tokens, total.cached_input_tokens, total.output_tokens
    );
    if let Some(cost) = total.cost_usd {
        let cost = ruza_tui::app::cost_label(cost, total.unpriced_calls > 0);
        line.push_str(&format!(" · {cost}"));
    }
    Some(line)
}

fn select_approval_input(stdin_consumed: bool) -> ApprovalInput {
    if !stdin_consumed && std::io::stdin().is_terminal() {
        return ApprovalInput::Stdin;
    }
    #[cfg(unix)]
    if stdin_consumed && std::io::stderr().is_terminal() && std::fs::File::open("/dev/tty").is_ok()
    {
        return ApprovalInput::Tty;
    }
    ApprovalInput::None
}

async fn wait_deadline(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(instant) => tokio::time::sleep_until(instant).await,
        None => std::future::pending().await,
    }
}

async fn interrupt_run(
    client: &ApiClient,
    run_id: Option<&str>,
    json: bool,
    ended_with_newline: bool,
    out: &mut impl Write,
) -> ExitCode {
    if !json && !ended_with_newline {
        let _ = writeln!(out);
    }
    let _ = out.flush();
    if let Some(id) = run_id {
        let _ = client.cancel(id).await;
    }
    eprintln!("interrupted");
    ExitCode::from(130)
}

async fn timeout_run(
    client: &ApiClient,
    run_id: Option<&str>,
    secs: u64,
    json: bool,
    ended_with_newline: bool,
    out: &mut impl Write,
) -> ExitCode {
    if !json && !ended_with_newline {
        let _ = writeln!(out);
    }
    let _ = out.flush();
    if let Some(id) = run_id {
        let _ = client.cancel(id).await;
    }
    eprintln!("error: timed out after {secs}s");
    ExitCode::FAILURE
}

fn render(
    run_id: &str,
    kind: &str,
    payload: &Value,
    streamed: &mut HashSet<String>,
    newline: &mut bool,
    out: &mut impl Write,
) {
    let mut err = std::io::stderr();
    render_with_err(run_id, kind, payload, streamed, newline, out, &mut err);
}

fn render_with_err(
    run_id: &str,
    kind: &str,
    payload: &Value,
    streamed: &mut HashSet<String>,
    newline: &mut bool,
    out: &mut impl Write,
    err: &mut impl Write,
) {
    match kind {
        "text-delta" => {
            let text = payload["text"].as_str().unwrap_or_default();
            let new_message =
                streamed.insert(payload["id"].as_str().unwrap_or_default().to_owned());
            // Only the last message of a run ends with `text-end`, so separate the earlier ones here.
            if new_message && !*newline {
                let _ = writeln!(out);
                *newline = true;
            }
            let _ = write!(out, "{text}");
            let _ = out.flush();
            if !text.is_empty() {
                *newline = text.ends_with('\n');
            }
        }
        "text-end" => {
            let id = payload["id"].as_str().unwrap_or_default();
            if !streamed.contains(id) {
                let text = ruza_tui::app::content_text(&payload["message"]["content"]);
                if !text.is_empty() {
                    let _ = write!(out, "{text}");
                    *newline = text.ends_with('\n');
                }
            }
            if !*newline {
                let _ = writeln!(out);
                *newline = true;
            }
        }
        "tool-call" => {
            let name = payload["tool_name"].as_str().unwrap_or("tool");
            let _ = writeln!(
                err,
                "{}",
                dim(&format!(
                    "● {} {}",
                    tool_label(name),
                    tool_summary(name, &payload["args"])
                ))
            );
        }
        "tool-result" => {
            let text = match &payload["result"] {
                Value::String(text) => text.clone(),
                other => other.to_string(),
            };
            for line in text.lines().take(3) {
                let _ = writeln!(err, "{}", dim(&format!("  ⎿ {line}")));
            }
        }
        "tool-output-denied" => {
            let _ = writeln!(err, "{}", dim("  ⎿ declined"));
        }
        "ruza-tool-outcome-unknown" => {
            let call_id = payload["tool_call_id"]
                .as_str()
                .or_else(|| payload["call_id"].as_str())
                .unwrap_or("<call_id>");
            let name = payload["tool_name"]
                .as_str()
                .or_else(|| payload["tool_id"].as_str())
                .unwrap_or("tool");
            if name == "execute_js" {
                let _ = writeln!(
                    err,
                    "warning: script stopped with an unknown outcome; inspect concrete tool calls with:\n  ruza resolve {run_id}"
                );
                return;
            }
            let _ = writeln!(
                err,
                "warning: {} ({call_id}) stopped with an unknown outcome; inspect external effects and reconcile with:\n  ruza resolve {run_id} {call_id} --failed\n  (or pass --output '<JSON>' if the tool completed)",
                tool_label(name),
            );
        }
        "error" => {
            let _ = writeln!(
                err,
                "error: {}",
                payload["message"].as_str().unwrap_or("run error")
            );
        }
        _ => {}
    }
}

/// Dims secondary output when stderr is a terminal; plain text otherwise.
fn dim(text: &str) -> String {
    if std::io::stderr().is_terminal() {
        format!("\x1b[2m{text}\x1b[0m")
    } else {
        text.to_owned()
    }
}

/// Asks on the terminal whether a call may run. Anything but `y` / `yes` declines.
fn ask(input: ApprovalInput, tool: &str, version: &str, call_id: &str, args: &Value) -> bool {
    let detail = match tool {
        "shell" => format!("$ {}", args["command"].as_str().unwrap_or_default()),
        _ => tool_summary(tool, args),
    };
    eprintln!(
        "{tool}@{version} · {call_id}\n{}",
        serde_json::to_string_pretty(args).unwrap_or_default()
    );
    eprint!("Allow {} {detail}? [y/N] ", tool_label(tool));
    let _ = std::io::stderr().flush();
    let mut answer = String::new();
    let ok = match input {
        ApprovalInput::None => return false,
        ApprovalInput::Stdin => std::io::stdin().read_line(&mut answer).is_ok(),
        #[cfg(unix)]
        ApprovalInput::Tty => {
            use std::io::BufRead;
            std::fs::File::open("/dev/tty")
                .ok()
                .map(std::io::BufReader::new)
                .is_some_and(|mut reader| reader.read_line(&mut answer).is_ok())
        }
    };
    ok && matches!(answer.trim(), "y" | "Y" | "yes")
}

#[cfg(test)]
mod tests {
    use super::*;
    use ruza::{AgentDefinition, AgentModel, Registry, ScriptedTurn};
    use ruza_tools::{ApprovalPolicy, Workspace};
    use serde_json::json;

    #[tokio::test(flavor = "multi_thread")]
    async fn exec_declines_writes_without_a_terminal_and_still_finishes() {
        let project = tempfile::tempdir().unwrap();
        std::fs::write(project.path().join("README.md"), "# demo\n").unwrap();
        let workspace = Workspace::new(project.path()).unwrap();
        let mut registry = Registry::new();
        let tools =
            ruza_tools::register(&mut registry, &workspace, ApprovalPolicy::OnRequest).unwrap();
        let model = AgentModel::Scripted {
            turns: vec![
                ScriptedTurn::tool_call("c1", "read_file", json!({"path": "README.md"})),
                ScriptedTurn::tool_call(
                    "c2",
                    "write_file",
                    json!({"path": "out.txt", "content": "x"}),
                ),
                ScriptedTurn::text("I could not write the file."),
            ],
        };
        registry
            .register_agent(
                AgentDefinition::new(crate::local::AGENT_ID, "1", model)
                    .with_tools(tools)
                    .with_max_steps(8),
            )
            .unwrap();
        let data = tempfile::tempdir().unwrap();
        let server = crate::local::LocalServer::start(&data.path().join("ruza.db"), registry)
            .await
            .unwrap();
        let options = ExecOptions {
            prompt: "write out.txt".into(),
            agent: None,
            json: true,
            structured: false,
            thread_id: None,
            context_window: None,
            notices: Vec::new(),
            timeout: None,
            max_cost_micro_usd: None,
            stdin_consumed: false,
        };
        // Test runners have no terminal on stdin, so the write must be declined, not executed.
        if !std::io::stdin().is_terminal() {
            let code = run(server.client.clone(), options).await;
            assert_eq!(code, ExitCode::SUCCESS);
            assert!(!project.path().join("out.txt").exists());
        }
        server.shutdown().await;
    }

    #[test]
    fn the_usage_line_shows_only_what_is_known() {
        let mut total = UsageTotals {
            calls: 1,
            ..Default::default()
        };
        assert_eq!(usage_line(&total), None, "offline models report nothing");
        total.input_tokens = 100;
        total.output_tokens = 3;
        assert_eq!(
            usage_line(&total).unwrap(),
            "usage: 1 model call · 100 in (0 cached) · 3 out"
        );
        total.calls = 2;
        total.cost_usd = Some(0.0125);
        total.unpriced_calls = 1;
        assert_eq!(
            usage_line(&total).unwrap(),
            "usage: 2 model calls · 100 in (0 cached) · 3 out · ~$0.0125+"
        );
        total.cost_usd = Some(0.000_01);
        assert!(usage_line(&total).unwrap().ends_with("· <$0.0001+"));
    }

    #[test]
    fn messages_of_separate_steps_start_on_their_own_line() {
        let mut streamed = HashSet::new();
        let mut newline = true;
        let mut out = Vec::new();
        for (kind, payload) in [
            ("text-delta", json!({"id": "m1", "text": "Looking "})),
            ("text-delta", json!({"id": "m1", "text": "around."})),
            ("text-delta", json!({"id": "m2", "text": "Fixed it."})),
            ("text-end", json!({"id": "m2"})),
        ] {
            render_with_err(
                "run",
                kind,
                &payload,
                &mut streamed,
                &mut newline,
                &mut out,
                &mut Vec::new(),
            );
        }
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "Looking around.\nFixed it.\n"
        );
    }

    #[test]
    fn outcome_unknown_event_renders_exact_resolve_command() {
        let mut streamed = HashSet::new();
        let mut newline = true;
        let mut out = Vec::new();
        let mut err = Vec::new();
        render_with_err(
            "run_abc123",
            "ruza-tool-outcome-unknown",
            &json!({"tool_call_id": "cal_xyz789", "tool_name": "shell"}),
            &mut streamed,
            &mut newline,
            &mut out,
            &mut err,
        );
        assert!(out.is_empty());
        let stderr_text = String::from_utf8(err).unwrap();
        assert!(
            stderr_text.contains("ruza resolve run_abc123 cal_xyz789 --failed"),
            "{stderr_text}"
        );
    }
}

#[cfg(test)]
mod reconciliation_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn script_unknown_guidance_inspects_concrete_calls() {
        let mut err = Vec::new();
        render_with_err(
            "run-js",
            "ruza-tool-outcome-unknown",
            &json!({
                "tool_call_id":"outer-js", "tool_name":"execute_js"
            }),
            &mut HashSet::new(),
            &mut true,
            &mut Vec::new(),
            &mut err,
        );
        let text = String::from_utf8(err).unwrap();
        assert!(text.contains("ruza resolve run-js"), "{text}");
        assert!(!text.contains("outer-js"), "{text}");
        assert!(!text.contains("--failed"), "{text}");
    }
}
