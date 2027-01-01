//! Rendering. Reads [`App`] and draws a frame; never mutates state.

use crate::{
    app::{
        App, Entry, Overlay, PendingApproval, SLASH_COMMANDS, ToolState, UnknownCallPrompt, compact,
    },
    markdown,
};
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Position, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, BorderType, Borders, Clear, Padding, Paragraph},
};
use serde_json::Value;
use unicode_width::UnicodeWidthChar;

const SPINNER: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];
const MAX_COMPOSER_ROWS: usize = 8;
const MAX_POPUP_ROWS: usize = 12;

fn dim() -> Style {
    Style::default().fg(Color::DarkGray)
}

pub fn draw(frame: &mut Frame, app: &App) {
    let area = frame.area();
    let width = area.width.saturating_sub(4).max(4) as usize;
    let (composer_lines, cursor) =
        layout_composer(app.composer.text(), app.composer.cursor(), width);
    let composer_height = composer_lines.len().clamp(1, MAX_COMPOSER_ROWS) as u16 + 2;
    let panel_width = area.width.saturating_sub(6) as usize;
    let prompt_panel = if let Some(pending) = app.approvals.front() {
        Some((
            Color::Magenta,
            " Approval needed ",
            approval_lines(pending, app.approvals.len(), panel_width),
        ))
    } else {
        app.unknown_calls.first().map(|unknown| {
            (
                Color::Yellow,
                " Reconciliation needed ",
                reconcile_lines(unknown, app.unknown_calls.len(), panel_width),
            )
        })
    };
    let panel_height = prompt_panel
        .as_ref()
        .map_or(0, |(_, _, lines)| lines.len() as u16 + 2);
    let matches = app.slash_matches();
    let popup_height =
        if app.approvals.is_empty() && app.declining.is_none() && app.reconciling.is_none() {
            matches.len().min(MAX_POPUP_ROWS) as u16
        } else {
            0
        };
    let [header, body, panel_area, popup, input, footer] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Min(3),
        Constraint::Length(panel_height),
        Constraint::Length(popup_height),
        Constraint::Length(composer_height),
        Constraint::Length(1),
    ])
    .areas(area);

    draw_header(frame, app, header);
    draw_transcript(frame, app, body);
    if let Some((color, title, lines)) = prompt_panel {
        let block = Block::default()
            .borders(Borders::ALL)
            .border_type(BorderType::Rounded)
            .border_style(Style::default().fg(color))
            .padding(Padding::horizontal(1))
            .title(Span::styled(
                title,
                Style::default().fg(color).add_modifier(Modifier::BOLD),
            ));
        frame.render_widget(Paragraph::new(lines).block(block), panel_area);
    }
    if popup_height > 0 {
        let selected = app.popup.min(matches.len() - 1);
        let lines: Vec<Line> = matches
            .iter()
            .enumerate()
            .skip((selected + 1).saturating_sub(MAX_POPUP_ROWS))
            .take(MAX_POPUP_ROWS)
            .map(|(index, (name, help))| {
                let selected = index == selected;
                let style = if selected {
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD)
                } else {
                    Style::default()
                };
                Line::from(vec![
                    Span::styled(format!("  {name:<12} "), style),
                    Span::styled(*help, dim()),
                ])
            })
            .collect();
        frame.render_widget(Paragraph::new(lines), popup);
    }
    draw_composer(frame, app, input, composer_lines, cursor);
    draw_footer(frame, app, footer);

    match &app.overlay {
        Some(Overlay::Help) => draw_help(frame, area),
        Some(Overlay::Sessions { selected }) => draw_sessions(frame, app, area, *selected),
        Some(Overlay::Models { selected, filter }) => {
            draw_models(frame, app, area, *selected, filter)
        }
        None => {}
    }
}

fn draw_header(frame: &mut Frame, app: &App, area: Rect) {
    let mut spans = vec![
        Span::styled(
            " ruza ",
            Style::default()
                .fg(Color::Black)
                .bg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(" "),
        Span::styled(app.label.clone(), dim()),
    ];
    if let Some(target) = &app.target {
        let shown = app
            .target_labels
            .get(&target.id)
            .filter(|label| !app.label.starts_with(label.as_str()))
            .map(|label| format!(" · {label}"))
            .unwrap_or_else(|| format!(" · {}", target.id));
        spans.push(Span::styled(shown, dim()));
    }
    if let Some(thread) = &app.thread {
        spans.push(Span::styled(
            format!(" · {}", thread.title),
            Style::default().fg(Color::Gray),
        ));
    }
    frame.render_widget(Paragraph::new(Line::from(spans)), area);
}

fn draw_transcript(frame: &mut Frame, app: &App, area: Rect) {
    let width = area.width.saturating_sub(1) as usize;
    let mut lines = Vec::new();
    if app.transcript.is_empty() {
        lines.extend(welcome(app));
    }
    for (index, entry) in app.transcript.iter().enumerate() {
        if index > 0 {
            lines.push(Line::default());
        }
        lines.extend(app.cached_entry_lines(index, entry, app.ticks, width));
    }
    let height = area.height as usize;
    let max_scroll = lines.len().saturating_sub(height);
    app.record_max_scroll(max_scroll);
    let scroll = app.scroll.min(max_scroll);
    let start = lines.len().saturating_sub(height + scroll);
    let visible: Vec<Line> = lines.into_iter().skip(start).take(height).collect();
    frame.render_widget(Paragraph::new(visible), area);
}

fn welcome(app: &App) -> Vec<Line<'static>> {
    let mut lines = vec![
        Line::from(Span::styled(
            "Welcome to Ruza.",
            Style::default().add_modifier(Modifier::BOLD),
        )),
        Line::from(Span::styled(
            "Describe a task. File changes and commands ask for approval unless you allow them.",
            dim(),
        )),
    ];
    if let Some(workspace) = &app.workspace {
        lines.push(Line::from(Span::styled(
            format!("Workspace: {workspace}"),
            dim(),
        )));
    }
    lines.push(Line::from(Span::styled(
        "/help for keys and commands · /resume to continue a session",
        dim(),
    )));
    lines
}

pub fn entry_lines(entry: &Entry, ticks: u64, width: usize) -> Vec<Line<'static>> {
    match entry {
        Entry::User(text) => {
            let style = Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD);
            let lines = text
                .split('\n')
                .enumerate()
                .map(|(index, line)| {
                    let prefix = if index == 0 { "› " } else { "  " };
                    Line::from(vec![
                        Span::styled(prefix, style),
                        Span::styled(
                            line.to_owned(),
                            Style::default().add_modifier(Modifier::BOLD),
                        ),
                    ])
                })
                .collect();
            markdown::wrap(lines, width, "  ")
        }
        Entry::Assistant { text, stream_id } => {
            let mut lines = markdown::render(text.trim_end());
            if lines.is_empty() {
                lines.push(Line::default());
            }
            for (index, line) in lines.iter_mut().enumerate() {
                let prefix = if index == 0 {
                    Span::styled("● ", Style::default().fg(Color::White))
                } else {
                    Span::raw("  ")
                };
                line.spans.insert(0, prefix);
            }
            if stream_id.is_some()
                && let Some(last) = lines.last_mut()
            {
                last.spans.push(Span::styled("▍", dim()));
            }
            markdown::wrap(lines, width, "  ")
        }
        Entry::Tool {
            name,
            args,
            output,
            state,
            live,
            preview,
            ..
        } => tool_lines(
            name,
            args,
            output.as_deref(),
            state,
            live,
            &preview.0,
            ticks,
            width,
        ),
        Entry::Notice(text) => markdown::wrap(
            text.split('\n')
                .map(|line| Line::from(Span::styled(format!("  {line}"), dim())))
                .collect(),
            width,
            "  ",
        ),
        Entry::Error(text) => markdown::wrap(
            text.split('\n')
                .enumerate()
                .map(|(index, line)| {
                    let prefix = if index == 0 { "✗ " } else { "  " };
                    Line::from(Span::styled(
                        format!("{prefix}{line}"),
                        Style::default().fg(Color::Red),
                    ))
                })
                .collect(),
            width,
            "  ",
        ),
    }
}

fn subagent_alias(name: &str) -> Option<&str> {
    name.strip_prefix("delegate_")
        .filter(|alias| !alias.is_empty())
}

/// Human label for a tool, e.g. `edit_file` → `Edit`, `delegate_reviewer` → `Subagent reviewer`.
pub fn tool_label(name: &str) -> String {
    if let Some(alias) = subagent_alias(name) {
        return format!("Subagent {alias}");
    }
    match name {
        "read_file" => "Read".into(),
        "list_dir" => "List".into(),
        "find_files" => "Find".into(),
        "search" => "Search".into(),
        "write_file" => "Write".into(),
        "edit_file" | "multi_edit" => "Edit".into(),
        "shell" => "Shell".into(),
        "web_search" => "Search web".into(),
        "web_fetch" => "Fetch web".into(),
        other => other.to_owned(),
    }
}

/// One-line description of a call's arguments.
pub fn tool_summary(name: &str, args: &Value) -> String {
    if subagent_alias(name).is_some() {
        return match args.get("input") {
            Some(input @ Value::String(_)) => compact(input, 120),
            _ => compact(args, 120),
        };
    }
    let field = |key: &str| args[key].as_str().unwrap_or_default().to_owned();
    match name {
        "read_file" => match (args["offset"].as_u64(), args["limit"].as_u64()) {
            (Some(offset), Some(limit)) => format!(
                "{} (lines {offset}–{})",
                field("path"),
                offset + limit.saturating_sub(1)
            ),
            (Some(offset), None) => format!("{} (from line {offset})", field("path")),
            _ => field("path"),
        },
        "list_dir" => args["path"]
            .as_str()
            .filter(|p| !p.is_empty())
            .unwrap_or(".")
            .to_owned(),
        "find_files" => field("pattern"),
        "search" => match args["path"].as_str() {
            Some(path) if !path.is_empty() => format!("\"{}\" in {path}", field("pattern")),
            _ => format!("\"{}\"", field("pattern")),
        },
        "write_file" | "edit_file" => field("path"),
        "multi_edit" => {
            let path = field("path");
            match args["edits"].as_array() {
                Some(edits) if edits.len() > 1 => format!("{path} ({} edits)", edits.len()),
                _ => path,
            }
        }
        "shell" => field("command")
            .lines()
            .next()
            .unwrap_or_default()
            .to_owned(),
        "web_search" => format!("\"{}\"", field("query")),
        "web_fetch" => field("url"),
        _ => compact(args, 120),
    }
}

#[allow(clippy::too_many_arguments)]
fn tool_lines(
    name: &str,
    args: &Value,
    output: Option<&str>,
    state: &ToolState,
    live: &[String],
    cached_preview: &[Line<'static>],
    ticks: u64,
    width: usize,
) -> Vec<Line<'static>> {
    let is_delegate = subagent_alias(name).is_some();
    let (marker, color) = match state {
        ToolState::Running => (
            SPINNER[(ticks % SPINNER.len() as u64) as usize],
            if is_delegate {
                Color::Cyan
            } else {
                Color::Yellow
            },
        ),
        ToolState::WaitingApproval => ("?", Color::Magenta),
        ToolState::Done => (
            "●",
            if is_delegate {
                Color::Cyan
            } else {
                Color::Green
            },
        ),
        ToolState::Failed | ToolState::Unknown => ("●", Color::Red),
        ToolState::Declined | ToolState::Interrupted => ("●", Color::DarkGray),
    };
    let mut lines = vec![Line::from(vec![
        Span::styled(format!("{marker} "), Style::default().fg(color)),
        Span::styled(
            tool_label(name),
            Style::default().add_modifier(Modifier::BOLD),
        ),
        Span::raw(" "),
        Span::styled(tool_summary(name, args), Style::default().fg(Color::Gray)),
    ])];
    let note = match state {
        ToolState::WaitingApproval => Some(("waiting for approval", Color::Magenta)),
        ToolState::Declined => Some(("declined", Color::DarkGray)),
        ToolState::Interrupted => Some(("interrupted", Color::DarkGray)),
        ToolState::Unknown => Some((
            "outcome unknown · verify the effect, then press f / c or run /resolve",
            Color::Red,
        )),
        _ => None,
    };
    let mut body: Vec<Line<'static>> = Vec::new();
    if let Some((text, color)) = note {
        body.push(Line::from(Span::styled(text, Style::default().fg(color))));
    } else if *state == ToolState::Running && !live.is_empty() {
        body.extend(
            live.iter()
                .map(|line| Line::from(Span::styled(line.replace('\t', "  "), dim()))),
        );
    } else if !cached_preview.is_empty() {
        body.extend(cached_preview.iter().cloned());
    } else if let Some(output) = output {
        body.extend(build_output_preview(
            name,
            output,
            *state == ToolState::Failed,
        ));
    }
    for (index, mut line) in body.into_iter().enumerate() {
        line.spans.insert(
            0,
            Span::styled(if index == 0 { "  ⎿ " } else { "    " }, dim()),
        );
        lines.push(line);
    }
    markdown::wrap(lines, width, "    ")
}

/// Builds tab-expanded preview lines once when a tool's durable output arrives.
///
/// Only the visible preview lines allocate tab-expanded strings, avoiding full-buffer copies over
/// large tool outputs during rendering.
pub fn build_output_preview(name: &str, output: &str, failed: bool) -> Vec<Line<'static>> {
    if name == "read_file" && !failed && !output.starts_with("Error:") {
        let mut count = 0usize;
        let mut last_line = "";
        for line in output.lines() {
            last_line = line;
            if line
                .trim_start_matches([' ', '\t'])
                .starts_with(|c: char| c.is_ascii_digit())
            {
                count += 1;
            }
        }
        let more = if last_line.starts_with('…') {
            format!(
                " · {}",
                last_line.trim_start_matches("… ").replace('\t', "  ")
            )
        } else {
            String::new()
        };
        return vec![Line::from(Span::styled(
            format!("{count} lines{more}"),
            dim(),
        ))];
    }
    let is_edit = matches!(name, "edit_file" | "write_file" | "multi_edit");
    let limit = if is_edit {
        14
    } else if subagent_alias(name).is_some() {
        16
    } else {
        5
    };
    let trimmed = output.trim_end();
    let mut lines: Vec<Line<'static>> = Vec::with_capacity(limit + 1);
    let mut total = 0usize;
    for raw in trimmed.split('\n') {
        total += 1;
        if lines.len() < limit {
            let expanded = raw.trim_end_matches('\r').replace('\t', "  ");
            let style = if failed || expanded.starts_with("Error:") {
                Style::default().fg(Color::Red)
            } else if is_edit && expanded.starts_with("@@") {
                Style::default().fg(Color::Cyan)
            } else if is_edit && expanded.starts_with('+') && !expanded.starts_with("+++") {
                Style::default().fg(Color::Green)
            } else if is_edit && expanded.starts_with('-') && !expanded.starts_with("---") {
                Style::default().fg(Color::Red)
            } else {
                dim()
            };
            lines.push(Line::from(Span::styled(expanded, style)));
        }
    }
    if total > limit {
        lines.push(Line::from(Span::styled(
            format!("… +{} lines", total - limit),
            dim(),
        )));
    }
    lines
}

fn edit_diff_preview(old: &str, new: &str, max_lines: usize) -> Vec<Line<'static>> {
    let old_lines: Vec<&str> = old.lines().collect();
    let new_lines: Vec<&str> = new.lines().collect();
    let prefix = old_lines
        .iter()
        .zip(&new_lines)
        .take_while(|(a, b)| a == b)
        .count();
    let suffix = old_lines[prefix..]
        .iter()
        .rev()
        .zip(new_lines[prefix..].iter().rev())
        .take_while(|(a, b)| a == b)
        .count();
    let old_changed = &old_lines[prefix..old_lines.len() - suffix];
    let new_changed = &new_lines[prefix..new_lines.len() - suffix];

    let mut out = Vec::new();
    let context_before_start = prefix.saturating_sub(2);
    if context_before_start > 0 {
        out.push(Line::from(Span::styled(
            format!("@@ line {} @@", prefix + 1),
            Style::default().fg(Color::Cyan),
        )));
    }
    for line in &old_lines[context_before_start..prefix] {
        if out.len() >= max_lines {
            break;
        }
        out.push(Line::from(Span::styled(
            format!("  {}", line.replace('\t', "  ")),
            dim(),
        )));
    }
    let half = max_lines.saturating_sub(out.len()).max(2) / 2;
    let old_take = old_changed.len().min(half.max(1));
    for line in old_changed.iter().take(old_take) {
        out.push(Line::from(Span::styled(
            format!("- {}", line.replace('\t', "  ")),
            Style::default().fg(Color::Red),
        )));
    }
    if old_changed.len() > old_take {
        out.push(Line::from(Span::styled(
            format!("  … -{} more lines", old_changed.len() - old_take),
            dim(),
        )));
    }
    let remaining = max_lines.saturating_sub(out.len()).max(1);
    let new_take = new_changed.len().min(remaining);
    for line in new_changed.iter().take(new_take) {
        out.push(Line::from(Span::styled(
            format!("+ {}", line.replace('\t', "  ")),
            Style::default().fg(Color::Green),
        )));
    }
    if new_changed.len() > new_take {
        out.push(Line::from(Span::styled(
            format!("  … +{} more lines", new_changed.len() - new_take),
            dim(),
        )));
    }
    let after_start = new_lines.len() - suffix;
    for line in new_lines[after_start..]
        .iter()
        .take(2.min(max_lines.saturating_sub(out.len())))
    {
        out.push(Line::from(Span::styled(
            format!("  {}", line.replace('\t', "  ")),
            dim(),
        )));
    }
    out
}

fn call_detail_lines(tool: &str, args: &Value) -> Vec<Line<'static>> {
    if subagent_alias(tool).is_some() {
        return args["input"]
            .as_str()
            .unwrap_or_default()
            .lines()
            .take(8)
            .map(|line| Line::from(Span::styled(line.replace('\t', "  "), dim())))
            .collect();
    }
    match tool {
        "shell" => args["command"]
            .as_str()
            .unwrap_or_default()
            .lines()
            .take(8)
            .map(|line| {
                Line::from(Span::styled(
                    format!("$ {line}"),
                    Style::default().fg(Color::Yellow),
                ))
            })
            .collect(),
        "edit_file" => {
            let old = args["old_string"].as_str().unwrap_or_default();
            let new = args["new_string"].as_str().unwrap_or_default();
            edit_diff_preview(old, new, 12)
        }
        "multi_edit" => {
            let Some(edits) = args["edits"].as_array() else {
                return Vec::new();
            };
            let mut out = Vec::new();
            let budget = 14usize;
            for (index, edit) in edits.iter().enumerate() {
                if out.len() >= budget {
                    out.push(Line::from(Span::styled(
                        format!("… +{} more edits", edits.len() - index),
                        dim(),
                    )));
                    break;
                }
                if edits.len() > 1 {
                    out.push(Line::from(Span::styled(
                        format!("Edit {}/{}:", index + 1, edits.len()),
                        Style::default().fg(Color::Cyan),
                    )));
                }
                let old = edit["old_string"].as_str().unwrap_or_default();
                let new = edit["new_string"].as_str().unwrap_or_default();
                let per_edit = budget.saturating_sub(out.len()).clamp(3, 8);
                out.extend(edit_diff_preview(old, new, per_edit));
            }
            out
        }
        "write_file" => {
            let content = args["content"].as_str().unwrap_or_default();
            let total = content.lines().count();
            let mut preview: Vec<Line<'static>> = content
                .lines()
                .take(8)
                .map(|l| {
                    Line::from(Span::styled(
                        format!("+ {}", l.replace('\t', "  ")),
                        Style::default().fg(Color::Green),
                    ))
                })
                .collect();
            if total > 8 {
                preview.push(Line::from(Span::styled(
                    format!("… {total} lines in total"),
                    dim(),
                )));
            }
            preview
        }
        "web_search" => vec![Line::from(Span::styled(
            format!("Query: {}", args["query"].as_str().unwrap_or_default()),
            Style::default().fg(Color::Cyan),
        ))],
        "web_fetch" => vec![Line::from(Span::styled(
            format!("URL: {}", args["url"].as_str().unwrap_or_default()),
            Style::default().fg(Color::Cyan),
        ))],
        _ => serde_json::to_string_pretty(args)
            .unwrap_or_default()
            .lines()
            .take(8)
            .map(|line| Line::from(Span::styled(line.to_owned(), dim())))
            .collect(),
    }
}

fn approval_lines(pending: &PendingApproval, queued: usize, width: usize) -> Vec<Line<'static>> {
    let mut lines = vec![Line::from(vec![
        Span::styled("Allow ", Style::default().add_modifier(Modifier::BOLD)),
        Span::styled(
            tool_label(&pending.tool),
            Style::default()
                .fg(Color::Magenta)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled(
            format!(" {}?", tool_summary(&pending.tool, &pending.args)),
            Style::default().add_modifier(Modifier::BOLD),
        ),
    ])];
    if let Some(version) = &pending.version {
        lines.push(Line::from(format!(
            "{}@{version} · {}",
            pending.tool, pending.call_id
        )));
    }
    lines.extend(call_detail_lines(&pending.tool, &pending.args));
    lines.push(Line::default());
    let mut options = vec![
        Span::styled(
            "y",
            Style::default()
                .fg(Color::Green)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(" yes   "),
        Span::styled(
            "a",
            Style::default()
                .fg(Color::Green)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(format!(
            " always allow {} this session   ",
            tool_label(&pending.tool)
        )),
        Span::styled(
            "n",
            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
        ),
        Span::raw(" no   "),
        Span::styled(
            "r",
            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
        ),
        Span::raw(" decline with message"),
    ];
    if queued > 1 {
        options.push(Span::styled(
            format!("   ({} more waiting)", queued - 1),
            dim(),
        ));
    }
    lines.push(Line::from(options));
    markdown::wrap(lines, width, "  ")
}

fn reconcile_lines(unknown: &UnknownCallPrompt, queued: usize, width: usize) -> Vec<Line<'static>> {
    let mut lines = vec![Line::from(vec![
        Span::styled(
            "Unconfirmed ",
            Style::default().add_modifier(Modifier::BOLD),
        ),
        Span::styled(
            tool_label(&unknown.tool),
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled(
            format!(" {}", tool_summary(&unknown.tool, &unknown.args)),
            Style::default().add_modifier(Modifier::BOLD),
        ),
    ])];
    lines.push(Line::from(Span::styled(
        format!("Call: {}", unknown.call_id),
        dim(),
    )));
    lines.push(Line::from(Span::styled(
        "This call started before an interruption and is never retried automatically.",
        dim(),
    )));
    if let Some(reason) = &unknown.reason
        && !reason.trim().is_empty()
    {
        lines.push(Line::from(Span::styled(format!("Reason: {reason}"), dim())));
    }
    lines.extend(call_detail_lines(&unknown.tool, &unknown.args));
    lines.push(Line::default());
    let mut options = vec![
        Span::styled(
            "f",
            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
        ),
        Span::raw(" mark failed (safe default)   "),
        Span::styled(
            "c",
            Style::default()
                .fg(Color::Green)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(" mark completed with note/output"),
    ];
    if queued > 1 {
        options.push(Span::styled(
            format!("   ({} more waiting)", queued - 1),
            dim(),
        ));
    }
    lines.push(Line::from(options));
    markdown::wrap(lines, width, "  ")
}

/// Lays out composer text into rows of at most `width` columns and finds the cursor cell.
pub fn layout_composer(text: &str, cursor: usize, width: usize) -> (Vec<String>, (usize, usize)) {
    let width = width.max(4);
    let mut rows = vec![String::new()];
    let mut column = 0;
    let mut at = (0, 0);
    for (index, c) in text.chars().enumerate() {
        if c == '\n' {
            if index == cursor {
                at = (rows.len() - 1, column);
            }
            rows.push(String::new());
            column = 0;
            continue;
        }
        let w = c.width().unwrap_or(0);
        if column + w > width && column > 0 {
            rows.push(String::new());
            column = 0;
        }
        if index == cursor {
            at = (rows.len() - 1, column);
        }
        rows.last_mut().expect("at least one row").push(c);
        column += w;
    }
    if cursor >= text.chars().count() {
        if column >= width {
            rows.push(String::new());
            column = 0;
        }
        at = (rows.len() - 1, column);
    }
    (rows, at)
}

fn draw_composer(
    frame: &mut Frame,
    app: &App,
    area: Rect,
    rows: Vec<String>,
    cursor: (usize, usize),
) {
    let active = app.overlay.is_none()
        && (app.declining.is_some()
            || app.reconciling.is_some()
            || (app.approvals.is_empty()
                && (app.unknown_calls.is_empty() || app.composer.text().starts_with('/'))));
    let border = if app.declining.is_some() {
        Color::Red
    } else if app.reconciling.is_some() {
        Color::Green
    } else if active {
        Color::Gray
    } else {
        Color::DarkGray
    };
    let mut block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(Style::default().fg(border));
    if app.declining.is_some() {
        block = block.title(" What should the agent do instead? ");
    } else if app.reconciling.is_some() {
        block = block.title(" Confirmed output or note (optional) ");
    }
    let inner = block.inner(area);
    let visible = inner.height as usize;
    let skip = (cursor.0 + 1).saturating_sub(visible);
    let lines: Vec<Line> = if app.composer.is_empty() {
        let hint = if app.declining.is_some() {
            "Enter declines with this message · Esc declines without one"
        } else if app.reconciling.is_some() {
            "Enter marks completed (default note if empty) · Esc cancels"
        } else if !app.unknown_calls.is_empty() {
            "Press f to mark failed, c to mark completed, or /resolve"
        } else if app.is_busy() || app.compacting {
            "Type a follow-up; it is sent when the agent finishes"
        } else {
            "Ask Ruza to do anything · / for commands"
        };
        vec![Line::from(vec![
            Span::styled("› ", Style::default().fg(Color::Cyan)),
            Span::styled(hint, dim()),
        ])]
    } else {
        rows.iter()
            .enumerate()
            .skip(skip)
            .map(|(index, row)| {
                let prefix = if index == 0 {
                    Span::styled("› ", Style::default().fg(Color::Cyan))
                } else {
                    Span::raw("  ")
                };
                Line::from(vec![prefix, Span::raw(row.clone())])
            })
            .collect()
    };
    frame.render_widget(Paragraph::new(lines).block(block), area);
    if active {
        let x = inner.x + 2 + cursor.1 as u16;
        let y = inner.y + (cursor.0 - skip) as u16;
        frame.set_cursor_position(Position::new(x.min(inner.right().saturating_sub(1)), y));
    }
}

fn draw_footer(frame: &mut Frame, app: &App, area: Rect) {
    let mut left = Vec::new();
    if (app.is_busy() && app.approvals.is_empty() && app.unknown_calls.is_empty()) || app.compacting
    {
        left.push(Span::styled(
            format!("{} ", SPINNER[(app.ticks % SPINNER.len() as u64) as usize]),
            Style::default().fg(Color::Yellow),
        ));
        left.push(Span::raw(capitalize(&app.status)));
        left.push(Span::styled(
            format!(" ({}s · esc to interrupt)", app.elapsed_secs()),
            dim(),
        ));
    } else {
        left.push(Span::styled(app.status.clone(), dim()));
    }
    let mut right = Vec::new();
    if app.usage.input + app.usage.output > 0 {
        right.push(Span::styled(
            format!(
                "{} in · {} out  ",
                tokens(app.usage.input),
                tokens(app.usage.output)
            ),
            dim(),
        ));
    }
    right.push(Span::styled("/help ", dim()));
    if !app.queued.is_empty() {
        right.insert(
            0,
            Span::styled(
                format!("{} queued  ", app.queued.len()),
                Style::default().fg(Color::Yellow),
            ),
        );
    }
    let right_width: usize = right.iter().map(|span| span.content.chars().count()).sum();
    let [left_area, right_area] =
        Layout::horizontal([Constraint::Min(1), Constraint::Length(right_width as u16)])
            .areas(area);
    frame.render_widget(Paragraph::new(Line::from(left)), left_area);
    frame.render_widget(Paragraph::new(Line::from(right)), right_area);
}

fn capitalize(text: &str) -> String {
    let mut chars = text.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

fn tokens(count: u64) -> String {
    if count >= 1000 {
        format!("{:.1}k", count as f64 / 1000.0)
    } else {
        count.to_string()
    }
}

fn centered(area: Rect, width: u16, height: u16) -> Rect {
    let width = width.min(area.width.saturating_sub(2));
    let height = height.min(area.height.saturating_sub(2));
    Rect::new(
        area.x + (area.width - width) / 2,
        area.y + (area.height - height) / 2,
        width,
        height,
    )
}

fn draw_help(frame: &mut Frame, area: Rect) {
    let key = |k: &str, text: &str| {
        Line::from(vec![
            Span::styled(format!("  {k:<18}"), Style::default().fg(Color::Cyan)),
            Span::raw(text.to_owned()),
        ])
    };
    let mut lines = vec![
        Line::from(Span::styled(
            "Keys",
            Style::default().add_modifier(Modifier::BOLD),
        )),
        key("Enter / Tab", "send, or autocomplete /command"),
        key("Shift+Enter, ^J", "new line (or end a line with \\)"),
        key("↑ / ↓", "prompt history"),
        key("Alt+←/→, ^K", "jump by word / kill to end of line"),
        key(
            "Esc / Ctrl+C",
            "interrupt, clear prompt, or ^C twice to exit",
        ),
        key(
            "PgUp / PgDn",
            "scroll the transcript (Shift+↑/↓ for small steps)",
        ),
        key(
            "y / a / n / r",
            "approve / always this session / decline / decline with message",
        ),
        key(
            "f / c",
            "mark interrupted call failed / completed with note",
        ),
        Line::default(),
        Line::from(Span::styled(
            "Commands",
            Style::default().add_modifier(Modifier::BOLD),
        )),
    ];
    lines.extend(
        SLASH_COMMANDS
            .iter()
            .map(|command| key(command.name, command.help)),
    );
    lines.push(Line::default());
    lines.push(Line::from(Span::styled("  Esc to close", dim())));
    let rect = centered(area, 80, lines.len() as u16 + 2);
    frame.render_widget(Clear, rect);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .title(" Help ");
    frame.render_widget(Paragraph::new(lines).block(block), rect);
}

fn draw_sessions(frame: &mut Frame, app: &App, area: Rect, selected: usize) {
    let rect = centered(area, 72, (app.threads.len() as u16 + 4).clamp(6, 20));
    frame.render_widget(Clear, rect);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .title(" Resume a session ")
        .title_bottom(Line::from(Span::styled(" Enter open · Esc close ", dim())));
    let inner_height = rect.height.saturating_sub(2) as usize;
    let lines: Vec<Line> = if app.threads.is_empty() {
        let text = if app.sessions_loaded {
            "  No sessions yet."
        } else {
            "  Loading…"
        };
        vec![Line::from(Span::styled(text, dim()))]
    } else {
        let start = selected.saturating_sub(inner_height.saturating_sub(1));
        app.threads
            .iter()
            .enumerate()
            .skip(start)
            .take(inner_height)
            .map(|(index, thread)| {
                let current = app.thread.as_ref().is_some_and(|t| t.id == thread.id);
                let style = if index == selected {
                    Style::default().fg(Color::Black).bg(Color::Cyan)
                } else {
                    Style::default()
                };
                Line::from(Span::styled(
                    format!(" {} {}", if current { "●" } else { " " }, thread.title),
                    style,
                ))
            })
            .collect()
    };
    frame.render_widget(Paragraph::new(lines).block(block), rect);
}

fn draw_models(frame: &mut Frame, app: &App, area: Rect, selected: usize, filter: &str) {
    let items = app.filtered_targets(filter);
    let rect = centered(area, 80, (items.len() as u16 + 5).clamp(7, 22));
    frame.render_widget(Clear, rect);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .title(" Select model / agent ")
        .title_bottom(Line::from(Span::styled(
            " Type to filter · ↑/↓ move · Enter select · Esc close ",
            dim(),
        )));
    let inner_height = rect.height.saturating_sub(2) as usize;
    let list_height = inner_height.saturating_sub(1).max(1);
    let mut lines = Vec::with_capacity(inner_height);
    let filter_line = if filter.is_empty() {
        Line::from(vec![
            Span::styled(" Filter: ", Style::default().fg(Color::Cyan)),
            Span::styled(format!("({} available)", items.len()), dim()),
        ])
    } else {
        Line::from(vec![
            Span::styled(" Filter: ", Style::default().fg(Color::Cyan)),
            Span::raw(filter.to_owned()),
            Span::styled(format!("  ({})", items.len()), dim()),
        ])
    };
    lines.push(filter_line);

    if items.is_empty() {
        lines.push(Line::from(Span::styled("  No matching models.", dim())));
    } else {
        let clamped = selected.min(items.len() - 1);
        let start = clamped.saturating_sub(list_height.saturating_sub(1));
        for (index, target) in items.iter().enumerate().skip(start).take(list_height) {
            let current = app.target.as_ref() == Some(*target);
            let marker = if current { "●" } else { " " };
            let primary = app.target_display(target);
            let suffix = if primary == target.id {
                format!("  ({})", target.kind)
            } else {
                format!("  ({})", target.id)
            };
            if index == clamped {
                let style = Style::default().fg(Color::Black).bg(Color::Cyan);
                lines.push(Line::from(Span::styled(
                    format!(" {marker} {primary}{suffix}"),
                    style,
                )));
            } else {
                lines.push(Line::from(vec![
                    Span::raw(format!(" {marker} {primary}")),
                    Span::styled(suffix, dim()),
                ]));
            }
        }
    }
    frame.render_widget(Paragraph::new(lines).block(block), rect);
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn plain_lines(lines: &[Line<'_>]) -> String {
        lines
            .iter()
            .map(|line| {
                line.spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn composer_layout_wraps_and_tracks_the_cursor_including_wide_cjk() {
        let (rows, cursor) = layout_composer("abcdef\nxy", 3, 4);
        assert_eq!(rows, vec!["abcd", "ef", "xy"]);
        assert_eq!(cursor, (0, 3));
        let (_, wrapped_ascii) = layout_composer("abcdef\nxy", 4, 4);
        assert_eq!(wrapped_ascii, (1, 0));
        let (_, end) = layout_composer("abcdef\nxy", 9, 4);
        assert_eq!(end, (2, 2));

        // 'a' (1 col) + '你' (2 cols) = 3 cols; '好' (2 cols) wraps to row 1 col 0 when width = 4.
        let (cjk_rows, cjk_cursor) = layout_composer("a你好", 2, 4);
        assert_eq!(cjk_rows, vec!["a你", "好"]);
        assert_eq!(cjk_cursor, (1, 0));
    }

    #[test]
    fn tool_summaries_and_labels_cover_subagents_multi_edit_and_web_search() {
        assert_eq!(
            tool_summary("shell", &json!({"command": "cargo test\necho"})),
            "cargo test"
        );
        assert_eq!(
            tool_summary(
                "read_file",
                &json!({"path": "a.rs", "offset": 10, "limit": 5})
            ),
            "a.rs (lines 10–14)"
        );
        assert_eq!(
            tool_summary("search", &json!({"pattern": "fn", "path": "src"})),
            "\"fn\" in src"
        );
        assert_eq!(tool_label("edit_file"), "Edit");
        assert_eq!(tool_label("multi_edit"), "Edit");
        assert_eq!(
            tool_summary(
                "multi_edit",
                &json!({"path": "src/lib.rs", "edits": [{}, {}]})
            ),
            "src/lib.rs (2 edits)"
        );
        assert_eq!(tool_label("web_search"), "Search web");
        assert_eq!(
            tool_summary("web_search", &json!({"query": "axum websocket"})),
            "\"axum websocket\""
        );
        assert_eq!(tool_label("delegate_reviewer"), "Subagent reviewer");
        assert_eq!(
            tool_summary(
                "delegate_reviewer",
                &json!({"input": "inspect src/auth.rs\nand report edge cases"})
            ),
            "inspect src/auth.rs and report edge cases"
        );
        let subagent_output = (1..=20)
            .map(|i| format!("finding {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let preview = build_output_preview("delegate_reviewer", &subagent_output, false);
        assert_eq!(preview.len(), 17);
        assert!(plain_lines(&preview).contains("finding 16"));
        assert!(plain_lines(&preview).contains("… +4 lines"));
    }

    #[test]
    fn approval_and_reconcile_panels_show_actual_diff_context_and_hints() {
        let header: String = (1..=10).map(|i| format!("line {i}\n")).collect();
        let old = format!("{header}before_call();\ntrailer();\n");
        let new = format!("{header}after_call();\ntrailer();\n");
        let pending = PendingApproval {
            version: Some("1".into()),
            run_id: "run-1".into(),
            call_id: "c1".into(),
            tool: "edit_file".into(),
            args: json!({"path": "src/main.rs", "old_string": old, "new_string": new}),
        };
        let rendered = plain_lines(&approval_lines(&pending, 1, 100));
        assert!(rendered.contains("- before_call();"), "{rendered}");
        assert!(rendered.contains("+ after_call();"), "{rendered}");
        assert!(rendered.contains("decline with message"), "{rendered}");
        assert!(rendered.contains("edit_file@1 · c1"), "{rendered}");

        let unknown = UnknownCallPrompt {
            run_id: "run-1".into(),
            call_id: "c2".into(),
            tool: "shell".into(),
            args: json!({"command": "deploy.sh"}),
            reason: Some("connection dropped".into()),
        };
        let rec = plain_lines(&reconcile_lines(&unknown, 1, 100));
        assert!(rec.contains("mark failed (safe default)"), "{rec}");
        assert!(rec.contains("mark completed with note/output"), "{rec}");
        assert!(rec.contains("Call: c2"), "{rec}");
    }
}
