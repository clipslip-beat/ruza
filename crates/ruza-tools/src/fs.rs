//! File reading, listing, search and editing.
//!
//! Every function returns `Ok(text)` for expected failures (missing file, no match, path outside
//! the workspace) so the model can react to them. The runtime treats a tool `Err` as an unknown
//! external outcome, which would stop the run for manual reconciliation.

use crate::{checkpoints::Checkpoints, workspace::Workspace};
use ignore::WalkBuilder;
use regex::RegexBuilder;
use schemars::JsonSchema;
use serde::Deserialize;
use std::{fmt::Write as _, io::Read as _, path::Path, time::Duration};

/// Lines returned by one `read_file` call when no limit is given.
pub const DEFAULT_READ_LINES: usize = 2000;
/// Maximum number of lines a single `read_file` call will return.
pub const MAX_READ_LINES: usize = 5000;
const MAX_LINE_CHARS: usize = 2000;
const MAX_LIST_ENTRIES: usize = 500;
const MAX_FIND_RESULTS: usize = 500;
const MAX_SEARCH_MATCHES: usize = 200;
const MAX_CONTEXT_LINES: usize = 10;
const MAX_REPORTED_MATCH_LINES: usize = 10;
/// Lines of an `old_string` used to find what it was meant to match.
const MAX_COMPARED_LINES: usize = 50;
/// Files larger than this are never loaded into memory by the tools.
pub const MAX_FILE_BYTES: u64 = 10 * 1024 * 1024;

/// One text replacement within a [`multi_edit`] call.
#[derive(Clone, Debug, Deserialize, JsonSchema)]
#[schemars(description = "")]
pub struct FileEdit {
    /// Must be unique unless `replace_all` is set.
    pub old_string: String,
    /// Replacement text.
    #[schemars(description = "")]
    pub new_string: String,
    /// Replace every occurrence instead of requiring a unique match.
    #[schemars(description = "")]
    #[serde(default)]
    pub replace_all: bool,
}

pub fn read_file(
    workspace: &Workspace,
    path: &str,
    offset: Option<usize>,
    limit: Option<usize>,
) -> String {
    let resolved = match workspace.resolve(path) {
        Ok(resolved) => resolved,
        Err(error) => return format!("Error: {error}"),
    };
    let text = match load_text(workspace, &resolved) {
        Ok(text) => text,
        Err(error) => return format!("Error: {error}"),
    };
    let start = offset.unwrap_or(1).max(1);
    let limit = limit.unwrap_or(DEFAULT_READ_LINES).clamp(1, MAX_READ_LINES);
    let total = text.lines().count();
    if total == 0 {
        return format!("{} is empty.", workspace.display(&resolved));
    }
    if start > total {
        return format!(
            "Error: offset {start} is past the end of {} ({total} lines).",
            workspace.display(&resolved)
        );
    }
    let mut out = String::new();
    for (index, line) in text.lines().enumerate().skip(start - 1).take(limit) {
        let line = truncate_chars(line, MAX_LINE_CHARS);
        let _ = writeln!(out, "{:>6}\t{line}", index + 1);
    }
    let end = (start - 1 + limit).min(total);
    if end < total {
        let _ = writeln!(
            out,
            "… {} more lines; continue with offset {}.",
            total - end,
            end + 1
        );
    }
    out
}

pub fn list_dir(workspace: &Workspace, path: Option<&str>) -> String {
    let resolved = match workspace.resolve(path.unwrap_or(".")) {
        Ok(resolved) => resolved,
        Err(error) => return format!("Error: {error}"),
    };
    let entries = match std::fs::read_dir(&resolved) {
        Ok(entries) => entries,
        Err(error) => {
            return format!(
                "Error: cannot list {}: {error}",
                workspace.display(&resolved)
            );
        }
    };
    let mut names: Vec<String> = entries
        .filter_map(Result::ok)
        .filter(|entry| entry.file_name() != ".git")
        .map(|entry| {
            let mut name = entry.file_name().to_string_lossy().into_owned();
            if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                name.push('/');
            }
            name
        })
        .collect();
    names.sort();
    if names.is_empty() {
        return format!("{} is empty.", workspace.display(&resolved));
    }
    let total = names.len();
    let mut out = names
        .into_iter()
        .take(MAX_LIST_ENTRIES)
        .collect::<Vec<_>>()
        .join("\n");
    if total > MAX_LIST_ENTRIES {
        let _ = write!(out, "\n… {} more entries", total - MAX_LIST_ENTRIES);
    }
    out
}

fn is_git_internal_path(workspace: &Workspace, path: &Path) -> bool {
    path.strip_prefix(workspace.root())
        .unwrap_or(path)
        .components()
        .any(|comp| comp.as_os_str() == ".git")
}

/// Finds files by glob pattern (for example `**/*.rs`), honoring `.gitignore` while keeping
/// dotfiles such as `.github/workflows` visible.
pub fn find_files(workspace: &Workspace, pattern: &str, path: Option<&str>) -> String {
    let base = match workspace.resolve(path.unwrap_or(".")) {
        Ok(base) => base,
        Err(error) => return format!("Error: {error}"),
    };
    if is_git_internal_path(workspace, &base) {
        return format!("No files match {pattern}.");
    }
    let override_root = if base.is_file() {
        base.parent().unwrap_or(workspace.root())
    } else {
        base.as_path()
    };
    let glob = match ignore::overrides::OverrideBuilder::new(override_root)
        .add(pattern)
        .and_then(|builder| builder.build())
    {
        Ok(glob) => glob,
        Err(error) => return format!("Error: invalid glob {pattern}: {error}"),
    };
    let single_check = glob.clone();
    let mut walker = WalkBuilder::new(&base);
    walker
        .hidden(false)
        .filter_entry(|entry| entry.depth() == 0 || entry.file_name() != ".git")
        .overrides(glob);

    let mut found = Vec::new();
    for entry in walker.build().flatten() {
        if !entry.file_type().is_some_and(|kind| kind.is_file()) {
            continue;
        }
        if entry.depth() == 0 && single_check.matched(entry.path(), false).is_ignore() {
            continue;
        }
        found.push(workspace.display(entry.path()));
    }
    if found.is_empty() {
        return format!("No files match {pattern}.");
    }
    found.sort();
    let truncated = found.len() > MAX_FIND_RESULTS;
    found.truncate(MAX_FIND_RESULTS);
    let mut out = found.join("\n");
    if truncated {
        let _ = write!(
            out,
            "\n… results truncated at {MAX_FIND_RESULTS} files; narrow the pattern"
        );
    }
    out
}

/// Searches file contents with a regular expression, honoring `.gitignore`.
pub fn search(
    workspace: &Workspace,
    pattern: &str,
    path: Option<&str>,
    glob: Option<&str>,
    case_insensitive: bool,
) -> String {
    search_with_options(workspace, pattern, path, glob, case_insensitive, false, 0)
}

/// Searches file contents with optional literal matching and surrounding context lines (`0..=10`).
pub fn search_with_options(
    workspace: &Workspace,
    pattern: &str,
    path: Option<&str>,
    glob: Option<&str>,
    case_insensitive: bool,
    literal: bool,
    context_lines: usize,
) -> String {
    let base = match workspace.resolve(path.unwrap_or(".")) {
        Ok(base) => base,
        Err(error) => return format!("Error: {error}"),
    };
    if pattern.is_empty() {
        return "Error: pattern must not be empty.".into();
    }
    let compiled_pattern = if literal {
        regex::escape(pattern)
    } else {
        pattern.to_owned()
    };
    let regex = match RegexBuilder::new(&compiled_pattern)
        .case_insensitive(case_insensitive)
        .size_limit(1 << 20)
        .build()
    {
        Ok(regex) => regex,
        Err(error) => return format!("Error: invalid regular expression: {error}"),
    };
    if is_git_internal_path(workspace, &base) {
        return format!("No matches for {pattern}.");
    }
    let override_root = if base.is_file() {
        base.parent().unwrap_or(workspace.root())
    } else {
        base.as_path()
    };
    let mut walker = WalkBuilder::new(&base);
    walker
        .hidden(false)
        .filter_entry(|entry| entry.depth() == 0 || entry.file_name() != ".git")
        .sort_by_file_name(Ord::cmp);

    let mut single_file_override = None;
    if let Some(glob) = glob {
        match ignore::overrides::OverrideBuilder::new(override_root)
            .add(glob)
            .and_then(|builder| builder.build())
        {
            Ok(overrides) => {
                single_file_override = Some(overrides.clone());
                walker.overrides(overrides);
            }
            Err(error) => return format!("Error: invalid glob {glob}: {error}"),
        }
    }

    let ctx = context_lines.min(MAX_CONTEXT_LINES);
    let mut out = String::new();
    let mut matches = 0usize;
    let mut files = 0usize;
    let mut truncated = false;

    for entry in walker.build().flatten() {
        if !entry.file_type().is_some_and(|kind| kind.is_file()) {
            continue;
        }
        if entry.depth() == 0
            && let Some(ref overrides) = single_file_override
            && overrides.matched(entry.path(), false).is_ignore()
        {
            continue;
        }
        let Ok(text) = load_text(workspace, entry.path()) else {
            continue;
        };
        let before = matches;
        let heading = out.len();
        if ctx == 0 {
            for (index, line) in text.lines().enumerate() {
                if regex.is_match(line) {
                    if matches == MAX_SEARCH_MATCHES {
                        truncated = true;
                        break;
                    }
                    matches += 1;
                    let _ = writeln!(
                        out,
                        "{}: {}",
                        index + 1,
                        truncate_chars(line.trim_end(), 300)
                    );
                }
            }
        } else {
            let lines: Vec<&str> = text.lines().collect();
            let mut file_matches = Vec::new();
            for (index, line) in lines.iter().enumerate() {
                if regex.is_match(line) {
                    if matches == MAX_SEARCH_MATCHES {
                        truncated = true;
                        break;
                    }
                    matches += 1;
                    file_matches.push(index);
                }
            }
            if !file_matches.is_empty() {
                let mut ranges: Vec<(usize, usize)> = Vec::new();
                for &m in &file_matches {
                    let start = m.saturating_sub(ctx);
                    let end = (m + ctx).min(lines.len() - 1);
                    if let Some(last) = ranges.last_mut()
                        && start <= last.1 + 1
                    {
                        last.1 = last.1.max(end);
                    } else {
                        ranges.push((start, end));
                    }
                }
                let mut mp = 0usize;
                for (start, end) in ranges {
                    if out.len() > heading {
                        out.push_str("--\n");
                    }
                    for (idx, line) in lines.iter().enumerate().take(end + 1).skip(start) {
                        while mp < file_matches.len() && file_matches[mp] < idx {
                            mp += 1;
                        }
                        let is_match = mp < file_matches.len() && file_matches[mp] == idx;
                        let sep = if is_match { ':' } else { '-' };
                        let _ = writeln!(
                            out,
                            "{}{sep} {}",
                            idx + 1,
                            truncate_chars(line.trim_end(), 300)
                        );
                    }
                }
            }
        }
        // The path once per file, not on each line: a model reads and pays for all of it.
        if matches > before {
            files += 1;
            out.insert_str(heading, &format!("{}\n", workspace.display(entry.path())));
        }
        if truncated {
            break;
        }
    }

    // Models count badly, so say how many there are, and do it first: the end can be cut off.
    match (matches, files) {
        (0, _) => format!("No matches for {pattern}."),
        _ if truncated => format!(
            "More than {MAX_SEARCH_MATCHES} matching lines; narrow the search. The first {MAX_SEARCH_MATCHES}:\n{out}"
        ),
        (1, _) => out,
        (_, 1) => format!("{matches} matching lines:\n{out}"),
        _ => format!("{matches} matching lines in {files} files:\n{out}"),
    }
}

pub fn write_file(workspace: &Workspace, path: &str, content: &str) -> String {
    write_file_with_checkpoint(workspace, path, content, None)
}

pub(crate) fn write_file_with_checkpoint(
    workspace: &Workspace,
    path: &str,
    content: &str,
    checkpoint_ctx: Option<(&Checkpoints, &str)>,
) -> String {
    if content.len() as u64 > MAX_FILE_BYTES {
        return format!(
            "Error: content is larger than {} MiB.",
            MAX_FILE_BYTES / 1024 / 1024
        );
    }
    let resolved = match workspace.resolve(path) {
        Ok(resolved) => resolved,
        Err(error) => return format!("Error: {error}"),
    };
    if resolved == workspace.root() {
        return format!("Error: {} is a directory", workspace.display(&resolved));
    }
    let (existed, previous) = match workspace.open_existing(&resolved) {
        Ok(mut file) => {
            if file.metadata().is_ok_and(|metadata| metadata.is_dir()) {
                return format!("Error: {} is a directory", workspace.display(&resolved));
            }
            let previous = load_text_from_file(&mut file, &resolved).ok();
            (true, previous)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (false, None),
        Err(error) => {
            return format!(
                "Error: cannot open {}: {error}",
                workspace.display(&resolved)
            );
        }
    };
    let staged = match checkpoint_ctx {
        Some((checkpoints, run_id)) => match checkpoints.stage(run_id, workspace, &resolved) {
            Ok(staged) => staged,
            Err(error) => {
                return format!(
                    "Error: cannot stage checkpoint for {}: {error}",
                    workspace.display(&resolved)
                );
            }
        },
        None => None,
    };
    let mut file = match workspace.open_for_write(&resolved) {
        Ok(file) => file,
        Err(error) => {
            return format!(
                "Error: cannot write {}: {error}",
                workspace.display(&resolved)
            );
        }
    };
    if let Err(error) = std::io::Write::write_all(&mut file, content.as_bytes()) {
        return format!(
            "Error: cannot write {}: {error}",
            workspace.display(&resolved)
        );
    }
    if let Some(staged) = staged
        && let Err(error) = staged.commit()
    {
        return format!(
            "Error: cannot commit checkpoint for {}: {error}",
            workspace.display(&resolved)
        );
    }
    let name = workspace.display(&resolved);
    let line_count = content.lines().count();
    match (existed, previous) {
        (_, Some(old)) => format!(
            "Updated {name} ({line_count} lines).\n{}",
            diff(&name, &old, content)
        ),
        (true, None) => format!(
            "Updated {name} ({line_count} lines). (diff omitted: previous file was binary or larger than {} MiB)",
            MAX_FILE_BYTES / 1024 / 1024
        ),
        (false, None) => format!("Created {name} ({line_count} lines)."),
    }
}

pub fn edit_file(
    workspace: &Workspace,
    path: &str,
    old_string: &str,
    new_string: &str,
    replace_all: bool,
) -> String {
    edit_file_with_checkpoint(workspace, path, old_string, new_string, replace_all, None)
}

pub(crate) fn edit_file_with_checkpoint(
    workspace: &Workspace,
    path: &str,
    old_string: &str,
    new_string: &str,
    replace_all: bool,
    checkpoint_ctx: Option<(&Checkpoints, &str)>,
) -> String {
    let resolved = match workspace.resolve(path) {
        Ok(resolved) => resolved,
        Err(error) => return format!("Error: {error}"),
    };
    if resolved == workspace.root() {
        return format!("Error: {} is a directory", workspace.display(&resolved));
    }
    let name = workspace.display(&resolved);
    let original = match workspace.open_existing(&resolved) {
        Ok(mut file) => match load_utf8_text_from_file(&mut file, &resolved) {
            Ok(text) => text,
            Err(error) => return format!("Error: {error}"),
        },
        Err(error) => {
            return format!(
                "Error: cannot read {}: {error}",
                workspace.display(&resolved)
            );
        }
    };
    let (updated, replaced) =
        match apply_single_edit(&original, old_string, new_string, replace_all, &name) {
            Ok(outcome) => outcome,
            Err(reason) => return format!("Error: {reason}"),
        };

    let staged = match checkpoint_ctx {
        Some((checkpoints, run_id)) => match checkpoints.stage(run_id, workspace, &resolved) {
            Ok(staged) => staged,
            Err(error) => return format!("Error: cannot stage checkpoint for {name}: {error}"),
        },
        None => None,
    };
    let mut file = match workspace.open_for_write(&resolved) {
        Ok(file) => file,
        Err(error) => return format!("Error: cannot write {name}: {error}"),
    };
    if let Err(error) = std::io::Write::write_all(&mut file, updated.as_bytes()) {
        return format!("Error: cannot write {name}: {error}");
    }
    if let Some(staged) = staged
        && let Err(error) = staged.commit()
    {
        return format!("Error: cannot commit checkpoint for {name}: {error}");
    }
    format!(
        "Edited {name} ({replaced} replacement{}).\n{}",
        if replaced == 1 { "" } else { "s" },
        diff(&name, &original, &updated)
    )
}

/// Applies a sequence of replacements to `path` atomically in memory and writes the file once.
pub fn multi_edit(workspace: &Workspace, path: &str, edits: &[FileEdit]) -> String {
    multi_edit_with_checkpoint(workspace, path, edits, None)
}

pub(crate) fn multi_edit_with_checkpoint(
    workspace: &Workspace,
    path: &str,
    edits: &[FileEdit],
    checkpoint_ctx: Option<(&Checkpoints, &str)>,
) -> String {
    if edits.is_empty() {
        return "Error: edits must not be empty.".into();
    }
    let resolved = match workspace.resolve(path) {
        Ok(resolved) => resolved,
        Err(error) => return format!("Error: {error}"),
    };
    if resolved == workspace.root() {
        return format!("Error: {} is a directory", workspace.display(&resolved));
    }
    let name = workspace.display(&resolved);
    let original = match workspace.open_existing(&resolved) {
        Ok(mut file) => match load_utf8_text_from_file(&mut file, &resolved) {
            Ok(text) => text,
            Err(error) => return format!("Error: {error}"),
        },
        Err(error) => {
            return format!(
                "Error: cannot read {}: {error}",
                workspace.display(&resolved)
            );
        }
    };

    let mut current = original.clone();
    let mut total_replacements = 0usize;
    for (index, edit) in edits.iter().enumerate() {
        match apply_single_edit(
            &current,
            &edit.old_string,
            &edit.new_string,
            edit.replace_all,
            &name,
        ) {
            Ok((next, count)) => {
                current = next;
                total_replacements += count;
            }
            Err(reason) => {
                return format!("Error: edit {} (index {index}) failed: {reason}", index + 1);
            }
        }
    }

    let staged = match checkpoint_ctx {
        Some((checkpoints, run_id)) => match checkpoints.stage(run_id, workspace, &resolved) {
            Ok(staged) => staged,
            Err(error) => return format!("Error: cannot stage checkpoint for {name}: {error}"),
        },
        None => None,
    };
    let mut file = match workspace.open_for_write(&resolved) {
        Ok(file) => file,
        Err(error) => return format!("Error: cannot write {name}: {error}"),
    };
    if let Err(error) = std::io::Write::write_all(&mut file, current.as_bytes()) {
        return format!("Error: cannot write {name}: {error}");
    }
    if let Some(staged) = staged
        && let Err(error) = staged.commit()
    {
        return format!("Error: cannot commit checkpoint for {name}: {error}");
    }
    format!(
        "Edited {name} ({} edit{}, {total_replacements} replacement{}).\n{}",
        edits.len(),
        if edits.len() == 1 { "" } else { "s" },
        if total_replacements == 1 { "" } else { "s" },
        diff(&name, &original, &current)
    )
}

fn has_bare_lf(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes
        .iter()
        .enumerate()
        .any(|(i, &b)| b == b'\n' && (i == 0 || bytes[i - 1] != b'\r'))
}

fn apply_single_edit(
    content: &str,
    old_string: &str,
    new_string: &str,
    replace_all: bool,
    name: &str,
) -> Result<(String, usize), String> {
    if old_string.is_empty() {
        return Err("old_string must not be empty; use write_file to create files.".into());
    }
    let file_uses_crlf = content.contains("\r\n") && !has_bare_lf(content);
    if file_uses_crlf {
        let lf_content = content.replace("\r\n", "\n");
        let lf_old = old_string.replace("\r\n", "\n");
        let lf_new = new_string.replace("\r\n", "\n");
        if lf_old == lf_new {
            return Err("old_string and new_string are identical.".into());
        }
        let count = lf_content.matches(&lf_old).count();
        let lf_updated = match (count, replace_all) {
            (0, _) => return Err(not_found_message(name, &lf_content, &lf_old)),
            (1, _) | (_, true) => lf_content.replace(&lf_old, &lf_new),
            (n, false) => return Err(ambiguous_match_message(name, &lf_content, &lf_old, n)),
        };
        let crlf_updated = lf_updated.replace('\n', "\r\n");
        if crlf_updated.len() as u64 > MAX_FILE_BYTES {
            return Err(format!(
                "resulting file exceeds maximum size of {} MiB.",
                MAX_FILE_BYTES / 1024 / 1024
            ));
        }
        let replaced = if replace_all { count } else { 1 };
        return Ok((crlf_updated, replaced));
    }

    if old_string == new_string {
        return Err("old_string and new_string are identical.".into());
    }
    let direct_count = content.matches(old_string).count();
    if direct_count == 0 && content.contains("\r\n") && !old_string.contains("\r\n") {
        let crlf_old = old_string.replace('\n', "\r\n");
        let crlf_new = new_string.replace("\r\n", "\n").replace('\n', "\r\n");
        if crlf_old == crlf_new {
            return Err("old_string and new_string are identical.".into());
        }
        let crlf_count = content.matches(&crlf_old).count();
        if crlf_count > 0 {
            if crlf_count > 1 && !replace_all {
                return Err(ambiguous_match_message(
                    name, content, &crlf_old, crlf_count,
                ));
            }
            let updated = content.replace(&crlf_old, &crlf_new);
            if updated.len() as u64 > MAX_FILE_BYTES {
                return Err(format!(
                    "resulting file exceeds maximum size of {} MiB.",
                    MAX_FILE_BYTES / 1024 / 1024
                ));
            }
            let replaced = if replace_all { crlf_count } else { 1 };
            return Ok((updated, replaced));
        }
    }

    let updated = match (direct_count, replace_all) {
        (0, _) => return Err(not_found_message(name, content, old_string)),
        (1, _) | (_, true) => content.replace(old_string, new_string),
        (n, false) => return Err(ambiguous_match_message(name, content, old_string, n)),
    };
    if updated.len() as u64 > MAX_FILE_BYTES {
        return Err(format!(
            "resulting file exceeds maximum size of {} MiB.",
            MAX_FILE_BYTES / 1024 / 1024
        ));
    }
    let replaced = if replace_all { direct_count } else { 1 };
    Ok((updated, replaced))
}

fn not_found_message(name: &str, content: &str, old_string: &str) -> String {
    let lf_content = if content.contains("\r\n") {
        std::borrow::Cow::Owned(content.replace("\r\n", "\n"))
    } else {
        std::borrow::Cow::Borrowed(content)
    };
    let lf_old = if old_string.contains("\r\n") {
        std::borrow::Cow::Owned(old_string.replace("\r\n", "\n"))
    } else {
        std::borrow::Cow::Borrowed(old_string)
    };

    if has_read_file_prefix_artifact(&lf_content, &lf_old) {
        return format!(
            "old_string was not found in {name}. Hint: old_string appears to include read_file's line-number/tab prefix; strip the leading line numbers and tab separator, then copy the file text only."
        );
    }
    let trimmed_old = trim_horizontal_trailing(&lf_old);
    if !trimmed_old.is_empty() && trim_horizontal_trailing(&lf_content).contains(&trimmed_old) {
        return format!(
            "old_string was not found in {name}. Hint: a match exists when trailing spaces or tabs at the end of lines are ignored; check trailing horizontal whitespace. Read the file again and copy the text exactly."
        );
    }
    let exact = |file: &str, old: &str| file == old;
    let indented = |file: &str, old: &str| file.trim() == old.trim();
    let difference = match first_difference(&lf_content, &lf_old, exact) {
        Closest::Nothing => first_difference(&lf_content, &lf_old, indented),
        found => found,
    };
    match difference {
        Closest::Differs(number, in_file, in_old) => {
            let in_file = truncate_chars(in_file, 300);
            let in_old = truncate_chars(in_old, 300);
            format!(
                "old_string was not found in {name}. Line {number} of the file is\n{in_file}\nbut old_string has\n{in_old}\nCopy the text exactly."
            )
        }
        Closest::Indentation(number, in_file, in_old) => format!(
            "old_string was not found in {name}. Only the indentation differs: line {number} of the file starts with {}, but in old_string with {}. Correct old_string and new_string.",
            describe_indentation(in_file),
            describe_indentation(in_old),
        ),
        Closest::Same => format!(
            "old_string was not found in {name}. Read the file again and copy the text exactly."
        ),
        Closest::Nothing => format!(
            "old_string was not found in {name}, nor any whole line of it. Check that this is the right file, read it again and copy the text exactly."
        ),
    }
}

/// How the lines of a file compare with the `old_string` that was meant for them. The fields are
/// the number of the first line that differs, that line of the file and that of `old_string`.
#[derive(Debug, PartialEq)]
enum Closest<'a> {
    Nothing,
    Same,
    Indentation(usize, &'a str, &'a str),
    Differs(usize, &'a str, &'a str),
}

/// Puts `old` where most of its lines are `alike` in `content`, and compares them there.
fn first_difference<'a>(
    content: &'a str,
    old: &'a str,
    alike: impl Fn(&str, &str) -> bool,
) -> Closest<'a> {
    let file: Vec<&str> = content.lines().collect();
    let old: Vec<&str> = old.lines().take(MAX_COMPARED_LINES).collect();
    let Some(last) = old.len().checked_sub(1) else {
        return Closest::Nothing;
    };
    // The first and the last line may be parts of a line.
    let equal = |index: usize, line: &str| {
        line == old[index]
            || (last > 0 && index == 0 && line.ends_with(old[0]))
            || (last > 0 && index == last && line.starts_with(old[last]))
    };
    let pairs = |start: usize| file[start..].iter().copied().take(old.len()).enumerate();
    let score = |start: usize| {
        pairs(start)
            .filter(|(index, line)| {
                !old[*index].trim().is_empty() && (equal(*index, line) || alike(line, old[*index]))
            })
            .count()
    };
    let best = (0..file.len())
        .map(|start| (score(start), start))
        .max_by_key(|(count, start)| (*count, std::cmp::Reverse(*start)));
    let Some((1.., start)) = best else {
        return Closest::Nothing;
    };
    let differs = |(index, line): &(usize, &str)| !equal(*index, line);
    let Some((index, line)) = pairs(start).find(differs) else {
        return Closest::Same;
    };
    let only_indentation = pairs(start).count() == old.len()
        && pairs(start).all(|(index, line)| line.trim() == old[index].trim());
    if only_indentation {
        Closest::Indentation(start + index + 1, line, old[index])
    } else {
        Closest::Differs(start + index + 1, line, old[index])
    }
}

fn describe_indentation(line: &str) -> String {
    let indentation = &line[..line.len() - line.trim_start().len()];
    let tabs = indentation.matches('\t').count();
    match (tabs, indentation.chars().count() - tabs) {
        (0, spaces) => format!("{spaces} spaces"),
        (tabs, 0) => format!("{tabs} tabs"),
        (tabs, spaces) => format!("{tabs} tabs and {spaces} spaces"),
    }
}

fn has_read_file_prefix_artifact(lf_content: &str, lf_old: &str) -> bool {
    fn strip_numbered(line: &str) -> Option<&str> {
        let trimmed = line.trim_start_matches(' ');
        let digits = trimmed.bytes().take_while(u8::is_ascii_digit).count();
        if digits > 0 && trimmed.as_bytes().get(digits) == Some(&b'\t') {
            Some(&trimmed[digits + 1..])
        } else {
            None
        }
    }
    let lines: Vec<&str> = lf_old.split('\n').collect();
    if lines
        .iter()
        .filter(|l| !l.is_empty())
        .all(|l| strip_numbered(l).is_some())
        && lines.iter().any(|l| !l.is_empty())
    {
        return true;
    }
    if lf_old.starts_with('\t') {
        let unprefixed: String = lines
            .iter()
            .map(|l| l.strip_prefix('\t').unwrap_or(l))
            .collect::<Vec<_>>()
            .join("\n");
        if !unprefixed.is_empty() && lf_content.contains(&unprefixed) {
            return true;
        }
    }
    false
}

fn trim_horizontal_trailing(text: &str) -> String {
    text.split('\n')
        .map(|line| line.trim_end_matches([' ', '\t']))
        .collect::<Vec<_>>()
        .join("\n")
}

fn ambiguous_match_message(name: &str, content: &str, needle: &str, total: usize) -> String {
    let lines = match_line_numbers(content, needle, MAX_REPORTED_MATCH_LINES);
    let mut list = lines
        .iter()
        .map(usize::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    if total > lines.len() {
        list.push_str(", …");
    }
    format!(
        "old_string occurs {total} times in {name} (found {total} matches at lines {list}; include more surrounding context or set replace_all: true)."
    )
}

fn match_line_numbers(haystack: &str, needle: &str, max_reported: usize) -> Vec<usize> {
    let mut lines = Vec::new();
    let mut line = 1usize;
    let mut cursor = 0usize;
    for (byte_idx, _) in haystack.match_indices(needle).take(max_reported) {
        line += haystack[cursor..byte_idx]
            .bytes()
            .filter(|&b| b == b'\n')
            .count();
        cursor = byte_idx;
        lines.push(line);
    }
    lines
}

fn load_bytes_checked_from_file(file: &mut std::fs::File, path: &Path) -> Result<Vec<u8>, String> {
    let metadata = file
        .metadata()
        .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
    if metadata.is_dir() {
        return Err(format!("{} is a directory; use list_dir", path.display()));
    }
    if metadata.len() > MAX_FILE_BYTES {
        return Err(format!(
            "{} is larger than {} MiB",
            path.display(),
            MAX_FILE_BYTES / 1024 / 1024
        ));
    }
    let mut bytes = Vec::new();
    file.take(MAX_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
    if bytes.len() as u64 > MAX_FILE_BYTES {
        return Err(format!(
            "{} is larger than {} MiB",
            path.display(),
            MAX_FILE_BYTES / 1024 / 1024
        ));
    }
    if bytes.contains(&0) {
        return Err(format!("{} looks like a binary file", path.display()));
    }
    Ok(bytes)
}

fn load_text(workspace: &Workspace, path: &Path) -> Result<String, String> {
    let mut file = workspace
        .open_existing(path)
        .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
    load_text_from_file(&mut file, path)
}

fn load_text_from_file(file: &mut std::fs::File, path: &Path) -> Result<String, String> {
    let bytes = load_bytes_checked_from_file(file, path)?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

fn load_utf8_text_from_file(file: &mut std::fs::File, path: &Path) -> Result<String, String> {
    let bytes = load_bytes_checked_from_file(file, path)?;
    String::from_utf8(bytes).map_err(|_| {
        format!(
            "{} is not valid UTF-8; refusing to edit to avoid corrupting non-UTF-8 bytes",
            path.display()
        )
    })
}

/// Unified diff with three lines of context, capped so huge rewrites stay readable.
pub fn diff(name: &str, old: &str, new: &str) -> String {
    let old_lf;
    let new_lf;
    let (old_str, new_str) = if old.contains("\r\n") || new.contains("\r\n") {
        old_lf = old.replace("\r\n", "\n");
        new_lf = new.replace("\r\n", "\n");
        (old_lf.as_str(), new_lf.as_str())
    } else {
        (old, new)
    };
    let text = similar::TextDiff::configure()
        .timeout(Duration::from_millis(250))
        .diff_lines(old_str, new_str)
        .unified_diff()
        .context_radius(3)
        .header(&format!("a/{name}"), &format!("b/{name}"))
        .to_string();
    truncate_chars(&text, 20_000)
}

pub(crate) fn truncate_chars(text: &str, limit: usize) -> String {
    match text.char_indices().nth(limit) {
        Some((byte_idx, _)) => format!("{}…", &text[..byte_idx]),
        None => text.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn workspace() -> (tempfile::TempDir, Workspace) {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(dir.path()).unwrap();
        (dir, workspace)
    }

    #[test]
    fn read_numbers_lines_pages_and_caps_limit() {
        let (dir, workspace) = workspace();
        std::fs::write(dir.path().join("a.txt"), "one\ntwo\nthree\n").unwrap();
        let all = read_file(&workspace, "a.txt", None, None);
        assert!(all.contains("     1\tone") && all.contains("     3\tthree"));
        let page = read_file(&workspace, "a.txt", Some(2), Some(1));
        assert!(page.contains("     2\ttwo"));
        assert!(page.contains("continue with offset 3"));
        assert!(read_file(&workspace, "missing.txt", None, None).starts_with("Error:"));
        assert!(read_file(&workspace, "../x", None, None).contains("outside the workspace"));

        let many: String = (1..=5100).map(|i| format!("l{i}\n")).collect();
        std::fs::write(dir.path().join("big.txt"), many).unwrap();
        let capped = read_file(&workspace, "big.txt", Some(1), Some(10_000));
        assert!(capped.contains("… 100 more lines; continue with offset 5001."));
    }

    #[test]
    fn edit_requires_unique_match_and_reports_line_numbers() {
        let (dir, workspace) = workspace();
        std::fs::write(dir.path().join("a.rs"), "let x = 1;\n// mid\nlet x = 1;\n").unwrap();
        let ambiguous = edit_file(&workspace, "a.rs", "let x = 1;", "let y = 2;", false);
        assert!(ambiguous.contains("occurs 2 times"), "{ambiguous}");
        assert!(
            ambiguous.contains("found 2 matches at lines 1, 3"),
            "{ambiguous}"
        );
        let result = edit_file(&workspace, "a.rs", "let x = 1;", "let y = 2;", true);
        assert!(
            result.starts_with("Edited a.rs (2 replacements)"),
            "{result}"
        );
        assert!(result.contains("+let y = 2;"));
        assert_eq!(
            std::fs::read_to_string(dir.path().join("a.rs")).unwrap(),
            "let y = 2;\n// mid\nlet y = 2;\n"
        );
        assert!(edit_file(&workspace, "a.rs", "absent", "x", false).contains("not found"));
    }

    #[test]
    fn edit_preserves_crlf_and_rejects_non_utf8() {
        let (dir, workspace) = workspace();
        std::fs::write(
            dir.path().join("win.rs"),
            b"fn main() {\r\n    old_call();\r\n}\r\n",
        )
        .unwrap();
        let res = edit_file(
            &workspace,
            "win.rs",
            "fn main() {\n    old_call();",
            "fn main() {\n    new_call();\n    extra();",
            false,
        );
        assert!(res.starts_with("Edited win.rs"), "{res}");
        assert_eq!(
            std::fs::read(dir.path().join("win.rs")).unwrap(),
            b"fn main() {\r\n    new_call();\r\n    extra();\r\n}\r\n"
        );

        let latin1_bytes: &[u8] = &[0x66, 0x6f, 0x6f, 0xff, 0xfe, 0x0a];
        std::fs::write(dir.path().join("latin1.txt"), latin1_bytes).unwrap();
        let refused = edit_file(&workspace, "latin1.txt", "foo", "bar", false);
        assert!(refused.contains("not valid UTF-8"), "{refused}");
        assert_eq!(
            std::fs::read(dir.path().join("latin1.txt")).unwrap(),
            latin1_bytes
        );
    }

    #[test]
    fn edit_zero_match_provides_prefix_and_trailing_whitespace_hints() {
        let (dir, workspace) = workspace();
        std::fs::write(dir.path().join("h.rs"), "let a = 1;   \nlet b = 2;\n").unwrap();

        let ws_hint = edit_file(&workspace, "h.rs", "let a = 1;\nlet b = 2;", "x", false);
        assert!(ws_hint.contains("trailing"), "{ws_hint}");

        let prefix_hint = edit_file(&workspace, "h.rs", "     1\tlet a = 1;", "x", false);
        assert!(
            prefix_hint.contains("line-number/tab prefix"),
            "{prefix_hint}"
        );

        let tab_hint = edit_file(&workspace, "h.rs", "\tlet b = 2;", "x", false);
        assert!(tab_hint.contains("line-number/tab prefix"), "{tab_hint}");
    }

    #[test]
    fn multi_edit_applies_sequentially_and_fails_atomically_without_poisoning_undo() {
        let (dir, workspace) = workspace();
        let cp_dir = tempfile::tempdir().unwrap();
        let checkpoints = Checkpoints::new(cp_dir.path()).unwrap();
        std::fs::write(dir.path().join("m.rs"), "fn a() {}\nfn b() {}\n").unwrap();

        let failed = multi_edit_with_checkpoint(
            &workspace,
            "m.rs",
            &[
                FileEdit {
                    old_string: "fn a() {}".into(),
                    new_string: "fn a_new() {}".into(),
                    replace_all: false,
                },
                FileEdit {
                    old_string: "nonexistent".into(),
                    new_string: "x".into(),
                    replace_all: false,
                },
            ],
            Some((&checkpoints, "run_fail")),
        );
        assert!(failed.contains("edit 2 (index 1) failed"), "{failed}");
        assert_eq!(
            std::fs::read_to_string(dir.path().join("m.rs")).unwrap(),
            "fn a() {}\nfn b() {}\n"
        );
        assert!(checkpoints.undo(&workspace, "run_fail").unwrap().is_empty());

        let ok = multi_edit_with_checkpoint(
            &workspace,
            "m.rs",
            &[
                FileEdit {
                    old_string: "fn a() {}".into(),
                    new_string: "fn a_v2() {}".into(),
                    replace_all: false,
                },
                FileEdit {
                    old_string: "fn b() {}".into(),
                    new_string: "fn b_v2() {}".into(),
                    replace_all: false,
                },
            ],
            Some((&checkpoints, "run_ok")),
        );
        assert!(
            ok.starts_with("Edited m.rs (2 edits, 2 replacements)"),
            "{ok}"
        );
        assert_eq!(
            std::fs::read_to_string(dir.path().join("m.rs")).unwrap(),
            "fn a_v2() {}\nfn b_v2() {}\n"
        );
        let undone = checkpoints.undo(&workspace, "run_ok").unwrap();
        assert_eq!(undone, ["m.rs"]);
        assert_eq!(
            std::fs::read_to_string(dir.path().join("m.rs")).unwrap(),
            "fn a() {}\nfn b() {}\n"
        );
    }

    #[test]
    fn write_creates_parents_reports_diffs_and_guards_binary_previous() {
        let (dir, workspace) = workspace();
        assert_eq!(
            write_file(&workspace, "src/new.rs", "fn main() {}\n"),
            "Created src/new.rs (1 lines)."
        );
        let updated = write_file(&workspace, "src/new.rs", "fn main() { run() }\n");
        assert!(updated.contains("-fn main() {}") && updated.contains("+fn main() { run() }"));
        assert!(dir.path().join("src/new.rs").exists());

        std::fs::write(dir.path().join("bin.dat"), b"\x00\x01\x02").unwrap();
        let replaced_bin = write_file(&workspace, "bin.dat", "plain text\n");
        assert!(replaced_bin.starts_with("Updated bin.dat (1 lines). (diff omitted:"));
    }

    #[test]
    fn a_failed_edit_says_which_line_differs() {
        let content =
            "import re\n\ndef slug(text):\n    return re.sub(r'\\W+', '-', text)\n\nend\n";
        let old = "def slug(text):\n    return re.sub(r'\\\\W+', '-', text)\n\nend";
        assert_eq!(
            not_found_message("util.py", content, old),
            "old_string was not found in util.py. Line 4 of the file is\n    return re.sub(r'\\W+', '-', text)\nbut old_string has\n    return re.sub(r'\\\\W+', '-', text)\nCopy the text exactly."
        );
        let old = "  def slug(text):\n      return re.sub(r'\\W+', '-', text)\n\n  end";
        assert_eq!(
            not_found_message("util.py", content, old),
            "old_string was not found in util.py. Only the indentation differs: line 3 of the file starts with 0 spaces, but in old_string with 2 spaces. Correct old_string and new_string."
        );
        assert!(not_found_message("util.py", content, "fn x()\n").contains("the right file"));

        let exact = |file: &str, old: &str| file == old;
        // The first and the last line may be parts of a line.
        assert_eq!(
            first_difference(
                "  let a = 1;\n  let b = 2;\n  let c = 3;\n",
                "a = 1;\n  let b = 3;\n  let c",
                exact
            ),
            Closest::Differs(2, "  let b = 2;", "  let b = 3;")
        );
        for (content, old, found) in [
            ("a\nb\n", "x\ny", Closest::Nothing),
            ("", "x", Closest::Nothing),
            ("a\n\nb", "\n\nc", Closest::Nothing),
            ("a\n", "a\nb", Closest::Same),
        ] {
            assert_eq!(first_difference(content, old, exact), found);
        }
        assert_eq!(describe_indentation("\t\t x"), "2 tabs and 1 spaces");
    }

    #[test]
    fn search_says_how_many_lines_match() {
        let (dir, workspace) = workspace();
        let lines = |count: usize| "needle needle\nhay\n".repeat(count);
        let found =
            |context| search_with_options(&workspace, "needle", None, None, false, false, context);
        std::fs::write(dir.path().join("a.txt"), lines(1)).unwrap();
        assert_eq!(found(0), "a.txt\n1: needle needle\n");
        std::fs::write(dir.path().join("a.txt"), lines(3)).unwrap();
        for context in [0, 1] {
            assert!(found(context).starts_with("3 matching lines:\na.txt\n1: needle"));
        }
        std::fs::write(dir.path().join("b.txt"), lines(MAX_SEARCH_MATCHES - 3)).unwrap();
        for context in [0, 1] {
            assert!(found(context).starts_with("200 matching lines in 2 files:\n"));
        }
        std::fs::write(dir.path().join("c.txt"), lines(1)).unwrap();
        for context in [0, 1] {
            let found = found(context);
            assert!(found.starts_with("More than 200 matching lines; narrow the search."));
            assert!(!found.contains("c.txt"));
        }
    }

    #[test]
    fn search_and_find_respect_gitignore_include_dotfiles_and_support_literal_and_context() {
        let (dir, workspace) = workspace();
        std::fs::create_dir_all(dir.path().join(".git")).unwrap();
        std::fs::write(dir.path().join(".git/config"), "fn git_internal() {}\n").unwrap();
        std::fs::write(dir.path().join(".gitignore"), "target/\n").unwrap();
        std::fs::create_dir_all(dir.path().join("target")).unwrap();
        std::fs::create_dir_all(dir.path().join(".github/workflows")).unwrap();
        std::fs::create_dir_all(dir.path().join("src")).unwrap();
        std::fs::write(dir.path().join("target/out.rs"), "fn hidden() {}\n").unwrap();
        std::fs::write(
            dir.path().join(".github/workflows/ci.yml"),
            "name: CI\nrun: cargo test\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("src/lib.rs"),
            "line1\nfn Visible(x: Vec<i32>) {}\nline3\n",
        )
        .unwrap();

        let found = search(&workspace, "fn \\w+", None, None, false);
        assert!(
            found.contains("src/lib.rs\n2: fn Visible(x: Vec<i32>) {}"),
            "{found}"
        );
        assert!(!found.contains("target"));
        assert!(!found.contains(".git/config"));

        // Dotfiles (.github) are visible to both find_files and search.
        assert_eq!(
            find_files(&workspace, "**/*.yml", None),
            ".github/workflows/ci.yml"
        );
        assert!(
            search(&workspace, "cargo test", None, None, false)
                .contains(".github/workflows/ci.yml")
        );

        // Single-file search with non-matching glob returns no matches.
        assert!(
            search(
                &workspace,
                "Visible",
                Some("src/lib.rs"),
                Some("*.toml"),
                false
            )
            .starts_with("No matches")
        );
        assert!(
            search(
                &workspace,
                "Visible",
                Some("src/lib.rs"),
                Some("*.rs"),
                false
            )
            .starts_with("src/lib.rs\n2: ")
        );

        // Literal search escapes regex metacharacters and context_lines emits line- context.
        let ctx_out = search_with_options(
            &workspace,
            "Visible(x: Vec<i32>)",
            Some("src/lib.rs"),
            None,
            false,
            true,
            1,
        );
        assert!(ctx_out.starts_with("src/lib.rs\n1- line1"), "{ctx_out}");
        assert!(
            ctx_out.contains("\n2: fn Visible(x: Vec<i32>) {}"),
            "{ctx_out}"
        );
        assert!(ctx_out.contains("\n3- line3"), "{ctx_out}");

        assert_eq!(find_files(&workspace, "**/*.rs", None), "src/lib.rs");
        assert!(list_dir(&workspace, None).contains("src/"));
    }
}
