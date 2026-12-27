//! Shell command execution inside the workspace root.

use crate::{fs::truncate_chars, sandbox::Sandbox, workspace::Workspace};
use std::{collections::VecDeque, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    time::Instant,
};

pub const DEFAULT_TIMEOUT_SECS: u64 = 120;
pub const MAX_TIMEOUT_SECS: u64 = 600;
const MAX_OUTPUT_CHARS: usize = 30_000;
const STREAM_HEAD_BYTES: usize = 64 * 1024;
const STREAM_TAIL_BYTES: usize = 64 * 1024;
const MAX_CHUNK_BYTES: u64 = 64 * 1024;
const PROGRESS_COALESCE_INTERVAL: Duration = Duration::from_millis(25);
const PROGRESS_COALESCE_LINES: usize = 32;
const MAX_PROGRESS_LINE_CHARS: usize = 500;

/// Runs `command` through the platform shell with the workspace root as working directory.
///
/// Output lines are passed to `progress` as they arrive (coalesced on bursts). Cancellation and
/// timeouts kill the child's entire process group before draining pipes so background
/// grandchildren cannot leak or hang open descriptors. Non-zero exit codes are reported as text so
/// the model can react.
pub async fn run(
    workspace: &Workspace,
    sandbox: &Sandbox,
    hidden_env: &[&str],
    command: &str,
    timeout_secs: Option<u64>,
    cancelled: impl std::future::Future<Output = ()>,
    progress: impl Fn(&str),
) -> String {
    if command.trim().is_empty() {
        return "Error: command must not be empty.".into();
    }
    let timeout = Duration::from_secs(
        timeout_secs
            .unwrap_or(DEFAULT_TIMEOUT_SECS)
            .clamp(1, MAX_TIMEOUT_SECS),
    );
    let mut prepared = match sandbox.command(workspace.root(), command) {
        Ok(prepared) => prepared,
        Err(reason) => {
            return format!(
                "Error: the command sandbox cannot run here ({reason}). Ask the user to turn the sandbox off for this project."
            );
        }
    };
    {
        let cmd = prepared.command_mut();
        cmd.current_dir(workspace.root())
            .env("GIT_TERMINAL_PROMPT", "0")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        for name in hidden_env {
            cmd.env_remove(name);
        }
        #[cfg(unix)]
        cmd.process_group(0);
    }
    let mut child = match prepared.spawn() {
        Ok(child) => child,
        Err(error) => return format!("Error: cannot start shell: {error}"),
    };
    let pid = child.id();
    let stdout = child.stdout.take().expect("stdout is piped");
    let stderr = child.stderr.take().expect("stderr is piped");

    let mut drain = std::pin::pin!(drain_streams(stdout, stderr, &progress));
    tokio::pin!(cancelled);
    let sleep = tokio::time::sleep(timeout);
    tokio::pin!(sleep);

    enum Finish {
        StreamsClosed((BoundedOutput, BoundedOutput)),
        TimedOut,
        Cancelled,
    }

    let finish = tokio::select! {
        pair = &mut drain => Finish::StreamsClosed(pair),
        () = &mut sleep => Finish::TimedOut,
        () = &mut cancelled => Finish::Cancelled,
    };

    match finish {
        Finish::StreamsClosed((out, err)) => tokio::select! {
            result = child.wait() => match result {
                Ok(status) => format_bounded_output(status.code(), &out, &err),
                Err(error) => format!("Error: failed while running the command: {error}"),
            },
            () = &mut sleep => {
                kill_process_tree(pid, &mut child);
                let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
                format!(
                    "Error: command timed out after {}s and was killed.",
                    timeout.as_secs()
                )
            }
            () = &mut cancelled => {
                kill_process_tree(pid, &mut child);
                let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
                "Error: command was cancelled and killed.".into()
            }
        },
        Finish::TimedOut => {
            kill_process_tree(pid, &mut child);
            let _ = tokio::time::timeout(Duration::from_secs(2), &mut drain).await;
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
            format!(
                "Error: command timed out after {}s and was killed.",
                timeout.as_secs()
            )
        }
        Finish::Cancelled => {
            kill_process_tree(pid, &mut child);
            let _ = tokio::time::timeout(Duration::from_secs(2), &mut drain).await;
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
            "Error: command was cancelled and killed.".into()
        }
    }
}

#[cfg(unix)]
fn kill_process_tree(pid: Option<u32>, child: &mut tokio::process::Child) {
    if let Some(pid) = pid
        && let Ok(pgid) = i32::try_from(pid)
        && pgid > 0
    {
        // SAFETY: negative pgid delivers SIGKILL to every process in the isolated process group.
        unsafe {
            let _ = libc::kill(-pgid, libc::SIGKILL);
        }
    }
    let _ = child.start_kill();
}

#[cfg(not(unix))]
fn kill_process_tree(_pid: Option<u32>, child: &mut tokio::process::Child) {
    let _ = child.start_kill();
}

async fn drain_streams(
    stdout: tokio::process::ChildStdout,
    stderr: tokio::process::ChildStderr,
    progress: impl Fn(&str),
) -> (BoundedOutput, BoundedOutput) {
    let mut stdout = BufReader::new(stdout);
    let mut stderr = BufReader::new(stderr);
    let mut out = BoundedOutput::new();
    let mut err = BoundedOutput::new();
    let (mut out_open, mut err_open) = (true, true);
    let mut pending_lines: Vec<String> = Vec::new();
    let mut last_emit: Option<Instant> = None;

    let flush = |pending: &mut Vec<String>, last: &mut Option<Instant>| {
        if !pending.is_empty() {
            progress(&pending.join("\n"));
            pending.clear();
            *last = Some(Instant::now());
        }
    };

    while out_open || err_open {
        let mut out_chunk = Vec::new();
        let mut err_chunk = Vec::new();
        let next_flush = last_emit
            .filter(|_| !pending_lines.is_empty())
            .map(|instant| instant + PROGRESS_COALESCE_INTERVAL);

        let chunk = tokio::select! {
            read = async { (&mut stdout).take(MAX_CHUNK_BYTES).read_until(b'\n', &mut out_chunk).await }, if out_open => {
                if read.unwrap_or(0) == 0 {
                    out_open = false;
                    continue;
                }
                out.push(&out_chunk);
                Some(out_chunk)
            }
            read = async { (&mut stderr).take(MAX_CHUNK_BYTES).read_until(b'\n', &mut err_chunk).await }, if err_open => {
                if read.unwrap_or(0) == 0 {
                    err_open = false;
                    continue;
                }
                err.push(&err_chunk);
                Some(err_chunk)
            }
            () = async {
                match next_flush {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            }, if next_flush.is_some() => None,
        };

        match chunk {
            Some(bytes) => {
                let line = String::from_utf8_lossy(&bytes);
                let trimmed = line.trim_end_matches(['\r', '\n']);
                pending_lines.push(truncate_chars(trimmed, MAX_PROGRESS_LINE_CHARS));
                let elapsed_ready =
                    last_emit.is_none_or(|instant| instant.elapsed() >= PROGRESS_COALESCE_INTERVAL);
                if elapsed_ready || pending_lines.len() >= PROGRESS_COALESCE_LINES {
                    flush(&mut pending_lines, &mut last_emit);
                }
            }
            None => {
                flush(&mut pending_lines, &mut last_emit);
            }
        }
    }

    flush(&mut pending_lines, &mut last_emit);
    (out, err)
}

/// Bounded stream buffer retaining the first `STREAM_HEAD_BYTES` and rolling last
/// `STREAM_TAIL_BYTES`, counting any dropped middle bytes so unbounded output never OOMs.
#[derive(Default)]
struct BoundedOutput {
    head: Vec<u8>,
    tail: VecDeque<u8>,
    omitted_bytes: u64,
}

impl BoundedOutput {
    fn new() -> Self {
        Self::default()
    }

    fn push(&mut self, mut chunk: &[u8]) {
        if self.head.len() < STREAM_HEAD_BYTES {
            let take_head = (STREAM_HEAD_BYTES - self.head.len()).min(chunk.len());
            self.head.extend_from_slice(&chunk[..take_head]);
            chunk = &chunk[take_head..];
        }
        if chunk.is_empty() {
            return;
        }
        if chunk.len() >= STREAM_TAIL_BYTES {
            let dropped = self.tail.len() + (chunk.len() - STREAM_TAIL_BYTES);
            self.omitted_bytes += dropped as u64;
            self.tail.clear();
            self.tail
                .extend(chunk[chunk.len() - STREAM_TAIL_BYTES..].iter().copied());
        } else {
            let overflow = (self.tail.len() + chunk.len()).saturating_sub(STREAM_TAIL_BYTES);
            if overflow > 0 {
                self.tail.drain(..overflow);
                self.omitted_bytes += overflow as u64;
            }
            self.tail.extend(chunk.iter().copied());
        }
    }

    fn render(&self, char_limit: usize) -> Option<String> {
        if self.omitted_bytes == 0 {
            let mut combined = Vec::with_capacity(self.head.len() + self.tail.len());
            combined.extend_from_slice(&self.head);
            combined.extend(self.tail.iter().copied());
            let decoded = String::from_utf8_lossy(&combined);
            if decoded.trim().is_empty() {
                return None;
            }
            return Some(keep_ends(decoded.trim_end(), char_limit));
        }

        let head_slice = trim_incomplete_utf8_end(&self.head);
        let tail_raw: Vec<u8> = self.tail.iter().copied().collect();
        let tail_slice = trim_incomplete_utf8_start(&tail_raw);

        let head_decoded = String::from_utf8_lossy(head_slice);
        let tail_decoded = String::from_utf8_lossy(tail_slice);
        let tail_trimmed = tail_decoded.trim_end();

        let half = char_limit / 2;
        let head_cut = match head_decoded.char_indices().nth(half) {
            Some((idx, _)) => &head_decoded[..idx],
            None => head_decoded.as_ref(),
        };
        let tail_cut = match tail_trimmed
            .char_indices()
            .rev()
            .nth(half.saturating_sub(1))
        {
            Some((idx, _)) if half > 0 && tail_trimmed.chars().count() > half => {
                &tail_trimmed[idx..]
            }
            _ => tail_trimmed,
        };
        let extra_omitted = (self.head.len() - head_cut.len()) as u64
            + (self.tail.len().saturating_sub(tail_cut.len())) as u64;
        let total_omitted = self.omitted_bytes + extra_omitted;
        Some(format!(
            "{head_cut}\n… {total_omitted} bytes omitted …\n{tail_cut}"
        ))
    }
}

fn trim_incomplete_utf8_end(bytes: &[u8]) -> &[u8] {
    let check_from = bytes.len().saturating_sub(4);
    match std::str::from_utf8(&bytes[check_from..]) {
        Ok(_) => bytes,
        Err(error) => {
            if error.error_len().is_none() {
                &bytes[..check_from + error.valid_up_to()]
            } else {
                bytes
            }
        }
    }
}

fn trim_incomplete_utf8_start(bytes: &[u8]) -> &[u8] {
    let mut idx = 0;
    while idx < bytes.len().min(3) && (bytes[idx] & 0b1100_0000) == 0b1000_0000 {
        idx += 1;
    }
    &bytes[idx..]
}

fn format_bounded_output(
    code: Option<i32>,
    stdout: &BoundedOutput,
    stderr: &BoundedOutput,
) -> String {
    let mut text = match code {
        Some(code) => format!("exit code {code}\n"),
        None => "terminated by a signal\n".into(),
    };
    if let Some(rendered) = stdout.render(MAX_OUTPUT_CHARS) {
        text.push_str(&rendered);
        text.push('\n');
    }
    if let Some(rendered) = stderr.render(MAX_OUTPUT_CHARS / 2) {
        text.push_str("[stderr]\n");
        text.push_str(&rendered);
        text.push('\n');
    }
    text
}

/// Keeps the beginning and the end of long output, where errors and summaries usually are.
fn keep_ends(text: &str, limit: usize) -> String {
    if text.char_indices().nth(limit).is_none() {
        return text.to_owned();
    }
    let count = text.chars().count();
    let half = limit / 2;
    let head = match text.char_indices().nth(half) {
        Some((idx, _)) => &text[..idx],
        None => text,
    };
    let tail: String = text.chars().skip(count - half).collect();
    format!("{head}\n… {} characters omitted …\n{tail}", count - limit)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reports_exit_codes_streams_and_timeouts() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(dir.path()).unwrap();
        let never = std::future::pending::<()>();
        let ok = run(
            &workspace,
            &Sandbox::Off,
            &[],
            "echo hello; echo oops >&2",
            None,
            never,
            |_| {},
        )
        .await;
        assert!(ok.starts_with("exit code 0\nhello\n[stderr]\noops"), "{ok}");
        let failed = run(
            &workspace,
            &Sandbox::Off,
            &[],
            "exit 3",
            None,
            std::future::pending(),
            |_| {},
        )
        .await;
        assert!(failed.starts_with("exit code 3"));
        let slow = run(
            &workspace,
            &Sandbox::Off,
            &[],
            "sleep 5",
            Some(1),
            std::future::pending(),
            |_| {},
        )
        .await;
        assert!(slow.contains("timed out after 1s"));
        let cancelled = run(
            &workspace,
            &Sandbox::Off,
            &[],
            "sleep 5",
            None,
            async {},
            |_| {},
        )
        .await;
        assert!(cancelled.contains("cancelled"));
        let pwd = run(
            &workspace,
            &Sandbox::Off,
            &[],
            "pwd",
            None,
            std::future::pending(),
            |_| {},
        )
        .await;
        assert!(pwd.contains(&workspace.root().display().to_string()));
        let git_prompt = run(
            &workspace,
            &Sandbox::Off,
            &[],
            "printf '%s' \"$GIT_TERMINAL_PROMPT\"",
            None,
            std::future::pending(),
            |_| {},
        )
        .await;
        assert!(git_prompt.contains("0"), "{git_prompt}");
    }

    #[tokio::test]
    async fn hidden_variables_are_removed_from_the_command_environment() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(dir.path()).unwrap();
        // Cargo sets this variable for every test, so the test need not change its own environment.
        for (hidden, expected) in [
            (&[][..], env!("CARGO_PKG_NAME")),
            (&["CARGO_PKG_NAME"], "gone"),
        ] {
            let output = run(
                &workspace,
                &Sandbox::Off,
                hidden,
                "echo \"${CARGO_PKG_NAME:-gone}\"",
                None,
                std::future::pending(),
                |_| {},
            )
            .await;
            assert_eq!(output.lines().nth(1), Some(expected), "{output}");
        }
    }

    #[tokio::test]
    async fn output_lines_are_reported_and_bursts_coalesce() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(dir.path()).unwrap();
        let lines = std::sync::Mutex::new(Vec::new());
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let report = |batch: &str| {
            calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            lines
                .lock()
                .unwrap()
                .extend(batch.lines().map(str::to_owned));
        };
        run(
            &workspace,
            &Sandbox::Off,
            &[],
            "i=1; while [ $i -le 100 ]; do echo \"line-$i\"; i=$((i + 1)); done",
            None,
            std::future::pending(),
            report,
        )
        .await;
        let collected = lines.into_inner().unwrap();
        assert_eq!(collected.len(), 100);
        assert_eq!(collected.first().map(String::as_str), Some("line-1"));
        assert_eq!(collected.last().map(String::as_str), Some("line-100"));
        assert!(calls.load(std::sync::atomic::Ordering::Relaxed) < 50);
    }

    #[tokio::test]
    async fn timeout_kills_background_grandchildren_holding_pipes() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(dir.path()).unwrap();
        let start = Instant::now();
        let output = run(
            &workspace,
            &Sandbox::Off,
            &[],
            "(sleep 30) & sleep 30",
            Some(1),
            std::future::pending(),
            |_| {},
        )
        .await;
        assert!(output.contains("timed out after 1s"), "{output}");
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "grandchild kept pipe open: {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn bounded_output_caps_memory_and_preserves_head_and_tail() {
        let mut buf = BoundedOutput::new();
        buf.push(b"BEGIN\n");
        let chunk = vec![b'a'; 64 * 1024];
        for _ in 0..8 {
            buf.push(&chunk);
        }
        buf.push(b"\nEND");
        assert!(buf.head.len() <= STREAM_HEAD_BYTES);
        assert!(buf.tail.len() <= STREAM_TAIL_BYTES);
        assert!(buf.omitted_bytes > 0);
        let rendered = buf.render(MAX_OUTPUT_CHARS).unwrap();
        assert!(rendered.starts_with("BEGIN\n"));
        assert!(rendered.ends_with("\nEND"));
        assert!(rendered.contains("bytes omitted"));
    }

    #[test]
    fn long_output_keeps_both_ends() {
        let text = format!("start{}end", "x".repeat(100));
        let kept = keep_ends(&text, 20);
        assert!(kept.starts_with("start") && kept.ends_with("end"));
        assert!(kept.contains("characters omitted"));
    }
}
