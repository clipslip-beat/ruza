//! `ruza exec` reports what a run used, says when the answer is cut off, and stops spending at
//! `--max-cost`. It also replies in a given shape, and sends prompts that are kept as files.

use serde_json::{Value, json};
use std::{
    process::Output,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

/// Reads one HTTP request and returns its body.
async fn body(socket: &mut TcpStream) -> String {
    let mut data = Vec::new();
    let mut chunk = [0; 16 * 1024];
    loop {
        let read = socket.read(&mut chunk).await.unwrap();
        assert!(read > 0, "the request ended early");
        data.extend_from_slice(&chunk[..read]);
        let text = String::from_utf8_lossy(&data);
        let Some((head, body)) = text.split_once("\r\n\r\n") else {
            continue;
        };
        let length: usize = head
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse().unwrap())
            })
            .expect("content-length");
        if body.len() >= length {
            return body.to_owned();
        }
    }
}

/// A prompt whose answer does not fit into the output limit.
const LONG: &str = "read all my notes aloud";

/// Asks to read a file first and answers once it has the result. Each reply costs $0.000105 or so.
fn reply(request: &str) -> String {
    let (reason, start, delta) =
        if request.contains("\"tool_result\"") && request.contains("\"name\":\"ruza_final\"") {
            // The first reply does not fit the schema, and the second one does.
            let reply = if request.contains("two lines") {
                r#"{"lines":2}"#
            } else {
                r#"{"lines":"two lines"}"#
            };
            (
                "tool_use",
                json!({"type":"tool_use","id":"toolu_2","name":"ruza_final","input":{}}),
                json!({"type":"input_json_delta","partial_json":reply}),
            )
        } else if request.contains("\"tool_result\"") {
            (
                "end_turn",
                json!({"type":"text","text":""}),
                json!({"type":"text_delta","text":"All done."}),
            )
        } else {
            (
                "tool_use",
                json!({"type":"tool_use","id":"toolu_1","name":"read_file","input":{}}),
                json!({"type":"input_json_delta","partial_json":"{\"path\":\"notes.txt\"}"}),
            )
        };
    let reason = match reason {
        "end_turn" if request.contains(LONG) => "max_tokens",
        reason => reason,
    };
    let model: Value = serde_json::from_str(request).unwrap();
    [
        json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":model["model"],"content":[],"usage":{"input_tokens":5,"cache_read_input_tokens":90,"cache_creation_input_tokens":5,"cache_creation":{"ephemeral_5m_input_tokens":5,"ephemeral_1h_input_tokens":0},"output_tokens":0}}}),
        json!({"type":"content_block_start","index":0,"content_block":start}),
        json!({"type":"content_block_delta","index":0,"delta":delta}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":reason},"usage":{"output_tokens":3}}),
        json!({"type":"message_stop"}),
    ]
    .iter()
    .map(|event| format!("event: {}\ndata: {event}\n\n", event["type"].as_str().unwrap()))
    .collect()
}

/// Runs `ruza exec` against a fake provider and returns its output and the number of model calls.
async fn exec(arguments: &[&str]) -> (Output, usize) {
    exec_prompt("read my notes", arguments).await
}

async fn exec_prompt(prompt: &str, arguments: &[&str]) -> (Output, usize) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let server = tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let counted = counted.clone();
            tokio::spawn(async move {
                let request = body(&mut socket).await;
                counted.fetch_add(1, Ordering::SeqCst);
                let reply = reply(&request);
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    reply.len()
                );
                socket.write_all(head.as_bytes()).await.unwrap();
                socket.write_all(reply.as_bytes()).await.unwrap();
            });
        }
    });
    let home = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    std::fs::write(workspace.path().join("notes.txt"), "remember the milk\n").unwrap();
    let commands = workspace.path().join(".ruza/commands");
    std::fs::create_dir_all(&commands).unwrap();
    std::fs::write(commands.join("aloud.md"), "read all my $1 aloud").unwrap();
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_ruza"))
        .env("RUZA_HOME", home.path())
        .env("ANTHROPIC_API_KEY", "fixture-key")
        .arg("-C")
        .arg(workspace.path())
        .args(["--model", "anthropic/claude-sonnet-4-6", "--base-url"])
        .arg(&base)
        .arg("exec")
        .args(arguments)
        .arg(prompt)
        .stdin(std::process::Stdio::null())
        .output()
        .await
        .unwrap();
    server.abort();
    (output, calls.load(Ordering::SeqCst))
}

#[tokio::test]
async fn exec_prints_usage_to_stderr_and_keeps_stdout_clean() {
    let (output, calls) = exec(&[]).await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert_eq!(calls, 2);
    assert_eq!(String::from_utf8_lossy(&output.stdout), "All done.\n");
    assert!(
        stderr.contains("usage: 2 model calls · 200 in (180 cached) · 6 out · ~$0.0002\n"),
        "{stderr}"
    );

    // Events carry the same figures, so `--json` prints no extra line.
    let (output, _) = exec(&["--json"]).await;
    assert!(output.status.success());
    assert!(!String::from_utf8_lossy(&output.stderr).contains("usage:"));
}

#[tokio::test]
async fn an_answer_that_hit_the_output_limit_is_not_passed_off_as_complete() {
    let (output, _) = exec_prompt(LONG, &[]).await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "All done.\n");
    let warning = "warning: The reply stops here because it reached the output limit";
    assert_eq!(stderr.matches(warning).count(), 1, "{stderr}");

    let (output, _) = exec(&[]).await;
    assert!(!String::from_utf8_lossy(&output.stderr).contains("warning:"));
}

#[tokio::test]
async fn a_prompt_can_be_kept_as_a_file() {
    // It asks for what is cut off, unlike the line that names it.
    let (output, _) = exec_prompt("/aloud notes", &[]).await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("reached the output limit"), "{stderr}");
    let (output, _) = exec_prompt("/silent notes", &[]).await;
    assert!(output.status.success());
    assert!(!String::from_utf8_lossy(&output.stderr).contains("warning:"));
}

#[tokio::test]
async fn a_reply_fits_the_given_schema_and_stands_alone_on_stdout() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("schema.json");
    let write = |text: &str| std::fs::write(&path, text).unwrap();
    let schema = json!({
        "type": "object",
        "properties": {"lines": {"type": "integer"}},
        "required": ["lines"]
    });
    write(&schema.to_string());
    let argument = path.to_str().unwrap();
    let (output, calls) = exec(&["--output-schema", argument]).await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "{\"lines\":2}\n",
        "{stderr}"
    );
    assert_eq!(calls, 3, "{stderr}");

    for (text, reason) in [
        (r#"{"type":"string"}"#, "has to describe an object"),
        ("{", "is not JSON"),
    ] {
        write(text);
        let (output, calls) = exec(&["--output-schema", argument]).await;
        assert!(!output.status.success());
        assert_eq!(calls, 0);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(reason), "{stderr}");
    }
}

#[tokio::test]
async fn max_cost_stops_before_the_next_model_call() {
    let (output, calls) = exec(&["--max-cost", "0.0001"]).await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert_eq!(calls, 1, "{stderr}");
    assert!(stderr.contains("max_cost_micro_usd (100)"), "{stderr}");
    assert!(stderr.contains("usage: 1 model call ·"), "{stderr}");

    let (output, calls) = exec(&["--max-cost", "$1"]).await;
    assert!(output.status.success());
    assert_eq!(calls, 2);

    for wrong in ["0", "-1", "free", "NaN", "0.0000001"] {
        let argument = format!("--max-cost={wrong}");
        let (output, calls) = exec(&[&argument]).await;
        assert_eq!((output.status.code(), calls), (Some(2), 0), "{wrong}");
    }
}
