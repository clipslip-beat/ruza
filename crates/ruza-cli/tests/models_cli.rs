//! End-to-end tests for `ruza models`, custom `--base-url` + `--api-key`, and automatic model
//! discovery in `ruza exec` and `ruza doctor`.

use serde_json::Value;
use std::sync::{Arc, Mutex};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

const PROVIDER_ENV_VARS: &[&str] = &[
    "OPENAI_API_KEY",
    "OPENAI_BASE_URL",
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_BASE_URL",
    "GEMINI_API_KEY",
    "GEMINI_BASE_URL",
    "DEEPSEEK_API_KEY",
    "DEEPSEEK_BASE_URL",
    "OPENROUTER_API_KEY",
    "OPENROUTER_BASE_URL",
    "MINIMAX_API_KEY",
    "MINIMAX_ANTHROPIC_API_BASE",
    "GROQ_API_KEY",
    "GROQ_BASE_URL",
    "MISTRAL_API_KEY",
    "MISTRAL_BASE_URL",
    "XAI_API_KEY",
    "XAI_BASE_URL",
    "OLLAMA_API_KEY",
    "OLLAMA_API_BASE_URL",
    "RUZA_API_KEY",
    "RUZA_MODEL",
    "RUZA_BASE_URL",
    "RUZA_SERVER",
    "RUZA_TOKEN",
];

fn clean_cli(home: &std::path::Path) -> tokio::process::Command {
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_ruza"));
    cmd.env("RUZA_HOME", home);
    for var in PROVIDER_ENV_VARS {
        cmd.env_remove(var);
    }
    cmd
}

async fn spawn_custom_openai_gateway(
    expected_key: &'static str,
) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen_models = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_clone = seen_models.clone();

    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let seen = seen_clone.clone();
            tokio::spawn(async move {
                let mut raw = Vec::new();
                let mut buf = [0u8; 4096];
                let header_end = loop {
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    raw.extend_from_slice(&buf[..n]);
                    if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                };
                let head = String::from_utf8_lossy(&raw[..header_end]).into_owned();
                let content_length = head
                    .lines()
                    .find_map(|line| {
                        let (k, v) = line.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse::<usize>().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                while raw.len() < header_end + content_length {
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    raw.extend_from_slice(&buf[..n]);
                }
                let first_line = head.lines().next().unwrap_or_default();
                let mut parts = first_line.split_whitespace();
                let method = parts.next().unwrap_or_default();
                let path = parts.next().unwrap_or_default();
                let auth_ok = head.lines().any(|line| {
                    line.eq_ignore_ascii_case(&format!("authorization: bearer {expected_key}"))
                });

                if !auth_ok {
                    let body = r#"{"error":{"message":"invalid key"}}"#;
                    let resp = format!(
                        "HTTP/1.1 401 Unauthorized\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    return;
                }

                if method == "GET" && path == "/v1/models" {
                    let body = r#"{"object":"list","data":[{"id":"acme-coder-1","owned_by":"acme"},{"id":"acme-fast-2","owned_by":"acme"}]}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    return;
                }

                if method == "POST" && path == "/v1/chat/completions" {
                    let body_json: Value =
                        serde_json::from_slice(&raw[header_end..header_end + content_length])
                            .unwrap_or(Value::Null);
                    if let Some(model) = body_json["model"].as_str() {
                        seen.lock().unwrap().push(model.to_owned());
                    }
                    let sse = concat!(
                        "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"acme-coder-1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"AUTO_DISCOVERY_OK\"},\"finish_reason\":null}]}\n\n",
                        "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"acme-coder-1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":3,\"total_tokens\":10}}\n\n",
                        "data: [DONE]\n\n"
                    );
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{sse}",
                        sse.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    return;
                }

                let body = r#"{"error":"not found"}"#;
                let resp = format!(
                    "HTTP/1.1 404 Not Found\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });

    (format!("http://{addr}/v1"), seen_models)
}

#[tokio::test]
async fn models_subcommand_discovers_filters_and_never_leaks_api_key() {
    let secret = "sk-super-secret-discovery-key";
    let (base_url, _) = spawn_custom_openai_gateway(secret).await;
    let home = tempfile::tempdir().unwrap();

    let output = clean_cli(home.path())
        .args([
            "models",
            "--base-url",
            &base_url,
            "--api-key",
            secret,
            "--json",
        ])
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(!stdout.contains(secret));
    assert!(!stderr.contains(secret));

    let payload: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(payload["provider"], "openai-compatible");
    assert_eq!(payload["models"].as_array().unwrap().len(), 2);
    assert_eq!(
        payload["models"][0]["qualified"],
        "openai-compatible/acme-coder-1"
    );

    let filtered = clean_cli(home.path())
        .args([
            "models",
            "--base-url",
            &base_url,
            "--api-key",
            secret,
            "--filter",
            "fast",
            "--json",
        ])
        .output()
        .await
        .unwrap();
    assert!(filtered.status.success());
    let filtered_json: Value = serde_json::from_slice(&filtered.stdout).unwrap();
    assert_eq!(filtered_json["models"].as_array().unwrap().len(), 1);
    assert_eq!(filtered_json["models"][0]["id"], "acme-fast-2");
}

#[tokio::test]
async fn exec_and_doctor_support_custom_base_url_key_and_auto_discovery() {
    let secret = "sk-custom-gateway-exec-key";
    let (base_url, seen_models) = spawn_custom_openai_gateway(secret).await;
    let home = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();

    // 1. `doctor --json` reports auto-discovery ready without leaking the key.
    let doc = clean_cli(home.path())
        .args([
            "-C",
            workspace.path().to_str().unwrap(),
            "doctor",
            "--base-url",
            &base_url,
            "--api-key",
            secret,
            "--json",
        ])
        .output()
        .await
        .unwrap();
    assert!(
        doc.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&doc.stderr)
    );
    let doc_stdout = String::from_utf8(doc.stdout).unwrap();
    assert!(!doc_stdout.contains(secret));
    let report: Value = serde_json::from_str(&doc_stdout).unwrap();
    assert_eq!(report["model"]["ready"], true);
    assert!(
        report["model"]["status"]
            .as_str()
            .unwrap()
            .contains("auto-discovery ready")
    );

    // 2. `exec` with ONLY `--base-url` + `--api-key` (no `--model`) discovers `acme-coder-1` and runs.
    let exec_out = clean_cli(home.path())
        .args([
            "-C",
            workspace.path().to_str().unwrap(),
            "exec",
            "--base-url",
            &base_url,
            "--api-key",
            secret,
            "ping",
        ])
        .output()
        .await
        .unwrap();
    let stdout = String::from_utf8(exec_out.stdout).unwrap();
    let stderr = String::from_utf8(exec_out.stderr).unwrap();
    assert!(
        exec_out.status.success(),
        "stdout: {stdout}\nstderr: {stderr}"
    );
    assert!(!stdout.contains(secret));
    assert!(!stderr.contains(secret));
    assert!(stdout.contains("AUTO_DISCOVERY_OK"), "stdout: {stdout}");
    assert_eq!(seen_models.lock().unwrap().as_slice(), ["acme-coder-1"]);

    // 3. Passing a bare host URL without `/v1` falls back to `/v1/models` and uses `/v1/chat/completions`.
    let bare_base = base_url.strip_suffix("/v1").unwrap().to_owned();
    let bare_workspace = tempfile::tempdir().unwrap();
    let bare_exec = clean_cli(home.path())
        .args([
            "-C",
            bare_workspace.path().to_str().unwrap(),
            "exec",
            "--base-url",
            &bare_base,
            "--api-key",
            secret,
            "ping-bare",
        ])
        .output()
        .await
        .unwrap();
    let bare_stdout = String::from_utf8(bare_exec.stdout).unwrap();
    let bare_stderr = String::from_utf8(bare_exec.stderr).unwrap();
    assert!(
        bare_exec.status.success(),
        "stdout: {bare_stdout}\nstderr: {bare_stderr}"
    );
    assert!(
        bare_stdout.contains("AUTO_DISCOVERY_OK"),
        "stdout: {bare_stdout}"
    );
}
