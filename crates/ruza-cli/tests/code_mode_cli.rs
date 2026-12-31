#![cfg(feature = "code-mode")]

use ruza::{Registry, Runtime, code_mode::CodeModeCallStatus};
use serde_json::{Value, json};
use std::{
    io::{Read, Write},
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

fn cli_binary() -> PathBuf {
    std::env::var_os("RUZA_TEST_CLI_BINARY")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_ruza")))
}

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct ModelFixture {
    base: String,
    requests: Arc<Mutex<Vec<Value>>>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl ModelFixture {
    fn start(code: String) -> Self {
        Self::start_with_delay(code, Duration::ZERO)
    }

    fn start_with_delay(code: String, result_delay: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let captured = requests.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let thread = std::thread::spawn(move || {
            while !stopped.load(Ordering::Relaxed) {
                let (mut socket, _) = match listener.accept() {
                    Ok(value) => value,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(error) => panic!("{error}"),
                };
                socket.set_nonblocking(false).unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut bytes = Vec::new();
                let (header_end, length) = loop {
                    let mut buf = [0; 4096];
                    let count = socket.read(&mut buf).unwrap();
                    assert!(count > 0);
                    bytes.extend_from_slice(&buf[..count]);
                    if let Some(offset) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&bytes[..offset]);
                        let length = headers
                            .lines()
                            .find_map(|line| {
                                let (name, value) = line.split_once(':')?;
                                name.eq_ignore_ascii_case("content-length")
                                    .then(|| value.trim().parse::<usize>().unwrap())
                            })
                            .unwrap();
                        break (offset + 4, length);
                    }
                };
                while bytes.len() < header_end + length {
                    let mut buf = [0; 4096];
                    let count = socket.read(&mut buf).unwrap();
                    assert!(count > 0);
                    bytes.extend_from_slice(&buf[..count]);
                }
                let request: Value =
                    serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap();
                let result = request["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .rev()
                    .find_map(|message| {
                        message["content"]
                            .as_array()?
                            .iter()
                            .find(|part| part["type"] == "tool_result")
                            .cloned()
                    });
                captured.lock().unwrap().push(request);
                let mut events = vec![
                    json!({"type":"message_start","message":{"id":"cli-fixture","type":"message","role":"assistant","model":"fixture","content":[],"usage":{"input_tokens":1,"output_tokens":0}}}),
                ];
                if let Some(result) = result {
                    std::thread::sleep(result_delay);
                    events.extend([
                        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
                        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":result["content"].to_string()}}),
                        json!({"type":"content_block_stop","index":0}),
                        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}),
                    ]);
                } else {
                    events.extend([
                        json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"cli-script","name":"execute_js","input":{}}}),
                        json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":json!({"code":code}).to_string()}}),
                        json!({"type":"content_block_stop","index":0}),
                        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":1}}),
                    ]);
                }
                events.push(json!({"type":"message_stop"}));
                let body: String = events
                    .into_iter()
                    .map(|event| format!("data: {event}\n\n"))
                    .collect();
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            }
        });
        Self {
            base,
            requests,
            stop,
            thread: Some(thread),
        }
    }
}
impl Drop for ModelFixture {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.thread.take().unwrap().join();
    }
}

async fn catalog(client: &reqwest::Client, base: &str, server: &mut Process) -> Value {
    catalog_with_timeout(client, base, server, Duration::from_secs(15)).await
}

async fn catalog_with_timeout(
    client: &reqwest::Client,
    base: &str,
    server: &mut Process,
    timeout: Duration,
) -> Value {
    tokio::time::timeout(timeout, async {
        loop {
            assert!(server.0.try_wait().unwrap().is_none(), "server exited");
            if let Ok(response) = client.get(format!("{base}/catalog")).send().await
                && response.status().is_success()
            {
                break response.json().await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn bare_serve_code_mode_adds_only_the_wrapper_to_the_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut toolsets = Vec::new();
    for enabled in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let mut command = Command::new(cli_binary());
        command
            .args(["serve", "--database"])
            .arg(dir.path().join(format!("{enabled}.db")))
            .arg("--bind")
            .arg(address.to_string())
            .env_remove("RUZA_MODEL")
            .env_remove("RUZA_OPENAI_MODEL")
            .env_remove("RUZA_ANTHROPIC_MODEL")
            .stdout(Stdio::null())
            .stderr(Stdio::inherit());
        if enabled {
            command.arg("--code-mode");
        }
        let mut server = Process(command.spawn().unwrap());
        let value = catalog(&client, &format!("http://{address}/v1"), &mut server).await;
        let tools: std::collections::BTreeSet<String> = value["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["id"].as_str().unwrap().to_owned())
            .collect();
        assert!(!tools.contains("shell"));
        assert!(!tools.contains("write_file"));
        toolsets.push(tools);
    }
    let mut expected = toolsets.remove(0);
    expected.insert("execute_js".into());
    assert_eq!(toolsets[0], expected);
}

#[tokio::test]
async fn cli_code_mode_uses_dynamic_results_and_preserves_nested_ledger_on_replay() {
    assert_dynamic_code_mode(None).await;
}

#[cfg(feature = "code-mode-wasm")]
#[tokio::test]
#[ignore = "requires a built JavaScript component and allows time for cold component compilation"]
async fn cli_wasm_code_mode_executes_dynamic_reads_and_preserves_nested_ledger() {
    let component = std::env::var_os("RUZA_TEST_CODE_MODE_WASM_COMPONENT")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../examples/code-mode-component/artifacts/js.component.wasm")
        });
    assert_dynamic_code_mode(Some(&component)).await;
}

async fn assert_dynamic_code_mode(wasm: Option<&Path>) {
    let dir = tempfile::tempdir().unwrap();
    let manifest = format!("{}.txt", uuid::Uuid::new_v4());
    let first = format!("{}.txt", uuid::Uuid::new_v4());
    let second = format!("{}.txt", uuid::Uuid::new_v4());
    std::fs::write(dir.path().join(&manifest), format!("{first}\n{second}\n")).unwrap();
    std::fs::write(dir.path().join(&first), "17\n").unwrap();
    std::fs::write(dir.path().join(&second), "26\n").unwrap();
    let code = format!(
        r#"
const listing = await tools.call("read_file", {{path: {}}});
const paths = listing.trim().split("\n").map(line => line.split("\t")[1]);
const values = [];
for (const path of paths) {{
    const content = await tools.call("read_file", {{path}});
    values.push(Number(content.trim().split("\t")[1]));
}}
return {{sum: values.reduce((a, b) => a + b, 0), count: values.length}};
"#,
        json!(manifest)
    );
    let fixture = ModelFixture::start(code);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let database = dir.path().join("serve.db");
    let mut command = Command::new(cli_binary());
    command
        .args(["serve", "--database"])
        .arg(&database)
        .arg("--bind")
        .arg(address.to_string())
        .args(["--model", "anthropic/fixture", "--base-url"])
        .arg(&fixture.base)
        .arg("--cd")
        .arg(dir.path())
        .env("ANTHROPIC_API_KEY", "fixture-key")
        .env("NO_PROXY", "127.0.0.1,localhost")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    match wasm {
        Some(component) => {
            command.arg("--code-mode-wasm").arg(component);
        }
        None => {
            command.arg("--code-mode");
        }
    }
    let mut server = Process(command.spawn().unwrap());
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let base = format!("http://{address}/v1");
    let startup_timeout = if wasm.is_some() {
        Duration::from_secs(240)
    } else {
        Duration::from_secs(15)
    };
    let catalog = catalog_with_timeout(&client, &base, &mut server, startup_timeout).await;
    assert!(
        catalog["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["id"] == "execute_js" && tool["version"] == "1")
    );
    let agent = catalog["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|agent| agent["id"] == "ruza")
        .unwrap();
    let configured = json!({
        "model_ref": {"id":"ruza", "version":agent["version"]},
        "instructions":"Use execute_js and return its derived result.",
        "tool_refs":[
            {"kind":"tool","id":"execute_js","version":"1"},
            {"kind":"tool","id":"read_file","version":"1"}
        ]
    });
    let draft = client
        .put(format!("{base}/config/agents/script-reader/draft"))
        .json(&json!({"expected_revision":0, "config":configured}))
        .send()
        .await
        .unwrap();
    assert!(
        draft.status().is_success(),
        "{}",
        draft.text().await.unwrap()
    );
    let published = client
        .post(format!("{base}/config/agents/script-reader/publish"))
        .json(&json!({"expected_revision":1}))
        .send()
        .await
        .unwrap();
    assert!(
        published.status().is_success(),
        "{}",
        published.text().await.unwrap()
    );
    let reference: Value = published.json().await.unwrap();
    let thread: Value = client
        .post(format!("{base}/threads"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let request = json!({"request_id":"cli-code-mode-dynamic", "thread_id":thread["id"], "target":reference,"input":manifest});
    let run: Value = client
        .post(format!("{base}/runs"))
        .json(&request)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = &ruza::RunId::from(run["id"].as_str().unwrap());
    let terminal: Value = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let run: Value = client
                .get(format!("{base}/runs/{id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if run["status"] == "success"
                || run["status"] == "failed"
                || run["status"] == "outcome_unknown"
            {
                break run;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(terminal["status"], "success", "{terminal}");
    assert!(terminal["output"].to_string().contains("43"), "{terminal}");
    let replay: Value = client
        .post(format!("{base}/runs"))
        .json(&request)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(replay["id"], run["id"]);
    assert_eq!(fixture.requests.lock().unwrap().len(), 2);
    let api = ruza_client::ApiClient::new(ruza_client::ConnectionConfig {
        base_url: format!("http://{address}"),
        token: String::new(),
    })
    .unwrap();
    let projected = api.code_mode_calls(id, None).await.unwrap();
    assert_eq!(projected.len(), 3);
    let outer = &projected[0].outer_call_id;
    assert_eq!(api.code_mode_calls(id, Some(outer)).await.unwrap().len(), 3);
    assert!(
        api.code_mode_calls(id, Some("another-run:call"))
            .await
            .unwrap()
            .is_empty()
    );
    let other_thread: Value = client
        .post(format!("{base}/threads"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let other_run: Value = client
        .post(format!("{base}/runs"))
        .json(&json!({
            "request_id":"other-code-mode-run", "thread_id":other_thread["id"],
            "target":{"kind":"agent","id":"demo-agent","version":"1"}, "input":"other"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        api.code_mode_calls(other_run["id"].as_str().unwrap(), Some(outer))
            .await
            .unwrap()
            .is_empty()
    );
    #[cfg(unix)]
    {
        assert_eq!(
            unsafe { libc::kill(server.0.id() as i32, libc::SIGTERM) },
            0
        );
        assert!(server.0.wait().unwrap().success());
    }
    #[cfg(not(unix))]
    {
        server.0.kill().unwrap();
        server.0.wait().unwrap();
    }
    let runtime = Runtime::open(&database, Registry::new()).await.unwrap();
    let calls = runtime.list_code_mode_calls(id, None).await.unwrap();
    assert_eq!(calls.len(), 3);
    for call in &calls {
        assert_eq!(call.status, CodeModeCallStatus::Completed);
        assert_eq!(call.tool_id, "read_file");
    }
    assert_eq!(calls[0].input["path"], manifest);
    assert_eq!(calls[1].input["path"], first);
    assert_eq!(calls[2].input["path"], second);
    let replay: ruza::StartRun = serde_json::from_value(request).unwrap();
    assert_eq!(runtime.start(replay).await.unwrap().id, id);
    assert_eq!(
        runtime.list_code_mode_calls(id, None).await.unwrap().len(),
        3
    );
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    eprintln!(
        "CLI Code Mode: derived sum=43, nested reads=3, model requests=2, HTTP and cold replay preserved run and ledger"
    );

    if wasm.is_some() {
        eprintln!(
            "Wasmtime CLI: one component compilation, actual dynamic JavaScript execution, aggregate and nested ledger verified"
        );
        return;
    }

    // Both command positions use the same session option and register the local wrapper.
    for prefix in [vec!["--code-mode", "exec"], vec!["exec", "--code-mode"]] {
        let output = Command::new(cli_binary())
            .args(prefix)
            .args(["--model", "anthropic/fixture", "--base-url"])
            .arg(&fixture.base)
            .args(["--no-subagents", "--cd"])
            .arg(dir.path())
            .arg("--timeout")
            .arg("20")
            .arg(&manifest)
            .env(
                "RUZA_HOME",
                dir.path().join(format!("home-{}", uuid::Uuid::new_v4())),
            )
            .env("ANTHROPIC_API_KEY", "fixture-key")
            .env("NO_PROXY", "127.0.0.1,localhost")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("43"),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
    }
    assert_eq!(fixture.requests.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn cli_code_mode_write_approval_survives_restart_without_repeating_tools() {
    for approved in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let manifest = format!("{}.txt", uuid::Uuid::new_v4());
        let source = format!("{}.txt", uuid::Uuid::new_v4());
        let destination = format!("{}.txt", uuid::Uuid::new_v4());
        let value = uuid::Uuid::new_v4().to_string();
        std::fs::write(dir.path().join(&manifest), &source).unwrap();
        std::fs::write(dir.path().join(&source), &value).unwrap();
        let reversed: String = value.chars().rev().collect();
        let code = format!(
            r#"
const listing = await tools.call("read_file", {{path: {}}});
const path = listing.trim().split("\t")[1];
const result = await tools.call("read_file", {{path}});
const value = result.trim().split("\t")[1];
const derived = value.split("").reverse().join("");
await tools.call("write_file", {{path: {}, content: derived}});
return {{derived, length: derived.length}};
"#,
            json!(manifest),
            json!(destination)
        );
        let fixture = ModelFixture::start(code);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let database = dir.path().join("write.db");
        let spawn = || {
            Process(
                Command::new(cli_binary())
                    .args(["serve", "--database"])
                    .arg(&database)
                    .arg("--bind")
                    .arg(address.to_string())
                    .args(["--model", "anthropic/fixture", "--base-url"])
                    .arg(&fixture.base)
                    .arg("--cd")
                    .arg(dir.path())
                    .arg("--code-mode")
                    .env("ANTHROPIC_API_KEY", "fixture-key")
                    .env("NO_PROXY", "127.0.0.1,localhost")
                    .stdout(Stdio::null())
                    .stderr(Stdio::inherit())
                    .spawn()
                    .unwrap(),
            )
        };
        let mut server = spawn();
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let base = format!("http://{address}/v1");
        let catalog = catalog(&http, &base, &mut server).await;
        let agent = catalog["agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|agent| agent["id"] == "ruza")
            .unwrap();
        assert_eq!(
            catalog["agents"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|entry| entry["id"] == "ruza")
                .count(),
            1
        );
        let target = json!({"kind":"agent","id":"ruza","version":agent["version"]});
        let thread: Value = http
            .post(format!("{base}/threads"))
            .json(&json!({}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let request = json!({"request_id":"write-script", "thread_id":thread["id"], "target":target, "input":manifest});
        let run: Value = http
            .post(format!("{base}/runs"))
            .json(&request)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let id = run["id"].as_str().unwrap();
        let api = ruza_client::ApiClient::new(ruza_client::ConnectionConfig {
            base_url: format!("http://{address}"),
            token: String::new(),
        })
        .unwrap();
        let pending = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let run = api.run(id).await.unwrap();
                if let Some(approval) = run.pending_approvals.first() {
                    break approval.clone();
                }
                assert!(
                    !matches!(
                        run.status.as_str(),
                        "failed" | "success" | "outcome_unknown"
                    ),
                    "{run:?}"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(pending.tool_id, "write_file");
        assert_eq!(pending.definition_version, "1-approval");
        assert_eq!(
            pending.input,
            json!({"path":destination,"content":reversed})
        );
        assert!(!dir.path().join(&destination).exists());
        let events = api.events(id, 0).await.unwrap();
        let event = events
            .events
            .iter()
            .find(|event| {
                event.event_type == "tool-call-approval"
                    && event.payload["tool_call_id"] == pending.call_id
            })
            .expect("the ordinary approval stream must expose the concrete nested call");
        assert_eq!(event.payload["tool_name"], "write_file");
        assert_eq!(event.payload["args"], pending.input);
        assert_eq!(
            event.payload["approval"]["definition_version"],
            "1-approval"
        );
        let calls = api.code_mode_calls(id, None).await.unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[2].id, pending.call_id);
        assert_eq!(calls[2].status, ruza_client::CodeModeCallStatus::Pending);
        {
            let requests = fixture.requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            let system = requests[0]["system"].to_string();
            assert!(
                system.contains("require_approval: true suspends the script"),
                "{system}"
            );
            assert!(
                system.contains("it does not execute before approval"),
                "{system}"
            );
            assert!(
                !system.contains("edits, shell commands and remote delegates are unavailable"),
                "{system}"
            );
            let wrapper = requests[0]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .find(|tool| tool["name"] == "execute_js")
                .unwrap();
            let description = wrapper["description"].as_str().unwrap();
            assert!(
                description.contains("\"name\":\"write_file\""),
                "{description}"
            );
            assert!(
                description.contains("\"require_approval\":true"),
                "{description}"
            );
        }
        std::fs::write(dir.path().join(&manifest), "not-the-original-source.txt").unwrap();
        std::fs::write(dir.path().join(&source), "changed-after-suspension").unwrap();
        drop(server);
        server = spawn();
        catalog_with_timeout(&http, &base, &mut server, Duration::from_secs(20)).await;
        let recovered = api.run(id).await.unwrap();
        assert_eq!(recovered.pending_approvals[0].call_id, pending.call_id);
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        if approved {
            api.approve(id, &pending.call_id).await.unwrap();
        } else {
            api.decline(id, &pending.call_id, Some("keep the workspace unchanged"))
                .await
                .unwrap();
        }
        let terminal = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let run = api.run(id).await.unwrap();
                if matches!(
                    run.status.as_str(),
                    "success" | "failed" | "outcome_unknown"
                ) {
                    break run;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(terminal.status, "success", "{terminal:?}");
        let modified = if approved {
            assert_eq!(
                std::fs::read_to_string(dir.path().join(&destination)).unwrap(),
                reversed
            );
            assert!(
                terminal.output.to_string().contains(&reversed),
                "{terminal:?}"
            );
            Some(
                std::fs::metadata(dir.path().join(&destination))
                    .unwrap()
                    .modified()
                    .unwrap(),
            )
        } else {
            assert!(!dir.path().join(&destination).exists());
            None
        };
        let calls = api.code_mode_calls(id, None).await.unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(
            calls[2].status,
            if approved {
                ruza_client::CodeModeCallStatus::Completed
            } else {
                ruza_client::CodeModeCallStatus::Denied
            }
        );
        assert_eq!(fixture.requests.lock().unwrap().len(), 2);
        for _ in 0..2 {
            if approved {
                api.approve(id, &pending.call_id).await.unwrap();
            } else {
                api.decline(id, &pending.call_id, Some("keep the workspace unchanged"))
                    .await
                    .unwrap();
            }
        }
        drop(server);
        server = spawn();
        catalog_with_timeout(&http, &base, &mut server, Duration::from_secs(20)).await;
        let replay: Value = http
            .post(format!("{base}/runs"))
            .json(&request)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(replay["id"], run["id"]);
        assert_eq!(api.code_mode_calls(id, None).await.unwrap().len(), 3);
        assert_eq!(fixture.requests.lock().unwrap().len(), 2);
        if let Some(modified) = modified {
            assert_eq!(
                std::fs::metadata(dir.path().join(&destination))
                    .unwrap()
                    .modified()
                    .unwrap(),
                modified
            );
        } else {
            assert!(!dir.path().join(&destination).exists());
        }
        eprintln!(
            "CLI Code Mode write: approved={approved}, dynamic reads=2, write entries=1, model requests=2; pending and completed cold restart and repeated decision preserved ledger and filesystem"
        );
    }
}

#[tokio::test]
async fn resolve_script_child_uses_normal_cli_and_preserves_exact_output() {
    use ruza::{
        AgentDefinition, AgentModel, Error, LanguageModel, RunStatus, StartRun, Target, TargetKind,
    };
    use std::sync::atomic::AtomicUsize;

    #[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
    struct WriteOutput {
        value: i64,
    }

    let fixture = ModelFixture::start(
        "const result=await tools.call('write_record',{value:37}); return {answer:result.value+5};"
            .into(),
    );
    let mut registry = Registry::new();
    registry.register_code_mode("execute_js", "1").unwrap();
    let writes = Arc::new(AtomicUsize::new(0));
    let observed = writes.clone();
    registry
        .register_tool::<Value, WriteOutput, _>("write_record", "7", true, move |_, _| {
            observed.fetch_add(1, Ordering::SeqCst);
            Err(Error::Internal(
                "side effect requires operator reconciliation".into(),
            ))
        })
        .unwrap();
    let model = rig_core::providers::anthropic::AnthropicConfig::new("fixture-key")
        .with_base_url(&fixture.base)
        .client()
        .completion("fixture");
    registry
        .register_agent(
            AgentDefinition::new(
                "reconciler",
                "1",
                AgentModel::instance("fixture", LanguageModel::from_rig(model)),
            )
            .with_tools(vec!["execute_js", "write_record"]),
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("reconcile.db"), registry)
            .await
            .unwrap(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(ruza_server::serve_with_shutdown(
        listener,
        runtime.clone(),
        ruza_server::ServerConfig::default(),
        async {
            let _ = stop_rx.await;
        },
    ));
    let api = ruza_client::ApiClient::new(ruza_client::ConnectionConfig {
        base_url: base.clone(),
        token: String::new(),
    })
    .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let started = runtime
        .start(StartRun::new(
            "resolve-child-cli",
            thread.id,
            Target::new(TargetKind::Agent, "reconciler"),
            json!("write once"),
        ))
        .await
        .unwrap();
    let pending = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let run = api.run(&started.id).await.unwrap();
            if let Some(approval) = run.pending_approvals.first() {
                break approval.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    api.approve(&started.id, &pending.call_id).await.unwrap();
    let unknown = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let run = api.run(&started.id).await.unwrap();
            if run.status == "outcome_unknown" {
                break run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(unknown.unknown_calls.len(), 1, "{unknown:?}");
    let child = &unknown.unknown_calls[0];
    assert_eq!(child.call_id, pending.call_id);
    assert_eq!(child.tool_id, "write_record");
    assert_eq!(child.input, json!({"value":37}));
    let run_cli = |output: Option<&str>| {
        let mut command = tokio::process::Command::new(cli_binary());
        command.args(["resolve", "--server", &base, &started.id]);
        if let Some(output) = output {
            command.args([&child.call_id, "--output", output, "--json"]);
        }
        command
            .current_dir(dir.path())
            .env("HOME", dir.path())
            .env("NO_PROXY", "127.0.0.1,localhost");
        command
    };
    let inspection = run_cli(None).output().await.unwrap();
    assert!(
        inspection.status.success(),
        "{}",
        String::from_utf8_lossy(&inspection.stderr)
    );
    let listing = String::from_utf8(inspection.stdout).unwrap();
    assert!(listing.contains("write_record@7"), "{listing}");
    assert!(listing.contains(&child.call_id), "{listing}");
    assert!(listing.contains("37"), "{listing}");
    let invalid = run_cli(Some("{\"value\":\"invalid\"}"))
        .output()
        .await
        .unwrap();
    assert!(!invalid.status.success());
    assert!(
        String::from_utf8_lossy(&invalid.stderr).contains("422"),
        "{}",
        String::from_utf8_lossy(&invalid.stderr)
    );
    assert_eq!(
        api.run(&started.id).await.unwrap().unknown_calls[0].call_id,
        child.call_id
    );
    let confirmed = "{\"value\":79}";
    for _ in 0..2 {
        let result = run_cli(Some(confirmed)).output().await.unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
    }
    let conflict = run_cli(Some("{\"value\":80}")).output().await.unwrap();
    assert!(!conflict.status.success());
    assert!(
        String::from_utf8_lossy(&conflict.stderr).contains("409"),
        "{}",
        String::from_utf8_lossy(&conflict.stderr)
    );
    let settled = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let run = runtime.get_run(&started.id).await.unwrap();
            if matches!(run.status, RunStatus::Success | RunStatus::Failed) {
                break run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(settled.status, RunStatus::Success, "{settled:?}");
    assert!(
        settled
            .completed_output()
            .unwrap()
            .to_string()
            .contains("84"),
        "{settled:?}"
    );
    let calls = api.code_mode_calls(&started.id, None).await.unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].output, Some(json!({"value":79})));
    assert!(calls[0].reconciled_at.is_some());
    assert_eq!(writes.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.requests.lock().unwrap().len(), 2);
    eprintln!(
        "CLI child resolve: real tool/version/input/child ID, exact JSON output=79 -> JS answer=84; identical twice accepted, changed output 409; writes=1, child rows=1, model requests=2"
    );
    let _ = stop_tx.send(());
    server.await.unwrap().unwrap();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn local_resolve_waits_for_quiescence_and_admin_replays_receipts() {
    for later_approval in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        let workspace = dir.path().join("workspace");
        std::fs::create_dir_all(&workspace).unwrap();
        let workspace = workspace.canonicalize().unwrap();
        let after = if later_approval {
            "await tools.call('write_file',{path:'derived.txt',content:result+'|resumed'}); return result;"
        } else {
            "return {answer:result+'|resumed'};"
        };
        let fixture = ModelFixture::start_with_delay(
            format!(
                "const result=await tools.call('shell',{{command:'printf effect >> effect.txt; sleep 1'}}); {after}"
            ),
            Duration::from_millis(250),
        );
        let local_command = || {
            let mut command = tokio::process::Command::new(cli_binary());
            command
                .current_dir(&workspace)
                .env("RUZA_HOME", &home)
                .env("HOME", &home)
                .env_remove("RUZA_MODEL")
                .env_remove("RUZA_SERVER")
                .env_remove("RUZA_TOKEN")
                .env("ANTHROPIC_API_KEY", "fixture-key")
                .env("NO_PROXY", "127.0.0.1,localhost");
            command
        };
        std::fs::create_dir_all(&home).unwrap();
        // Titles would add a model request this test counts.
        std::fs::write(
            home.join("config.toml"),
            "sandbox = \"off\"\ntitles = false\n",
        )
        .unwrap();
        let mut master_fd = -1;
        let mut slave_fd = -1;
        // SAFETY: openpty initializes both descriptors; each is immediately owned by one File.
        assert_eq!(
            unsafe {
                libc::openpty(
                    &mut master_fd,
                    &mut slave_fd,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                )
            },
            0
        );
        use std::os::fd::FromRawFd;
        let mut terminal = unsafe { std::fs::File::from_raw_fd(master_fd) };
        let input = unsafe { std::fs::File::from_raw_fd(slave_fd) };
        let mut seed = local_command();
        seed.args([
            "exec",
            "--model",
            "anthropic/fixture",
            "--base-url",
            &fixture.base,
            "--code-mode",
            "--json",
            "perform effect",
        ])
        .stdin(Stdio::from(input))
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
        let mut process = Process(seed.as_std_mut().spawn().unwrap());
        terminal.write_all(b"y\n").unwrap();
        tokio::time::timeout(Duration::from_secs(15), async {
            while !workspace.join("effect.txt").exists() {
                assert!(
                    process.0.try_wait().unwrap().is_none(),
                    "local exec exited before writing its effect"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        process.0.kill().unwrap();
        process.0.wait().unwrap();
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let project = std::fs::read_dir(home.join("projects"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let database = project.join("ruza.db");
        let inspect = local_command()
            .args(["resolve", "--json"])
            .output()
            .await
            .unwrap();
        assert!(
            inspect.status.success(),
            "{}",
            String::from_utf8_lossy(&inspect.stderr)
        );
        let unknown: Value = serde_json::from_slice(&inspect.stdout).unwrap();
        let id = &ruza::RunId::from(unknown[0]["id"].as_str().unwrap());
        let child = unknown[0]["unknown_calls"][0]["call_id"].as_str().unwrap();
        assert_eq!(unknown[0]["unknown_calls"][0]["tool_id"], "shell");
        let confirmed = "\"reconciled-result\"";
        for _ in 0..2 {
            let completed = tokio::time::timeout(
                Duration::from_secs(20),
                local_command()
                    .args([
                        "resolve",
                        id,
                        child,
                        "--output",
                        confirmed,
                        "--json",
                        "--model",
                        "anthropic/fixture",
                        "--base-url",
                        &fixture.base,
                        "--code-mode",
                    ])
                    .output(),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(
                completed.status.success(),
                "{}",
                String::from_utf8_lossy(&completed.stderr)
            );
            let completed: Value = serde_json::from_slice(&completed.stdout).unwrap();
            if later_approval {
                assert_eq!(completed["status"], "suspended", "{completed}");
                assert_eq!(completed["pending_approvals"][0]["tool_id"], "write_file");
                assert_eq!(
                    completed["pending_approvals"][0]["input"]["content"],
                    "reconciled-result|resumed"
                );
                assert_ne!(completed["pending_approvals"][0]["call_id"], child);
            } else {
                assert_eq!(completed["status"], "success", "{completed}");
                assert!(
                    completed["output"]
                        .to_string()
                        .contains("reconciled-result|resumed"),
                    "{completed}"
                );
            }
        }
        assert_eq!(
            std::fs::read_to_string(workspace.join("effect.txt")).unwrap(),
            "effect"
        );
        assert_eq!(
            fixture.requests.lock().unwrap().len(),
            if later_approval { 1 } else { 2 }
        );
        let replay = local_command()
            .args(["resolve", id, child, "--output", confirmed, "--json"])
            .output()
            .await
            .unwrap();
        assert!(
            replay.status.success(),
            "{}",
            String::from_utf8_lossy(&replay.stderr)
        );
        let inspection = local_command()
            .args(["resolve", id, "--json"])
            .output()
            .await
            .unwrap();
        assert!(
            inspection.status.success(),
            "{}",
            String::from_utf8_lossy(&inspection.stderr)
        );
        let admin = Runtime::open_admin(&database).await.unwrap();
        let persisted = admin.get_run(id).await.unwrap();
        assert_eq!(
            persisted.status,
            if later_approval {
                ruza::RunStatus::Suspended
            } else {
                ruza::RunStatus::Success
            }
        );
        let rows = admin.list_code_mode_calls(id, None).await.unwrap();
        assert_eq!(rows.len(), if later_approval { 2 } else { 1 });
        assert_eq!(rows[0].output, Some(json!("reconciled-result")));
        admin.shutdown(Duration::from_secs(5)).await.unwrap();
        eprintln!(
            "local resolve cold process: exact child completed twice; keyless receipt replay+inspection preserved state; later_approval={later_approval}; effect retained once"
        );
    }
}
