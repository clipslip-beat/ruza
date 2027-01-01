use ruza::{
    Error, Registry, RunStatus, Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode,
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

#[cfg(all(unix, feature = "iroh"))]
#[tokio::test]
async fn iroh_serve_binds_outbound_identity_without_exported_agents() {
    use std::process::{Child, Command, Stdio};

    struct ChildGuard(Child);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("outbound.db");
    let key_path = dir.path().join("node.key");
    let key = ruza_server::iroh::key::load_or_create(&key_path).unwrap();
    let reserve = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reserve.local_addr().unwrap();
    drop(reserve);
    let mut child = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_ruza"))
            .args(["serve", "--database"])
            .arg(&database)
            .arg("--bind")
            .arg(address.to_string())
            .args(["--iroh", "--iroh-key"])
            .arg(&key_path)
            .arg("--iroh-allow")
            .arg(key.public().to_string())
            .args(["--token-env", "RUZA_TEST_IROH_TOKEN"])
            .env("RUZA_TEST_IROH_TOKEN", "local-outbound-test")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(child.0.try_wait().unwrap().is_none(), "server exited early");
            if client
                .get(format!("http://{address}/v1/catalog"))
                .bearer_auth("local-outbound-test")
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    // A fresh process must retain the outbound identity even when no Agent ALPN was exported.
    assert_eq!(unsafe { libc::kill(child.0.id() as i32, libc::SIGTERM) }, 0);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                assert!(status.success());
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let runtime = Runtime::open(&database, Registry::new()).await.unwrap();
    let other = iroh::SecretKey::from_bytes(&[42; 32]).public();
    assert!(matches!(
        runtime.bind_delegation_identity(&other.to_string()).await,
        Err(Error::Conflict(_))
    ));
    runtime
        .bind_delegation_identity(&key.public().to_string())
        .await
        .unwrap();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn process_sigterm_releases_database_for_restart() {
    use std::process::{Child, Command, Stdio};
    struct ChildGuard(Child);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("restart.db");
    let reserve = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reserve.local_addr().unwrap();
    drop(reserve);
    let start = || {
        ChildGuard(
            Command::new(env!("CARGO_BIN_EXE_ruza"))
                .arg("serve")
                .arg("--database")
                .arg(&database)
                .arg("--bind")
                .arg(address.to_string())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        )
    };
    let client = reqwest::Client::new();
    let base = format!("http://{address}");
    let wait_ready = || async {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if client
                    .get(format!("{base}/v1/catalog"))
                    .send()
                    .await
                    .is_ok_and(|r| r.status().is_success())
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
    };
    let mut child = start();
    wait_ready().await;
    let thread: Value = client
        .post(format!("{base}/v1/threads"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let run: Value = client
        .post(format!("{base}/v1/runs"))
        .json(&json!({
            "request_id": "restart",
            "thread_id": thread["id"],
            "target": {"kind": "workflow", "id": "demo"},
            "input": "hello"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = run["id"].as_str().unwrap().to_owned();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: Value = client
                .get(format!("{base}/v1/runs/{id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if state["status"] == "suspended"
                && !state["pending_approvals"].as_array().unwrap().is_empty()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let (socket, _) =
        tokio_tungstenite::connect_async(format!("ws://{address}/v1/runs/{id}/events/ws?after=0"))
            .await
            .unwrap();
    assert!(
        Command::new("kill")
            .args(["-TERM", &child.0.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    let status = tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(status.success());
    drop(socket);
    drop(child);
    let _restarted = start();
    wait_ready().await;
    let restored: Value = client
        .get(format!("{base}/v1/runs/{id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(restored["status"], "suspended");
    let approval = restored["pending_approvals"][0]["call_id"]
        .as_str()
        .unwrap();
    assert_eq!(
        client
            .post(format!("{base}/v1/runs/{id}/tool-calls/{approval}/approve"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: Value = client
                .get(format!("{base}/v1/runs/{id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if state["status"] == "success" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

#[cfg(feature = "mcp")]
#[tokio::test]
async fn mcp_stdio_real_process_lists_and_executes_whitelisted_workflow() {
    use std::process::Stdio;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("mcp.db");
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_ruza"))
        .arg("mcp")
        .arg("--database")
        .arg(&database)
        .arg("--workflow")
        .arg("mcp-echo")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap()).lines();
    async fn send(stdin: &mut tokio::process::ChildStdin, value: Value) {
        stdin
            .write_all(format!("{value}\n").as_bytes())
            .await
            .unwrap();
    }
    async fn receive(
        stdout: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
    ) -> Value {
        let line = tokio::time::timeout(Duration::from_secs(5), stdout.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        serde_json::from_str(&line).unwrap()
    }
    send(&mut stdin, json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"ruza-test","version":"1"}}})).await;
    assert_eq!(receive(&mut stdout).await["id"], 1);
    send(
        &mut stdin,
        json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
    )
    .await;
    send(
        &mut stdin,
        json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
    )
    .await;
    let list = receive(&mut stdout).await;
    assert_eq!(list["result"]["tools"][0]["name"], "mcp-echo");
    send(&mut stdin, json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"mcp-echo","arguments":{"text":"hello"}}})).await;
    let result = receive(&mut stdout).await;
    assert_eq!(result["id"], 3);
    assert_ne!(result["result"]["isError"], true);
    assert!(result.to_string().contains("hello"));
    drop(stdin);
    assert!(
        tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    let reopened = Runtime::open(&database, Registry::new()).await.unwrap();
    reopened.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(reopened);
    let denied = tokio::process::Command::new(env!("CARGO_BIN_EXE_ruza"))
        .arg("mcp")
        .arg("--database")
        .arg(dir.path().join("denied.db"))
        .arg("--workflow")
        .arg("demo")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .unwrap();
    assert!(!denied.success());
}

#[cfg(feature = "mcp")]
#[tokio::test]
async fn dropping_mcp_connection_cleans_up_child_and_database_lock() {
    use ruza::mcp::{McpConnection, StdioConfig};
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("mcp-client.db");
    let connection = McpConnection::connect(StdioConfig {
        namespace: "test".into(),
        command: env!("CARGO_BIN_EXE_ruza").into(),
        args: vec![
            "mcp".into(),
            "--database".into(),
            database.to_str().unwrap().into(),
            "--workflow".into(),
            "mcp-echo".into(),
        ],
        allowed_tools: vec!["mcp-echo".into()],
        timeout: Duration::from_secs(5),
    })
    .await
    .unwrap();
    assert!(Runtime::open(&database, Registry::new()).await.is_err());
    drop(connection);
    let reopened = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(runtime) = Runtime::open(&database, Registry::new()).await {
                break runtime;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    reopened.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn new_scaffolds_paths_with_spaces_and_refuses_overwrite() {
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path().join("nested").join("my ruza project");
    let repository = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap();
    async fn invoke(
        project: &std::path::Path,
        repository: &std::path::Path,
    ) -> std::process::Output {
        tokio::process::Command::new(env!("CARGO_BIN_EXE_ruza"))
            .arg("new")
            .arg(project)
            .arg("--sdk-path")
            .arg(repository)
            .output()
            .await
            .unwrap()
    }
    let first = invoke(&project, &repository).await;
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    let manifest: toml::Value = toml::from_str(
        &tokio::fs::read_to_string(project.join("Cargo.toml"))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        manifest["dependencies"]["ruza"]["path"].as_str().unwrap(),
        repository.join("crates/ruza").to_str().unwrap()
    );
    assert_eq!(
        manifest["dependencies"]["serde"]["features"][0].as_str(),
        Some("derive")
    );
    assert_eq!(manifest["dependencies"]["serde_json"].as_str(), Some("1"));
    assert_eq!(manifest["profile"]["dev"]["debug"].as_integer(), Some(0));
    assert_eq!(
        manifest["profile"]["dev"]["incremental"].as_bool(),
        Some(false)
    );
    assert_eq!(manifest["profile"]["test"]["debug"].as_integer(), Some(0));
    assert_eq!(
        manifest["profile"]["test"]["incremental"].as_bool(),
        Some(false)
    );
    let source = tokio::fs::read_to_string(project.join("src/main.rs"))
        .await
        .unwrap();
    assert!(source.contains("Workflow::new("), "{source}");
    assert_eq!(
        tokio::fs::read_to_string(project.join("rust-toolchain.toml"))
            .await
            .unwrap(),
        tokio::fs::read_to_string(repository.join("rust-toolchain.toml"))
            .await
            .unwrap()
    );
    let second = invoke(&project, &repository).await;
    assert!(!second.status.success());

    let missing = invoke(&dir.path().join("other"), dir.path()).await;
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("crates/ruza"));
    assert!(!dir.path().join("other").exists());
}

#[tokio::test]
async fn new_depends_on_the_matching_crates_io_release_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path().join("my-app");
    let created = tokio::process::Command::new(env!("CARGO_BIN_EXE_ruza"))
        .arg("new")
        .arg(&project)
        .output()
        .await
        .unwrap();
    assert!(
        created.status.success(),
        "{}",
        String::from_utf8_lossy(&created.stderr)
    );
    let read = |path: std::path::PathBuf| -> toml::Value {
        toml::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
    };
    let manifest = read(project.join("Cargo.toml"));
    for name in ["ruza", "ruza-server"] {
        assert_eq!(
            manifest["dependencies"][name].as_str(),
            Some(env!("CARGO_PKG_VERSION"))
        );
    }
    // The derive macro only works with the SDK's own major version of schemars.
    let own = read(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml"));
    let used = own["dependencies"]["schemars"].as_str().unwrap();
    assert_eq!(
        manifest["dependencies"]["schemars"].as_str(),
        used.split('.').next()
    );
    assert_eq!(
        manifest["package"]["rust-version"].as_str(),
        Some(env!("CARGO_PKG_RUST_VERSION"))
    );
    let ignored = std::fs::read_to_string(project.join(".gitignore")).unwrap();
    assert!(ignored.contains("ruza.db"), "{ignored}");
    assert_eq!(
        read(project.join("rust-toolchain.toml"))["toolchain"]["channel"].as_str(),
        Some(env!("CARGO_PKG_RUST_VERSION"))
    );
}

#[cfg(unix)]
#[tokio::test]
async fn dev_keeps_old_process_after_build_failure_and_restarts_after_success() {
    use std::os::unix::fs::PermissionsExt;
    use std::process::Stdio;
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path().join("project with spaces");
    let bin = dir.path().join("bin");
    tokio::fs::create_dir_all(project.join("src"))
        .await
        .unwrap();
    tokio::fs::create_dir_all(&bin).await.unwrap();
    tokio::fs::write(
        project.join("Cargo.toml"),
        "[package]\nname='fixture'\nversion='0.1.0'\n",
    )
    .await
    .unwrap();
    let source = project.join("src/main.rs");
    tokio::fs::write(&source, "initial").await.unwrap();
    let executable = project.join("fixture-server");
    tokio::fs::write(
        &executable,
        "#!/bin/sh\ntrap 'exit 0' TERM\necho $$ >> starts\nwhile :; do sleep 0.1; done\n",
    )
    .await
    .unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o755)).unwrap();
    let artifact =
        json!({"reason":"compiler-artifact","target":{"kind":["bin"]},"executable":executable})
            .to_string();
    let fake_cargo = bin.join("cargo");
    tokio::fs::write(
        &fake_cargo,
        format!("#!/bin/sh\nif [ -f fail ]; then exit 1; fi\nprintf '%s\\n' '{artifact}'\n"),
    )
    .await
    .unwrap();
    std::fs::set_permissions(&fake_cargo, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let mut dev = tokio::process::Command::new(env!("CARGO_BIN_EXE_ruza"))
        .arg("dev")
        .arg("--project")
        .arg(&project)
        .env("PATH", path)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    async fn wait_count(path: &std::path::Path, count: usize) {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let text = tokio::fs::read_to_string(path).await.unwrap_or_default();
                if text.lines().count() >= count {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .unwrap();
    }
    let starts = project.join("starts");
    wait_count(&starts, 1).await;
    tokio::fs::write(project.join("fail"), "1").await.unwrap();
    tokio::fs::write(&source, "broken").await.unwrap();
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert_eq!(
        tokio::fs::read_to_string(&starts)
            .await
            .unwrap()
            .lines()
            .count(),
        1
    );
    tokio::fs::remove_file(project.join("fail")).await.unwrap();
    tokio::fs::write(&source, "fixed").await.unwrap();
    wait_count(&starts, 2).await;
    let status = tokio::process::Command::new("kill")
        .args(["-INT", &dev.id().unwrap().to_string()])
        .status()
        .await
        .unwrap();
    assert!(status.success());
    assert!(
        tokio::time::timeout(Duration::from_secs(5), dev.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
}

#[cfg(feature = "mcp")]
#[tokio::test]
async fn mcp_wildcard_registers_every_listed_tool() {
    use ruza::mcp::{McpConnection, StdioConfig};
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("mcp-wildcard.db");
    let connection = McpConnection::connect(StdioConfig {
        namespace: "local".into(),
        command: env!("CARGO_BIN_EXE_ruza").into(),
        args: vec![
            "mcp".into(),
            "--database".into(),
            database.to_str().unwrap().into(),
            "--workflow".into(),
            "mcp-echo".into(),
        ],
        allowed_tools: vec!["*".into()],
        timeout: Duration::from_secs(10),
    })
    .await
    .unwrap();
    assert_eq!(connection.tool_ids(), ["local__mcp-echo"]);
    let mut registry = Registry::new();
    connection
        .register_tools_with_approval(&mut registry, "1", true)
        .unwrap();
}

const PROVIDER_ENV_VARS: &[&str] = &[
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "GEMINI_API_KEY",
    "DEEPSEEK_API_KEY",
    "OPENROUTER_API_KEY",
    "MINIMAX_API_KEY",
    "GROQ_API_KEY",
    "MISTRAL_API_KEY",
    "XAI_API_KEY",
    "OLLAMA_API_KEY",
    "RUZA_API_KEY",
    "RUZA_MODEL",
    "RUZA_BASE_URL",
    "RUZA_SERVER",
    "RUZA_TOKEN",
];

fn clean_cli_command(home: &std::path::Path) -> tokio::process::Command {
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_ruza"));
    cmd.env("RUZA_HOME", home);
    for var in PROVIDER_ENV_VARS {
        cmd.env_remove(var);
    }
    cmd
}

#[tokio::test]
async fn doctor_json_reports_config_workspace_sandbox_credentials_and_mcp() {
    let home = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    tokio::fs::write(workspace.path().join("AGENTS.md"), "# Follow conventions\n")
        .await
        .unwrap();
    tokio::fs::write(
        home.path().join("config.toml"),
        "model = \"openai/gpt-5\"\n\
         base_url = \"https://api.example.com/v1\"\n\
         max_subagents = 6\n\
         \n\
         [mcp_servers.docs]\n\
         command = \"echo\"\n",
    )
    .await
    .unwrap();

    let output = clean_cli_command(home.path())
        .env("GEMINI_API_KEY", "dummy-doctor-probe-secret")
        .arg("-C")
        .arg(workspace.path())
        .arg("doctor")
        .arg("--json")
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(!stdout.contains("dummy-doctor-probe-secret"));
    assert!(!stderr.contains("dummy-doctor-probe-secret"));

    let report: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(report["config"]["status"], "ok");
    assert_eq!(report["config"]["exists"], true);
    assert_eq!(report["workspace"]["valid"], true);
    assert_eq!(report["workspace"]["instruction_file"], "AGENTS.md");
    assert_eq!(report["workspace"]["agents_md"], true);
    assert_eq!(report["workspace"]["lock"], "free");
    assert_eq!(report["sandbox"]["configured"], "workspace-write");
    assert!(matches!(
        report["sandbox"]["backend"].as_str(),
        Some("seatbelt" | "landlock" | "none")
    ));
    assert_eq!(report["model"]["configured"], "openai/gpt-5");
    assert_eq!(report["model"]["base_url"], "https://api.example.com/v1");
    assert_eq!(report["model"]["ready"], false);
    assert_eq!(report["model"]["subagents"], true);
    assert_eq!(report["model"]["max_subagents"], 6);
    assert_eq!(report["model"]["credentials"]["OPENAI_API_KEY"], false);
    assert_eq!(report["model"]["credentials"]["GEMINI_API_KEY"], true);
    assert_eq!(report["mcp"]["count"], 1);
    assert_eq!(report["mcp"]["servers"], json!(["docs"]));
}

#[tokio::test]
async fn exec_offline_and_keyless_sessions_rename_and_archive() {
    let home = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    tokio::fs::write(workspace.path().join("README.md"), "# Offline test\n")
        .await
        .unwrap();

    let exec_out = clean_cli_command(home.path())
        .arg("-C")
        .arg(workspace.path())
        .arg("exec")
        .arg("--offline")
        .arg("inspect workspace")
        .output()
        .await
        .unwrap();
    assert!(
        exec_out.status.success(),
        "{}",
        String::from_utf8_lossy(&exec_out.stderr)
    );
    let reply = String::from_utf8(exec_out.stdout).unwrap();
    assert!(reply.contains("Offline mode active"), "{reply}");

    // `ruza sessions` works instantaneously with zero configured models or API keys.
    let list_out = clean_cli_command(home.path())
        .arg("-C")
        .arg(workspace.path())
        .arg("sessions")
        .arg("--json")
        .output()
        .await
        .unwrap();
    assert!(
        list_out.status.success(),
        "{}",
        String::from_utf8_lossy(&list_out.stderr)
    );
    let threads: Vec<Value> = serde_json::from_slice(&list_out.stdout).unwrap();
    assert_eq!(threads.len(), 1);
    let thread_id = threads[0]["id"].as_str().unwrap().to_owned();

    let rename_out = clean_cli_command(home.path())
        .arg("-C")
        .arg(workspace.path())
        .args(["sessions", "rename", &thread_id, "Renamed Offline Session"])
        .output()
        .await
        .unwrap();
    assert!(
        rename_out.status.success(),
        "{}",
        String::from_utf8_lossy(&rename_out.stderr)
    );

    let plain_list = clean_cli_command(home.path())
        .arg("-C")
        .arg(workspace.path())
        .arg("sessions")
        .output()
        .await
        .unwrap();
    assert!(plain_list.status.success());
    let plain_stdout = String::from_utf8(plain_list.stdout).unwrap();
    assert!(plain_stdout.contains(&thread_id), "{plain_stdout}");
    assert!(
        plain_stdout.contains("Renamed Offline Session"),
        "{plain_stdout}"
    );

    let archive_out = clean_cli_command(home.path())
        .arg("-C")
        .arg(workspace.path())
        .args(["sessions", "archive", &thread_id])
        .output()
        .await
        .unwrap();
    assert!(
        archive_out.status.success(),
        "{}",
        String::from_utf8_lossy(&archive_out.stderr)
    );

    let active_after_archive: Vec<Value> = serde_json::from_slice(
        &clean_cli_command(home.path())
            .arg("-C")
            .arg(workspace.path())
            .args(["sessions", "--json"])
            .output()
            .await
            .unwrap()
            .stdout,
    )
    .unwrap();
    assert!(active_after_archive.is_empty());

    let archived_list: Vec<Value> = serde_json::from_slice(
        &clean_cli_command(home.path())
            .arg("-C")
            .arg(workspace.path())
            .args(["sessions", "--archived", "--json"])
            .output()
            .await
            .unwrap()
            .stdout,
    )
    .unwrap();
    assert_eq!(archived_list.len(), 1);
    assert_eq!(archived_list[0]["id"], thread_id);
    assert_eq!(archived_list[0]["archived"], true);

    let unarchive_out = clean_cli_command(home.path())
        .arg("-C")
        .arg(workspace.path())
        .args(["sessions", "archive", &thread_id, "--unarchive"])
        .output()
        .await
        .unwrap();
    assert!(
        unarchive_out.status.success(),
        "{}",
        String::from_utf8_lossy(&unarchive_out.stderr)
    );

    let restored_list: Vec<Value> = serde_json::from_slice(
        &clean_cli_command(home.path())
            .arg("-C")
            .arg(workspace.path())
            .args(["sessions", "--json"])
            .output()
            .await
            .unwrap()
            .stdout,
    )
    .unwrap();
    assert_eq!(restored_list.len(), 1);
    assert_eq!(restored_list[0]["id"], thread_id);
    assert_eq!(restored_list[0]["archived"], false);

    // Deleting asks first, and takes the copies kept for undo along.
    let sessions = |args: &[&str]| {
        let mut command = clean_cli_command(home.path());
        command.arg("-C").arg(workspace.path()).arg("sessions");
        command.args(args);
        command.output()
    };
    let refused = sessions(&["delete", &thread_id]).await.unwrap();
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("--yes"));
    let projects = home.path().join("projects");
    let project = std::fs::read_dir(projects).unwrap().next().unwrap();
    let project = project.unwrap().path();
    let run = {
        let runtime = Runtime::open(project.join("ruza.db"), Registry::new());
        let runs = runtime.await.unwrap().list_runs(None).await.unwrap();
        runs[0].id.to_string()
    };
    for name in [run.as_str(), "run_of_another_session"] {
        std::fs::create_dir_all(project.join("checkpoints").join(name)).unwrap();
    }
    // A copy goes on by itself: in one step, or created first.
    let picture = home.path().join("shot.png");
    std::fs::write(&picture, b"\x89PNG").unwrap();
    let copied = sessions(&["fork", &thread_id]).await.unwrap();
    let copied = String::from_utf8(copied.stdout).unwrap();
    assert!(
        copied.contains("Renamed Offline Session (fork)"),
        "{copied}"
    );
    let forked = clean_cli_command(home.path())
        .arg("-C")
        .arg(workspace.path())
        .args([
            "exec",
            "--offline",
            "--session",
            &thread_id,
            "--fork",
            "try",
        ])
        .arg("--image")
        .arg(&picture)
        .output()
        .await
        .unwrap();
    assert!(
        forked.status.success(),
        "{}",
        String::from_utf8_lossy(&forked.stderr)
    );
    let copies = sessions(&["--json"]).await.unwrap().stdout;
    let copies: Vec<Value> = serde_json::from_slice(&copies).unwrap();
    assert_eq!(copies.len(), 3);
    let mut pictures = 0;
    for copy in copies.iter().filter(|it| it["id"] != thread_id) {
        let id = copy["id"].as_str().unwrap();
        let export = sessions(&["export", id]).await.unwrap().stdout;
        pictures += usize::from(String::from_utf8(export).unwrap().contains("iVBORw=="));
        let deleted = sessions(&["delete", id, "--yes"]).await.unwrap();
        assert!(deleted.status.success());
    }
    assert_eq!(pictures, 1);

    let export = sessions(&["export", &thread_id]).await.unwrap().stdout;
    let file = home.path().join("session.json");
    std::fs::write(&file, export).unwrap();
    let deleted = sessions(&["delete", &thread_id, "--yes"]).await.unwrap();
    assert!(
        deleted.status.success(),
        "{}",
        String::from_utf8_lossy(&deleted.stderr)
    );
    let copies = std::fs::read_dir(project.join("checkpoints")).unwrap();
    let copies: Vec<_> = copies.map(|copy| copy.unwrap().file_name()).collect();
    assert_eq!(copies, ["run_of_another_session"]);
    let left = sessions(&["--json"]).await.unwrap().stdout;
    assert_eq!(
        serde_json::from_slice::<Vec<Value>>(&left).unwrap().len(),
        0
    );

    // The file brings it back, and the conversation goes on.
    let imported = sessions(&["import", file.to_str().unwrap()]).await.unwrap();
    assert!(
        imported.status.success(),
        "{}",
        String::from_utf8_lossy(&imported.stderr)
    );
    let back = sessions(&["--json"]).await.unwrap().stdout;
    let back: Vec<Value> = serde_json::from_slice(&back).unwrap();
    assert_eq!(back[0]["id"], thread_id);
    assert_eq!(back[0]["title"], "Renamed Offline Session");
    let next = clean_cli_command(home.path())
        .arg("-C")
        .arg(workspace.path())
        .args(["exec", "--offline", "--session", &thread_id, "go on"])
        .output()
        .await
        .unwrap();
    assert!(
        next.status.success(),
        "{}",
        String::from_utf8_lossy(&next.stderr)
    );
}

#[tokio::test]
async fn serve_openai_model_starts_without_duplicate_model_ref_conflict() {
    use std::process::Stdio;
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("serve-openai.db");
    let reserve = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reserve.local_addr().unwrap();
    drop(reserve);

    let mut child = clean_cli_command(dir.path())
        .env("OPENAI_API_KEY", "sk-dummy-startup-check")
        .arg("serve")
        .arg("--database")
        .arg(&database)
        .arg("--bind")
        .arg(address.to_string())
        .arg("--openai-model")
        .arg("gpt-5")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let client = reqwest::Client::new();
    let base = format!("http://{address}");
    let catalog: Value = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                let mut stderr = String::new();
                if let Some(mut pipe) = child.stderr.take() {
                    use tokio::io::AsyncReadExt;
                    let _ = pipe.read_to_string(&mut stderr).await;
                }
                panic!("ruza serve exited early ({status}): {stderr}");
            }
            if let Ok(resp) = client.get(format!("{base}/v1/catalog")).send().await
                && resp.status().is_success()
            {
                break resp.json().await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    let openai_agent = catalog["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|agent| agent["id"] == "openai")
        .expect("openai agent must be registered");
    assert!(openai_agent["unavailable_reason"].is_null());

    let sources: Value = client
        .get(format!("{base}/v1/model-sources"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        sources["models"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["reference"]["id"] == "openai" && m["available"] == true)
    );

    child.kill().await.unwrap();
}

#[tokio::test]
async fn resolve_reconciles_unknown_calls_by_thread_or_run_id() {
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("resolve.db");
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("flaky_step", "1", false, |_, _| {
            Err(Error::Internal("simulated transport drop".into()))
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "flaky-flow",
            "1",
            WorkflowNode::tool("step", "flaky_step"),
        ))
        .unwrap();

    let runtime = Arc::new(Runtime::open(&database, registry).await.unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server_runtime = runtime.clone();
    let server_task = tokio::spawn(ruza_server::serve_with_shutdown(
        listener,
        server_runtime,
        ruza_server::ServerConfig::default(),
        async move {
            let _ = stop_rx.await;
        },
    ));

    let thr1 = runtime
        .create_thread(Some("First".into()), None)
        .await
        .unwrap();
    let run1 = runtime
        .start(StartRun::new(
            "req-resolve-1",
            thr1.id.clone(),
            Target::new(TargetKind::Workflow, "flaky-flow"),
            json!("payload-1"),
        ))
        .await
        .unwrap();
    let thr2 = runtime
        .create_thread(Some("Second".into()), None)
        .await
        .unwrap();
    let run2 = runtime
        .start(StartRun::new(
            "req-resolve-2",
            thr2.id.clone(),
            Target::new(TargetKind::Workflow, "flaky-flow"),
            json!("payload-2"),
        ))
        .await
        .unwrap();

    let wait_unknown = |id: ruza::RunId| {
        let runtime = runtime.clone();
        async move {
            tokio::time::timeout(Duration::from_secs(5), async move {
                loop {
                    let current = runtime.get_run(&id).await.unwrap();
                    if current.status == RunStatus::OutcomeUnknown {
                        break current;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .unwrap()
        }
    };
    let unknown1 = wait_unknown(run1.id.clone()).await;
    let unknown2 = wait_unknown(run2.id.clone()).await;
    assert_eq!(unknown1.unknown_calls.len(), 1);
    assert_eq!(unknown2.unknown_calls.len(), 1);
    let call2_id = unknown2.unknown_calls[0].call_id.clone();

    let base_url = format!("http://{address}");

    // 1. Resolve via `thr_...` without specifying CALL_ID, marking as `--failed`.
    let out1 = clean_cli_command(dir.path())
        .args(["--server", &base_url, "resolve", &thr1.id, "--failed"])
        .output()
        .await
        .unwrap();
    assert!(
        out1.status.success(),
        "{}",
        String::from_utf8_lossy(&out1.stderr)
    );
    let stdout1 = String::from_utf8(out1.stdout).unwrap();
    assert!(stdout1.contains(run1.id.as_str()), "{stdout1}");
    assert!(stdout1.contains("failed"), "{stdout1}");
    assert_eq!(
        runtime.get_run(&run1.id).await.unwrap().status,
        RunStatus::Failed
    );

    // 2. Resolve via explicit run and call IDs with `--output <JSON>`.
    let out2 = clean_cli_command(dir.path())
        .args([
            "resolve",
            "--server",
            &base_url,
            &run2.id,
            &call2_id,
            "--output",
            "\"recovered-value\"",
            "--json",
        ])
        .output()
        .await
        .unwrap();
    assert!(
        out2.status.success(),
        "{}",
        String::from_utf8_lossy(&out2.stderr)
    );
    let settled = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run2.id).await.unwrap();
            if current.status == RunStatus::Success {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(settled.completed_output(), Some(json!("recovered-value")));

    // 3. `--end` records the result without continuing the run, and needs a result to record.
    let run3 = runtime
        .start(StartRun::new(
            "req-resolve-3",
            thr2.id.clone(),
            Target::new(TargetKind::Workflow, "flaky-flow"),
            json!("payload-3"),
        ))
        .await
        .unwrap();
    wait_unknown(run3.id.clone()).await;
    let resolve = |extra: &[&str]| {
        let mut command = clean_cli_command(dir.path());
        command
            .args(["resolve", "--server", &base_url, &run3.id, "--end"])
            .args(extra);
        command
    };
    let missing = resolve(&[]).output().await.unwrap();
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("--end records a result"));
    let ended = resolve(&["--output", "\"ran once\""])
        .output()
        .await
        .unwrap();
    assert!(
        ended.status.success(),
        "{}",
        String::from_utf8_lossy(&ended.stderr)
    );
    assert_eq!(
        runtime.get_run(&run3.id).await.unwrap().status,
        RunStatus::Canceled
    );

    let _ = stop_tx.send(());
    let _ = server_task.await;
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[cfg(feature = "mcp")]
#[tokio::test]
async fn mcp_stdio_exposes_non_interactive_agent_via_mcp_agent_flag() {
    use ruza::mcp::{McpConnection, StdioConfig};
    let dir = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let database = dir.path().join("mcp-agent.db");
    let connection = McpConnection::connect(StdioConfig {
        namespace: "sub".into(),
        command: env!("CARGO_BIN_EXE_ruza").into(),
        args: vec![
            "mcp".into(),
            "--database".into(),
            database.to_str().unwrap().into(),
            "-C".into(),
            workspace.path().to_str().unwrap().into(),
            "--offline".into(),
            "--mcp-agent".into(),
            "ruza-explorer".into(),
        ],
        allowed_tools: vec!["ruza-explorer".into()],
        timeout: Duration::from_secs(10),
    })
    .await
    .unwrap();
    assert_eq!(connection.tool_ids(), ["sub__ruza-explorer"]);
}

#[tokio::test]
async fn serve_stops_with_a_reason_when_the_bot_cannot_start() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let platform = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = platform.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = platform.accept().await.unwrap();
            let _ = socket.read(&mut [0; 4096]).await;
            let answer = r#"{"code":10014,"msg":"app id not exists"}"#;
            let head = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                answer.len()
            );
            let _ = socket.write_all((head + answer).as_bytes()).await;
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("feishu.json");
    for (agent, reason) in [("openai", "10014"), ("nobody", "the agent nobody")] {
        let settings = serde_json::json!({
            "app_id": "cli_1", "app_secret_env": "FEISHU_APP_SECRET", "agent": agent,
            "allowed_senders": [], "base_url": format!("http://{address}"),
        });
        std::fs::write(&file, settings.to_string()).unwrap();
        let serving = clean_cli_command(dir.path())
            .env("OPENAI_API_KEY", "sk-dummy-startup-check")
            .env("FEISHU_APP_SECRET", "s3cret")
            .args(["serve", "--bind", "127.0.0.1:0", "--openai-model", "gpt-5"])
            .arg("--database")
            .arg(dir.path().join("bot.db"))
            .arg("--feishu")
            .arg(&file)
            .kill_on_drop(true)
            .output();
        let output = tokio::time::timeout(Duration::from_secs(20), serving)
            .await
            .expect("it goes on without its bot")
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{stderr}");
        assert!(
            stderr.contains(reason) && !stderr.contains("s3cret"),
            "{stderr}"
        );
    }
}
