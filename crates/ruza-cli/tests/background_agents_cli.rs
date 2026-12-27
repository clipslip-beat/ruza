#![cfg(all(feature = "iroh", unix))]
//! Real CLI discovery and offline restart with a pinned remote background binding.

use ruza::network::{AgentGrant, AgentProtocol, AgentVerb};
use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Registry, Runtime, ScriptedTurn,
};
use serde_json::Value;
use std::{path::Path, process::Stdio, sync::Arc, time::Duration};
use tokio::process::Command;

#[tokio::test]
async fn discover_once_then_restart_with_remote_offline_and_explicit_tool_permissions() {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("parent.key");
    let key = ruza_server::iroh::key::load_or_create(&key_path).unwrap();
    let mut registry = Registry::new();
    registry
        .register_agent(AgentDefinition::new(
            "worker",
            "1",
            AgentModel::Scripted {
                turns: vec![ScriptedTurn::text("done")],
            },
        ))
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("remote.db"), registry)
            .await
            .unwrap(),
    );
    let endpoint = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .relay_mode(iroh::RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")
        .unwrap()
        .bind()
        .await
        .unwrap();
    let agent = DefinitionRef {
        kind: DefinitionKind::Agent,
        id: "worker".into(),
        version: "1".into(),
    };
    let protocol = AgentProtocol::new(
        runtime.clone(),
        &endpoint,
        vec![AgentGrant {
            peer: key.public(),
            agent: agent.clone(),
            verbs: vec![AgentVerb::Describe],
        }],
    )
    .await
    .unwrap();
    let router = protocol
        .register(iroh::protocol::Router::builder(endpoint.clone()))
        .unwrap()
        .spawn();
    let output = tokio::time::timeout(
        Duration::from_secs(20),
        Command::new(env!("CARGO_BIN_EXE_ruza"))
            .args(["agent-binding", "--endpoint"])
            .arg(endpoint.id().to_string())
            .arg("--address")
            .arg(endpoint.addr().ip_addrs().next().unwrap().to_string())
            .arg("--key")
            .arg(&key_path)
            .args(["--agent", "worker@1", "--tool", "launch_worker@2"])
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let config: Value = serde_json::from_slice(&output.stdout).unwrap();
    let description = runtime.describe_agent(&agent).await.unwrap();
    assert_eq!(config[0]["binding"]["max_steps"], description.max_steps);
    assert_eq!(
        config[0]["binding"]["definition_hash"],
        description.definition_hash
    );
    assert_eq!(
        config[0]["binding"]["address"]["node"]["workspace"],
        serde_json::to_value(description.workspace).unwrap()
    );
    assert_eq!(config[0]["tool_version"], "2");
    let config_path = dir.path().join("background.json");
    std::fs::write(&config_path, &output.stdout).unwrap();
    router.shutdown().await.unwrap();
    endpoint.close().await;
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);

    // The remote peer is now entirely offline. Both normal starts must remain local.
    for _ in 0..2 {
        start_and_stop(
            dir.path(),
            &key_path,
            &config_path,
            &key.public().to_string(),
        )
        .await;
    }
    assert_eq!(
        ruza_server::iroh::key::load_or_create(&key_path)
            .unwrap()
            .public(),
        key.public()
    );
}

async fn start_and_stop(dir: &Path, key: &Path, config: &Path, peer: &str) {
    let reserve = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reserve.local_addr().unwrap();
    drop(reserve);
    let mut child = Command::new(env!("CARGO_BIN_EXE_ruza"))
        .args(["serve", "--database"])
        .arg(dir.join("parent.db"))
        .arg("--bind")
        .arg(address.to_string())
        .args(["--iroh", "--iroh-key"])
        .arg(key)
        .args([
            "--iroh-allow",
            peer,
            "--token-env",
            "RUZA_BACKGROUND_CLI_TOKEN",
        ])
        .arg("--background-agents")
        .arg(config)
        .env("RUZA_BACKGROUND_CLI_TOKEN", "local-only-test-token")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(300))
        .build()
        .unwrap();
    let catalog: Value = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(child.try_wait().unwrap().is_none(), "serve exited early");
            if let Ok(response) = client
                .get(format!("http://{address}/v1/catalog"))
                .bearer_auth("local-only-test-token")
                .send()
                .await
                && response.status().is_success()
            {
                break response.json().await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        catalog["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["id"] == "launch_worker" && tool["version"] == "2")
    );
    let response = client
        .get(format!(
            "http://{address}/v1/definitions/agent/demo-agent/versions/1"
        ))
        .bearer_auth("local-only-test-token")
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let tools: Value = response.json().await.unwrap();
    assert!(
        !serde_json::to_string(&tools)
            .unwrap()
            .contains("launch_worker")
    );
    assert_eq!(
        unsafe { libc::kill(child.id().unwrap() as i32, libc::SIGTERM) },
        0
    );
    let status = tokio::time::timeout(Duration::from_secs(15), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success());
}

#[test]
fn background_config_requires_iroh_and_discovery_requires_existing_key() {
    let dir = tempfile::tempdir().unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_ruza"))
        .args(["serve", "--background-agents", "missing.json"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("--iroh"));
    let missing = dir.path().join("missing.key");
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_ruza"))
        .args(["agent-binding", "--endpoint"])
        .arg(iroh::SecretKey::from_bytes(&[7; 32]).public().to_string())
        .arg("--key")
        .arg(&missing)
        .args(["--agent", "worker@1", "--tool", "launch@1"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(!missing.exists());

    let malformed = dir.path().join("invalid.json");
    let database = dir.path().join("not-created.db");
    std::fs::write(
        &malformed,
        r#"[{"tool_id":"launch","tool_version":"1","binding":{},"bearer":"private-sentinel"}]"#,
    )
    .unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_ruza"))
        .args(["serve", "--iroh", "--database"])
        .arg(&database)
        .arg("--background-agents")
        .arg(&malformed)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("invalid background Agent JSON configuration"));
    assert!(!stderr.contains("private-sentinel"));
    assert!(!database.exists());
}
