#![cfg(all(feature = "iroh", unix))]
//! Acceptance of the real CLI native node configuration, graceful shutdown and persistent public-key binding.

use ruza::{Registry, Runtime};
use std::{path::Path, process::Stdio, time::Duration};
use tokio::{net::TcpListener, process::Command};

const TOKEN_ENV: &str = "RUZA_NODE_CLI_TEST_TOKEN";
const TOKEN: &str = "native-node-cli-test";

fn server_command(directory: &Path, key: &Path, bind: &str, peer: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ruza"));
    command
        .current_dir(directory)
        .kill_on_drop(true)
        .env(TOKEN_ENV, TOKEN)
        .args([
            "serve",
            "--database",
            "node.db",
            "--bind",
            bind,
            "--token-env",
            TOKEN_ENV,
            "--iroh",
            "--iroh-key",
        ])
        .arg(key)
        .args([
            "--iroh-allow",
            peer,
            "--agent-export",
            "demo-agent@1",
            "--agent-allow",
            peer,
        ]);
    command
}

#[tokio::test]
async fn cli_exports_exact_agent_and_rejects_key_change_after_graceful_restart() {
    let directory = tempfile::tempdir().unwrap();
    let key = directory.path().join("node.key");
    let secret = ruza_server::iroh::key::load_or_create(&key).unwrap();
    let peer = iroh::SecretKey::from_bytes(&[9; 32]).public().to_string();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bind = listener.local_addr().unwrap().to_string();
    drop(listener);
    let stderr_path = directory.path().join("serve.stderr");
    let stderr = std::fs::File::create(&stderr_path).unwrap();
    let mut child = server_command(directory.path(), &key, &bind, &peer)
        .stdout(Stdio::null())
        .stderr(stderr)
        .spawn()
        .unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(300))
        .build()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                panic!(
                    "native node failed to start {status}: {}",
                    std::fs::read_to_string(&stderr_path).unwrap()
                );
            }
            if let Ok(response) = client
                .get(format!("http://{bind}/v1/catalog"))
                .bearer_auth(TOKEN)
                .send()
                .await
            {
                assert_eq!(response.status(), 200);
                let catalog: serde_json::Value = response.json().await.unwrap();
                assert!(
                    catalog["agents"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|agent| agent["id"] == "demo-agent")
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("real CLI node startup timed out");
    // SIGTERM checks the normal lifecycle; on failure paths `kill_on_drop` cleans up the child process.
    assert_eq!(
        unsafe { libc::kill(child.id().unwrap() as i32, libc::SIGTERM) },
        0
    );
    let status = tokio::time::timeout(Duration::from_secs(15), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(
        status.success(),
        "CLI shutdown failed: {}",
        std::fs::read_to_string(&stderr_path).unwrap()
    );
    assert!(TcpListener::bind(&bind).await.is_ok());
    let runtime = Runtime::open(directory.path().join("node.db"), Registry::new())
        .await
        .unwrap();
    runtime
        .bind_delegation_identity(&secret.public().to_string())
        .await
        .unwrap();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    let changed_key = directory.path().join("changed.key");
    let changed = ruza_server::iroh::key::load_or_create(&changed_key).unwrap();
    assert_ne!(secret.public(), changed.public());
    let output = tokio::time::timeout(
        Duration::from_secs(10),
        server_command(directory.path(), &changed_key, &bind, &peer).output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        !output.status.success(),
        "changing public key on the same workspace must not re-admit old invocations"
    );
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("workspace is already bound to another node identity")
    );
    assert!(output.stdout.is_empty());
    assert!(TcpListener::bind(&bind).await.is_ok());
}
