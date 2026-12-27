use serde_json::{Value, json};
use std::{
    process::{Child, Command, Stdio},
    time::Duration,
};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn background_workflow_rejects_invalid_or_conflicting_bindings() {
    for bindings in [
        vec!["launch=mcp-echo"],
        vec!["launch=mcp-echo@current"],
        vec!["launch=mcp-echo@*"],
        vec!["launch=mcp-echo@preview-1"],
        vec!["=mcp-echo@1"],
        vec!["launch=mcp-echo@1@2"],
        vec!["launch=mcp-echo@1=2"],
        vec!["launch=missing@1"],
        vec!["launch=mcp-echo@2"],
        vec!["confirm=mcp-echo@1"],
        vec!["launch=mcp-echo@1", "launch=wait-demo@1"],
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_ruza"));
        command
            .args(["serve", "--database"])
            .arg(dir.path().join("test.db"));
        for binding in bindings {
            command.args(["--background-workflow", binding]);
        }
        let output = command.output().unwrap();
        assert!(!output.status.success());
        assert!(!output.stderr.is_empty());
    }
}

#[tokio::test]
async fn background_workflow_catalog_and_published_agent_configuration() {
    let dir = tempfile::tempdir().unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_ruza"))
            .args(["serve", "--database"])
            .arg(dir.path().join("test.db"))
            .arg("--bind")
            .arg(address.to_string())
            .args([
                "--background-workflow",
                "launch_echo=mcp-echo@1",
                "--background-workflow",
                "launch_wait=wait-demo@1",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::new();
    let base = format!("http://{address}/v1");
    let catalog: Value = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(
                server.0.try_wait().unwrap().is_none(),
                "server exited early"
            );
            if let Ok(response) = client.get(format!("{base}/catalog")).send().await
                && response.status().is_success()
            {
                break response.json().await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    for tool_id in ["launch_echo", "launch_wait"] {
        let tool = catalog["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|tool| tool["id"] == tool_id)
            .unwrap();
        assert_eq!(tool["version"], "1");
        assert_eq!(tool["output_schema"]["required"], json!(["task_id"]));
    }
    assert_eq!(
        catalog["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|tool| tool["id"] == "launch_echo")
            .unwrap()["input_schema"]["required"],
        json!(["input"])
    );

    let config = json!({
        "model_ref": {"id":"demo","version":"1"},
        "instructions":"Use the explicitly authorized tools.",
        "tool_refs":[{"kind":"tool","id":"launch_echo","version":"1"}]
    });
    let draft = client
        .put(format!("{base}/config/agents/background-parent/draft"))
        .json(&json!({"expected_revision":0,"config":config}))
        .send()
        .await
        .unwrap();
    assert!(
        draft.status().is_success(),
        "{}",
        draft.text().await.unwrap()
    );
    let published = client
        .post(format!("{base}/config/agents/background-parent/publish"))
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
    // Admission materializes the published definition using its exact tool version.
    let run = client
        .post(format!("{base}/runs"))
        .json(
            &json!({"request_id":"configured-background", "thread_id":thread["id"],
            "target":reference,"input":"hello"}),
        )
        .send()
        .await
        .unwrap();
    assert!(run.status().is_success(), "{}", run.text().await.unwrap());
    let draft: Value = client
        .get(format!("{base}/config/agents/background-parent/draft"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(draft["draft"]["config"]["tool_refs"], config["tool_refs"]);
}
