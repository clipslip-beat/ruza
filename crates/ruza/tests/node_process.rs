#![cfg(all(unix, feature = "iroh"))]
//! Two independent SDK processes talk over real iroh RPC; this test process only orchestrates and sends SIGKILL.
//! The caller barrier wraps the real AgentClient and never fakes remote responses; the offline model proves nothing about real providers.

#[path = "support/remote_background.rs"]
mod remote_background;

use futures::future::BoxFuture;
use iroh::{Endpoint, EndpointAddr, RelayMode, SecretKey, endpoint::presets, protocol::Router};
use ruza::delegation::*;
use ruza::network::{AgentClient, AgentGrant, AgentProtocol, AgentVerb};
use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Registry, Resolution, RunStatus,
    Runtime, ScriptedTurn, StartRun, Target, TargetKind, Workflow, WorkflowNode,
};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::Arc,
    time::{Duration, Instant},
};

fn agent() -> DefinitionRef {
    DefinitionRef {
        kind: DefinitionKind::Agent,
        id: "child".into(),
        version: "1".into(),
    }
}

fn write_json(path: &Path, value: &impl serde::Serialize) {
    let temporary = path.with_extension("writing");
    fs::write(&temporary, serde_json::to_vec(value).unwrap()).unwrap();
    fs::rename(temporary, path).unwrap();
}

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

async fn endpoint(role: &str, mode: &str) -> Endpoint {
    Endpoint::builder(presets::Minimal)
        .secret_key(SecretKey::from_bytes(
            &[if role == "parent" {
                if mode == "new_key" { 33 } else { 11 }
            } else {
                22
            }; 32],
        ))
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")
        .unwrap()
        .bind()
        .await
        .unwrap()
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct EffectInput {
    text: String,
}

fn child_registry(directory: &Path, mode: &str) -> Registry {
    let mut registry = Registry::new();
    let null_output = mode == "null";
    let background_model = directory
        .join("background-parent")
        .exists()
        .then(|| remote_background::model(directory, "child"));
    let directory = directory.to_path_buf();
    let mode = mode.to_owned();
    registry
        .register_async_tool::<EffectInput, String, _, _>(
            "effect",
            "1",
            false,
            move |context, input| {
                let directory = directory.clone();
                let mode = mode.clone();
                async move {
                    assert_eq!(
                        context.request_context(),
                        &json!({}),
                        "parent private context must not propagate"
                    );
                    if mode == "before_effect" {
                        fs::write(directory.join("child.barrier"), "started-before-effect")
                            .unwrap();
                        std::future::pending::<()>().await;
                    }
                    let mut counter = fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(directory.join("effects"))
                        .unwrap();
                    writeln!(counter, "effect").unwrap();
                    counter.sync_all().unwrap();
                    if mode == "after_effect" {
                        fs::write(
                            directory.join("child.barrier"),
                            "effect-before-result-commit",
                        )
                        .unwrap();
                        std::future::pending::<()>().await;
                    }
                    if mode == "commit_result" {
                        fs::write(
                            directory.join("child.barrier"),
                            "effect-before-result-commit",
                        )
                        .unwrap();
                        while !directory.join("tool.release").exists() {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    }
                    Ok(input.text)
                }
            },
        )
        .unwrap();
    let mut definition = AgentDefinition::new(
        "child",
        "1",
        AgentModel::Scripted {
            turns: vec![
                ScriptedTurn::tool_call("effect-call", "effect", json!({"text":"explicit task"})),
                ScriptedTurn::text(if null_output { "null" } else { "child done" }),
            ],
        },
    )
    .with_tools(["effect"]);
    if null_output {
        definition.structured_output = Some(ruza::StructuredOutput {
            schema: json!({"type":"null"}),
            strict: false,
        });
    }
    if let Some(model) = background_model {
        definition.model = model;
    }
    registry.register_agent(definition).unwrap();
    registry
}

struct ControlledTransport {
    client: AgentClient,
    directory: PathBuf,
    mode: String,
}

impl DelegationTransport for ControlledTransport {
    fn local_peer(&self) -> String {
        self.client.local_peer()
    }

    fn request<'a>(
        &'a self,
        node: &'a NodeIdentity,
        request: DelegationRequest,
    ) -> BoxFuture<'a, Result<DelegationResponse, DelegationTransportError>> {
        Box::pin(async move {
            if self.mode == "before_submit" && matches!(request, DelegationRequest::Submit { .. }) {
                fs::write(
                    self.directory.join("parent.barrier"),
                    "intent-before-submit",
                )
                .unwrap();
                while !self.directory.join("parent.release").exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            let response = self.client.request(node, request.clone()).await;
            if let Err(error) = &response {
                write_json(
                    &self.directory.join("rpc-error.json"),
                    &json!({"request":request,"error":error.to_string()}),
                );
            }
            let mut response = response?;
            if matches!(request, DelegationRequest::Observe { .. })
                && matches!(
                    self.mode.as_str(),
                    "receipt_tombstone" | "cursor_regression"
                )
            {
                // Explicit transport-boundary integrity fixture: complete a real RPC first, then inject the fault; never pretend it was a remote response.
                if let DelegationResponse::Snapshot { snapshot }
                | DelegationResponse::Observed { snapshot, .. } = &mut response
                {
                    if self.mode == "receipt_tombstone" {
                        snapshot.receipt = None;
                        snapshot.canceled_before_acceptance = true;
                        snapshot.status = None;
                        snapshot.output = None;
                        snapshot.approvals.clear();
                        snapshot.unknown_call_ids.clear();
                    } else {
                        snapshot.next_cursor = 0;
                    }
                    fs::write(
                        self.directory.join("parent.barrier"),
                        "real-rpc-then-integrity-fixture",
                    )
                    .unwrap();
                }
            }
            let terminal_result = matches!(&response, DelegationResponse::Snapshot { snapshot } | DelegationResponse::Observed { snapshot, .. } if snapshot.status == Some(RunStatus::Success));
            if (self.mode == "after_acceptance"
                && matches!(request, DelegationRequest::Submit { .. }))
                || (matches!(
                    self.mode.as_str(),
                    "after_result" | "agent_before_commit" | "agent_after_commit"
                ) && terminal_result)
            {
                fs::write(
                    self.directory.join("parent.barrier"),
                    "remote-committed-before-parent-apply",
                )
                .unwrap();
                if self.mode.starts_with("agent_") {
                    while !self.directory.join("parent.release").exists() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                } else {
                    std::future::pending::<()>().await;
                }
            }
            Ok(response)
        })
    }
}

fn route(client: &AgentClient, directory: &Path) {
    let Ok(bytes) = fs::read(directory.join("child.ready")) else {
        return;
    };
    let ready: Value = serde_json::from_slice(&bytes).unwrap();
    let address = EndpointAddr::new(
        ready["node"]["public_key"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap(),
    )
    .with_ip_addr(ready["address"].as_str().unwrap().parse().unwrap());
    client.set_route(address).unwrap();
}

#[test]
#[ignore = "run as a separate process by the controlling test"]
fn node_process_worker() {
    let directory = PathBuf::from(std::env::var_os("NODE_TEST_DIRECTORY").unwrap());
    let role = std::env::var("NODE_TEST_ROLE").unwrap();
    let mode = std::env::var("NODE_TEST_MODE").unwrap();
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(async {
        let endpoint = endpoint(&role, &mode).await;
        if role == "child" {
            let name = if mode == "fresh" { "child-new.sqlite" } else { "child.sqlite" };
            let runtime = Arc::new(Runtime::open(directory.join(name), child_registry(&directory, &mode)).await.unwrap());
            let verbs = if mode == "deny" { vec![AgentVerb::Describe] } else {
                vec![AgentVerb::Describe, AgentVerb::Submit, AgentVerb::Query, AgentVerb::Observe, AgentVerb::Cancel]
            };
            let protocol = AgentProtocol::new(runtime.clone(), &endpoint, [11, 33].into_iter().map(|key| AgentGrant {
                peer: SecretKey::from_bytes(&[key; 32]).public(), agent: agent(), verbs: verbs.clone(),
            }).collect()).await.unwrap();
            let router = protocol.register(Router::builder(endpoint.clone())).unwrap().spawn();
            let node = NodeIdentity { public_key: endpoint.id().to_string(), workspace: runtime.workspace_identity().await.unwrap() };
            let description = runtime.describe_agent(&agent()).await.unwrap();
            write_json(&directory.join("child.ready"), &json!({"node":node,"address":endpoint.addr().ip_addrs().next().unwrap().to_string(),"description":description}));
            loop {
                if directory.join("child.resolve").exists() {
                    fs::remove_file(directory.join("child.resolve")).unwrap();
                    for run in runtime.list_runs(None).await.unwrap() {
                        if run.status == RunStatus::OutcomeUnknown {
                            let page = runtime.events(&run.id, 0, 200).await.unwrap();
                            let event = page.events.iter().find(|event| event.event_type == "ruza-tool-outcome-unknown").unwrap();
                            runtime.resolve(&run.id, &event.payload["tool_call_id"].as_str().unwrap().into(), Resolution::Completed { output: json!("manually reconciled") }).await.unwrap();
                        }
                    }
                }
                write_json(&directory.join("child.state"), &json!({"runs":runtime.list_runs(None).await.unwrap()}));
                if directory.join("child.stop").exists() { break; }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            runtime.shutdown(Duration::from_secs(5)).await.unwrap();
            router.shutdown().await.unwrap();
        } else {
            let binding_path = directory.join("binding.json");
            let binding: DelegateBinding = if binding_path.exists() {
                serde_json::from_value(read_json(&binding_path)).unwrap()
            } else {
                let ready = read_json(&directory.join("child.ready"));
                let binding = DelegateBinding {
                    alias: "child".into(),
                    address: AgentAddress::Remote { node: serde_json::from_value(ready["node"].clone()).unwrap(), agent: agent() },
                    definition_hash: ready["description"]["definition_hash"].as_str().unwrap().into(),
                    max_steps: ready["description"]["max_steps"].as_u64().unwrap() as usize,
                };
                write_json(&binding_path, &binding);
                binding
            };
            let mut registry = Registry::new();
            let agent_parent = directory.join("agent-parent").exists();
            if directory.join("background-parent").exists() {
                remote_background::register(&mut registry, &directory, binding.clone());
            } else if agent_parent {
                registry.register_agent(AgentDefinition::new("parent", "1", AgentModel::Scripted { turns: vec![
                    ScriptedTurn::tool_call("remote-call", "delegate_child", json!({"input":"explicit task"})),
                    ScriptedTurn::text("parent final"),
                ] }).with_delegates(vec![binding.clone()])).unwrap();
            } else {
                registry.register_workflow(Workflow::new("parent", "1", WorkflowNode::delegate("delegate", binding.clone()))).unwrap();
            }
            let runtime = Runtime::open(directory.join("parent.sqlite"), registry).await.unwrap();
            if directory.join("background-parent").exists() && directory.join("parent-request.json").exists() {
                // Recovery must tolerate the runtime waking before the host installs its transport.
                tokio::time::sleep(Duration::from_millis(350)).await;
            }
            let client = AgentClient::new(endpoint.clone());
            route(&client, &directory);
            let rejected_key_change = mode == "new_key";
            if rejected_key_change {
                let AgentAddress::Remote { node, .. } = &binding.address else { unreachable!() };
                let description = client.request(node, DelegationRequest::Describe { agent: agent() }).await.unwrap();
                assert!(matches!(description, DelegationResponse::Description { .. }), "new key must genuinely pass remote authorization and not mask identity drift with 403");
            }
            let installed = runtime.set_delegation_transport(Arc::new(ControlledTransport { client: client.clone(), directory: directory.clone(), mode })).await;
            if rejected_key_change {
                let error = installed.expect_err("existing workspace must not continue sending after switching caller identity");
                write_json(&directory.join("parent.state"), &json!({"startup_rejected":true,"remote_authorized":true,"error":error.to_string()}));
                write_json(&directory.join("parent.ready"), &json!({"startup_rejected":true}));
                runtime.shutdown(Duration::from_secs(5)).await.unwrap();
                endpoint.close().await;
                return;
            }
            installed.unwrap();
            let request_path = directory.join("parent-request.json");
            let request: StartRun = if request_path.exists() { serde_json::from_value(read_json(&request_path)).unwrap() } else {
                let thread = runtime.create_thread(None, None).await.unwrap();
                let request = StartRun::new("parent-request", thread.id, Target::new(if agent_parent || directory.join("background-parent").exists() { TargetKind::Agent } else { TargetKind::Workflow }, "parent"), json!("explicit task"))
                    .with_request_context(json!({"private":"parent-private-marker"}));
                write_json(&request_path, &request);
                request
            };
            let run = runtime.start(request).await.unwrap();
            write_json(&directory.join("parent.ready"), &json!({"run_id":run.id}));
            loop {
                route(&client, &directory);
                if directory.join("background-parent").exists() {
                    remote_background::write_state(&runtime, &run.id, &directory).await;
                    if directory.join("parent.stop").exists() { break; }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    continue;
                }
                let children = runtime.child_invocations(&run.id).await.unwrap();
                if directory.join("parent.cancel").exists() {
                    fs::remove_file(directory.join("parent.cancel")).unwrap();
                    runtime.cancel(&run.id).await.unwrap();
                }
                if directory.join("parent.tombstone").exists() {
                    fs::remove_file(directory.join("parent.tombstone")).unwrap();
                    let child = children.first().unwrap();
                    let AgentAddress::Remote { node, .. } = &binding.address else { unreachable!() };
                    let response = client.request(node, DelegationRequest::Cancel {
                        key: child.request.key.clone(), command_id: "control-tombstone".into(), request_hash: child.request.request_hash().unwrap(),
                    }).await.unwrap();
                    write_json(&directory.join("tombstone.done"), &response);
                }
                if directory.join("parent.probe").exists() {
                    fs::remove_file(directory.join("parent.probe")).unwrap();
                    let child = children.first().unwrap();
                    let AgentAddress::Remote { node, .. } = &binding.address else { unreachable!() };
                    let denied = client.request(node, DelegationRequest::DecideApproval {
                        key: child.request.key.clone(), command_id: "denied-approval".into(), approval_id: "not-visible".into(), approved: true, reason: None,
                    }).await.unwrap_err();
                    assert!(matches!(denied, DelegationTransportError::Rejected(_)));
                    let denied = client.request(node, DelegationRequest::ResolveUnknown {
                        key: child.request.key.clone(), command_id: "denied-resolve".into(), call_id: "not-visible".into(), resolution: Resolution::Completed { output: json!("forbidden") },
                    }).await.unwrap_err();
                    assert!(matches!(denied, DelegationTransportError::Rejected(_)));
                    let mut other_version = child.request.key.clone();
                    other_version.agent.version = "2".into();
                    let denied = client.request(node, DelegationRequest::Query { key: other_version }).await.unwrap_err();
                    assert!(matches!(denied, DelegationTransportError::Rejected(_)));
                    let stranger = Endpoint::builder(presets::Minimal).secret_key(SecretKey::from_bytes(&[44;32]))
                        .relay_mode(RelayMode::Disabled).clear_ip_transports().bind_addr("127.0.0.1:0").unwrap().bind().await.unwrap();
                    let stranger_client = AgentClient::new(stranger.clone());
                    route(&stranger_client, &directory);
                    let denied = stranger_client.request(node, DelegationRequest::Describe { agent: agent() }).await.unwrap_err();
                    assert!(matches!(denied, DelegationTransportError::Rejected(_)));
                    stranger.close().await;
                    write_json(&directory.join("probe.done"), &json!({"rejected": ["approval", "resolve", "agent_version", "peer"]}));
                }
                write_json(&directory.join("parent.state"), &json!({"run":runtime.get_run(&run.id).await.unwrap(),"children":children,"events":runtime.events(&run.id,0,200).await.unwrap().events}));
                if directory.join("parent.stop").exists() { break; }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            runtime.shutdown(Duration::from_secs(5)).await.unwrap();
            endpoint.close().await;
        }
    });
}

struct Worker {
    child: Child,
    role: String,
}
impl Worker {
    fn kill(&mut self) {
        if self.child.try_wait().unwrap().is_none() {
            self.child.kill().unwrap();
            let status = self.child.wait().unwrap();
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(
                status.signal(),
                Some(9),
                "fault injection must be a real SIGKILL"
            );
            eprintln!("real SIGKILL: {}", self.role);
        }
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        if self.child.try_wait().unwrap().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn spawn(directory: &Path, role: &str, mode: &str) -> Worker {
    for suffix in ["ready", "state", "barrier", "stop"] {
        let _ = fs::remove_file(directory.join(format!("{role}.{suffix}")));
    }
    let output = fs::File::create(directory.join(format!("{role}-{mode}.log"))).unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "node_process_worker", "--ignored", "--nocapture"])
        .env("NODE_TEST_DIRECTORY", directory)
        .env("NODE_TEST_ROLE", role)
        .env("NODE_TEST_MODE", mode)
        .env_remove("RUZA_TEST_COMMIT_BARRIER")
        .env_remove("RUZA_TEST_AGENT_CHILD_BARRIER")
        .env_remove("RUZA_TEST_BACKGROUND_BARRIER")
        .env_remove("RUZA_TEST_BACKGROUND_STAGE")
        .stdout(Stdio::from(output.try_clone().unwrap()))
        .stderr(Stdio::from(output));
    if mode == "commit_result" {
        fs::create_dir_all(directory.join("commit")).unwrap();
        fs::write(
            directory.join("commit/commit-release"),
            "admission-may-finish",
        )
        .unwrap();
        command.env("RUZA_TEST_COMMIT_BARRIER", directory.join("commit"));
    }
    if matches!(mode, "agent_before_commit" | "agent_after_commit") {
        let barrier = directory.join("agent-commit");
        fs::create_dir_all(&barrier).unwrap();
        for stage in ["before", "after"] {
            fs::write(barrier.join(format!("child-{stage}-release")), "allow").unwrap();
        }
        command.env("RUZA_TEST_AGENT_CHILD_BARRIER", barrier);
    }
    if matches!(mode, "result_before" | "delivery_after") {
        command
            .env("RUZA_TEST_BACKGROUND_BARRIER", directory)
            .env("RUZA_TEST_BACKGROUND_STAGE", mode);
    }
    let child = command.spawn().unwrap();
    let worker = Worker {
        child,
        role: role.into(),
    };
    wait_file(directory, &format!("{role}.ready"));
    worker
}

fn wait_file(directory: &Path, name: &str) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !directory.join(name).exists() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {name}, logs: {}",
            logs(directory)
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn logs(directory: &Path) -> String {
    fs::read_dir(directory)
        .unwrap()
        .filter_map(|entry| {
            let path = entry.unwrap().path();
            (path.extension().and_then(|s| s.to_str()) == Some("log"))
                .then(|| fs::read_to_string(path).unwrap_or_default())
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn until(directory: &Path, role: &str, test: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(40);
    let path = directory.join(format!("{role}.state"));
    loop {
        if path.exists() {
            let value = read_json(&path);
            if test(&value) {
                return value;
            }
            assert!(
                Instant::now() < deadline,
                "{role} did not converge: {value}; {}",
                logs(directory)
            );
        }
        assert!(
            Instant::now() < deadline,
            "{role} missing status: {}",
            logs(directory)
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn effects(directory: &Path) -> usize {
    fs::read_to_string(directory.join("effects"))
        .unwrap_or_default()
        .lines()
        .count()
}

fn success(directory: &Path, expected_effects: usize) -> Value {
    let state = until(directory, "parent", |value| {
        value["run"]["status"] == "success"
    });
    assert_eq!(state["children"].as_array().unwrap().len(), 1);
    assert_eq!(state["children"][0]["applied"], true);
    if directory.join("agent-parent").exists() {
        assert_eq!(
            state["run"]["output"], "parent final",
            "child result must not become parent final answer prematurely"
        );
        assert_eq!(state["children"][0]["origin"]["kind"], "agent_tool");
        assert_eq!(
            state["events"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|event| event["type"] == "tool-result")
                .count(),
            1,
            "delegation answer event must be settled only once"
        );
    } else {
        assert_eq!(
            state["events"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|event| event["type"] == "workflow-step-result")
                .count(),
            1,
            "parent result must be committed only once"
        );
    }
    let child = until(directory, "child", |value| {
        value["runs"]
            .as_array()
            .is_some_and(|runs| runs.len() == 1 && runs[0]["status"] == "success")
    });
    assert_eq!(child["runs"].as_array().unwrap().len(), 1);
    assert_eq!(effects(directory), expected_effects);
    for name in ["child.sqlite", "child.sqlite-wal"] {
        if let Ok(bytes) = fs::read(directory.join(name)) {
            assert!(
                !bytes
                    .windows(b"parent-private-marker".len())
                    .any(|part| part == b"parent-private-marker")
            );
        }
    }
    state
}

#[test]
fn parent_sigkill_windows_reuse_one_real_remote_run() {
    run_parent_sigkill_windows_reuse_one_real_remote_run(false);
}

#[test]
fn model_delegate_parent_sigkill_windows_reuse_one_real_remote_run() {
    run_parent_sigkill_windows_reuse_one_real_remote_run(true);
}

fn run_parent_sigkill_windows_reuse_one_real_remote_run(agent_parent: bool) {
    for mode in ["before_submit", "after_acceptance", "after_result"] {
        let directory = tempfile::tempdir().unwrap();
        if agent_parent {
            fs::write(directory.path().join("agent-parent"), "delegated").unwrap();
        }
        let _child = spawn(directory.path(), "child", "normal");
        let mut parent = spawn(directory.path(), "parent", mode);
        wait_file(directory.path(), "parent.barrier");
        let before = until(directory.path(), "parent", |value| {
            !value["children"].as_array().unwrap().is_empty()
        });
        let invocation = before["children"][0]["id"].clone();
        assert_eq!(before["children"][0]["applied"], false);
        if mode == "before_submit" {
            assert_eq!(effects(directory.path()), 0);
            assert!(
                read_json(&directory.path().join("child.state"))["runs"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
        }
        parent.kill();
        let _reopened = spawn(directory.path(), "parent", "normal");
        let after = success(directory.path(), 1);
        assert_eq!(after["children"][0]["id"], invocation);
        eprintln!("parent crash window verified: {mode}; real network and side effect count=1");
    }
}

#[test]
fn child_started_sigkill_windows_require_reconciliation_without_repeat() {
    run_child_started_sigkill_windows_require_reconciliation_without_repeat(false);
}

#[test]
fn model_delegate_child_started_sigkill_windows_require_reconciliation_without_repeat() {
    run_child_started_sigkill_windows_require_reconciliation_without_repeat(true);
}

fn run_child_started_sigkill_windows_require_reconciliation_without_repeat(agent_parent: bool) {
    for (mode, count) in [("before_effect", 0), ("after_effect", 1)] {
        let directory = tempfile::tempdir().unwrap();
        if agent_parent {
            fs::write(directory.path().join("agent-parent"), "delegated").unwrap();
        }
        let mut child = spawn(directory.path(), "child", mode);
        let mut parent = spawn(directory.path(), "parent", "normal");
        wait_file(directory.path(), "child.barrier");
        let initial = until(directory.path(), "parent", |value| {
            value["children"][0]["snapshot"]["receipt"].is_object()
        });
        let receipt = initial["children"][0]["snapshot"]["receipt"].clone();
        child.kill();
        if mode == "after_effect" {
            let disconnected = until(directory.path(), "parent", |value| {
                value["children"][0]["observable"] == false
            });
            assert_eq!(disconnected["children"][0]["history_lost"], false);
            assert_ne!(
                disconnected["run"]["status"], "outcome_unknown",
                "unobservable network must not fabricate child outcome unknown"
            );
            assert_eq!(effects(directory.path()), count);
        }
        parent.kill();
        // Both ends are fresh processes; the admission identity, request and versions are unchanged.
        let _child = spawn(directory.path(), "child", "normal");
        let _parent = spawn(directory.path(), "parent", "normal");
        let recovered = until(directory.path(), "parent", |value| {
            value["run"]["status"] == "outcome_unknown"
        });
        assert_eq!(recovered["children"][0]["snapshot"]["receipt"], receipt);
        assert_eq!(effects(directory.path()), count);
        fs::write(directory.path().join("child.resolve"), "manual").unwrap();
        success(directory.path(), count);
        eprintln!(
            "child execution window verified: {mode}; real SIGKILL/dual reopen/manual reconciliation; effects={count}"
        );
    }
}

#[test]
#[cfg(feature = "test-hooks")]
fn child_result_commit_before_notify_sigkill_does_not_repeat_effect() {
    run_child_result_commit_before_notify_sigkill_does_not_repeat_effect(false);
}

#[test]
#[cfg(feature = "test-hooks")]
fn model_delegate_child_result_commit_before_notify_sigkill_does_not_repeat_effect() {
    run_child_result_commit_before_notify_sigkill_does_not_repeat_effect(true);
}

#[cfg(feature = "test-hooks")]
fn run_child_result_commit_before_notify_sigkill_does_not_repeat_effect(agent_parent: bool) {
    let directory = tempfile::tempdir().unwrap();
    if agent_parent {
        fs::write(directory.path().join("agent-parent"), "delegated").unwrap();
    }
    let mut child = spawn(directory.path(), "child", "commit_result");
    let mut parent = spawn(directory.path(), "parent", "normal");
    wait_file(directory.path(), "child.barrier");
    fs::remove_file(directory.path().join("commit/commit-release")).unwrap();
    fs::remove_file(directory.path().join("commit/commit-ready")).unwrap();
    fs::write(directory.path().join("tool.release"), "return-tool-result").unwrap();
    wait_file(directory.path(), "commit/commit-ready");
    assert_eq!(effects(directory.path()), 1);
    child.kill();
    parent.kill();
    let _child = spawn(directory.path(), "child", "normal");
    let _parent = spawn(directory.path(), "parent", "normal");
    success(directory.path(), 1);
}

#[test]
fn cancel_tombstone_prevents_late_real_submit() {
    run_cancel_tombstone_prevents_late_real_submit(false);
}

#[test]
fn model_delegate_cancel_tombstone_prevents_late_real_submit() {
    run_cancel_tombstone_prevents_late_real_submit(true);
}

fn run_cancel_tombstone_prevents_late_real_submit(agent_parent: bool) {
    let directory = tempfile::tempdir().unwrap();
    if agent_parent {
        fs::write(directory.path().join("agent-parent"), "delegated").unwrap();
    }
    let _child = spawn(directory.path(), "child", "normal");
    let _parent = spawn(directory.path(), "parent", "before_submit");
    wait_file(directory.path(), "parent.barrier");
    fs::write(directory.path().join("parent.cancel"), "cancel").unwrap();
    until(directory.path(), "parent", |value| {
        value["children"][0]["cancel_requested"] == true
    });
    fs::write(
        directory.path().join("parent.tombstone"),
        "cancel-before-delivery",
    )
    .unwrap();
    wait_file(directory.path(), "tombstone.done");
    fs::write(
        directory.path().join("parent.release"),
        "deliver-late-submit",
    )
    .unwrap();
    until(directory.path(), "parent", |value| {
        value["run"]["status"] == "canceled"
    });
    assert_eq!(effects(directory.path()), 0);
    assert!(
        read_json(&directory.path().join("child.state"))["runs"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn remote_new_incarnation_is_not_reexecuted_and_control_permission_is_enforced() {
    let directory = tempfile::tempdir().unwrap();
    let mut child = spawn(directory.path(), "child", "normal");
    let mut parent = spawn(directory.path(), "parent", "before_submit");
    wait_file(directory.path(), "parent.barrier");
    fs::write(
        directory.path().join("parent.probe"),
        "unauthorized-approval",
    )
    .unwrap();
    wait_file(directory.path(), "probe.done");
    assert_eq!(
        read_json(&directory.path().join("probe.done"))["rejected"],
        json!(["approval", "resolve", "agent_version", "peer"])
    );
    parent.kill();
    child.kill();
    let _child = spawn(directory.path(), "child", "fresh");
    let _parent = spawn(directory.path(), "parent", "normal");
    let state = until(directory.path(), "parent", |value| {
        value["children"][0]["history_lost"] == true
    });
    assert_eq!(state["run"]["status"], "outcome_unknown");
    assert_eq!(effects(directory.path()), 0);
}

#[test]
fn permanent_rejection_before_submit_finishes_without_remote_effect() {
    let directory = tempfile::tempdir().unwrap();
    let _child = spawn(directory.path(), "child", "deny");
    let _parent = spawn(directory.path(), "parent", "normal");
    wait_file(directory.path(), "rpc-error.json");
    let state = until(directory.path(), "parent", |value| {
        value["run"]["status"] == "failed"
    });
    assert_eq!(state["children"][0]["may_have_submitted"], false);
    assert_eq!(state["children"][0]["applied"], true);
    assert_eq!(state["children"][0]["last_error"], "rejected");
    assert_eq!(effects(directory.path()), 0);
    assert!(
        read_json(&directory.path().join("child.state"))["runs"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn accepted_call_losing_authorization_cannot_be_falsely_canceled() {
    let directory = tempfile::tempdir().unwrap();
    let mut child = spawn(directory.path(), "child", "normal");
    let mut parent = spawn(directory.path(), "parent", "after_acceptance");
    wait_file(directory.path(), "parent.barrier");
    until(directory.path(), "child", |value| {
        value["runs"][0]["status"] == "success"
    });
    parent.kill();
    child.kill();
    let mut denied_child = spawn(directory.path(), "child", "deny");
    let _parent = spawn(directory.path(), "parent", "normal");
    wait_file(directory.path(), "rpc-error.json");
    fs::write(directory.path().join("parent.cancel"), "cancel").unwrap();
    let state = until(directory.path(), "parent", |value| {
        value["children"][0]["cancel_requested"] == true
            && value["children"][0]["last_error"] == "rejected"
    });
    assert_eq!(state["children"][0]["may_have_submitted"], true);
    assert_eq!(state["children"][0]["applied"], false);
    assert_ne!(state["run"]["status"], "canceled");
    assert_eq!(effects(directory.path()), 1);
    denied_child.kill();
    let _restored_child = spawn(directory.path(), "child", "normal");
    let restored = until(directory.path(), "parent", |value| {
        value["children"][0]["applied"] == true
    });
    assert_eq!(restored["children"][0]["snapshot"]["status"], "success");
    assert_eq!(effects(directory.path()), 1);
}

#[test]
fn caller_key_rotation_is_refused_even_when_both_keys_are_authorized() {
    let directory = tempfile::tempdir().unwrap();
    let _child = spawn(directory.path(), "child", "normal");
    let mut parent = spawn(directory.path(), "parent", "after_acceptance");
    wait_file(directory.path(), "parent.barrier");
    until(directory.path(), "child", |value| {
        value["runs"][0]["status"] == "success"
    });
    parent.kill();
    let _changed_key = spawn(directory.path(), "parent", "new_key");
    assert_eq!(
        read_json(&directory.path().join("parent.state"))["startup_rejected"],
        true
    );
    assert_eq!(
        read_json(&directory.path().join("parent.state"))["remote_authorized"],
        true
    );
    assert_eq!(
        read_json(&directory.path().join("child.state"))["runs"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(effects(directory.path()), 1);
}

#[test]
fn receipt_loss_and_cursor_regression_are_integrity_fixtures_not_disconnects() {
    for mode in ["receipt_tombstone", "cursor_regression"] {
        let directory = tempfile::tempdir().unwrap();
        let _child = spawn(directory.path(), "child", "before_effect");
        let _parent = spawn(directory.path(), "parent", mode);
        wait_file(directory.path(), "parent.barrier");
        let state = until(directory.path(), "parent", |value| {
            value["children"][0]["history_lost"] == true
        });
        assert_eq!(state["run"]["status"], "outcome_unknown");
        assert_eq!(state["children"][0]["applied"], false);
        assert_eq!(state["children"][0]["last_error"], "integrity");
        assert!(state["children"][0]["snapshot"]["receipt"].is_object());
        assert_eq!(
            state["children"][0]["snapshot"]["canceled_before_acceptance"],
            false
        );
        assert_eq!(effects(directory.path()), 0);
        eprintln!(
            "integrity fixture: {mode}; local injection after real RPC, not a live remote network tampering test"
        );
    }
}

#[test]
fn successful_json_null_survives_wire_and_both_process_restarts() {
    let directory = tempfile::tempdir().unwrap();
    let mut child = spawn(directory.path(), "child", "null");
    let mut parent = spawn(directory.path(), "parent", "normal");
    let first = success(directory.path(), 1);
    assert!(first["run"]["output"].is_null());
    assert!(
        first["children"][0]["snapshot"]
            .as_object()
            .unwrap()
            .contains_key("output")
    );
    parent.kill();
    child.kill();
    let _child = spawn(directory.path(), "child", "null");
    let _parent = spawn(directory.path(), "parent", "normal");
    let second = success(directory.path(), 1);
    assert!(second["run"]["output"].is_null());
    assert_eq!(second["children"][0]["id"], first["children"][0]["id"]);
}

#[test]
#[cfg(feature = "test-hooks")]
fn model_delegate_answer_transaction_sigkill_is_atomic_and_reopens_twice() {
    for stage in ["before", "after"] {
        let directory = tempfile::tempdir().unwrap();
        fs::write(directory.path().join("agent-parent"), "delegated").unwrap();
        let _child = spawn(directory.path(), "child", "normal");
        let mut parent = spawn(directory.path(), "parent", &format!("agent_{stage}_commit"));
        wait_file(directory.path(), "parent.barrier");
        let initial = until(directory.path(), "parent", |value| {
            value["children"][0]["id"].is_string()
        });
        let id = initial["children"][0]["id"].clone();
        fs::remove_file(
            directory
                .path()
                .join(format!("agent-commit/child-{stage}-release")),
        )
        .unwrap();
        fs::write(
            directory.path().join("parent.release"),
            "consume-real-result",
        )
        .unwrap();
        wait_file(
            directory.path(),
            &format!("agent-commit/child-{stage}-ready"),
        );
        parent.kill();
        // Read the ledger before restarting the driver; both sides of the transaction must keep or consume the model answer and call results together.
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let pool = sqlx::SqlitePool::connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(directory.path().join("parent.sqlite"))).await.unwrap();
            let (applied, status): (bool, String) = sqlx::query_as("SELECT ch.applied,c.status FROM child_invocations ch JOIN calls c ON c.id=ch.parent_call_id WHERE ch.id=?").bind(id.as_str().unwrap()).fetch_one(&pool).await.unwrap();
            assert_eq!(applied, stage == "after");
            assert_eq!(status, if stage == "after" { "completed" } else { "waiting_child" });
            pool.close().await;
        });
        let mut reopened = spawn(directory.path(), "parent", "normal");
        let first = success(directory.path(), 1);
        assert_eq!(first["children"][0]["id"], id);
        reopened.kill();
        let _twice_reopened = spawn(directory.path(), "parent", "normal");
        let second = success(directory.path(), 1);
        assert_eq!(second["children"][0]["id"], id);
        eprintln!(
            "agent answer transaction {stage} SIGKILL verified: two fresh process recoveries, same child, single child effect and parent result event"
        );
    }
}

#[test]
fn offline_peer_rejoins_without_restarting_parent_or_repeating_effects() {
    for agent_parent in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        if agent_parent {
            fs::write(directory.path().join("agent-parent"), "enabled").unwrap();
        }
        let mut child = spawn(directory.path(), "child", "normal");
        // Retain the advertised identity but make its address genuinely unreachable before admission.
        child.kill();
        let _parent = spawn(directory.path(), "parent", "normal");
        let offline = until(directory.path(), "parent", |value| {
            value["children"][0]["last_error"] == "unreachable"
        });
        assert_eq!(offline["children"][0]["may_have_submitted"], false);
        assert_eq!(offline["children"][0]["applied"], false);
        assert_eq!(offline["children"][0]["history_lost"], false);
        assert_eq!(effects(directory.path()), 0);
        let child_id = offline["children"][0]["id"].clone();
        let _restored_child = spawn(directory.path(), "child", "normal");
        let restored = success(directory.path(), 1);
        assert_eq!(restored["children"][0]["id"], child_id);
        assert_eq!(restored["children"][0]["history_lost"], false);
    }
}

#[test]
fn accepted_peer_rejoins_after_lost_reply_without_repeating_effects() {
    for agent_parent in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        if agent_parent {
            fs::write(directory.path().join("agent-parent"), "enabled").unwrap();
        }
        let mut child = spawn(directory.path(), "child", "normal");
        let _parent = spawn(directory.path(), "parent", "after_acceptance");
        wait_file(directory.path(), "parent.barrier");
        until(directory.path(), "child", |value| {
            value["runs"][0]["status"] == "success"
        });
        child.kill();
        let offline = until(directory.path(), "parent", |value| {
            value["children"][0]["last_error"] == "unreachable"
        });
        assert_eq!(offline["children"][0]["may_have_submitted"], true);
        assert_eq!(offline["children"][0]["applied"], false);
        assert_eq!(offline["children"][0]["history_lost"], false);
        assert_eq!(effects(directory.path()), 1);
        let child_id = offline["children"][0]["id"].clone();
        let _restored_child = spawn(directory.path(), "child", "normal");
        let restored = success(directory.path(), 1);
        assert_eq!(restored["children"][0]["id"], child_id);
    }
}
