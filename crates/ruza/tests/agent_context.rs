use ruza::ScriptedTurn;
use ruza::{
    AgentDefinition, AgentModel, Registry, RunStatus, Runtime, StartRun, Target, TargetKind,
    Workflow, WorkflowNode,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug)]
struct Observed {
    run: String,
    thread: String,
    resource: String,
    tenant: String,
    call: String,
}
fn turn(content: Vec<ScriptedTurn>) -> ScriptedTurn {
    content.into_iter().collect::<ScriptedTurn>()
}
#[tokio::test]
async fn nested_agent_tools_receive_isolated_frozen_context() {
    let dir = tempfile::tempdir().unwrap();
    let observed = Arc::new(Mutex::new(Vec::<Observed>::new()));
    let sink = observed.clone();
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("capture", "1", false, move |context, input| {
            assert!(!format!("{context:?}").contains("private-tenant"));
            sink.lock().unwrap().push(Observed {
                run: context.run_id().into(),
                thread: context.thread_id().into(),
                resource: context.resource_id().into(),
                tenant: context.request_context()["tenant"].as_str().unwrap().into(),
                call: context.tool_call_id().into(),
            });
            Ok(input)
        })
        .unwrap();
    let call = ScriptedTurn::tool_call("same-wire", "capture", json!({"value":1}));
    let agent = AgentDefinition::new(
        "agent",
        "1",
        AgentModel::Scripted {
            turns: vec![turn(vec![call]), turn(vec![ScriptedTurn::text("done")])],
        },
    )
    .with_tools(["capture"]);
    registry.register_agent(agent).unwrap();
    registry
        .register_workflow(Workflow::new(
            "flow",
            "1",
            WorkflowNode::Agent {
                id: "nested".into(),
                agent_id: "agent".into(),
                version: "1".into(),
            },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let a = runtime
        .create_thread(None, Some("resource-a".into()))
        .await
        .unwrap();
    let b = runtime
        .create_thread(None, Some("resource-b".into()))
        .await
        .unwrap();
    let start = |request_id: &str, thread: &str, tenant: &str| {
        StartRun::new(
            request_id,
            thread,
            Target::new(TargetKind::Workflow, "flow"),
            json!("hello"),
        )
        .with_request_context(json!({"tenant":tenant}))
    };
    let run_a = runtime
        .start(start("request-a", &a.id, "private-tenant-a"))
        .await
        .unwrap();
    let run_b = runtime
        .start(start("request-b", &b.id, "private-tenant-b"))
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let first = runtime.get_run(&run_a.id).await.unwrap();
            let second = runtime.get_run(&run_b.id).await.unwrap();
            if first.status == RunStatus::Success && second.status == RunStatus::Success {
                break;
            }
            assert!(
                !matches!(first.status, RunStatus::Failed | RunStatus::OutcomeUnknown),
                "{:?}",
                first.error
            );
            assert!(
                !matches!(second.status, RunStatus::Failed | RunStatus::OutcomeUnknown),
                "{:?}",
                second.error
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let records = observed.lock().unwrap().clone();
    assert_eq!(records.len(), 2);
    for (run, thread, resource, tenant) in [
        (&run_a, &a, "resource-a", "private-tenant-a"),
        (&run_b, &b, "resource-b", "private-tenant-b"),
    ] {
        let item = records.iter().find(|item| item.run == run.id).unwrap();
        assert_eq!(item.thread, thread.id);
        assert_eq!(item.resource, resource);
        assert_eq!(item.tenant, tenant);
        assert!(!item.call.is_empty());
        let events = runtime.events(&run.id, 0, 100).await.unwrap();
        assert!(!serde_json::to_string(&events).unwrap().contains(tenant));
    }
    assert_ne!(records[0].call, records[1].call);
}
