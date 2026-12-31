#[path = "support/workspace.rs"]
mod workspace_support;

use ruza::workflow::{MapField, MapSource};
use ruza::{Registry, RunStatus, Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn mapping() -> WorkflowNode {
    WorkflowNode::map_object(
        "project",
        [
            ("name", MapField::Pointer("/user/name".into())),
            ("enabled", MapField::Literal { value: json!(true) }),
            (
                "payload",
                MapField::Literal {
                    value: json!({"pointer": "/not/evaluated"}),
                },
            ),
            (
                "count",
                MapField::WithDefault {
                    pointer: "/count".into(),
                    default: json!(0),
                },
            ),
            (
                "label",
                MapField::WithDefault {
                    pointer: "/label".into(),
                    default: json!("untitled"),
                },
            ),
            (
                "nullable",
                MapField::WithDefault {
                    pointer: "/nullable".into(),
                    default: json!("fallback"),
                },
            ),
            (
                "missing_null",
                MapField::WithDefault {
                    pointer: "/missing".into(),
                    default: Value::Null,
                },
            ),
        ],
    )
}

fn registry(calls: Arc<AtomicUsize>) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("deliver", "1", true, move |_, input| {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    let workflow = Workflow::new(
        "mapping",
        "1",
        WorkflowNode::sequence(
            "root",
            vec![mapping(), WorkflowNode::tool("deliver", "deliver")],
        ),
    );
    // Registration after a wire round trip exercises persisted workflow definitions.
    let workflow = serde_json::from_value(serde_json::to_value(workflow).unwrap()).unwrap();
    registry.register_workflow(workflow).unwrap();
    registry
}

async fn until(runtime: &Runtime, id: &ruza::RunId, status: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == status {
                return run;
            }
            assert!(
                !matches!(
                    run.status,
                    RunStatus::Success
                        | RunStatus::Failed
                        | RunStatus::Canceled
                        | RunStatus::OutcomeUnknown
                        | RunStatus::Tripwire
                ),
                "unexpected terminal state: {run:?}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn object_mapping_survives_approval_and_cold_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("workspace.sqlite");
    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&db, registry(calls.clone())).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "object-map",
            thread.id,
            Target::new(TargetKind::Workflow, "mapping"),
            json!({"user": {"name": "Ada"}, "nullable": null}),
        ))
        .await
        .unwrap();
    let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
    let approval = waiting.pending_approvals.into_iter().next().unwrap();
    let expected = json!({"name":"Ada", "enabled":true, "payload":{"pointer":"/not/evaluated"},
        "count":0, "label":"untitled", "nullable":null, "missing_null":null});
    let mapped = runtime
        .nodes(&run.id)
        .await
        .unwrap()
        .into_iter()
        .find(|node| node.key.node_path == ["root", "project"])
        .unwrap();
    assert_eq!(mapped.output, Some(expected.clone()));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let runtime = Runtime::open(&db, registry(calls.clone())).await.unwrap();
    runtime
        .approve_tool_call(&approval.run_id, &approval.call_id)
        .await
        .unwrap();
    let complete = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(complete.output, Some(expected));
    runtime
        .approve_tool_call(&approval.run_id, &approval.call_id)
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[test]
fn object_mapping_validates_wire_fields_and_preserves_legacy_pointers() {
    let legacy = WorkflowNode::map_fields("legacy", [("name", "/name")]);
    assert_eq!(
        serde_json::to_value(&legacy).unwrap(),
        json!({"kind":"map", "id":"legacy", "pointer":"", "fields":{"name":"/name"}})
    );
    let node = mapping();
    assert_eq!(
        serde_json::from_value::<WorkflowNode>(serde_json::to_value(&node).unwrap()).unwrap(),
        node
    );
    assert!(node.validate().is_ok());
    assert!(
        WorkflowNode::map_object(
            "bad",
            [(
                "field",
                MapField::WithDefault {
                    pointer: "/bad~2escape".into(),
                    default: Value::Null,
                }
            )]
        )
        .validate()
        .is_err()
    );
    for field in [
        json!({"value":0,"pointer":"/x"}),
        json!({"pointer":"/x"}),
        json!({"default":0}),
    ] {
        assert!(serde_json::from_value::<MapField>(field).is_err());
    }
}

#[tokio::test]
async fn missing_required_object_field_fails_before_downstream_effects() {
    let dir = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry(calls.clone()))
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "missing-map",
            thread.id,
            Target::new(TargetKind::Workflow, "mapping"),
            json!({}),
        ))
        .await
        .unwrap();
    until(&runtime, &run.id, RunStatus::Failed).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn mappings_read_earlier_steps_the_initial_input_and_the_request_context() {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("fetch", "1", false, |_, _| {
            Ok(json!({"id": 7, "body": {"name": "Ada"}}))
        })
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("count", "1", false, |_, input| {
            Ok(json!({"seen": input}))
        })
        .unwrap();
    let reference = |from: MapSource, pointer: &str| MapField::Reference {
        from,
        pointer: pointer.into(),
        default: None,
    };
    registry
        .register_workflow(Workflow::new(
            "compose",
            "1",
            WorkflowNode::sequence(
                "root",
                vec![
                    WorkflowNode::tool("fetch", "fetch"),
                    WorkflowNode::tool("count", "count"),
                    WorkflowNode::map_object(
                        "compose",
                        [
                            ("name", reference(MapSource::Step("fetch".into()), "/body/name")),
                            ("tenant", reference(MapSource::Context, "/tenant")),
                            ("query", reference(MapSource::Initial, "/query")),
                            ("previous", reference(MapSource::Input, "/seen/id")),
                            (
                                "region",
                                MapField::Reference {
                                    from: MapSource::Context,
                                    pointer: "/region".into(),
                                    default: Some(json!("eu")),
                                },
                            ),
                            (
                                "greeting",
                                MapField::Template {
                                    template: "Hi {{step:fetch:/body/name}} ({{context:/tenant}}), id {{step:fetch:/id}}, re {{initial:/query}}".into(),
                                },
                            ),
                        ],
                    ),
                ],
            ),
        ))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(
            StartRun::new(
                "compose",
                thread.id,
                Target::new(TargetKind::Workflow, "compose"),
                json!({"query": "q1"}),
            )
            .with_request_context(json!({"tenant": "acme"})),
        )
        .await
        .unwrap();
    let done = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(&run.id).await.unwrap();
            if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(done.status, RunStatus::Success, "{done:?}");
    assert_eq!(
        done.output,
        Some(json!({
            "name": "Ada",
            "tenant": "acme",
            "query": "q1",
            "previous": 7,
            "region": "eu",
            "greeting": "Hi Ada (acme), id 7, re q1"
        }))
    );
    // Invalid references are refused when the workflow is registered.
    let mut registry = Registry::new();
    let bad = registry.register_workflow(Workflow::new(
        "bad",
        "1",
        WorkflowNode::map_object(
            "m",
            [(
                "x",
                MapField::Template {
                    template: "{{nowhere:/a}}".into(),
                },
            )],
        ),
    ));
    assert!(bad.is_err());
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}
