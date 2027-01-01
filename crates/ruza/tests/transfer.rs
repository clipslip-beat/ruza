//! Moving a thread between two workspaces and back.

use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Error, Registry, RunStatus,
    Runtime, ScriptedTurn, StartRun, Target, TargetKind, ThreadExport, ThreadId, Workflow,
    WorkflowNode,
    memory::{ContextWindow, MemoryScope, observations::NewObservation},
};
use serde_json::{Value, json};
use std::time::Duration;

struct Node {
    runtime: Runtime,
    _dir: tempfile::TempDir,
}

impl Node {
    async fn new() -> Self {
        let mut registry = Registry::new();
        registry
            .register_tool::<Value, Value, _>("lookup", "1", false, |_, input| Ok(input))
            .unwrap();
        registry
            .register_tool::<Value, Value, _>("refund", "1", true, |_, input| Ok(input))
            .unwrap();
        for (id, tool) in [("clerk", "lookup"), ("careful", "refund")] {
            let turns = vec![
                ScriptedTurn::tool_call("c", tool, json!({"order": 7})),
                ScriptedTurn::text("It has shipped."),
            ];
            registry
                .register_agent(
                    AgentDefinition::new(id, "1", AgentModel::Scripted { turns })
                        .with_tools([tool]),
                )
                .unwrap();
        }
        let draft = |_, _: Value| Ok(json!("42 pages"));
        registry
            .register_tool::<Value, Value, _>("draft", "1", false, draft)
            .unwrap();
        let report = Workflow::new("report", "1", WorkflowNode::tool("work", "draft"));
        registry.register_workflow(report).unwrap();
        let report = DefinitionRef {
            kind: DefinitionKind::Workflow,
            id: "report".into(),
            version: "1".into(),
        };
        registry
            .register_background_workflow("launch", "1", report)
            .unwrap();
        let turns = vec![
            ScriptedTurn::tool_call("c1", "refund", json!({})),
            ScriptedTurn::tool_call("c2", "launch", json!({"input": {}})),
            ScriptedTurn::text("noted"),
        ];
        let boss = AgentDefinition::new("boss", "1", AgentModel::Scripted { turns });
        registry
            .register_agent(boss.with_tools(["refund", "launch"]))
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("db"), registry)
            .await
            .unwrap();
        Self { runtime, _dir: dir }
    }

    async fn thread(&self, owner: &str) -> ThreadId {
        let thread = self.runtime.create_thread(None, Some(owner.into())).await;
        thread.unwrap().id
    }

    async fn ask(&self, thread: &ThreadId, agent: &str, text: &str) -> RunStatus {
        let target = Target::new(TargetKind::Agent, agent);
        let run = StartRun::new(text, thread, target, json!(text));
        let run = self.runtime.start(run).await.unwrap();
        for _ in 0..1000 {
            let status = self.runtime.get_run(&run.id).await.unwrap().status;
            if !matches!(status, RunStatus::Waiting | RunStatus::Running) {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("the run does not end");
    }

    /// What a run started now would read of the conversation.
    async fn context(&self, thread: &ThreadId) -> String {
        let scope = MemoryScope {
            resource_id: self.runtime.get_thread(thread).await.unwrap().resource_id,
            thread_id: Some(thread.clone()),
        };
        let window = ContextWindow::default();
        let messages = self.runtime.context_messages(&scope, window).await.unwrap();
        let texts = messages.iter().map(|it| it.content.to_string());
        texts.collect::<Vec<_>>().join("\n")
    }
}

/// A thread with three questions, a note, and working memory.
async fn talk(node: &Node) -> (ThreadId, ThreadExport) {
    let thread = node.thread("user:ann").await;
    for text in ["first", "second", "third"] {
        node.ask(&thread, "clerk", text).await;
    }
    let scope = MemoryScope {
        resource_id: "user:ann".into(),
        thread_id: Some(thread.clone()),
    };
    let note = NewObservation::new(scope.clone(), "fact", "prefers short answers");
    node.runtime.add_observation(note).await.unwrap();
    let memory = node.runtime.update_working_memory(&scope, 0, "order 7");
    memory.await.unwrap();
    let export = node.runtime.export_thread(&thread).await.unwrap();
    (thread, export)
}

/// As it arrives on the other side.
fn sent(export: &ThreadExport) -> ThreadExport {
    serde_json::from_str(&serde_json::to_string(export).unwrap()).unwrap()
}

#[tokio::test]
async fn a_thread_goes_on_elsewhere_and_comes_back() {
    let (laptop, cloud) = (Node::new().await, Node::new().await);
    let thread = laptop.thread("local").await;
    laptop.ask(&thread, "clerk", "Where is order 7?").await;
    let scope = MemoryScope {
        resource_id: "local".into(),
        thread_id: Some(thread.clone()),
    };
    let note = NewObservation::new(scope.clone(), "fact", "prefers short answers");
    laptop.runtime.add_observation(note).await.unwrap();
    laptop
        .runtime
        .update_working_memory(&scope, 0, "order 7")
        .await
        .unwrap();

    let export = laptop.runtime.export_thread(&thread).await.unwrap();
    let arrived = cloud
        .runtime
        .import_thread(sent(&export), Some("user:ann"))
        .await
        .unwrap();
    assert_eq!((&arrived.id, &*arrived.resource_id), (&thread, "user:ann"));
    let context = cloud.context(&thread).await;
    for part in ["Where is order 7?", "It has shipped.", "lookup"] {
        assert!(context.contains(part), "{part} is missing in {context}");
    }
    let mut stored = cloud.runtime.export_thread(&thread).await.unwrap();
    assert_eq!(stored.working_memory.as_ref().unwrap().content, "order 7");
    assert_eq!(stored.observations[0].content, "prefers short answers");
    stored.thread = export.thread.clone();
    stored.working_memory = export.working_memory.clone();
    stored.observations = export.observations.clone();
    assert_eq!(stored, export);

    // It goes on there, also after a restart, and the first side takes over what is new.
    assert_eq!(
        cloud.ask(&thread, "clerk", "And order 8?").await,
        RunStatus::Success
    );
    let newer = cloud.runtime.export_thread(&thread).await.unwrap();
    for _ in 0..2 {
        let back = laptop.runtime.import_thread(sent(&newer), None).await;
        assert_eq!(back.unwrap().resource_id, "local");
        assert_eq!(
            laptop.runtime.list_runs(Some(&thread)).await.unwrap().len(),
            2
        );
        let messages = laptop.runtime.messages(&thread).await.unwrap();
        assert_eq!(messages, newer.messages);
    }
    // The older state is no longer a continuation, and neither is a thread that forked.
    let older = laptop.runtime.import_thread(sent(&export), None).await;
    assert!(matches!(older, Err(Error::Conflict(_))));
    laptop.ask(&thread, "clerk", "Here again").await;
    cloud.ask(&thread, "clerk", "There again").await;
    let forked = cloud.runtime.export_thread(&thread).await.unwrap();
    let before = laptop.runtime.export_thread(&thread).await.unwrap();
    let refused = laptop.runtime.import_thread(sent(&forked), None).await;
    assert!(matches!(refused, Err(Error::Conflict(_))));
    assert_eq!(laptop.runtime.export_thread(&thread).await.unwrap(), before);

    // An imported thread can be deleted like any other, and then be imported once more.
    cloud.runtime.delete_thread(&thread).await.unwrap();
    let again = cloud.runtime.import_thread(sent(&before), None).await;
    assert_eq!(again.unwrap().id, thread);
}

#[tokio::test]
async fn work_that_has_not_ended_does_not_move() {
    let (here, there) = (Node::new().await, Node::new().await);
    let thread = here.thread("local").await;
    here.ask(&thread, "clerk", "one").await;
    let export = here.runtime.export_thread(&thread).await.unwrap();
    let suspended = here.ask(&thread, "careful", "two").await;
    assert_eq!(suspended, RunStatus::Suspended);
    let refused = here.runtime.export_thread(&thread).await;
    assert!(matches!(refused, Err(Error::ThreadBusy)));
    let refused = here.runtime.import_thread(sent(&export), None).await;
    assert!(matches!(refused, Err(Error::ThreadBusy)));
    there
        .runtime
        .import_thread(sent(&export), None)
        .await
        .unwrap();
}

#[tokio::test]
async fn an_export_cannot_reach_beyond_its_thread() {
    let node = Node::new().await;
    let (victim, source) = (node.thread("user:bob").await, Node::new().await);
    node.ask(&victim, "clerk", "private").await;
    let theirs = node.runtime.export_thread(&victim).await.unwrap();
    let thread = source.thread("local").await;
    source.ask(&thread, "clerk", "mine").await;
    let good = source.runtime.export_thread(&thread).await.unwrap();

    type Change = fn(&mut ThreadExport, &ThreadExport);
    let changes: Vec<(&str, Change)> = vec![
        ("format", |it, _| it.format = 2),
        ("internal thread", |it, _| it.thread.id = "obsjob:x".into()),
        ("role", |it, _| it.messages[0].role = "system".into()),
        ("other thread's message", |it, other| {
            it.messages[0].thread_id = other.thread.id.clone()
        }),
        ("twice", |it, _| it.messages.push(it.messages[0].clone())),
        ("taken message", |it, other| {
            it.messages[0].id = other.messages[0].id.clone()
        }),
        ("taken run", |it, other| {
            let run = &mut it.runs[0];
            run.run.id = other.runs[0].run.id.clone();
            for event in &mut run.events {
                event.run_id = run.run.id.clone();
                event.id = format!("evt_{}_{}", run.run.id, event.seq);
            }
        }),
        ("claimed result of background work", |it, _| {
            it.messages[0].role = "background_result".into()
        }),
        ("input that no agent reads", |it, _| {
            it.messages[0].content = json!([{"type": "image", "data": 5}])
        }),
        ("open run", |it, _| {
            it.runs[0].run.status = RunStatus::Running
        }),
        ("lost events", |it, _| {
            it.runs[0].events.pop();
        }),
        ("event of another run", |it, other| {
            it.runs[0].events[0].run_id = other.runs[0].run.id.clone()
        }),
        ("summary of nothing", |it, _| {
            it.messages[0].role = "summary".into();
            it.messages[0].content = json!({"text": "x", "through": "msg_x"});
        }),
    ];
    for (what, change) in changes {
        let mut bad = good.clone();
        change(&mut bad, &theirs);
        let refused = node.runtime.import_thread(bad, Some("user:ann")).await;
        assert!(
            matches!(refused, Err(Error::Invalid(_) | Error::Conflict(_))),
            "{what}: {refused:?}"
        );
        assert!(node.runtime.get_thread(&thread).await.is_err(), "{what}");
    }
    for resource in [
        "obsjob:x",
        "judge:x",
        "child:x",
        "experiment:x",
        "preview:x",
        "",
    ] {
        let refused = node
            .runtime
            .import_thread(good.clone(), Some(resource))
            .await;
        assert!(matches!(refused, Err(Error::Conflict(_))), "{resource}");
    }
    // Nobody takes over a thread by importing it.
    let refused = node
        .runtime
        .import_thread(theirs.clone(), Some("user:ann"))
        .await;
    assert!(matches!(refused, Err(Error::Conflict(_))));
    assert_eq!(node.runtime.export_thread(&victim).await.unwrap(), theirs);
}

#[tokio::test]
async fn a_fork_goes_its_own_way() {
    let node = Node::new().await;
    let (thread, original) = talk(&node).await;
    let whole = node.runtime.fork_thread(&thread, None).await.unwrap();
    assert_ne!(whole.id, thread);
    assert_eq!(whole.resource_id, "user:ann");
    let copy = node.runtime.export_thread(&whole.id).await.unwrap();
    let said = |it: &ThreadExport| -> Vec<Value> {
        it.messages.iter().map(|it| it.content.clone()).collect()
    };
    assert_eq!(said(&copy), said(&original));
    assert_eq!(copy.working_memory.unwrap().content, "order 7");
    assert_eq!(copy.observations.len(), 1);
    for (copied, run) in copy.runs.iter().zip(&original.runs) {
        assert_ne!(copied.run.id, run.run.id);
        assert_eq!(copied.run.output, run.run.output);
        assert_eq!(copied.events.len(), run.events.len());
    }

    // Up to an earlier run, later ones and what they said are gone.
    let first = &original.runs[0].run.id;
    let earlier = node
        .runtime
        .fork_thread(&thread, Some(first))
        .await
        .unwrap();
    let context = node.context(&earlier.id).await;
    assert!(context.contains("first") && !context.contains("second"));
    assert_eq!(
        node.runtime
            .list_runs(Some(&earlier.id))
            .await
            .unwrap()
            .len(),
        1
    );
    node.ask(&earlier.id, "clerk", "another way").await;
    assert!(node.context(&earlier.id).await.contains("another way"));

    // Neither touches the original, and deleting one leaves the others.
    node.runtime.delete_thread(&whole.id).await.unwrap();
    assert_eq!(node.runtime.export_thread(&thread).await.unwrap(), original);

    // What waits for a decision cannot be copied, but what came before it can.
    let status = node.ask(&thread, "careful", "fourth").await;
    assert_eq!(status, RunStatus::Suspended);
    let runs = node.runtime.list_runs(Some(&thread)).await.unwrap();
    for through in [None, Some(&runs[3].id)] {
        let refused = node.runtime.fork_thread(&thread, through).await;
        assert!(matches!(refused, Err(Error::ThreadBusy)));
    }
    let before = node.runtime.fork_thread(&thread, Some(&runs[2].id)).await;
    assert!(node.context(&before.unwrap().id).await.contains("third"));
    let elsewhere = node.runtime.list_runs(Some(&earlier.id)).await.unwrap();
    let refused = node
        .runtime
        .fork_thread(&thread, Some(&elsewhere[0].id))
        .await;
    assert!(matches!(refused, Err(Error::NotFound(_))));
}

#[tokio::test]
async fn summaries_and_notes_of_the_runtime_survive() {
    let (node, other) = (Node::new().await, Node::new().await);
    let (thread, mut export) = talk(&node).await;
    let first = export.runs[0].run.id.clone();
    let end = export.messages.iter().rposition(|it| it.run_id == first);
    let end = end.unwrap();
    let mut summary = export.messages[end].clone();
    summary.id = "msg_summary".into();
    summary.role = "summary".into();
    summary.content = json!({"text": "They asked about an order.", "through": export.messages[end].id, "previous": null});
    // It is written while the next question is already there.
    export.messages.insert(end + 2, summary);
    let mut note = export.observations[0].clone();
    note.id = format!("obs_semantic_{first}:observer");
    note.source_run_id = Some(first.clone());
    export.observations.push(note.clone());
    note.id = format!("obs_auto_{}", export.runs[2].run.id);
    note.source_run_id = Some(export.runs[2].run.id.clone());
    export.observations.push(note.clone());
    export.observations[1].superseded_by = Some(note.id);
    export.observations[1].status = ruza::memory::observations::ObservationStatus::Superseded;
    other
        .runtime
        .import_thread(sent(&export), None)
        .await
        .unwrap();
    assert_eq!(other.runtime.export_thread(&thread).await.unwrap(), export);

    let whole = other.runtime.fork_thread(&thread, None).await.unwrap();
    let context = other.context(&whole.id).await;
    assert!(context.contains("third"), "{context}");
    let copy = other.runtime.export_thread(&whole.id).await.unwrap();
    assert_eq!(
        copy.messages[end + 2].content["through"],
        copy.messages[end].id
    );
    let by = copy.observations[1].superseded_by.as_ref();
    assert_eq!(by, Some(&copy.observations[2].id));
    let earlier = other.runtime.fork_thread(&thread, Some(&first)).await;
    let copy = other
        .runtime
        .export_thread(&earlier.unwrap().id)
        .await
        .unwrap();
    assert!(copy.messages.iter().all(|it| it.role != "summary"));
    let notes: Vec<_> = copy
        .observations
        .iter()
        .map(|it| it.superseded_by.clone())
        .collect();
    assert_eq!(notes, [None, None]);
}

/// The result of background work reaches the thread as a message that names its task, which is known
/// only where it ran.
#[tokio::test]
async fn results_of_background_work_are_read_elsewhere_too() {
    let (here, there) = (Node::new().await, Node::new().await);
    let thread = here.thread("local").await;
    let status = here.ask(&thread, "boss", "Write the report.").await;
    assert_eq!(status, RunStatus::Suspended);
    let run = here.runtime.list_runs(Some(&thread)).await.unwrap()[0].clone();
    let call = &run.pending_approvals[0].call_id;
    here.runtime.approve_tool_call(&run.id, call).await.unwrap();
    // The run that the result starts asks for approval as well, and is stopped there.
    let mut stopped = false;
    for _ in 0..1000 {
        let runs = here.runtime.list_runs(Some(&thread)).await.unwrap();
        if let Some(run) = runs.get(1)
            && run.status == RunStatus::Suspended
        {
            here.runtime.cancel(&run.id).await.unwrap();
            stopped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(stopped);

    let export = here.runtime.export_thread(&thread).await.unwrap();
    let import = there.runtime.import_thread(sent(&export), None).await;
    import.unwrap();
    let copy = here.runtime.fork_thread(&thread, None).await.unwrap();
    for (node, thread) in [(&there, &thread), (&here, &copy.id)] {
        let context = node.context(thread).await;
        assert!(context.contains("42 pages"), "{context}");
        let status = node.ask(thread, "clerk", "How long is it?").await;
        assert_eq!(status, RunStatus::Success);
    }
    // Coming back adds to what is here.
    let back = there.runtime.export_thread(&thread).await.unwrap();
    let import = here.runtime.import_thread(sent(&back), None).await;
    import.unwrap();
    let status = here.ask(&thread, "clerk", "Thanks.").await;
    assert_eq!(status, RunStatus::Success);
}
