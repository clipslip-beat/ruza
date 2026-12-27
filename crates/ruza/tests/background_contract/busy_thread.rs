use super::*;
use ruza::harness::ThreadInboxStatus;

#[tokio::test]
async fn completion_waits_behind_another_agent_and_earlier_user_message() {
    let model = fixture::ModelFixture::start(vec![
        launch_response(),
        fixture::sse("Work is running", None, false),
        fixture::sse("Work finished", None, false),
    ])
    .await;
    let effects = Arc::new(AtomicUsize::new(0));
    let counter = effects.clone();
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("child_gate", "1", true, move |_, input| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    flow(&mut registry, "child_gate");
    registry
        .register_agent(
            AgentDefinition::new("parent", "1", fixture::model(&model.base)).with_tools(["launch"]),
        )
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("foreground_gate", "1", true, |_, input| Ok(input))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "foreground",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("gate", "foreground_gate", json!({})),
                        ScriptedTurn::text("Foreground finished"),
                    ],
                },
            )
            .with_tools(["foreground_gate"]),
        )
        .unwrap();
    registry
        .register_agent(AgentDefinition::new(
            "reply",
            "1",
            AgentModel::Scripted {
                turns: vec![ScriptedTurn::text("Answered earlier message")],
            },
        ))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("busy.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let parent = runtime.start(request(&thread.id)).await.unwrap();
    let completed_parent = until(&runtime, &parent.id, |r| r.status == RunStatus::Success).await;
    let job = task(&runtime, &parent.id, false).await;
    let child_id = job.task.run_id.as_deref().unwrap();
    let child = until(&runtime, child_id, |r| !r.pending_approvals.is_empty()).await;

    let foreground = runtime
        .start(StartRun::new(
            "another-user-turn",
            &thread.id,
            Target::new(TargetKind::Agent, "foreground"),
            json!("Handle an unrelated request"),
        ))
        .await
        .unwrap();
    let foreground = until(&runtime, &foreground.id, |r| {
        !r.pending_approvals.is_empty()
    })
    .await;
    let earlier = runtime
        .enqueue_thread_message(StartRun::new(
            "another-message",
            &thread.id,
            Target::new(TargetKind::Agent, "reply"),
            json!("Earlier queued message"),
        ))
        .await
        .unwrap();
    runtime
        .approve_tool_call(child_id, &child.pending_approvals[0].call_id)
        .await
        .unwrap();

    let delivered = task(&runtime, &parent.id, true).await;
    let pending = runtime.list_thread_inbox(&thread.id).await.unwrap();
    assert_eq!(pending.len(), 2);
    assert_eq!(pending[0].id, earlier.id);
    assert_eq!(Some(&pending[1].id), delivered.inbox_id.as_ref());
    assert!(
        pending
            .iter()
            .all(|item| item.status == ThreadInboxStatus::Queued && item.run_id.is_none())
    );
    assert_eq!(model.requests.lock().unwrap().len(), 2);

    runtime
        .approve_tool_call(&foreground.id, &foreground.pending_approvals[0].call_id)
        .await
        .unwrap();
    let continuation_id = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(id) = runtime
                .get_background_task(&job.task.id)
                .await
                .unwrap()
                .continuation_run_id
            {
                return id;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let resumed = until(&runtime, &continuation_id, |r| {
        r.status == RunStatus::Success
    })
    .await;
    assert_eq!(resumed.target, parent.target);
    assert_eq!(resumed.output, Some(json!("Work finished")));
    assert_eq!(
        runtime.get_run(&parent.id).await.unwrap().last_seq,
        completed_parent.last_seq
    );
    let inbox = runtime.list_thread_inbox(&thread.id).await.unwrap();
    assert_eq!(inbox.len(), 2);
    assert_eq!(inbox[1].run_id.as_deref(), Some(continuation_id.as_str()));
    let first = runtime
        .get_run(inbox[0].run_id.as_deref().unwrap())
        .await
        .unwrap();
    assert_eq!(first.output, Some(json!("Answered earlier message")));
    {
        let requests = model.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert!(
            requests[2]["messages"]
                .to_string()
                .contains("Answered earlier message")
        );
    }
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}
