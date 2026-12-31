//! Finding runs by request ID and by filter, one page at a time.
use ruza::{
    AgentDefinition, AgentModel, Registry, Run, RunFilter, RunStatus, Runtime, ScriptedTurn,
    StartRun, Target, TargetKind,
};
use serde_json::json;
use std::time::Duration;

async fn run(runtime: &Runtime, agent: &str, resource: &str, request_id: &str) -> Run {
    let thread = runtime.create_thread(None, Some(resource.into()));
    let target = Target::new(TargetKind::Agent, agent);
    let request = StartRun::new(request_id, thread.await.unwrap().id, target, json!("hi"));
    let run = runtime.start(request).await.unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let run = runtime.get_run(&run.id).await.unwrap();
            if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the run settles")
}

#[tokio::test]
async fn runs_are_found_by_request_and_paged_by_filter() {
    let mut registry = Registry::new();
    registry
        .register_tool::<serde_json::Value, serde_json::Value, _>("send", "1", true, |_, i| Ok(i))
        .unwrap();
    let text = ScriptedTurn::text("done");
    let call = ScriptedTurn::tool_call("c", "send", json!({}));
    for (id, turns) in [("writer", vec![text]), ("sender", vec![call])] {
        let agent = AgentDefinition::new(id, "1", AgentModel::Scripted { turns });
        registry.register_agent(agent.with_tools(["send"])).unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let mut anns = Vec::new();
    for index in 0..3 {
        anns.push(
            run(&runtime, "writer", "ann", &format!("w{index}"))
                .await
                .id,
        );
    }
    let bobs = run(&runtime, "writer", "bob", "bob").await;
    let waiting = run(&runtime, "sender", "ann", "sender").await;
    assert_eq!(waiting.status, RunStatus::Suspended);

    assert_eq!(runtime.find_run("bob").await.unwrap(), Some(bobs.clone()));
    assert_eq!(runtime.find_run("nobody").await.unwrap(), None);

    let any = RunFilter::default();
    let all = runtime.run_page(&any, 200, None).await.unwrap();
    assert_eq!((all.runs.len(), all.total, all.next_cursor), (5, 5, None));

    // The latest change comes first, and pages neither repeat nor skip a run.
    let filter = RunFilter {
        resource_id: Some("ann".into()),
        target: Some(Target::new(TargetKind::Agent, "writer").with_version("1")),
        ..RunFilter::default()
    };
    let first = runtime.run_page(&filter, 2, None).await.unwrap();
    assert_eq!((first.runs.len(), first.total), (2, 3));
    let rest = runtime.run_page(&filter, 2, first.next_cursor.as_deref());
    let rest = rest.await.unwrap();
    assert_eq!((rest.total, &rest.next_cursor), (3, &None));
    let seen: Vec<_> = first.runs.iter().chain(&rest.runs).map(|r| &r.id).collect();
    assert_eq!(seen, anns.iter().rev().collect::<Vec<_>>());

    let count = async |filter: RunFilter| runtime.run_page(&filter, 1, None).await.unwrap().total;
    let status = |status| RunFilter {
        statuses: vec![status],
        ..RunFilter::default()
    };
    assert_eq!(count(status(RunStatus::Success)).await, 4);
    assert_eq!(count(status(RunStatus::Failed)).await, 0);
    let suspended = status(RunStatus::Suspended);
    let page = runtime.run_page(&suspended, 1, None).await.unwrap();
    assert_eq!(page.runs[0].pending_approvals.len(), 1);
    let since = |time: &str| RunFilter {
        updated_since: Some(time.into()),
        ..RunFilter::default()
    };
    assert_eq!(count(since(&waiting.updated_at)).await, 1);
    assert_eq!(count(since("2999-01-01T00:00:00+08:00")).await, 0);
    let thread = RunFilter {
        thread_id: Some(bobs.thread_id),
        ..RunFilter::default()
    };
    assert_eq!(count(thread).await, 1);
    let version = RunFilter {
        target: Some(Target::new(TargetKind::Agent, "writer").with_version("2")),
        ..RunFilter::default()
    };
    assert_eq!(count(version).await, 0);

    for (filter, limit, cursor) in [
        (RunFilter::default(), 0, None),
        (RunFilter::default(), 201, None),
        (RunFilter::default(), 1, Some("nonsense")),
        (since("yesterday"), 1, None),
    ] {
        assert!(runtime.run_page(&filter, limit, cursor).await.is_err());
    }
}
