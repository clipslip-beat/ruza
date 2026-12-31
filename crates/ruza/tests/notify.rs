//! Event notification overhead and isolation: commits from unrelated runs must not wake per-run observers.
use futures::FutureExt;
use ruza::{Registry, RunStatus, Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode};
use serde_json::json;
use std::time::Duration;

const STEPS: usize = 40;

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("echo", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "busy",
            "1",
            WorkflowNode::sequence(
                "root",
                (0..STEPS)
                    .map(|i| WorkflowNode::tool(format!("step-{i}"), "echo"))
                    .collect(),
            ),
        ))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "idle",
            "1",
            WorkflowNode::wait_input::<String>("ask", "Please enter input"),
        ))
        .unwrap();
    registry
}

async fn until(runtime: &Runtime, id: &ruza::RunId, status: RunStatus) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while runtime.get_run(id).await.unwrap().status != status
            || (status == RunStatus::Waiting && runtime.waits(id, true).await.unwrap().is_empty())
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for status: {id} expected {status:?}"));
}

/// Baseline: the global `subscribe()` is woken by every commit of unrelated runs.
#[tokio::test]
async fn global_subscription_wakes_on_unrelated_commits() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry())
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let idle = runtime
        .start(StartRun::new(
            "idle",
            &thread.id,
            Target::new(TargetKind::Workflow, "idle"),
            json!(null),
        ))
        .await
        .unwrap();
    until(&runtime, &idle.id, RunStatus::Suspended).await;
    let mut global = runtime.subscribe();
    let other = runtime.create_thread(None, None).await.unwrap();
    let busy = runtime
        .start(StartRun::new(
            "busy",
            &other.id,
            Target::new(TargetKind::Workflow, "busy"),
            json!("x"),
        ))
        .await
        .unwrap();
    until(&runtime, &busy.id, RunStatus::Success).await;
    let mut wakeups = 0u64;
    loop {
        match global.try_recv() {
            Ok(()) => wakeups += 1,
            Err(tokio::sync::broadcast::error::TryRecvError::Lagged(n)) => wakeups += n,
            Err(_) => break,
        }
    }
    let busy_events = runtime.get_run(&busy.id).await.unwrap().last_seq;
    eprintln!("E0 baseline: unrelated global wakeups={wakeups}, busy events={busy_events}");
    assert!(
        wakeups >= STEPS as u64,
        "global subscription should be woken by unrelated commits: {wakeups}"
    );
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

/// Per-run subscriptions are woken only by commits of their own run, and the watermark ends at the highest committed seq.
#[tokio::test]
async fn run_watch_ignores_unrelated_commits_and_reaches_final_seq() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry())
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let idle = runtime
        .start(StartRun::new(
            "idle",
            &thread.id,
            Target::new(TargetKind::Workflow, "idle"),
            json!(null),
        ))
        .await
        .unwrap();
    until(&runtime, &idle.id, RunStatus::Suspended).await;
    let mut idle_watch = runtime.watch_run(&idle.id);
    // Absorb the current watermark published at subscription time.
    let idle_seq = runtime.get_run(&idle.id).await.unwrap().last_seq;
    tokio::time::timeout(Duration::from_secs(2), async {
        while idle_watch.last_seq() < idle_seq {
            assert!(idle_watch.changed().await);
        }
    })
    .await
    .expect("initial watermark not published");
    // `last_seq` only reads the watermark and does not consume the watch's unread version; absorb the initial notification only before going busy.
    while let Some(changed) = idle_watch.changed().now_or_never() {
        assert!(changed, "idle watch channel closed prematurely");
        assert_eq!(
            idle_watch.last_seq(),
            idle_seq,
            "unexpected initial notification watermark"
        );
    }
    let other = runtime.create_thread(None, None).await.unwrap();
    let busy = runtime
        .start(StartRun::new(
            "busy",
            &other.id,
            Target::new(TargetKind::Workflow, "busy"),
            json!("x"),
        ))
        .await
        .unwrap();
    let mut busy_watch = runtime.watch_run(&busy.id);
    let mut busy_wakeups = 0u64;
    let final_seq = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(&busy.id).await.unwrap();
            if run.status == RunStatus::Success && busy_watch.last_seq() >= run.last_seq {
                break run.last_seq;
            }
            if busy_watch.changed().await {
                busy_wakeups += 1;
            }
        }
    })
    .await
    .expect("busy watermark did not catch up");
    assert_eq!(busy_watch.last_seq(), final_seq);
    // None of the unrelated runs' commits woke the idle observer.
    let unrelated = tokio::time::timeout(Duration::from_millis(100), idle_watch.changed()).await;
    assert!(unrelated.is_err(), "idle watcher woken by unrelated commit");
    eprintln!("E1: busy events={final_seq}, busy wakeups={busy_wakeups}, unrelated wakeups=0");
    assert!(
        busy_wakeups <= final_seq,
        "coalesced wakeup count must not exceed event count"
    );
    // New commits of this run still wake it.
    let wait = runtime.waits(&idle.id, true).await.unwrap().remove(0);
    runtime
        .resume(
            &wait.run_id,
            ruza::ResumeRequest::from_data(&wait.id, "ok")
                .unwrap()
                .with_node_instance_id(&wait.node_instance_id),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), idle_watch.changed())
        .await
        .expect("commit on this run did not wake watcher");
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

/// The scheduler sleeps exactly until the nearest deadline without relying on other commits, and far-future timers are not consumed early.
#[tokio::test]
async fn dispatcher_sleeps_until_nearest_timer_among_many() {
    let far = chrono::Utc::now() + chrono::Duration::hours(1);
    let mut registry = Registry::new();
    registry
        .register_workflow(Workflow::new(
            "near",
            "1",
            // Relative sleep so the deadline starts with the run, not before the slow far-run setup.
            WorkflowNode::sleep("t", 400),
        ))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "far",
            "1",
            WorkflowNode::sleep_until("t", far.to_rfc3339()),
        ))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
        .await
        .unwrap();
    let mut far_runs = Vec::new();
    for i in 0..80 {
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                format!("far-{i}"),
                &thread.id,
                Target::new(TargetKind::Workflow, "far"),
                json!(null),
            ))
            .await
            .unwrap();
        far_runs.push(run.id);
    }
    for id in &far_runs {
        until(&runtime, id, RunStatus::Waiting).await;
    }
    let thread = runtime.create_thread(None, None).await.unwrap();
    let near = chrono::Utc::now() + chrono::Duration::milliseconds(400);
    let run = runtime
        .start(StartRun::new(
            "near",
            &thread.id,
            Target::new(TargetKind::Workflow, "near"),
            json!(null),
        ))
        .await
        .unwrap();
    until(&runtime, &run.id, RunStatus::Success).await;
    let fired = chrono::Utc::now();
    assert!(fired >= near, "timer fired prematurely");
    assert!(
        fired - near < chrono::Duration::milliseconds(1500),
        "timer delay too large: {}",
        fired - near
    );
    for id in &far_runs {
        assert_eq!(
            runtime.get_run(id).await.unwrap().status,
            RunStatus::Waiting
        );
    }
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}
