//! Integration tests for durable recurring schedules, Cron validation/CAS, cold-reopen fire idempotency,
//! and thread-level FIFO message inbox queueing on busy threads.

#[path = "support/workspace.rs"]
mod workspace_support;

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use chrono::{Duration as ChronoDuration, Utc};
use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Error, Registry, RunStatus,
    Runtime, ScriptedTurn, StartRun, Target, TargetKind, Workflow, WorkflowNode,
    harness::{
        CronSchedule, MissedPolicy, OverlapPolicy, ScheduleSpec, ScheduleStatus, ScheduleTrigger,
        TaskSpec, ThreadInboxStatus,
    },
};
use serde_json::{Value, json};

fn schedule_registry(ticks: Arc<AtomicUsize>) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("tick_tool", "1", false, move |_, input| {
            let n = ticks.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(json!({ "tick": n, "input": input }))
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "tick_flow",
            "1",
            WorkflowNode::tool("step", "tick_tool"),
        ))
        .unwrap();
    registry
}

fn flow_ref() -> DefinitionRef {
    DefinitionRef {
        kind: DefinitionKind::Workflow,
        id: "tick_flow".into(),
        version: "1".into(),
    }
}

#[tokio::test]
async fn interval_schedule_fires_pauses_resumes_and_deletes_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("interval_schedule.sqlite");
    let ticks = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&path, schedule_registry(ticks.clone()))
        .await
        .unwrap();

    let spec = ScheduleSpec::new(
        "heartbeat",
        flow_ref(),
        json!({"source": "interval"}),
        ScheduleTrigger::Interval {
            every_ms: 100,
            start_at: Some(Utc::now() + ChronoDuration::milliseconds(20)),
        },
    )
    .with_overlap_policy(OverlapPolicy::Allow);

    let created = runtime.create_schedule(spec).await.unwrap();
    assert_eq!(created.id, "heartbeat");
    assert_eq!(created.revision, 1);
    assert_eq!(created.status, ScheduleStatus::Active);
    assert!(created.next_fire_at.is_some());

    // Wait until the background dispatcher fires at least twice and completes at least one bound run.
    let initial_fires = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let fires = runtime.list_schedule_fires("heartbeat").await.unwrap();
            if fires.len() >= 2
                && ticks.load(Ordering::SeqCst) >= 1
                && let Some(task_id) = &fires[0].task_id
                && let Some(run_id) = runtime.get_task(task_id).await.unwrap().run_id
                && runtime.get_run(&run_id).await.unwrap().status == RunStatus::Success
            {
                break fires;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    assert!(initial_fires.iter().all(|f| f.outcome == "fired"));

    // Pause the schedule and verify no additional ticks fire across a full interval window.
    let paused = runtime.pause_schedule("heartbeat").await.unwrap();
    assert_eq!(paused.status, ScheduleStatus::Paused);
    assert!(paused.next_fire_at.is_none());
    let fires_while_paused = runtime.list_schedule_fires("heartbeat").await.unwrap();
    let count_while_paused = fires_while_paused.len();
    tokio::time::sleep(Duration::from_millis(150)).await;
    let fires_after_window = runtime.list_schedule_fires("heartbeat").await.unwrap();
    assert_eq!(fires_after_window.len(), count_while_paused);

    // Resume the schedule and verify firing resumes automatically.
    let resumed = runtime.resume_schedule("heartbeat").await.unwrap();
    assert_eq!(resumed.status, ScheduleStatus::Active);
    assert!(resumed.next_fire_at.is_some());

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let fires = runtime.list_schedule_fires("heartbeat").await.unwrap();
            if fires.len() > count_while_paused {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();

    // Delete cleans up both the schedule record and its fire ledger entries.
    runtime.delete_schedule("heartbeat").await.unwrap();
    assert!(matches!(
        runtime.get_schedule("heartbeat").await,
        Err(Error::NotFound(_))
    ));
    assert!(matches!(
        runtime.list_schedule_fires("heartbeat").await,
        Err(Error::NotFound(_))
    ));
    assert!(
        runtime
            .list_schedules()
            .await
            .unwrap()
            .iter()
            .all(|s| s.id != "heartbeat")
    );

    // Re-creating a schedule with the same ID starts with a clean fire ledger and revision 1.
    let recreated = runtime
        .create_schedule(ScheduleSpec::new(
            "heartbeat",
            flow_ref(),
            json!({"source": "recreated"}),
            ScheduleTrigger::Once {
                at: Utc::now() + ChronoDuration::hours(1),
            },
        ))
        .await
        .unwrap();
    assert_eq!(recreated.revision, 1);
    assert!(
        runtime
            .list_schedule_fires("heartbeat")
            .await
            .unwrap()
            .is_empty()
    );
    runtime.delete_schedule("heartbeat").await.unwrap();

    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn cron_schedule_cas_conflicts_and_slot_idempotency_across_cold_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cron_and_reopen.sqlite");
    let ticks = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&path, schedule_registry(ticks.clone()))
        .await
        .unwrap();

    // Reject malformed 6-field cron expressions while accepting valid 5-field expressions.
    assert!(
        runtime
            .create_schedule(ScheduleSpec::new(
                "invalid-cron",
                flow_ref(),
                json!({}),
                ScheduleTrigger::Cron {
                    expression: "0 */5 * * * *".into(),
                    offset_minutes: 0,
                    timezone: None,
                },
            ))
            .await
            .is_err()
    );

    let cron_expr = "*/15 0-23/6 * * 1-5";
    let parsed = CronSchedule::parse(cron_expr).unwrap();
    let before = Utc::now();
    let cron_spec = ScheduleSpec::new(
        "weekday-report",
        flow_ref(),
        json!({"version": 1}),
        ScheduleTrigger::Cron {
            expression: cron_expr.into(),
            offset_minutes: 480,
            timezone: None,
        },
    )
    .with_missed_policy(MissedPolicy::CatchUpOne)
    .with_overlap_policy(OverlapPolicy::Skip);

    let created = runtime.create_schedule(cron_spec.clone()).await.unwrap();
    assert_eq!(created.revision, 1);
    assert_eq!(created.status, ScheduleStatus::Active);
    let next_fire_str = created.next_fire_at.as_deref().unwrap();
    let next_fire_dt = chrono::DateTime::parse_from_rfc3339(next_fire_str)
        .unwrap()
        .with_timezone(&Utc);
    let expected_earliest = parsed.next_from_or_after(before, 480).unwrap();
    assert!(next_fire_dt >= expected_earliest);

    // Duplicate ID creation must conflict.
    assert!(matches!(
        runtime.create_schedule(cron_spec.clone()).await,
        Err(Error::Conflict(_))
    ));

    // CAS revision checks on update_schedule: 0 is invalid, wrong revision conflicts, valid revision increments.
    let mut updated_spec = cron_spec;
    updated_spec.input = json!({"version": 2});
    updated_spec.trigger = ScheduleTrigger::Cron {
        expression: "0 */4 * * *".into(),
        offset_minutes: 0,
        timezone: None,
    };
    assert!(matches!(
        runtime.update_schedule(0, updated_spec.clone()).await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        runtime.update_schedule(2, updated_spec.clone()).await,
        Err(Error::Conflict(_))
    ));

    let updated = runtime
        .update_schedule(1, updated_spec.clone())
        .await
        .unwrap();
    assert_eq!(updated.revision, 2);
    assert_eq!(updated.spec.input, json!({"version": 2}));

    // Stale expected_revision = 1 must now fail with Conflict without mutating revision 2.
    assert!(matches!(
        runtime.update_schedule(1, updated_spec).await,
        Err(Error::Conflict(_))
    ));
    let current_sched = runtime.get_schedule("weekday-report").await.unwrap();
    assert_eq!(current_sched.revision, 2);

    // Verify (schedule_id, scheduled_for) deduplication and idempotency across cold reopen.
    let fixed_slot = Utc::now() + ChronoDuration::milliseconds(130);
    let slot_spec = ScheduleSpec::new(
        "cold-slot",
        flow_ref(),
        json!({"slot": "once"}),
        ScheduleTrigger::Once { at: fixed_slot },
    )
    .with_missed_policy(MissedPolicy::CatchUpOne);
    runtime.create_schedule(slot_spec).await.unwrap();

    // Shut down before fixed_slot arrives, let fixed_slot pass while offline, then cold-reopen.
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    tokio::time::sleep(Duration::from_millis(150)).await;

    let runtime = Runtime::open(&path, schedule_registry(ticks.clone()))
        .await
        .unwrap();

    let fired_record = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let fires = runtime.list_schedule_fires("cold-slot").await.unwrap();
            if let Some(first) = fires.first()
                && let Some(task_id) = &first.task_id
                && let Some(run_id) = runtime.get_task(task_id).await.unwrap().run_id
                && runtime.get_run(&run_id).await.unwrap().status == RunStatus::Success
            {
                break first.clone();
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(fired_record.outcome, "fired");
    assert_eq!(fired_record.scheduled_for, fixed_slot.to_rfc3339());
    let first_task_id = fired_record.task_id.clone().unwrap();
    assert_eq!(ticks.load(Ordering::SeqCst), 1);

    // Cold-reopen a second time and verify the same (schedule_id, scheduled_for) slot never fires twice.
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;

    let runtime = Runtime::open(&path, schedule_registry(ticks.clone()))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let fires_after_reopen = runtime.list_schedule_fires("cold-slot").await.unwrap();
    assert_eq!(fires_after_reopen.len(), 1);
    assert_eq!(
        fires_after_reopen[0].task_id.as_deref(),
        Some(first_task_id.as_str())
    );
    assert_eq!(ticks.load(Ordering::SeqCst), 1);

    // Replaying the deterministic schedule request_id against enqueue_task returns the exact bound TaskRecord.
    let deterministic_req_id = format!(
        "sched:cold-slot:{}:{}",
        fixed_slot.timestamp(),
        fixed_slot.timestamp_subsec_nanos()
    );
    let replayed = runtime
        .enqueue_task(TaskSpec::new(
            deterministic_req_id,
            flow_ref(),
            json!({"slot": "once"}),
            fixed_slot,
        ))
        .await
        .unwrap();
    assert_eq!(replayed.id, first_task_id);

    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn busy_thread_inbox_queues_without_conflict_and_drains_in_fifo_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("thread_inbox.sqlite");
    let execution_order: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

    let mut registry = Registry::new();
    {
        let log = execution_order.clone();
        registry
            .register_tool::<String, String, _>("guarded_gate", "1", true, move |_, input| {
                log.lock().unwrap().push(format!("gate:{input}"));
                Ok(format!("approved:{input}"))
            })
            .unwrap();
    }
    {
        let log = execution_order.clone();
        registry
            .register_tool::<String, String, _>("record_step", "1", false, move |_, input| {
                log.lock().unwrap().push(format!("flow:{input}"));
                Ok(format!("processed:{input}"))
            })
            .unwrap();
    }
    {
        let log = execution_order.clone();
        registry
            .register_tool::<Value, Value, _>("agent_note", "1", false, move |_, _| {
                log.lock().unwrap().push("agent:queued-turn".into());
                Ok(json!({"noted": true}))
            })
            .unwrap();
    }

    registry
        .register_workflow(Workflow::new(
            "gated_flow",
            "1",
            WorkflowNode::tool("gate", "guarded_gate"),
        ))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "record_flow",
            "1",
            WorkflowNode::tool("record", "record_step"),
        ))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "inbox_agent",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("c1", "agent_note", json!({})),
                        ScriptedTurn::text("agent-reply"),
                    ],
                },
            )
            .with_tools(["agent_note"]),
        )
        .unwrap();

    let runtime = Runtime::open(&path, registry).await.unwrap();
    let thread = runtime
        .create_thread(Some("Busy Thread".into()), Some("user-1".into()))
        .await
        .unwrap();

    // Start an approval-gated run that suspends and holds the thread busy.
    let active_run = runtime
        .start(StartRun::new(
            "blocking-run",
            &thread.id,
            Target::new(TargetKind::Workflow, "gated_flow"),
            json!("hold"),
        ))
        .await
        .unwrap();

    let suspended = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&active_run.id).await.unwrap();
            if current.status == RunStatus::Suspended {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(suspended.pending_approvals.len(), 1);

    // Direct StartRun on the busy thread fails with ThreadBusy (HTTP 409 `thread_busy`).
    assert!(matches!(
        runtime
            .start(StartRun::new(
                "direct-conflict",
                &thread.id,
                Target::new(TargetKind::Workflow, "record_flow"),
                json!("rejected"),
            ))
            .await,
        Err(Error::ThreadBusy)
    ));

    // Enqueue multiple messages onto the busy thread: all succeed in Queued state without Conflict.
    let req1 = StartRun::new(
        "inbox-1",
        &thread.id,
        Target::new(TargetKind::Workflow, "record_flow"),
        json!("first"),
    );
    let item1 = runtime.enqueue_thread_message(req1.clone()).await.unwrap();
    assert_eq!(item1.seq, 1);
    assert_eq!(item1.status, ThreadInboxStatus::Queued);
    assert!(item1.run_id.is_none());

    // A separate thread cannot steal an inbox request ID before dispatch.
    let other_thread = runtime.create_thread(None, None).await.unwrap();
    let mut stolen = req1.clone();
    stolen.thread_id = other_thread.id.clone();
    assert!(matches!(
        runtime.start(stolen).await,
        Err(Error::Conflict(_))
    ));
    assert!(
        runtime
            .list_runs(Some(&other_thread.id))
            .await
            .unwrap()
            .is_empty()
    );

    // Idempotent replay with identical request returns the same item; altered payload conflicts.
    assert_eq!(
        runtime.enqueue_thread_message(req1).await.unwrap().id,
        item1.id
    );
    assert!(matches!(
        runtime
            .enqueue_thread_message(StartRun::new(
                "inbox-1",
                &thread.id,
                Target::new(TargetKind::Workflow, "record_flow"),
                json!("different"),
            ))
            .await,
        Err(Error::Conflict(_))
    ));

    let item2 = runtime
        .enqueue_thread_message(StartRun::new(
            "inbox-2",
            &thread.id,
            Target::new(TargetKind::Agent, "inbox_agent"),
            json!("second-agent-prompt"),
        ))
        .await
        .unwrap();
    assert_eq!(item2.seq, 2);
    assert_eq!(item2.status, ThreadInboxStatus::Queued);

    let item3_cancelled = runtime
        .enqueue_thread_message(StartRun::new(
            "inbox-3-cancel",
            &thread.id,
            Target::new(TargetKind::Workflow, "record_flow"),
            json!("cancelled-middle"),
        ))
        .await
        .unwrap();
    assert_eq!(item3_cancelled.seq, 3);

    let item4 = runtime
        .enqueue_thread_message(StartRun::new(
            "inbox-4",
            &thread.id,
            Target::new(TargetKind::Workflow, "record_flow"),
            json!("fourth"),
        ))
        .await
        .unwrap();
    assert_eq!(item4.seq, 4);
    assert_eq!(item4.status, ThreadInboxStatus::Queued);

    // Cancel item 3 while still queued; verify items 1, 2, 4 remain Queued while thread is busy.
    let cancelled = runtime
        .cancel_thread_inbox(&item3_cancelled.id)
        .await
        .unwrap();
    assert_eq!(cancelled.status, ThreadInboxStatus::Cancelled);
    let mut cancelled_replay = cancelled.request.clone();
    cancelled_replay.thread_id = other_thread.id.clone();
    assert!(matches!(
        runtime.start(cancelled_replay).await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(runtime.list_runs(Some(&thread.id)).await.unwrap().len(), 1);

    // Approve the suspended run; as soon as it finishes, queued inbox messages must dispatch in FIFO order.
    runtime
        .approve_tool_call(&suspended.id, &suspended.pending_approvals[0].call_id)
        .await
        .unwrap();

    let final_inbox = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let items = runtime.list_thread_inbox(&thread.id).await.unwrap();
            let all_dispatched = [0usize, 1, 3]
                .into_iter()
                .all(|idx| items[idx].status == ThreadInboxStatus::Dispatched);
            if all_dispatched {
                let mut all_done = true;
                for idx in [0usize, 1, 3] {
                    let run_id = items[idx].run_id.as_deref().unwrap();
                    if runtime.get_run(run_id).await.unwrap().status != RunStatus::Success {
                        all_done = false;
                        break;
                    }
                }
                if all_done {
                    break items;
                }
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();

    assert_eq!(final_inbox.len(), 4);
    assert_eq!(final_inbox[2].status, ThreadInboxStatus::Cancelled);
    assert!(final_inbox[2].run_id.is_none());

    let runs = runtime.list_runs(Some(&thread.id)).await.unwrap();
    let run_ids: Vec<&str> = runs.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(
        run_ids,
        vec![
            active_run.id.as_str(),
            final_inbox[0].run_id.as_deref().unwrap(),
            final_inbox[1].run_id.as_deref().unwrap(),
            final_inbox[3].run_id.as_deref().unwrap(),
        ]
    );

    assert_eq!(
        *execution_order.lock().unwrap(),
        vec![
            "gate:hold",
            "flow:first",
            "agent:queued-turn",
            "flow:fourth",
        ]
    );

    let user_inputs: Vec<Value> = runtime
        .messages(&thread.id)
        .await
        .unwrap()
        .into_iter()
        .filter(|m| m.role == "user")
        .map(|m| m.content)
        .collect();
    assert_eq!(
        user_inputs,
        vec![
            json!("hold"),
            json!("first"),
            json!("second-agent-prompt"),
            json!("fourth"),
        ]
    );

    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}
