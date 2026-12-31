//! Conversations on outside platforms: one thread per conversation, every message accepted once,
//! replies queued with the end of the run, and nothing posted twice when an outcome is unknown.

#[allow(dead_code)]
#[path = "support/guardrail_fixture.rs"]
mod fixture;
#[path = "support/workspace.rs"]
mod workspace_support;

use ruza::{
    AgentDefinition, AgentModel, ApprovalStatus, DefinitionKind, DefinitionRef, Error, Registry,
    RunId, RunStatus, Runtime, ScriptedTurn, StartRun, Target, TargetKind, Workflow, WorkflowNode,
    channels::{
        ChannelAdapter, ChannelConfig, ChannelContent, ChannelDecision, ChannelDelivery,
        ChannelDeliveryFilter, ChannelDeliveryResolution, ChannelDeliveryStatus, ChannelMessage,
        ChannelSendError, ChannelSendFuture,
    },
};
use serde_json::{Value, json};
use std::{
    path::Path,
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    time::Duration,
};

type Answer =
    Box<dyn Fn(&ChannelDelivery) -> Result<Option<String>, ChannelSendError> + Send + Sync>;

/// Records what it is asked to send and answers as the test wants.
struct Platform {
    sent: Mutex<Vec<ChannelDelivery>>,
    answer: Answer,
    /// Conversation whose messages the platform never answers.
    hangs: Option<&'static str>,
    window: Option<Duration>,
}

impl Platform {
    fn new(
        answer: impl Fn(&ChannelDelivery) -> Result<Option<String>, ChannelSendError>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            sent: Mutex::default(),
            answer: Box::new(answer),
            hangs: None,
            window: None,
        }
    }
    fn accepting() -> Arc<Self> {
        Arc::new(Self::new(|delivery| {
            Ok(Some(format!("posted-{}", delivery.id)))
        }))
    }
    fn sent(&self) -> Vec<ChannelDelivery> {
        self.sent.lock().unwrap().clone()
    }
}

impl ChannelAdapter for Platform {
    fn send<'a>(&'a self, delivery: &'a ChannelDelivery) -> ChannelSendFuture<'a> {
        Box::pin(async move {
            self.sent.lock().unwrap().push(delivery.clone());
            if self.hangs == Some(delivery.conversation.as_str()) {
                std::future::pending::<()>().await;
            }
            (self.answer)(delivery)
        })
    }
    fn dedupe_window(&self) -> Option<Duration> {
        self.window
    }
}

fn agent(id: &str) -> Target {
    Target::new(TargetKind::Agent, id)
}

/// One channel `chat` whose agent answers `hello`, or first asks to run `pay` if it has `turns`.
fn registry(platform: Arc<Platform>, config: ChannelConfig, turns: Vec<ScriptedTurn>) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("pay", "1", true, |_, input| Ok(input))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new("bot", "1", AgentModel::Scripted { turns }).with_tools(["pay"]),
        )
        .unwrap();
    registry.register_channel(config, platform).unwrap();
    registry
}

fn chat() -> ChannelConfig {
    ChannelConfig::new("chat", agent("bot"))
}

fn hello() -> Vec<ScriptedTurn> {
    vec![ScriptedTurn::text("hello")]
}

fn message(conversation: &str, id: &str) -> ChannelMessage {
    ChannelMessage::new("chat", conversation, id, "alice", "hi")
}

async fn deliveries(runtime: &Runtime) -> Vec<ChannelDelivery> {
    let mut all = runtime
        .list_channel_deliveries(&ChannelDeliveryFilter::default())
        .await
        .unwrap();
    all.reverse();
    all
}

/// Waits until the workspace has these delivery states, oldest first.
async fn until(runtime: &Runtime, wanted: &[ChannelDeliveryStatus]) -> Vec<ChannelDelivery> {
    let mut last = Vec::new();
    let reached = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            last = deliveries(runtime).await;
            if last
                .iter()
                .map(|delivery| delivery.status)
                .eq(wanted.iter().copied())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(reached.is_ok(), "wanted {wanted:?}, got {last:#?}");
    last
}

async fn finished(runtime: &Runtime, id: &RunId) -> RunStatus {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let status = runtime.get_run(id).await.unwrap().status;
            if matches!(
                status,
                RunStatus::Success | RunStatus::Failed | RunStatus::Canceled
            ) {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}

async fn close(runtime: Runtime, path: &Path) {
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(path).await;
}

use ChannelDeliveryStatus::{Failed, Queued, Sending, Sent, Skipped, Unknown};

#[tokio::test]
async fn a_conversation_keeps_its_thread_and_every_message_counts_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("chat.sqlite");
    let platform = Platform::accepting();
    let open = || Runtime::open(&path, registry(platform.clone(), chat(), hello()));
    let runtime = open().await.unwrap();

    let first = runtime
        .receive_channel_message(message("room", "1"))
        .await
        .unwrap();
    let thread = first.message.thread_id.clone();
    assert!(!first.duplicate);
    until(&runtime, &[Sent]).await;
    // The same platform message, even with edited text, is not a second message.
    let mut again = message("room", "1");
    again.input = json!("edited");
    let again = runtime.receive_channel_message(again).await.unwrap();
    assert!(again.duplicate);
    assert_eq!(again.message.id, first.message.id);
    close(runtime, &path).await;

    let runtime = open().await.unwrap();
    assert!(
        runtime
            .receive_channel_message(message("room", "1"))
            .await
            .unwrap()
            .duplicate
    );
    let second = runtime
        .receive_channel_message(message("room", "2"))
        .await
        .unwrap();
    assert_eq!(second.message.thread_id, thread);
    // The same message ID elsewhere is another message, on a thread and with an owner of its own.
    let other = runtime
        .receive_channel_message(message("private", "2"))
        .await
        .unwrap();
    assert!(!other.duplicate);
    assert_ne!(other.message.thread_id, thread);
    let owner = |id| {
        let runtime = &runtime;
        async move { runtime.get_thread(id).await.unwrap().resource_id }
    };
    assert_eq!(owner(&thread).await, "channel:chat:room");
    assert_eq!(
        owner(&other.message.thread_id).await,
        "channel:chat:private"
    );

    let all = until(&runtime, &[Sent, Sent, Sent]).await;
    assert_eq!(platform.sent().len(), 3);
    for delivery in &all {
        assert_eq!(
            delivery.content,
            ChannelContent::Reply {
                output: json!("hello")
            }
        );
        assert_eq!(delivery.attempts, 1);
        let posted = format!("posted-{}", delivery.id);
        assert_eq!(
            delivery.platform_message_id.as_deref(),
            Some(posted.as_str())
        );
    }
    let answered: Vec<_> = all
        .iter()
        .filter(|delivery| delivery.conversation == "room")
        .map(|delivery| delivery.reply_to.as_deref().unwrap())
        .collect();
    assert_eq!(answered, ["1", "2"]);

    // Archiving the thread starts the conversation over.
    runtime
        .update_thread(&thread, None, Some(true))
        .await
        .unwrap();
    let fresh = runtime
        .receive_channel_message(message("room", "3").with_resource_id("alice"))
        .await
        .unwrap();
    assert_ne!(fresh.message.thread_id, thread);
    assert_eq!(owner(&fresh.message.thread_id).await, "alice");
    assert_eq!(
        runtime.channel_thread("chat", "room").await.unwrap(),
        Some(fresh.message.thread_id)
    );
    assert_eq!(
        runtime.channel_thread("chat", "nowhere").await.unwrap(),
        None
    );
    close(runtime, &path).await;
}

#[tokio::test]
async fn a_finished_run_always_has_its_reply_queued() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queued.sqlite");
    // The platform never takes anything, so what is queued stays queued.
    let platform = Arc::new(Platform::new(|_| {
        Err(ChannelSendError::Retry {
            message: "closed".into(),
            after: Some(Duration::from_secs(3600)),
        })
    }));
    let runtime = Runtime::open(&path, registry(platform, chat(), hello()))
        .await
        .unwrap();
    for id in 0..10 {
        let conversation = format!("room-{id}");
        let accepted = runtime
            .receive_channel_message(message(&conversation, "1"))
            .await
            .unwrap();
        let run_id = accepted
            .message
            .run_id
            .expect("an idle thread starts at once");
        assert_eq!(finished(&runtime, &run_id).await, RunStatus::Success);
        let filter = ChannelDeliveryFilter {
            run_id: Some(run_id),
            ..Default::default()
        };
        assert_eq!(
            runtime
                .list_channel_deliveries(&filter)
                .await
                .unwrap()
                .len(),
            1
        );
    }
    close(runtime, &path).await;
}

#[tokio::test]
async fn only_runs_that_a_message_started_are_sent_out() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("private.sqlite");
    let platform = Platform::accepting();
    let runtime = Runtime::open(&path, registry(platform.clone(), chat(), hello()))
        .await
        .unwrap();
    let accepted = runtime
        .receive_channel_message(message("room", "1"))
        .await
        .unwrap();
    until(&runtime, &[Sent]).await;

    let own = StartRun::new(
        "host",
        &accepted.message.thread_id,
        agent("bot"),
        json!("note"),
    );
    let own = runtime.start(own).await.unwrap();
    assert_eq!(finished(&runtime, &own.id).await, RunStatus::Success);
    assert_eq!(deliveries(&runtime).await.len(), 1);

    // A host cannot pass its own message off as one from a channel.
    let forged = StartRun::new(
        "channel-message:1",
        &accepted.message.thread_id,
        agent("bot"),
        json!("note"),
    );
    assert!(matches!(
        runtime.enqueue_thread_message(forged).await,
        Err(Error::Conflict(_))
    ));
    for bad in [
        message("", "1"),
        message("room", " "),
        message(&"x".repeat(513), "1"),
        message("room", "9").with_request_context(json!({"channel": "mine"})),
        message("room", "9").with_request_context(json!([])),
        message("new room", "9").with_resource_id("obsjob:1"),
    ] {
        assert!(matches!(
            runtime.receive_channel_message(bad).await,
            Err(Error::Invalid(_))
        ));
    }
    assert_eq!(
        runtime.channel_thread("chat", "new room").await.unwrap(),
        None
    );
    let elsewhere = ChannelMessage::new("mail", "room", "1", "alice", "hi");
    assert!(matches!(
        runtime.receive_channel_message(elsewhere).await,
        Err(Error::NotFound(_))
    ));
    close(runtime, &path).await;
}

#[tokio::test]
async fn retries_only_what_was_certainly_not_posted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("retries.sqlite");
    let tries = Mutex::new(0);
    let platform = Arc::new(Platform {
        ..Platform::new(move |delivery| match delivery.conversation.as_str() {
            "busy" => {
                let mut tries = tries.lock().unwrap();
                *tries += 1;
                if *tries > 1 {
                    return Ok(None);
                }
                Err(ChannelSendError::Retry {
                    message: "slow down".into(),
                    after: Some(Duration::from_millis(50)),
                })
            }
            "gone" => Err(ChannelSendError::Rejected("no such chat".into())),
            "lost" => Err(ChannelSendError::Unknown("connection closed".into())),
            _ => panic!("bug in the adapter"),
        })
    });
    let runtime = Runtime::open(&path, registry(platform.clone(), chat(), hello()))
        .await
        .unwrap();
    for conversation in ["busy", "gone", "lost", "panic"] {
        runtime
            .receive_channel_message(message(conversation, "1"))
            .await
            .unwrap();
        // One at a time, so that the order of the list is known.
        let count = deliveries(&runtime).await.len();
        tokio::time::timeout(Duration::from_secs(10), async {
            while deliveries(&runtime).await.len() == count {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .ok();
    }
    let all = until(&runtime, &[Sent, Failed, Unknown, Unknown]).await;
    let errors: Vec<_> = all
        .iter()
        .map(|delivery| delivery.error.as_deref())
        .collect();
    assert_eq!(
        errors,
        [
            None,
            Some("no such chat"),
            Some("connection closed"),
            Some("the adapter panicked")
        ]
    );
    let attempts: Vec<_> = all.iter().map(|delivery| delivery.attempts).collect();
    assert_eq!(attempts, [2, 1, 1, 1]);

    // Someone looked: one message had arrived, the other had not.
    let settle = |index: usize, resolution| {
        let (runtime, id) = (&runtime, all[index].id.clone());
        async move { runtime.resolve_channel_delivery(&id, resolution).await }
    };
    let there = settle(2, ChannelDeliveryResolution::Sent).await.unwrap();
    assert_eq!((there.status, there.error), (Sent, None));
    let again = settle(1, ChannelDeliveryResolution::Resend).await.unwrap();
    assert_eq!((again.status, again.attempts), (Queued, 0));
    assert!(matches!(
        settle(0, ChannelDeliveryResolution::Resend).await,
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        runtime
            .resolve_channel_delivery("none", ChannelDeliveryResolution::Sent)
            .await,
        Err(Error::NotFound(_))
    ));
    until(&runtime, &[Sent, Failed, Sent, Unknown]).await;
    let gone = |delivery: &&ChannelDelivery| delivery.conversation == "gone";
    assert_eq!(platform.sent().iter().filter(gone).count(), 2);
    close(runtime, &path).await;
}

#[tokio::test]
async fn a_conversation_that_hangs_does_not_hold_others_back() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hanging.sqlite");
    let platform = Arc::new(Platform {
        hangs: Some("stuck"),
        ..Platform::new(|_| Ok(None))
    });
    let config = chat().with_send_timeout(Duration::from_secs(3));
    let runtime = Runtime::open(&path, registry(platform.clone(), config, hello()))
        .await
        .unwrap();
    for id in ["1", "2"] {
        runtime
            .receive_channel_message(message("stuck", id))
            .await
            .unwrap();
    }
    until(&runtime, &[Sending, Queued]).await;
    // More conversations than are sent to at the same time.
    for id in 0..20 {
        runtime
            .receive_channel_message(message(&format!("room-{id}"), "1"))
            .await
            .unwrap();
    }
    let mut wanted = vec![Sending, Queued];
    wanted.extend([Sent; 20]);
    until(&runtime, &wanted).await;

    // Within the conversation the order is kept: the second waits until the first is given up.
    wanted.splice(..2, [Unknown, Unknown]);
    let all = until(&runtime, &wanted).await;
    assert_eq!(all[0].error.as_deref(), Some("sending timed out"));
    let order: Vec<_> = platform
        .sent()
        .into_iter()
        .filter(|delivery| delivery.conversation == "stuck")
        .map(|delivery| delivery.reply_to.unwrap())
        .collect();
    assert_eq!(order, ["1", "2"]);
    close(runtime, &path).await;
}

fn pay_first() -> Vec<ScriptedTurn> {
    vec![
        ScriptedTurn::tool_call("call-1", "pay", json!({"amount": 5})),
        ScriptedTurn::text("paid"),
    ]
}

#[tokio::test]
async fn approvals_are_asked_and_decided_in_the_conversation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("approvals.sqlite");
    let platform = Platform::accepting();
    let config = chat().with_approvers(["boss"]);
    let runtime = Runtime::open(&path, registry(platform.clone(), config, pay_first()))
        .await
        .unwrap();
    runtime
        .receive_channel_message(message("room", "1"))
        .await
        .unwrap();
    let asked = until(&runtime, &[Sent]).await.remove(0);
    let ChannelContent::Approval { approval } = &asked.content else {
        panic!("an approval request was expected: {asked:?}");
    };
    assert_eq!(
        (approval.tool_id.as_str(), &approval.input),
        ("pay", &json!({"amount": 5}))
    );

    let decide = |conversation: &str, sender: &str, approve| {
        let decision = ChannelDecision::new("chat", conversation, sender, &approval.id, approve);
        runtime.decide_channel_approval(decision.with_reason("because"))
    };
    assert!(matches!(
        decide("room", "alice", true).await,
        Err(Error::Forbidden(_))
    ));
    // An approver cannot decide from a conversation that was not asked.
    assert!(matches!(
        decide("private", "boss", true).await,
        Err(Error::NotFound(_))
    ));
    let pending = runtime
        .get_run(&asked.run_id)
        .await
        .unwrap()
        .pending_approvals;
    assert_eq!(pending.len(), 1);

    let approved = decide("room", "boss", true).await.unwrap();
    assert_eq!(approved.status, ApprovalStatus::Approved);
    // A second press changes nothing, and the opposite one comes too late.
    assert_eq!(decide("room", "boss", true).await.unwrap(), approved);
    assert!(matches!(
        decide("room", "boss", false).await,
        Err(Error::Conflict(_))
    ));

    let all = until(&runtime, &[Sent, Sent]).await;
    assert_eq!(all[0].decided_by.as_deref(), Some("boss"));
    assert_eq!(
        all[1].content,
        ChannelContent::Reply {
            output: json!("paid")
        }
    );
    assert_eq!(all[1].decided_by, None);
    close(runtime, &path).await;
}

#[tokio::test]
async fn approval_requests_stay_inside_without_approvers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inside.sqlite");
    let platform = Platform::accepting();
    let runtime = Runtime::open(&path, registry(platform.clone(), chat(), pay_first()))
        .await
        .unwrap();
    let accepted = runtime
        .receive_channel_message(message("room", "1"))
        .await
        .unwrap();
    until(&runtime, &[Skipped]).await;
    assert!(platform.sent().is_empty());

    // Cancelled elsewhere: the conversation learns that nothing more will come.
    runtime
        .cancel(&accepted.message.run_id.unwrap())
        .await
        .unwrap();
    let all = until(&runtime, &[Skipped, Sent]).await;
    assert_eq!(
        all[1].content,
        ChannelContent::Ended {
            status: RunStatus::Canceled,
            code: None
        }
    );
    close(runtime, &path).await;
}

#[tokio::test]
async fn the_result_of_background_work_comes_back_to_the_conversation() {
    let launch = fixture::sse("", Some(("launch-call", json!({"input": {"n": 1}}))), false)
        .replace("\"name\":\"effect\"", "\"name\":\"launch\"");
    let fixture = fixture::ModelFixture::start(vec![
        launch,
        fixture::sse("started", None, false),
        fixture::sse("finished", None, false),
    ])
    .await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("background.sqlite");
    let platform = Platform::accepting();
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("work", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "flow",
            "1",
            WorkflowNode::tool("step", "work"),
        ))
        .unwrap();
    let flow = DefinitionRef {
        kind: DefinitionKind::Workflow,
        id: "flow".into(),
        version: "1".into(),
    };
    registry
        .register_background_workflow("launch", "1", flow)
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new("bot", "1", fixture::model(&fixture.base)).with_tools(["launch"]),
        )
        .unwrap();
    registry.register_channel(chat(), platform.clone()).unwrap();
    let runtime = Runtime::open(&path, registry).await.unwrap();
    runtime
        .receive_channel_message(message("room", "1"))
        .await
        .unwrap();
    let all = until(&runtime, &[Sent, Sent]).await;
    let texts: Vec<_> = all
        .iter()
        .map(|delivery| delivery.content.clone())
        .collect();
    let reply = |text: &str| ChannelContent::Reply {
        output: json!(text),
    };
    assert_eq!(texts, [reply("started"), reply("finished")]);
    assert_ne!(all[0].run_id, all[1].run_id);
    assert_eq!(all[1].reply_to.as_deref(), Some("1"));
    close(runtime, &path).await;
}

/// The adapter of this process ends it in the middle of sending.
#[tokio::test]
#[ignore = "started by the test below"]
async fn stops_while_sending() {
    let Ok(path) = std::env::var("RUZA_CHANNEL_DATABASE") else {
        return;
    };
    let platform = Arc::new(Platform::new(|_| std::process::abort()));
    let runtime = Runtime::open(&path, registry(platform, chat(), hello()))
        .await
        .unwrap();
    runtime
        .receive_channel_message(message("room", "1"))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(20)).await;
    unreachable!("the adapter was never called");
}

#[tokio::test]
async fn a_process_that_stops_while_sending_does_not_post_twice() {
    // Without help from the platform the outcome stays unknown. A platform that drops repeats is
    // asked again, with the same ID.
    for (window, status, sends) in [
        (None, Unknown, 0),
        (Some(Duration::from_secs(600)), Sent, 1),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stopped.sqlite");
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "stops_while_sending"])
            .env("RUZA_CHANNEL_DATABASE", &path)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(!child.success());
        workspace_support::wait_for_release(&path).await;

        let platform = Arc::new(Platform {
            window,
            ..Platform::new(|_| Ok(None))
        });
        let runtime = Runtime::open(&path, registry(platform.clone(), chat(), hello()))
            .await
            .unwrap();
        let interrupted = deliveries(&runtime).await.remove(0);
        let after = until(&runtime, &[status]).await.remove(0);
        assert_eq!(after.id, interrupted.id);
        // The platform delivers its webhook again after the crash; the message is known.
        assert!(
            runtime
                .receive_channel_message(message("room", "1"))
                .await
                .unwrap()
                .duplicate
        );
        assert_eq!(platform.sent().len(), sends);
        assert_eq!(after.attempts, 1 + sends as u32);
        assert!(platform.sent().iter().all(|sent| sent.id == after.id));
        close(runtime, &path).await;
    }
}
