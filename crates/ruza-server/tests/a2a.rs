//! Agents served over A2A 1.0, called over real HTTP the way another framework's client would.
use reqwest::StatusCode;
use ruza::{
    AgentDefinition, AgentModel, BudgetSpec, Error, Registry, Runtime, ScriptedTurn,
    StructuredOutput, ToolDefinition,
};
use ruza_server::{A2aAgent, A2aConfig, A2aSkill, ServerConfig};
use serde_json::{Value, json};
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

fn scripted(turns: Vec<ScriptedTurn>) -> AgentModel {
    AgentModel::Scripted { turns }
}

struct Server {
    runtime: Runtime,
    url: String,
    http: reqwest::Client,
    _dir: tempfile::TempDir,
}

fn exported() -> A2aConfig {
    let agent = |id| A2aAgent::new(id, "1", "Helps with orders.");
    A2aConfig::new("https://agents.example.com/")
        .with_agent(
            agent("clerk")
                .with_name("Order clerk")
                .with_image_types(["image/png"])
                .with_skill(A2aSkill {
                    id: "orders".into(),
                    name: "Orders".into(),
                    description: "Looks up orders.".into(),
                    tags: vec!["orders".into()],
                    examples: vec![],
                }),
        )
        .with_agent(agent("careful"))
        .with_agent(agent("curious"))
        .with_agent(agent("ledger"))
        .with_agent(agent("slow").with_budget(BudgetSpec {
            max_model_dispatches: Some(1),
            ..BudgetSpec::default()
        }))
        .with_client("ann", "ann-token")
        .with_client("bob", "bob-token")
}

impl Server {
    async fn start() -> Self {
        let mut registry = Registry::new();
        registry
            .register_tool::<Value, Value, _>("refund", "1", true, |_, input| Ok(input))
            .unwrap();
        registry
            .register_async_tool::<Value, Value, _, _>(
                "wait",
                "1",
                false,
                |ctx, input| async move {
                    ctx.cancelled().await;
                    Ok(input)
                },
            )
            .unwrap();
        // Tools ask for input through the runtime, which exists only after the registry.
        let handle = Arc::new(OnceLock::<Runtime>::new());
        let runtime = handle.clone();
        let schema =
            json!({"type":"object","properties":{"size":{"type":"string"}},"required":["size"]});
        registry
            .register_dynamic_tool(
                ToolDefinition {
                    id: "ask".into(),
                    version: "1".into(),
                    description: "Asks the customer".into(),
                    title: None,
                    request_context_schema: None,
                    input_schema: json!({"type":"object"}),
                    output_schema: json!({}),
                    require_approval: false,
                    read_only: false,
                    strict: false,
                },
                move |ctx, _| {
                    let (runtime, schema) = (runtime.clone(), schema.clone());
                    async move {
                        let runtime = runtime.get().ok_or(Error::ShuttingDown)?;
                        let ticket = runtime
                            .suspend_tool_call(
                                ctx.run_id(),
                                ctx.tool_call_id(),
                                "Which size?",
                                schema,
                                json!({}),
                            )
                            .await?;
                        Ok(ticket.resume_payload.unwrap_or_default())
                    }
                },
            )
            .unwrap();
        for (id, tool) in [("careful", "refund"), ("curious", "ask"), ("slow", "wait")] {
            let turns = vec![
                ScriptedTurn::tool_call("c", tool, json!({"secret": 1})),
                ScriptedTurn::text("Done."),
            ];
            registry
                .register_agent(AgentDefinition::new(id, "1", scripted(turns)).with_tools([tool]))
                .unwrap();
        }
        registry
            .register_agent(AgentDefinition::new(
                "clerk",
                "1",
                scripted(vec![ScriptedTurn::text("Your order is on its way.")]),
            ))
            .unwrap();
        let schema = json!({"type":"object","properties":{"total":{"type":"integer"}},"required":["total"],"additionalProperties":false});
        registry
            .register_agent(
                AgentDefinition::new(
                    "ledger",
                    "1",
                    scripted(vec![ScriptedTurn::text(r#"{"total":42}"#)]),
                )
                .with_structured_output(StructuredOutput::new(schema)),
            )
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("db"), registry)
            .await
            .unwrap();
        handle.set(runtime.clone()).ok().unwrap();
        let config = ServerConfig {
            token: Some("host-token".into()),
            a2a: Some(exported()),
            ..ServerConfig::default()
        };
        config.validate().unwrap();
        let router = ruza_server::router_with_config(Arc::new(runtime.clone()), config);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        Self {
            runtime,
            url,
            http,
            _dir: dir,
        }
    }

    fn post(&self, client: &str, agent: &str) -> reqwest::RequestBuilder {
        self.http
            .post(format!("{}/a2a/{agent}", self.url))
            .bearer_auth(format!("{client}-token"))
            .header("A2A-Version", "1.0")
            .timeout(Duration::from_secs(20))
    }

    /// The result of a call, or its error code as a number.
    async fn call(&self, client: &str, agent: &str, method: &str, params: Value) -> Value {
        let body = json!({"jsonrpc":"2.0","id":"r1","method":method,"params":params});
        let response = self.post(client, agent).json(&body).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut body: Value = response.json().await.unwrap();
        assert_eq!(
            (&body["jsonrpc"], &body["id"]),
            (&json!("2.0"), &json!("r1"))
        );
        if body["error"].is_object() {
            return body["error"]["code"].take();
        }
        body["result"].take()
    }

    /// The updates of a streaming call, collected until the server ends it.
    async fn stream(&self, agent: &str, method: &str, params: Value) -> Vec<Value> {
        let body = json!({"jsonrpc":"2.0","id":7,"method":method,"params":params});
        let response = self.post("ann", agent).json(&body).send().await.unwrap();
        assert_eq!(response.headers()["content-type"], "text/event-stream");
        let body = response.text().await.unwrap();
        body.lines()
            .filter_map(|line| line.strip_prefix("data:"))
            .map(|data| {
                let mut event: Value = serde_json::from_str(data).unwrap();
                assert_eq!(event["id"], 7);
                event["result"].take()
            })
            .collect()
    }
}

fn message(id: &str, text: &str) -> Value {
    json!({"message":{"messageId":id,"role":"ROLE_USER","parts":[{"text":text}]}})
}

fn state(task: &Value) -> &str {
    task["status"]["state"].as_str().unwrap_or_default()
}

#[tokio::test]
async fn the_card_says_how_to_reach_the_agent_and_needs_no_token() {
    let server = Server::start().await;
    let get = |path: &str| server.http.get(format!("{}{path}", server.url));
    let first = get("/.well-known/agent-card.json").send().await.unwrap();
    let etag = first.headers()["etag"].clone();
    assert!(first.headers().contains_key("cache-control"));
    let card: Value = first.json().await.unwrap();
    assert_eq!(card["name"], "Order clerk");
    assert_eq!(card["skills"][0]["id"], "orders");
    assert_eq!(
        card["supportedInterfaces"],
        json!([{"url":"https://agents.example.com/a2a/clerk","protocolBinding":"JSONRPC","protocolVersion":"1.0"}])
    );
    assert_eq!(
        card["securitySchemes"]["bearer"]["httpAuthSecurityScheme"]["scheme"],
        "Bearer"
    );
    let known = get("/.well-known/agent-card.json").header("if-none-match", etag);
    assert_eq!(
        known.send().await.unwrap().status(),
        StatusCode::NOT_MODIFIED
    );
    let other = get("/a2a/careful/.well-known/agent-card.json").send();
    let other: Value = other.await.unwrap().json().await.unwrap();
    // Without skills of its own, the agent is the skill.
    assert_eq!(other["skills"][0]["id"], "careful");
    let missing = get("/a2a/nobody/.well-known/agent-card.json").send();
    assert_eq!(missing.await.unwrap().status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_message_becomes_a_task_once_and_a_context_goes_on() {
    let server = Server::start().await;
    let send = |params| server.call("ann", "clerk", "SendMessage", params);
    let sent = send(message("m1", "Where is it?")).await;
    let task = &sent["task"];
    assert_eq!(state(task), "TASK_STATE_COMPLETED");
    assert_eq!(
        task["artifacts"][0]["parts"],
        json!([{"text":"Your order is on its way."}])
    );
    assert!(task["status"]["timestamp"].as_str().unwrap().ends_with('Z'));

    // A repeated message is the same task; another message is not, even under the same ID.
    let again = send(message("m1", "Where is it?")).await;
    assert_eq!(again["task"]["id"], task["id"]);
    let other = send(message("m1", "Something else")).await;
    assert_ne!(other["task"]["id"], task["id"]);

    // Even when both arrive at the same time.
    let (one, two) = tokio::join!(send(message("m0", "Hi")), send(message("m0", "Hi")));
    assert_eq!(one["task"]["id"], two["task"]["id"]);

    let mut next = message("m2", "And now?");
    next["message"]["contextId"] = task["contextId"].clone();
    let next = send(next).await;
    assert_ne!(next["task"]["id"], task["id"]);
    assert_eq!(next["task"]["contextId"], task["contextId"]);
    let mut unknown = message("m3", "Hello");
    unknown["message"]["contextId"] = json!("made-up");
    assert_eq!(send(unknown).await, -32602);
    let mut ended = message("m4", "More");
    ended["message"]["taskId"] = task["id"].clone();
    assert_eq!(send(ended).await, -32004);

    let runs = server.runtime.list_runs(None).await.unwrap();
    assert_eq!(runs.len(), 4);
    let thread = server.runtime.get_thread(&runs[0].thread_id).await.unwrap();
    assert_eq!(thread.resource_id, "a2a:ann");
}

#[tokio::test]
async fn clients_see_only_their_own_tasks_and_nothing_else_of_the_server() {
    let server = Server::start().await;
    let sent = server.call("ann", "clerk", "SendMessage", message("m1", "Hi"));
    let task = sent.await["task"].take();
    let id = json!({"id": task["id"]});
    let get = |client, agent| server.call(client, agent, "GetTask", id.clone());
    assert_eq!(state(&get("ann", "clerk").await), "TASK_STATE_COMPLETED");
    assert_eq!(get("bob", "clerk").await, -32001);
    assert_eq!(get("ann", "careful").await, -32001);
    let listed = server.call("bob", "clerk", "ListTasks", json!({})).await;
    assert_eq!(listed["totalSize"], 0);
    let mut intruder = message("m1", "Hi");
    intruder["message"]["contextId"] = task["contextId"].clone();
    let refused = server.call("bob", "clerk", "SendMessage", intruder).await;
    assert_eq!(refused, -32602);
    // The same message ID of another client is another message.
    let own = server.call("bob", "clerk", "SendMessage", message("m1", "Hi"));
    assert_ne!(own.await["task"]["id"], task["id"]);

    for (token, path, status) in [
        ("host-token", "/a2a/clerk", 401),
        ("wrong", "/a2a/clerk", 401),
        ("wrong", "/a2a/clerk/", 401),
        ("ann-token", "/v1/threads", 401),
    ] {
        let request = server.http.post(format!("{}{path}", server.url));
        let response = request.bearer_auth(token).json(&json!({})).send();
        assert_eq!(response.await.unwrap().status(), status, "{token} {path}");
    }
}

#[tokio::test]
async fn tasks_are_listed_by_page_and_state() {
    let server = Server::start().await;
    let mut sent = Vec::new();
    for id in ["m1", "m2", "m3"] {
        let mut task = server
            .call("ann", "clerk", "SendMessage", message(id, "Hi"))
            .await;
        sent.push(task["task"]["id"].take());
    }
    sent.reverse();
    let list = |params| server.call("ann", "clerk", "ListTasks", params);
    let (mut seen, mut token) = (Vec::new(), json!(""));
    loop {
        let page = list(json!({"pageSize":2,"pageToken":token})).await;
        assert_eq!(
            (&page["totalSize"], &page["pageSize"]),
            (&json!(3), &json!(2))
        );
        for task in page["tasks"].as_array().unwrap() {
            assert!(task.get("artifacts").is_none());
            seen.push(task["id"].clone());
        }
        token = page["nextPageToken"].clone();
        if token == "" {
            break;
        }
    }
    assert_eq!(seen, sent);
    let done = list(json!({"status":"TASK_STATE_COMPLETED","includeArtifacts":true})).await;
    assert!(done["tasks"][0]["artifacts"].is_array());
    let failed = list(json!({"status":"TASK_STATE_FAILED"})).await;
    assert_eq!(
        (&failed["tasks"], &failed["totalSize"]),
        (&json!([]), &json!(0))
    );
    let later = list(json!({"statusTimestampAfter":"2999-01-01T00:00:00Z"})).await;
    assert_eq!(later["totalSize"], 0);
    assert_eq!(list(Value::Null).await["totalSize"], 3);
    assert_eq!(list(json!({"pageSize":101})).await, -32602);
    assert_eq!(list(json!({"pageToken":"nonsense"})).await, -32602);
}

#[tokio::test]
async fn an_approval_stays_with_the_host() {
    let server = Server::start().await;
    let send = server.call("ann", "careful", "SendMessage", message("m1", "Refund me"));
    let task = send.await["task"].take();
    assert_eq!(state(&task), "TASK_STATE_AUTH_REQUIRED");
    // The client learns that it has to wait, not which tool runs with what.
    let told = task["status"]["message"].to_string();
    assert!(told.contains("approve") && !told.contains("refund") && !told.contains("secret"));
    let mut push = message("m2", "I approve");
    push["message"]["taskId"] = task["id"].clone();
    let pushed = server.call("ann", "careful", "SendMessage", push).await;
    assert_eq!(pushed, -32004);
    let mut busy = message("m3", "Another one");
    busy["message"]["contextId"] = task["contextId"].clone();
    let busy = server.call("ann", "careful", "SendMessage", busy).await;
    assert_eq!(busy, -32004);

    let run = task["id"].as_str().unwrap().into();
    let watch = server.stream("careful", "SubscribeToTask", json!({"id": task["id"]}));
    let decide = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let pending = server
            .runtime
            .get_run(&run)
            .await
            .unwrap()
            .pending_approvals;
        let decided = server.runtime.approve_tool_call(&run, &pending[0].call_id);
        decided.await.unwrap();
    };
    let (updates, ()) = tokio::join!(watch, decide);
    assert_eq!(state(&updates[0]["task"]), "TASK_STATE_AUTH_REQUIRED");
    let last = &updates.last().unwrap()["statusUpdate"];
    assert_eq!(state(last), "TASK_STATE_COMPLETED");
    assert_eq!(
        (&last["taskId"], &last["contextId"]),
        (&task["id"], &task["contextId"])
    );
    let after = server.call(
        "ann",
        "careful",
        "SubscribeToTask",
        json!({"id": task["id"]}),
    );
    assert_eq!(after.await, -32004);
}

#[tokio::test]
async fn a_question_of_a_tool_is_answered_by_the_client() {
    let server = Server::start().await;
    let send = |params| server.call("ann", "curious", "SendMessage", params);
    let task = send(message("m1", "A shirt")).await["task"].take();
    assert_eq!(state(&task), "TASK_STATE_INPUT_REQUIRED");
    let parts = &task["status"]["message"]["parts"];
    assert_eq!(parts[0]["text"], "Which size?");
    assert_eq!(
        parts[1]["data"]["answerSchema"]["required"],
        json!(["size"])
    );
    let list = |state| server.call("ann", "curious", "ListTasks", json!({"status": state}));
    assert_eq!(list("TASK_STATE_INPUT_REQUIRED").await["totalSize"], 1);
    assert_eq!(list("TASK_STATE_WORKING").await["totalSize"], 0);

    let mut wrong = message("m2", "large");
    wrong["message"]["taskId"] = task["id"].clone();
    assert_eq!(send(wrong).await, -32602);
    let mut answer = message("m3", "");
    answer["message"]["taskId"] = task["id"].clone();
    answer["message"]["parts"] = json!([{"data":{"size":"L"}}]);
    answer["message"]["contextId"] = json!("elsewhere");
    assert_eq!(send(answer.clone()).await, -32602);
    answer["message"]["contextId"] = task["contextId"].clone();
    let done = send(answer).await;
    assert_eq!(done["task"]["id"], task["id"]);
    assert_eq!(state(&done["task"]), "TASK_STATE_COMPLETED");
}

#[tokio::test]
async fn a_stream_starts_with_the_task_and_adds_up_to_its_output() {
    let server = Server::start().await;
    let updates = server.stream("clerk", "SendStreamingMessage", message("m1", "Hi"));
    let updates = updates.await;
    let mut text = String::new();
    let mut add = |artifact: &Value, append: bool| {
        if !append {
            text.clear();
        }
        text.push_str(artifact["parts"][0]["text"].as_str().unwrap());
    };
    if let Some(artifact) = updates[0]["task"]["artifacts"].get(0) {
        add(artifact, false);
    }
    for update in &updates[1..] {
        assert!(update.get("task").is_none());
        if let Some(update) = update.get("artifactUpdate") {
            add(&update["artifact"], update["append"] == true);
        }
    }
    assert_eq!(text, "Your order is on its way.");
    let last = updates.last().unwrap();
    let last = last.get("statusUpdate").unwrap_or(&updates[0]["task"]);
    assert_eq!(state(last), "TASK_STATE_COMPLETED");
}

#[tokio::test]
async fn data_and_images_reach_the_agent() {
    let server = Server::start().await;
    let mut mixed = message("m1", "");
    mixed["message"]["parts"] = json!([
        {"text":"Is this it?"},
        {"data":{"order":7}},
        {"raw":"aGk=","mediaType":"image/png","filename":"photo.png"},
        {"url":"https://example.com/2.png","mediaType":"image/png"},
    ]);
    let sent = server
        .call("ann", "clerk", "SendMessage", mixed.clone())
        .await;
    let run = sent["task"]["id"].as_str().unwrap().into();
    let run = server.runtime.get_run(&run).await.unwrap();
    assert_eq!(
        run.input,
        json!([
            {"type":"text","text":"Is this it?"},
            {"type":"text","text":"{\"order\":7}"},
            {"type":"image","data":"aGk=","media_type":"image/png"},
            {"type":"image","url":"https://example.com/2.png","media_type":"image/png"},
        ])
    );
    // An agent that did not say it takes images gets none.
    let refused = server.call("ann", "careful", "SendMessage", mixed).await;
    assert_eq!(refused, -32005);
}

#[tokio::test]
async fn structured_output_is_a_data_part() {
    let server = Server::start().await;
    let sent = server.call("ann", "ledger", "SendMessage", message("m1", "Total?"));
    let part = &sent.await["task"]["artifacts"][0]["parts"][0];
    assert_eq!(
        part,
        &json!({"data":{"total":42},"mediaType":"application/json"})
    );
}

#[tokio::test]
async fn a_task_can_start_in_the_background_and_be_canceled() {
    let server = Server::start().await;
    let mut background = message("m1", "Take your time");
    background["configuration"] = json!({"returnImmediately": true});
    let sent = server.call("ann", "slow", "SendMessage", background).await;
    assert!(["TASK_STATE_SUBMITTED", "TASK_STATE_WORKING"].contains(&state(&sent["task"])));
    let id = json!({"id": sent["task"]["id"]});
    let cancel = || server.call("ann", "slow", "CancelTask", id.clone());
    assert_eq!(
        server.call("bob", "slow", "CancelTask", id.clone()).await,
        -32001
    );
    assert_eq!(state(&cancel().await), "TASK_STATE_CANCELED");
    assert_eq!(cancel().await, -32002);
    let budget = sent["task"]["id"].as_str().unwrap().into();
    let budget = server.runtime.get_budget_usage(&budget).await.unwrap();
    assert_eq!(budget.unwrap().spec.max_model_dispatches, Some(1));
}

#[tokio::test]
async fn bad_requests_get_the_errors_of_the_protocol() {
    let server = Server::start().await;
    let send = |params| server.call("ann", "clerk", "SendMessage", params);
    let mut file = message("m1", "");
    file["message"]["parts"] = json!([{"raw":"aGk=","mediaType":"application/pdf"}]);
    assert_eq!(send(file).await, -32005);
    let mut push = message("m1", "Hi");
    push["configuration"] = json!({"taskPushNotificationConfig":{"url":"https://example.com"}});
    assert_eq!(send(push).await, -32003);
    let mut agent = message("m1", "Hi");
    agent["message"]["role"] = json!("ROLE_AGENT");
    assert_eq!(send(agent).await, -32602);
    let mut empty = message("m1", "Hi");
    empty["message"]["parts"] = json!([]);
    assert_eq!(send(empty).await, -32602);
    assert_eq!(send(json!({})).await, -32602);
    for (method, code) in [
        ("GetTaskPushNotificationConfig", -32003),
        ("GetExtendedAgentCard", -32004),
        ("message/send", -32601),
    ] {
        assert_eq!(server.call("ann", "clerk", method, json!({})).await, code);
    }
    let error = async |request: reqwest::RequestBuilder| -> Value {
        let body: Value = request.send().await.unwrap().json().await.unwrap();
        body["error"].clone()
    };
    let broken = error(server.post("ann", "clerk").body("{")).await;
    assert_eq!(broken["code"], -32700);
    let not_rpc = error(server.post("ann", "clerk").json(&json!([]))).await;
    assert_eq!(not_rpc["code"], -32600);
    let nameless = json!({"jsonrpc":"2.0","method":"ListTasks"});
    let nameless = error(server.post("ann", "clerk").json(&nameless)).await;
    assert_eq!(nameless["code"], -32600);
    // Clients that send no version speak 0.3.
    let old = server.http.post(format!("{}/a2a/clerk", server.url));
    let old = old.bearer_auth("ann-token");
    let old = error(old.json(&json!({"jsonrpc":"2.0","id":1,"method":"ListTasks"}))).await;
    assert_eq!(old["code"], -32009);
    assert_eq!(old["data"][0]["reason"], "VERSION_NOT_SUPPORTED");
    assert!(server.runtime.list_runs(None).await.unwrap().is_empty());
}

#[test]
fn a_configuration_must_keep_clients_apart() {
    let agent = || A2aAgent::new("a", "1", "An agent.");
    let base = || A2aConfig::new("https://example.com").with_agent(agent());
    let valid = |token: Option<&str>, a2a| {
        let config = ServerConfig {
            token: token.map(Into::into),
            a2a: Some(a2a),
            ..ServerConfig::default()
        };
        config.validate().is_ok()
    };
    assert!(valid(None, base()));
    assert!(valid(Some("host"), base().with_client("ann", "t1")));
    // The host's token must never be the way in for other agents.
    assert!(!valid(Some("host"), base()));
    assert!(!valid(Some("host"), base().with_client("ann", "host")));
    assert!(!valid(
        None,
        base().with_client("a", "t").with_client("b", "t")
    ));
    assert!(!valid(
        None,
        base().with_client("a", "t").with_client("a", "u")
    ));
    assert!(!valid(None, base().with_agent(agent())));
    assert!(!valid(None, A2aConfig::new("https://example.com")));
    assert!(!valid(
        None,
        A2aConfig::new("example.com").with_agent(agent())
    ));
}
