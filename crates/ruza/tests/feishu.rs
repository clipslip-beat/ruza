//! The Feishu channel against a stand-in for the platform that speaks its HTTP API and its long
//! connection.
#![cfg(feature = "feishu")]

use axum::{
    Json, Router,
    extract::{OriginalUri, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use futures::{SinkExt, StreamExt};
use prost::Message as _;
use ruza::{
    AgentDefinition, AgentModel, Error, Registry, Runtime, ScriptedTurn, Target, TargetKind,
    channels::{
        ChannelConfig, ChannelDeliveryFilter, ChannelDeliveryStatus,
        feishu::{Feishu, FeishuConfig},
    },
};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::TcpStream, sync::mpsc, task::JoinHandle};
use tokio_tungstenite::{WebSocketStream, tungstenite::Message};

const SECRET: &str = "app-secret";

#[derive(Clone, PartialEq, prost::Message)]
struct Header {
    #[prost(string, required, tag = "1")]
    key: String,
    #[prost(string, required, tag = "2")]
    value: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Frame {
    #[prost(uint64, required, tag = "1")]
    seq_id: u64,
    #[prost(uint64, required, tag = "2")]
    log_id: u64,
    #[prost(int32, required, tag = "3")]
    service: i32,
    #[prost(int32, required, tag = "4")]
    method: i32,
    #[prost(message, repeated, tag = "5")]
    headers: Vec<Header>,
    #[prost(bytes = "vec", optional, tag = "8")]
    payload: Option<Vec<u8>>,
}

/// A request to post a message: its path, its token and its body.
type Post = (String, String, Value);

#[derive(Default)]
struct Requests {
    posts: Vec<Post>,
    /// Answers for the next posts; without one a post succeeds.
    answers: VecDeque<(StatusCode, Value)>,
    tokens: usize,
    /// How often the platform refuses to name an address to connect to.
    refusals: usize,
}

type Shared = Arc<(Mutex<Requests>, String)>;

struct Platform {
    shared: Shared,
    base: String,
    connections: mpsc::UnboundedReceiver<WebSocketStream<TcpStream>>,
}

async fn token(State(shared): State<Shared>, body: String) -> Json<Value> {
    let body: Value = serde_json::from_str(&body).unwrap();
    if body["app_secret"] != SECRET {
        return Json(json!({"code": 10014, "msg": "app secret invalid"}));
    }
    let mut requests = shared.0.lock().unwrap();
    requests.tokens += 1;
    let token = format!("t-{}", requests.tokens);
    Json(json!({"code": 0, "msg": "ok", "tenant_access_token": token, "expire": 7200}))
}

async fn message(
    State(shared): State<Shared>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: String,
) -> (StatusCode, Json<Value>) {
    let mut requests = shared.0.lock().unwrap();
    let token = headers["authorization"].to_str().unwrap().to_owned();
    let body = serde_json::from_str(&body).unwrap();
    requests.posts.push((uri.to_string(), token, body));
    let id = format!("om_reply_{}", requests.posts.len());
    let (status, answer) = requests.answers.pop_front().unwrap_or((
        StatusCode::OK,
        json!({"code": 0, "data": {"message_id": id}}),
    ));
    (status, Json(answer))
}

impl Platform {
    async fn start() -> Self {
        let sockets = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!(
            "ws://{}/ws/v2?device_id=d1&service_id=42",
            sockets.local_addr().unwrap()
        );
        let shared: Shared = Arc::new((Mutex::default(), address));
        let (opened, connections) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Ok((stream, _)) = sockets.accept().await {
                if let Ok(socket) = tokio_tungstenite::accept_async(stream).await {
                    let _ = opened.send(socket);
                }
            }
        });
        let router = Router::new()
            .route(
                "/open-apis/auth/v3/tenant_access_token/internal",
                post(token),
            )
            .route(
                "/open-apis/bot/v3/info",
                get(async || Json(json!({"code": 0, "bot": {"open_id": "ou_bot"}}))),
            )
            .route(
                "/callback/ws/endpoint",
                post(async |State(shared): State<Shared>| {
                    let mut requests = shared.0.lock().unwrap();
                    if requests.refusals > 0 {
                        requests.refusals -= 1;
                        return Json(json!({"code": 403, "msg": "forbidden"}));
                    }
                    let url = &shared.1;
                    Json(json!({"code": 0, "data": {
                        "URL": url, "ClientConfig": {"PingInterval": 120},
                    }}))
                }),
            )
            .route("/open-apis/im/v1/messages", post(message))
            .route("/open-apis/im/v1/messages/{id}/reply", post(message))
            .with_state(shared.clone());
        let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", http.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(http, router).await.unwrap() });
        Self {
            shared,
            base,
            connections,
        }
    }

    fn config(&self) -> FeishuConfig {
        FeishuConfig::new("cli_1", SECRET).with_base_url(&self.base)
    }

    async fn connection(&mut self) -> Connection {
        let socket = tokio::time::timeout(Duration::from_secs(10), self.connections.recv())
            .await
            .expect("no connection")
            .unwrap();
        Connection { socket, sent: 0 }
    }

    fn answer(&self, status: StatusCode, answer: Value) {
        let mut requests = self.shared.0.lock().unwrap();
        requests.answers.push_back((status, answer));
    }

    /// Waits until `count` messages have been posted.
    async fn posts(&self, count: usize) -> Vec<Post> {
        for _ in 0..400 {
            let posts = self.shared.0.lock().unwrap().posts.clone();
            if posts.len() >= count {
                assert_eq!(posts.len(), count, "{posts:?}");
                return posts;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("{:?}", self.shared.0.lock().unwrap().posts);
    }
}

struct Connection {
    socket: WebSocketStream<TcpStream>,
    sent: u64,
}

impl Connection {
    /// Delivers an event in `parts` frames and returns the answer.
    async fn deliver(&mut self, event: &Value, parts: usize) -> Value {
        self.sent += 1;
        let payload = event.to_string().into_bytes();
        let size = payload.len().div_ceil(parts);
        for (seq, part) in payload.chunks(size).enumerate() {
            let headers = [
                ("type", "event".to_owned()),
                ("message_id", format!("event-{}", self.sent)),
                ("sum", parts.to_string()),
                ("seq", seq.to_string()),
            ];
            let frame = Frame {
                seq_id: self.sent,
                log_id: 7,
                service: 42,
                method: 1,
                headers: headers
                    .map(|(key, value)| Header {
                        key: key.into(),
                        value,
                    })
                    .into(),
                payload: Some(part.into()),
            };
            self.socket
                .send(Message::Binary(frame.encode_to_vec().into()))
                .await
                .unwrap();
        }
        loop {
            let message = tokio::time::timeout(Duration::from_secs(10), self.socket.next())
                .await
                .expect("no answer")
                .unwrap()
                .unwrap();
            let Message::Binary(bytes) = message else {
                continue;
            };
            let frame = Frame::decode(bytes).unwrap();
            assert_eq!(frame.service, 42);
            if frame.method == 0 {
                assert_eq!(frame.headers[0].value, "ping");
                continue;
            }
            assert_eq!((frame.seq_id, frame.log_id), (self.sent, 7));
            return serde_json::from_slice(&frame.payload.unwrap()).unwrap();
        }
    }

    /// Presses a button of a card and returns what the platform is told to show.
    async fn press(&mut self, value: &Value, by: &str) -> Value {
        use base64::Engine as _;
        let click = json!({
            "header": {"event_type": "card.action.trigger"},
            "event": {
                "operator": {"open_id": by},
                "action": {"tag": "button", "value": value},
                "context": {"open_message_id": "om_card", "open_chat_id": "oc_1"},
            },
        });
        let answer = self.deliver(&click, 1).await;
        assert_eq!(answer["code"], 200);
        let data = base64::engine::general_purpose::STANDARD
            .decode(answer["data"].as_str().unwrap())
            .unwrap();
        serde_json::from_slice(&data).unwrap()
    }
}

fn said(id: &str, sender: &str, text: &str) -> Value {
    json!({
        "schema": "2.0",
        "header": {"event_type": "im.message.receive_v1"},
        "event": {
            "sender": {"sender_type": "user", "sender_id": {"open_id": sender}},
            "message": {
                "message_id": id, "chat_id": "oc_1", "chat_type": "p2p", "message_type": "text",
                "content": json!({"text": text}).to_string(),
            },
        },
    })
}

struct Bot {
    runtime: Runtime,
    listening: JoinHandle<ruza::Result<()>>,
    _dir: tempfile::TempDir,
}

async fn bot(config: FeishuConfig, turns: Vec<ScriptedTurn>) -> Bot {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("deploy", "1", true, |_, input| Ok(input))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new("helper", "1", AgentModel::Scripted { turns })
                .with_tools(["deploy"]),
        )
        .unwrap();
    let feishu = Feishu::new(config).unwrap();
    let channel = ChannelConfig::new("feishu", Target::new(TargetKind::Agent, "helper"))
        .with_approvers(["ou_boss"]);
    registry
        .register_channel(channel, Arc::new(feishu.clone()))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("bot.sqlite"), registry)
        .await
        .unwrap();
    let listener = runtime.clone();
    Bot {
        listening: tokio::spawn(async move { feishu.listen(&listener, "feishu").await }),
        runtime,
        _dir: dir,
    }
}

impl Bot {
    async fn stop(self) {
        self.runtime.shutdown(Duration::from_secs(5)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), self.listening)
            .await
            .expect("listening goes on after the shutdown")
            .unwrap()
            .unwrap();
    }
}

fn hello() -> Vec<ScriptedTurn> {
    vec![ScriptedTurn::text("**Hello!**")]
}

fn content(post: &Post) -> Value {
    serde_json::from_str(post.2["content"].as_str().unwrap()).unwrap()
}

#[tokio::test]
async fn a_message_is_answered_once_also_after_the_connection_was_lost() {
    let mut platform = Platform::start().await;
    let bot = bot(platform.config(), hello()).await;
    let mut connection = platform.connection().await;
    let question = said("om_1", "ou_ann", "Hi");
    assert_eq!(connection.deliver(&question, 3).await["code"], 200);
    let posts = platform.posts(1).await;
    let (path, token, body) = &posts[0];
    assert_eq!(path, "/open-apis/im/v1/messages/om_1/reply");
    assert_eq!(token, "Bearer t-1");
    assert_eq!(body["msg_type"], "interactive");
    assert_eq!(
        content(&posts[0])["body"]["elements"][0],
        json!({"tag": "markdown", "content": "**Hello!**"})
    );

    // The platform delivers it again over the next connection, which it refuses at first.
    platform.shared.0.lock().unwrap().refusals = 1;
    drop(connection);
    let mut connection = platform.connection().await;
    assert_eq!(connection.deliver(&question, 1).await["code"], 200);
    let again = said("om_2", "ou_ann", "Hi again");
    assert_eq!(connection.deliver(&again, 1).await["code"], 200);
    let posts = platform.posts(2).await;
    assert_eq!(posts[1].0, "/open-apis/im/v1/messages/om_2/reply");
    assert_eq!(platform.shared.0.lock().unwrap().tokens, 1);
    assert_eq!(bot.runtime.list_threads().await.unwrap().len(), 1);
    bot.stop().await;
}

#[tokio::test]
async fn an_approver_decides_with_a_button_and_nobody_else() {
    let mut platform = Platform::start().await;
    let turns = vec![
        ScriptedTurn::tool_call("call", "deploy", json!({"to": "production"})),
        ScriptedTurn::text("Deployed."),
    ];
    let bot = bot(platform.config(), turns).await;
    let mut connection = platform.connection().await;
    connection
        .deliver(&said("om_1", "ou_ann", "Deploy it"), 1)
        .await;
    let card = content(&platform.posts(1).await[0]);
    assert!(card.to_string().contains("production"), "{card}");
    let elements = card["body"]["elements"].as_array().unwrap();
    let values: Vec<&Value> = elements
        .iter()
        .filter(|element| element["tag"] == "button")
        .map(|button| &button["behaviors"][0]["value"])
        .collect();
    assert_eq!(values.len(), 2);

    let refused = connection.press(values[0], "ou_ann").await;
    assert_eq!(refused["toast"]["type"], "error");
    let hint = refused["toast"]["content"].as_str().unwrap();
    assert!(hint.ends_with("ou_ann"), "{hint}");
    assert!(refused.get("card").is_none());

    let approved = connection.press(values[0], "ou_boss").await;
    assert_eq!(approved["toast"]["type"], "success");
    let after = approved["card"]["data"].to_string();
    assert!(after.contains("<at id=ou_boss></at>"), "{after}");
    assert!(!after.contains("button"), "{after}");
    let posts = platform.posts(2).await;
    assert!(content(&posts[1]).to_string().contains("Deployed."));

    let late = connection.press(values[1], "ou_boss").await;
    assert_eq!(late["toast"]["type"], "warning");
    bot.stop().await;
}

#[tokio::test]
async fn new_starts_over_and_strangers_are_ignored() {
    let mut platform = Platform::start().await;
    let config = platform.config().with_allowed_senders(["ou_ann"]);
    let bot = bot(config, hello()).await;
    let mut connection = platform.connection().await;
    for (id, sender, text) in [
        ("om_0", "ou_eve", "Hi"),
        ("om_1", "ou_ann", "Hi"),
        ("om_2", "ou_ann", "/new"),
        ("om_2", "ou_ann", "/new"),
        ("om_3", "ou_ann", "Hi"),
    ] {
        let answer = connection.deliver(&said(id, sender, text), 1).await;
        assert_eq!(answer["code"], 200);
    }
    let posts = platform.posts(3).await;
    assert!(posts.iter().all(|post| !post.0.contains("om_0")));
    let confirmation = posts.iter().find(|post| post.0.contains("om_2")).unwrap();
    assert!(
        content(confirmation)
            .to_string()
            .contains("Started a new conversation.")
    );
    let threads = bot.runtime.list_threads().await.unwrap();
    let archived = threads.iter().filter(|thread| thread.archived).count();
    assert_eq!((threads.len(), archived), (2, 1));
    bot.stop().await;
}

#[tokio::test]
async fn what_fails_is_sent_again_with_the_same_id_or_as_plain_text() {
    let mut platform = Platform::start().await;
    let bot = bot(platform.config(), hello()).await;
    let mut connection = platform.connection().await;
    // An expired token, a limit, an outcome that nobody knows, and then a card that is refused.
    platform.answer(StatusCode::BAD_REQUEST, json!({"code": 99991663}));
    platform.answer(StatusCode::BAD_REQUEST, json!({"code": 99991400}));
    platform.answer(StatusCode::BAD_GATEWAY, json!("?"));
    platform.answer(StatusCode::BAD_REQUEST, json!({"code": 230099}));
    connection.deliver(&said("om_1", "ou_ann", "Hi"), 1).await;
    let posts = platform.posts(5).await;
    let tokens: Vec<&str> = posts.iter().map(|post| post.1.as_str()).collect();
    assert_eq!(tokens[..2], ["Bearer t-1", "Bearer t-2"]);
    assert!(
        posts
            .iter()
            .all(|post| post.2["uuid"] == posts[0].2["uuid"])
    );
    assert_eq!(posts[3].2["msg_type"], "interactive");
    assert_eq!(posts[4].2["msg_type"], "text");
    assert_eq!(content(&posts[4]), json!({"text": "**Hello!**"}));

    // This one certainly was not posted, and trying again would not help.
    platform.answer(
        StatusCode::BAD_REQUEST,
        json!({"code": 230002, "msg": "The bot can not be outside the group."}),
    );
    connection.deliver(&said("om_2", "ou_ann", "Hi"), 1).await;
    platform.posts(6).await;
    let filter = ChannelDeliveryFilter {
        channel: Some("feishu".into()),
        ..Default::default()
    };
    for _ in 0..200 {
        let deliveries = bot.runtime.list_channel_deliveries(&filter).await.unwrap();
        if deliveries[0].status == ChannelDeliveryStatus::Failed {
            assert_eq!(deliveries[1].status, ChannelDeliveryStatus::Sent);
            assert_eq!(
                deliveries[1].platform_message_id.as_deref(),
                Some("om_reply_5")
            );
            let error = deliveries[0].error.as_deref().unwrap();
            assert!(error.contains("230002"), "{error}");
            bot.stop().await;
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("the delivery did not fail");
}

#[tokio::test]
async fn wrong_credentials_end_the_listening_and_are_not_printed() {
    let platform = Platform::start().await;
    let config = FeishuConfig::new("cli_1", "not-the-secret").with_base_url(&platform.base);
    assert!(!format!("{config:?}").contains("not-the-secret"));
    let bot = bot(config, hello()).await;
    let error = tokio::time::timeout(Duration::from_secs(5), bot.listening)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err()
        .to_string();
    assert!(error.contains("10014"), "{error}");
    assert!(!error.contains("not-the-secret"));

    for wrong in ["http://open.feishu.cn", "ftp://127.0.0.1", "nonsense"] {
        let config = FeishuConfig::new("cli_1", SECRET).with_base_url(wrong);
        assert!(matches!(Feishu::new(config), Err(Error::Invalid(_))));
    }
    assert!(Feishu::new(FeishuConfig::new("cli_1", " ")).is_err());
}
