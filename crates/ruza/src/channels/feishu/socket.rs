//! The long connection over which events arrive.

use super::{CallError, Feishu, card, event, event::Incoming, is_local};
use crate::{
    Error, Result, Runtime,
    channels::{ChannelDecision, ChannelMessage},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures::{SinkExt, StreamExt};
use prost::Message as _;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    time::{Duration, Instant},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message,
        handshake::{client::generate_key, derive_accept_key},
        protocol::{Role, WebSocketConfig},
    },
};

const START_OVER: &str = "/new";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const PING_INTERVAL: Duration = Duration::from_secs(120);
const MIN_DELAY: Duration = Duration::from_secs(1);
const MAX_DELAY: Duration = Duration::from_secs(120);
/// A connection that lasted this long was a good one.
const STABLE: Duration = Duration::from_secs(60);
const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
const MAX_PARTS: usize = 256;
const MAX_INCOMPLETE: usize = 64;
const PART_LIFETIME: Duration = Duration::from_secs(30);
/// Codes of the platform for its own trouble, and for too many connections at a time.
const TEMPORARY: [i64; 3] = [1, 1000040343, 1000040350];

const CONTROL: i32 = 0;
const DATA: i32 = 1;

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
    sequence: u64,
    #[prost(uint64, required, tag = "2")]
    log: u64,
    #[prost(int32, required, tag = "3")]
    service: i32,
    #[prost(int32, required, tag = "4")]
    method: i32,
    #[prost(message, repeated, tag = "5")]
    headers: Vec<Header>,
    #[prost(string, optional, tag = "6")]
    payload_encoding: Option<String>,
    #[prost(string, optional, tag = "7")]
    payload_type: Option<String>,
    #[prost(bytes = "vec", optional, tag = "8")]
    payload: Option<Vec<u8>>,
    #[prost(string, optional, tag = "9")]
    log_id: Option<String>,
}

impl Frame {
    fn header(&self, key: &str) -> &str {
        self.headers
            .iter()
            .find(|header| header.key == key)
            .map_or("", |header| &header.value)
    }
    fn ping(service: i32) -> Self {
        Self {
            service,
            method: CONTROL,
            headers: vec![Header {
                key: "type".into(),
                value: "ping".into(),
            }],
            ..Self::default()
        }
    }
}

/// Why a connection ended.
enum End {
    ShuttingDown,
    /// Trying again would not help.
    Refused(String),
    Lost(String),
}

/// Payloads that arrive in several frames, by the ID of their event.
#[derive(Default)]
struct Parts(HashMap<String, Incomplete>);

struct Incomplete {
    since: Instant,
    parts: Vec<Option<Vec<u8>>>,
}

impl Parts {
    /// Returns the whole payload once its last part is there.
    fn add(&mut self, frame: &Frame, payload: Vec<u8>) -> Option<Vec<u8>> {
        let number = |key| frame.header(key).parse::<usize>().unwrap_or(0);
        let (sum, index) = (number("sum"), number("seq"));
        if sum <= 1 {
            return Some(payload);
        }
        self.0.retain(|_, it| it.since.elapsed() < PART_LIFETIME);
        let id = frame.header("message_id");
        if sum > MAX_PARTS || !self.0.contains_key(id) && self.0.len() >= MAX_INCOMPLETE {
            return None;
        }
        let incomplete = self.0.entry(id.to_owned()).or_insert_with(|| Incomplete {
            since: Instant::now(),
            parts: vec![None; sum],
        });
        *incomplete.parts.get_mut(index)? = Some(payload);
        if incomplete.parts.iter().any(Option::is_none) {
            return None;
        }
        let whole = self.0.remove(id)?;
        Some(whole.parts.into_iter().flatten().flatten().collect())
    }
}

/// Handles events for one [`Feishu::listen`].
struct Listener<'a> {
    feishu: &'a Feishu,
    runtime: &'a Runtime,
    channel: &'a str,
    /// Open ID of the bot.
    bot: String,
    /// Recent messages that started a new conversation; the platform can deliver one twice.
    started_over: VecDeque<String>,
    was_connected: bool,
}

impl Feishu {
    /// Receives messages for the registered channel `channel` until the runtime shuts down, and
    /// connects again whenever the connection is lost. Drop the future to stop earlier.
    ///
    /// The platform hands an event to one of an app's connections, so listen in one place. It
    /// delivers again what was not taken in, for example because this was not running.
    ///
    /// Fails if the platform does not accept the app at the start, for example because of a wrong
    /// secret. Once it was connected, it keeps trying.
    pub async fn listen(&self, runtime: &Runtime, channel: &str) -> Result<()> {
        runtime.channel(channel)?;
        let stopped = runtime.inner.shutdown.clone();
        tokio::select! {
            () = stopped.cancelled() => Ok(()),
            result = self.stay_connected(runtime, channel) => result,
        }
    }

    async fn stay_connected(&self, runtime: &Runtime, channel: &str) -> Result<()> {
        let mut delay = MIN_DELAY;
        let mut listener: Option<Listener<'_>> = None;
        loop {
            let started = Instant::now();
            let end = match &mut listener {
                Some(listener) => listener.connection().await,
                None => match self.bot_id().await {
                    Ok(bot) => {
                        listener = Some(Listener {
                            feishu: self,
                            runtime,
                            channel,
                            bot,
                            started_over: VecDeque::new(),
                            was_connected: false,
                        });
                        continue;
                    }
                    Err(end) => end,
                },
            };
            let was_connected = listener.as_ref().is_some_and(|it| it.was_connected);
            match end {
                End::ShuttingDown => return Ok(()),
                End::Refused(reason) if !was_connected => {
                    return Err(Error::Invalid(format!("Feishu refused the app: {reason}")));
                }
                End::Refused(reason) | End::Lost(reason) => {
                    if started.elapsed() >= STABLE {
                        delay = MIN_DELAY;
                    }
                    tracing::warn!(target: "ruza::feishu", channel, %reason, "connection lost, connecting again");
                }
            }
            tokio::time::sleep(delay.mul_f64(jitter())).await;
            delay = (delay * 2).min(MAX_DELAY);
        }
    }

    async fn bot_id(&self) -> std::result::Result<String, End> {
        let answer = self
            .call(reqwest::Method::GET, "/open-apis/bot/v3/info", None)
            .await
            .map_err(|error| match error {
                CallError::Credentials(_) | CallError::Refused { .. } => {
                    End::Refused(error.to_string())
                }
                error => End::Lost(error.to_string()),
            })?;
        answer["bot"]["open_id"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| End::Refused("the app has no bot".into()))
    }

    /// Asks where to connect. Returns the address, the number of the service, and how often to ping.
    async fn endpoint(&self) -> std::result::Result<(reqwest::Url, i32, Duration), End> {
        let config = &self.inner.config;
        let body = json!({"AppID": config.app_id, "AppSecret": config.app_secret});
        let answer = self
            .request(
                reqwest::Method::POST,
                "/callback/ws/endpoint",
                None,
                Some(&body),
            )
            .await
            .map_err(|error| match error {
                CallError::Refused { code, .. } if !TEMPORARY.contains(&code) => {
                    End::Refused(error.to_string())
                }
                error => End::Lost(error.to_string()),
            })?;
        let url = reqwest::Url::parse(answer["data"]["URL"].as_str().unwrap_or_default())
            .ok()
            .filter(|url| url.scheme() == "wss" || url.scheme() == "ws" && is_local(url))
            .ok_or_else(|| End::Lost("Feishu named no address to connect to".into()))?;
        let service = url
            .query_pairs()
            .find(|(key, _)| key == "service_id")
            .and_then(|(_, value)| value.parse().ok())
            .unwrap_or(0);
        Ok((url, service, ping_interval(&answer["data"]["ClientConfig"])))
    }
}

/// Opens a WebSocket with the HTTP client, so that certificates and proxies are treated like those
/// of all other requests. Errors leave out the address, which grants access.
async fn open(mut url: reqwest::Url) -> std::result::Result<reqwest::Upgraded, String> {
    let scheme = if url.scheme() == "wss" {
        "https"
    } else {
        "http"
    };
    let key = generate_key();
    let client = reqwest::Client::builder()
        .http1_only()
        .redirect(reqwest::redirect::Policy::none())
        .build();
    let (Ok(()), Ok(client)) = (url.set_scheme(scheme), client) else {
        return Err("cannot set up the HTTP client".into());
    };
    let response = client
        .get(url)
        .header("connection", "Upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", &key)
        .send()
        .await
        .map_err(|error| error.without_url().to_string())?;
    let header = |name| response.headers().get(name).and_then(|it| it.to_str().ok());
    if response.status() != reqwest::StatusCode::SWITCHING_PROTOCOLS {
        let reason = header("handshake-msg").unwrap_or("no reason given");
        return Err(format!("HTTP {}, {reason}", response.status().as_u16()));
    }
    if header("sec-websocket-accept") != Some(derive_accept_key(key.as_bytes()).as_str()) {
        return Err("the answer is no WebSocket handshake".into());
    }
    let upgraded = response.upgrade().await;
    upgraded.map_err(|error| error.without_url().to_string())
}

fn ping_interval(config: &Value) -> Duration {
    match config["PingInterval"].as_u64() {
        Some(seconds) if seconds > 0 => Duration::from_secs(seconds),
        _ => PING_INTERVAL,
    }
}

/// From 0.5 to 1, so that many clients do not come back at the same moment.
fn jitter() -> f64 {
    use std::hash::{BuildHasher, RandomState};
    0.5 + (RandomState::new().hash_one(0_u8) % 1_000) as f64 / 2_000.0
}

impl Listener<'_> {
    async fn connection(&mut self) -> End {
        match self.run().await {
            Ok(never) => match never {},
            Err(end) => end,
        }
    }

    async fn run(&mut self) -> std::result::Result<std::convert::Infallible, End> {
        let (url, service, mut interval) = self.feishu.endpoint().await?;
        let limits = WebSocketConfig::default()
            .max_message_size(Some(MAX_MESSAGE_BYTES))
            .max_frame_size(Some(MAX_MESSAGE_BYTES));
        let stream = tokio::time::timeout(CONNECT_TIMEOUT, open(url))
            .await
            .map_err(|_| End::Lost("Feishu did not answer".into()))?
            .map_err(|reason| End::Lost(format!("cannot open the long connection: {reason}")))?;
        let mut socket = WebSocketStream::from_raw_socket(stream, Role::Client, Some(limits)).await;
        self.was_connected = true;
        tracing::info!(target: "ruza::feishu", channel = self.channel, "connected");

        let lost = |what: &str| End::Lost(what.to_owned());
        let mut parts = Parts::default();
        let mut next_ping = tokio::time::Instant::now();
        let mut heard = tokio::time::Instant::now();
        loop {
            tokio::select! {
                () = tokio::time::sleep_until(next_ping) => {
                    // Every ping is answered, so silence means that the connection is dead.
                    if heard.elapsed() > interval * 2 + CONNECT_TIMEOUT {
                        return Err(lost("the connection went silent"));
                    }
                    let ping = Frame::ping(service).encode_to_vec();
                    socket
                        .send(Message::Binary(ping.into()))
                        .await
                        .map_err(|_| lost("the connection was closed"))?;
                    next_ping = tokio::time::Instant::now() + interval;
                }
                message = socket.next() => {
                    let message = match message {
                        Some(Ok(message)) => message,
                        _ => return Err(lost("the connection was closed")),
                    };
                    heard = tokio::time::Instant::now();
                    let Message::Binary(bytes) = message else { continue };
                    let Ok(mut frame) = Frame::decode(bytes) else { continue };
                    let payload = frame.payload.take().unwrap_or_default();
                    if frame.method != DATA {
                        if frame.header("type") == "pong" && !payload.is_empty() {
                            let config = serde_json::from_slice(&payload).unwrap_or_default();
                            interval = ping_interval(&config);
                        }
                        continue;
                    }
                    let Some(payload) = parts.add(&frame, payload) else { continue };
                    if frame.header("type") != "event" {
                        continue;
                    }
                    let started = Instant::now();
                    let answer = self.handle(&payload).await?;
                    frame.headers.push(Header {
                        key: "biz_rt".into(),
                        value: started.elapsed().as_millis().to_string(),
                    });
                    frame.payload = Some(answer.to_string().into_bytes());
                    socket
                        .send(Message::Binary(frame.encode_to_vec().into()))
                        .await
                        .map_err(|_| lost("the connection was closed"))?;
                }
            }
        }
    }

    /// Takes an event in. The answer tells the platform whether to deliver it again.
    async fn handle(&mut self, payload: &[u8]) -> std::result::Result<Value, End> {
        let payload = serde_json::from_slice(payload).unwrap_or_default();
        let result = match event::read(&payload, &self.bot) {
            Incoming::Ignored => Ok(None),
            Incoming::Message {
                conversation,
                message_id,
                sender,
                text,
            } => self
                .message(conversation, message_id, sender, text)
                .await
                .map(|()| None),
            Incoming::Decision {
                conversation,
                approval_id,
                approve,
                sender,
            } => self
                .decide(&conversation, &approval_id, approve, &sender)
                .await
                .map(Some),
        };
        match result {
            Ok(None) => Ok(json!({"code": 200})),
            Ok(Some(data)) => Ok(json!({"code": 200, "data": STANDARD.encode(data.to_string())})),
            Err(Error::ShuttingDown) => Err(End::ShuttingDown),
            Err(error) => {
                tracing::error!(target: "ruza::feishu", channel = self.channel, %error, "cannot take in an event");
                Ok(json!({"code": 500}))
            }
        }
    }

    async fn message(
        &mut self,
        conversation: String,
        message_id: String,
        sender: String,
        text: String,
    ) -> Result<()> {
        let allowed = &self.feishu.inner.config.allowed_senders;
        if allowed.as_ref().is_some_and(|all| !all.contains(&sender)) {
            tracing::warn!(target: "ruza::feishu", channel = self.channel, %sender, "ignored a sender who is not allowed");
            return Ok(());
        }
        if text == START_OVER {
            return self.start_over(&conversation, message_id).await;
        }
        let message = ChannelMessage::new(self.channel, conversation, message_id, sender, text);
        self.runtime.receive_channel_message(message).await?;
        Ok(())
    }

    async fn start_over(&mut self, conversation: &str, message_id: String) -> Result<()> {
        if self.started_over.contains(&message_id) {
            return Ok(());
        }
        if let Some(thread) = self
            .runtime
            .channel_thread(self.channel, conversation)
            .await?
        {
            self.runtime
                .update_thread(&thread, None, Some(true))
                .await?;
        }
        self.started_over.truncate(99);
        self.started_over.push_front(message_id.clone());
        // In the background, because the platform waits for only three seconds.
        let (feishu, conversation) = (self.feishu.clone(), conversation.to_owned());
        tokio::spawn(async move {
            let notice = card::notice(card::STARTED_OVER, "");
            let id = uuid::Uuid::new_v4().to_string();
            if let Err(error) = feishu
                .post(&conversation, Some(&message_id), &id, &notice)
                .await
            {
                tracing::warn!(target: "ruza::feishu", %error, "cannot confirm a new conversation");
            }
        });
        Ok(())
    }

    /// Passes a decision on. The result is what the platform shows for it.
    async fn decide(
        &self,
        conversation: &str,
        approval_id: &str,
        approve: bool,
        sender: &str,
    ) -> Result<Value> {
        let decision =
            ChannelDecision::new(self.channel, conversation, sender, approval_id, approve);
        let toast = match self.runtime.decide_channel_approval(decision).await {
            Ok(approval) => {
                let mut answer =
                    json!({"toast": card::toast("success", card::decision_text(approve), "")});
                if let Some(card) = card::decided(&approval, approve, sender) {
                    answer["card"] = json!({"type": "raw", "data": card});
                }
                return Ok(answer);
            }
            Err(Error::Forbidden(_)) => {
                card::toast("error", card::NOT_ALLOWED, &format!(" {sender}"))
            }
            Err(Error::Conflict(_) | Error::NotFound(_)) => {
                card::toast("warning", card::DECIDED, "")
            }
            Err(Error::ShuttingDown) => return Err(Error::ShuttingDown),
            Err(error) => {
                tracing::error!(target: "ruza::feishu", channel = self.channel, %error, "cannot decide an approval");
                card::toast("error", card::FAILED, "")
            }
        };
        Ok(json!({"toast": toast}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payloads_are_put_together_in_any_order_and_nonsense_is_dropped() {
        let part = |sum: &str, seq: &str| Frame {
            headers: [("message_id", "m"), ("sum", sum), ("seq", seq)]
                .map(|(key, value)| Header {
                    key: key.into(),
                    value: value.into(),
                })
                .into(),
            ..Frame::default()
        };
        let mut parts = Parts::default();
        assert_eq!(
            parts.add(&part("1", "0"), b"all".into()),
            Some(b"all".into())
        );
        assert_eq!(parts.add(&part("3", "2"), b"c".into()), None);
        assert_eq!(parts.add(&part("3", "0"), b"a".into()), None);
        assert_eq!(parts.add(&part("3", "9"), b"x".into()), None);
        assert_eq!(parts.add(&part("3", "1"), b"b".into()), Some(b"abc".into()));
        assert!(parts.0.is_empty());
        assert_eq!(parts.add(&part("99999999999", "0"), b"a".into()), None);
        assert!(parts.0.is_empty());
    }
}
