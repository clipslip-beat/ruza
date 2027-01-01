//! Feishu and Lark as a channel.
//!
//! [`Feishu`] receives messages over the platform's long connection, so the host needs no public
//! address, and posts replies through its HTTP API. In a direct chat every message reaches the
//! agent; in a group only those that mention the bot. Every chat has one thread, and every topic
//! of a group has its own. Someone who sends `/new` starts over.
//!
//! In the [developer console](https://open.feishu.cn/app), create a custom app (long connections
//! are not offered to store apps) and:
//!
//! 1. add the bot capability;
//! 2. grant `im:message:send_as_bot`, `im:message.p2p_msg:readonly` and, for groups,
//!    `im:message.group_at_msg:readonly`;
//! 3. choose the long connection for events and for callbacks, which requires a running
//!    [`Feishu::listen`], and subscribe to the event `im.message.receive_v1` and the callback
//!    `card.action.trigger`;
//! 4. publish a version of the app. Its availability decides who can write to the bot.
//!
//! ```no_run
//! use ruza::channels::{ChannelConfig, feishu::{Feishu, FeishuConfig}};
//! use ruza::{Registry, Runtime, Target, TargetKind};
//! use std::sync::Arc;
//!
//! # async fn run(mut registry: Registry) -> Result<(), Box<dyn std::error::Error>> {
//! let secret = std::env::var("FEISHU_APP_SECRET")?;
//! let feishu = Feishu::new(FeishuConfig::new("cli_a1b2c3", secret))?;
//! let config = ChannelConfig::new("feishu", Target::new(TargetKind::Agent, "helper"))
//!     .with_approvers(["ou_7d8a6e"]);
//! registry.register_channel(config, Arc::new(feishu.clone()))?;
//! let runtime = Runtime::open("bot.sqlite", registry).await?;
//! feishu.listen(&runtime, "feishu").await?;
//! # Ok(())
//! # }
//! ```
//!
//! Senders and approvers are named by their open ID (`ou_…`), which is different for every app. The
//! log names the ID of a sender who is not allowed, and someone who may not approve is told theirs.
//!
//! Text and rich text reach the agent. Of other messages, such as pictures and files, it learns
//! only that they were sent.

mod card;
mod event;
mod socket;

use super::{ChannelAdapter, ChannelDelivery, ChannelSendError, ChannelSendFuture};
use crate::{Error, Result};
use serde_json::{Value, json};
use std::{
    fmt,
    sync::Arc,
    time::{Duration, Instant},
};

const FEISHU: &str = "https://open.feishu.cn";
const LARK: &str = "https://open.larksuite.com";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);
/// The platform remembers IDs for an hour. Some of it is left for clocks and slow requests.
const DEDUPE_WINDOW: Duration = Duration::from_secs(50 * 60);
/// Codes that mean that the access token is not accepted.
const TOKEN_REFUSED: [i64; 5] = [99991661, 99991663, 99991664, 99991668, 99991671];
const RATE_LIMITED: [i64; 2] = [99991400, 230020];
/// The same message is on its way already.
const BEING_SENT: i64 = 230049;
/// The card is too long or has something in it that cards cannot show.
const CARD_REFUSED: [i64; 2] = [230025, 230099];

/// Credentials and settings of one app.
#[derive(Clone)]
#[non_exhaustive]
pub struct FeishuConfig {
    pub app_id: String,
    app_secret: String,
    /// Address of the platform: Feishu by default.
    pub base_url: String,
    /// Open IDs of those who may write to the agent. By default these are all who can reach the
    /// bot, which the app's availability decides.
    pub allowed_senders: Option<Vec<String>>,
}

impl FeishuConfig {
    pub fn new(app_id: impl Into<String>, app_secret: impl Into<String>) -> Self {
        Self {
            app_id: app_id.into(),
            app_secret: app_secret.into(),
            base_url: FEISHU.into(),
            allowed_senders: None,
        }
    }
    /// Connects to Lark, the platform outside mainland China.
    pub fn with_lark(self) -> Self {
        self.with_base_url(LARK)
    }
    /// Connects to another address, such as that of a private deployment.
    pub fn with_base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = url.into();
        self
    }
    pub fn with_allowed_senders(
        mut self,
        senders: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.allowed_senders = Some(senders.into_iter().map(Into::into).collect());
        self
    }
}

impl fmt::Debug for FeishuConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FeishuConfig")
            .field("app_id", &self.app_id)
            .field("base_url", &self.base_url)
            .field("allowed_senders", &self.allowed_senders)
            .finish_non_exhaustive()
    }
}

/// One app on Feishu or Lark. Clones share its access token.
#[derive(Clone)]
pub struct Feishu {
    inner: Arc<Inner>,
}

struct Inner {
    config: FeishuConfig,
    base_url: String,
    http: reqwest::Client,
    token: tokio::sync::Mutex<Option<Token>>,
}

struct Token {
    value: String,
    renew_at: Instant,
}

impl fmt::Debug for Feishu {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("Feishu")
            .field(&self.inner.config)
            .finish()
    }
}

/// Why a request to the platform had no result. Nothing here names a credential.
#[derive(Debug)]
enum CallError {
    /// It was certainly not carried out, and a later attempt may work.
    Later {
        message: String,
        after: Option<Duration>,
    },
    /// The platform does not accept the app's credentials.
    Credentials(String),
    Refused {
        code: i64,
        message: String,
    },
    /// It may have been carried out.
    Unclear(String),
}

impl fmt::Display for CallError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Later { message, .. } | Self::Credentials(message) | Self::Unclear(message) => {
                formatter.write_str(message)
            }
            Self::Refused { code, message } => write!(formatter, "Feishu error {code}: {message}"),
        }
    }
}

impl From<CallError> for ChannelSendError {
    fn from(error: CallError) -> Self {
        let message = error.to_string();
        match error {
            CallError::Later { after, .. } => Self::Retry { message, after },
            CallError::Credentials(_) => Self::Retry {
                message,
                after: None,
            },
            CallError::Refused { .. } => Self::Rejected(message),
            CallError::Unclear(_) => Self::Unknown(message),
        }
    }
}

/// Unencrypted connections are for a stand-in on this computer, as tests use.
fn is_local(url: &reqwest::Url) -> bool {
    matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"))
}

impl Feishu {
    pub fn new(config: FeishuConfig) -> Result<Self> {
        if config.app_id.trim().is_empty() || config.app_secret.trim().is_empty() {
            return Err(Error::Invalid(
                "Feishu needs an app ID and an app secret".into(),
            ));
        }
        let url = reqwest::Url::parse(&config.base_url)
            .ok()
            .filter(|url| url.scheme() == "https" || url.scheme() == "http" && is_local(url))
            .ok_or_else(|| Error::Invalid("the Feishu address must start with https://".into()))?;
        let http = reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            // Credentials go to the configured address only.
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| Error::Internal("cannot set up the HTTP client".into()))?;
        Ok(Self {
            inner: Arc::new(Inner {
                base_url: url.as_str().trim_end_matches('/').to_owned(),
                config,
                http,
                token: tokio::sync::Mutex::default(),
            }),
        })
    }

    /// One request, whose answer is JSON with a `code` that is 0 on success.
    async fn request(
        &self,
        method: reqwest::Method,
        path: &str,
        token: Option<&str>,
        body: Option<&Value>,
    ) -> std::result::Result<Value, CallError> {
        let mut request = self
            .inner
            .http
            .request(method, format!("{}{path}", self.inner.base_url));
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        if let Some(body) = body {
            request = request
                .header("content-type", "application/json; charset=utf-8")
                .body(body.to_string());
        }
        let response = request.send().await.map_err(|error| {
            if error.is_connect() || error.is_builder() {
                CallError::Later {
                    message: "cannot connect to Feishu".into(),
                    after: None,
                }
            } else {
                CallError::Unclear("Feishu did not answer".into())
            }
        })?;
        let status = response.status();
        let after = response
            .headers()
            .get("x-ogw-ratelimit-reset")
            .and_then(|value| value.to_str().ok()?.parse().ok())
            .map(Duration::from_secs);
        let answer: Option<Value> = match response.bytes().await {
            Ok(bytes) => serde_json::from_slice(&bytes).ok(),
            Err(_) => None,
        };
        let code = answer.as_ref().and_then(|answer| answer["code"].as_i64());
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS
            || code.is_some_and(|code| RATE_LIMITED.contains(&code))
        {
            return Err(CallError::Later {
                message: "Feishu limits the rate of requests".into(),
                after,
            });
        }
        match (answer, code) {
            (Some(answer), Some(0)) => Ok(answer),
            (Some(answer), Some(code)) if code != BEING_SENT && !status.is_server_error() => {
                Err(CallError::Refused {
                    code,
                    message: answer["msg"].as_str().unwrap_or("no reason given").into(),
                })
            }
            _ => Err(CallError::Unclear(format!(
                "Feishu gave no clear answer (HTTP {})",
                status.as_u16()
            ))),
        }
    }

    async fn token(&self) -> std::result::Result<String, CallError> {
        let mut current = self.inner.token.lock().await;
        if let Some(token) = current
            .as_ref()
            .filter(|token| Instant::now() < token.renew_at)
        {
            return Ok(token.value.clone());
        }
        let credentials = json!({
            "app_id": self.inner.config.app_id,
            "app_secret": self.inner.config.app_secret,
        });
        let answer = self
            .request(
                reqwest::Method::POST,
                "/open-apis/auth/v3/tenant_access_token/internal",
                None,
                Some(&credentials),
            )
            .await
            .map_err(|error| match error {
                CallError::Refused { .. } => CallError::Credentials(error.to_string()),
                // Without a token nothing was posted, whatever became of this request.
                error => CallError::Later {
                    message: error.to_string(),
                    after: None,
                },
            })?;
        let value = answer["tenant_access_token"].as_str().unwrap_or_default();
        if value.is_empty() {
            return Err(CallError::Later {
                message: "Feishu gave no access token".into(),
                after: None,
            });
        }
        // A new token is given out once the old one has less than half an hour left.
        let lifetime = Duration::from_secs(answer["expire"].as_u64().unwrap_or(0));
        *current = Some(Token {
            value: value.into(),
            renew_at: Instant::now() + lifetime.saturating_sub(Duration::from_secs(5 * 60)),
        });
        Ok(value.into())
    }

    async fn call(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> std::result::Result<Value, CallError> {
        let token = self.token().await?;
        let answer = self.request(method.clone(), path, Some(&token), body).await;
        let Err(CallError::Refused { code, .. }) = &answer else {
            return answer;
        };
        if !TOKEN_REFUSED.contains(code) {
            return answer;
        }
        // Refused before anything was done, for example because the secret was changed.
        self.inner
            .token
            .lock()
            .await
            .take_if(|current| current.value == token);
        let token = self.token().await?;
        self.request(method, path, Some(&token), body).await
    }

    /// Posts a message as the answer to another one, or into the chat. Repeats with the same `id`
    /// are dropped for an hour.
    async fn post(
        &self,
        conversation: &str,
        reply_to: Option<&str>,
        id: &str,
        content: &card::Content,
    ) -> std::result::Result<Option<String>, CallError> {
        let mut body = json!({
            "msg_type": content.kind,
            "content": content.body,
            "uuid": id,
        });
        let path = match reply_to {
            Some(message) if is_plain_id(message) => {
                format!("/open-apis/im/v1/messages/{message}/reply")
            }
            Some(_) => {
                return Err(CallError::Refused {
                    code: 0,
                    message: "the message to answer has no Feishu ID".into(),
                });
            }
            None => {
                body["receive_id"] = event::chat_of(conversation).into();
                "/open-apis/im/v1/messages?receive_id_type=chat_id".into()
            }
        };
        let answer = self.call(reqwest::Method::POST, &path, Some(&body)).await?;
        Ok(answer["data"]["message_id"].as_str().map(str::to_owned))
    }

    async fn deliver(
        &self,
        delivery: &ChannelDelivery,
    ) -> std::result::Result<Option<String>, CallError> {
        let conversation = &delivery.conversation;
        let reply_to = delivery.reply_to.as_deref();
        let (content, plain) = card::of_delivery(delivery);
        let result = self
            .post(conversation, reply_to, &delivery.id, &content)
            .await;
        match (result, plain) {
            // Nothing was posted, so the ID is still free for the same reply as plain text.
            (Err(CallError::Refused { code, .. }), Some(plain)) if CARD_REFUSED.contains(&code) => {
                self.post(conversation, reply_to, &delivery.id, &plain)
                    .await
            }
            (result, _) => result,
        }
    }
}

fn is_plain_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

impl ChannelAdapter for Feishu {
    fn send<'a>(&'a self, delivery: &'a ChannelDelivery) -> ChannelSendFuture<'a> {
        Box::pin(async move { Ok(self.deliver(delivery).await?) })
    }
    fn dedupe_window(&self) -> Option<Duration> {
        Some(DEDUPE_WINDOW)
    }
}
