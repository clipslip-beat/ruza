//! People and programs with their own tokens, who see only their own threads.
//!
//! A user reaches what [`access`] lists and nothing else, so an endpoint added later stays closed to
//! users until someone decides otherwise. What belongs to another user looks like it does not exist.
use crate::{AppState, constant_time_eq, valid_hook_id};
use axum::http::{HeaderMap, Method, header};
use ruza::{Error, Result, RunId, ThreadId};
use std::sync::Arc;

/// Someone who may use the agents of this server but sees only their own threads.
///
/// Their threads, notes and documents belong to the resource `user:<name>`. The server's own access
/// token still reaches everything.
#[derive(Clone)]
pub struct User {
    name: String,
    pub(crate) token: String,
}

impl User {
    /// `name` has up to 128 letters, digits, `-`, `_` and `.`. Renaming a user leaves their threads
    /// with the old name.
    pub fn new(name: impl Into<String>, token: impl Into<String>) -> Result<Self> {
        let (name, token) = (name.into(), token.into());
        if !valid_hook_id(&name)
            || token.is_empty()
            || !token.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(Error::Invalid(
                "a user needs a name of letters, digits, `-`, `_` and `.`, and a token without spaces"
                    .into(),
            ));
        }
        Ok(Self { name, token })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// The resource that owns this user's threads.
    pub fn resource_id(&self) -> String {
        format!("user:{}", self.name)
    }
}

pub(crate) fn validate(users: &[User], token: Option<&str>) -> Result<()> {
    let invalid = |message: &str| Err(Error::Invalid(message.into()));
    if !users.is_empty() && token.is_none() {
        // Without one, every caller on this machine would be the administrator.
        return invalid("a server with users needs an access token of its own");
    }
    for (index, user) in users.iter().enumerate() {
        if token == Some(user.token.as_str())
            || users[..index]
                .iter()
                .any(|other| other.name == user.name || other.token == user.token)
        {
            return invalid("users need unique names, and tokens that nothing else uses");
        }
    }
    Ok(())
}

/// The user who sent a request. Requests without one come from the administrator.
#[derive(Clone)]
pub(crate) struct CurrentUser {
    pub(crate) resource_id: Arc<str>,
}

pub(crate) fn find(users: &[User], headers: &HeaderMap) -> Option<CurrentUser> {
    let token = headers
        .get(header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")?;
    // Compares with every token, so timing does not tell which user came close.
    let mut found = None;
    for user in users {
        if constant_time_eq(token.as_bytes(), user.token.as_bytes()) {
            found = Some(CurrentUser {
                resource_id: user.resource_id().into(),
            });
        }
    }
    found
}

#[derive(Debug, PartialEq)]
enum Access<'a> {
    /// The handler limits it to the user.
    Handler,
    Thread(&'a str),
    Run(&'a str),
    Resource(&'a str),
    Administrator,
}

fn access<'a>(method: &Method, path: &[&'a str]) -> Access<'a> {
    let ["", "v1", path @ ..] = path else {
        return Access::Administrator;
    };
    let read = method == Method::GET;
    let write = method == Method::POST;
    match path {
        ["catalog"] if read => Access::Handler,
        ["threads"] | ["runs"] if read || write => Access::Handler,
        ["runs", "suspended"] if read => Access::Handler,
        ["ws-tickets"] if write => Access::Handler,
        ["threads", "import"] if write => Access::Handler,
        ["threads", id] => Access::Thread(id),
        [
            "threads",
            id,
            "messages" | "export" | "fork" | "compact" | "inbox" | "working-memory"
            | "observations" | "documents" | "retrieval",
            ..,
        ] => Access::Thread(id),
        ["resources", id] => Access::Resource(id),
        [
            "resources",
            id,
            "working-memory" | "observations" | "documents" | "retrieval",
            ..,
        ] => Access::Resource(id),
        ["runs", id] => Access::Run(id),
        // Scoring runs graders of the administrator.
        ["runs", id, "scores"] if read => Access::Run(id),
        [
            "runs",
            id,
            "resume" | "trace" | "usage" | "approvals" | "nodes" | "code-mode-calls"
            | "background-tasks" | "waits" | "ruza-signals" | "events" | "cancel",
        ] => Access::Run(id),
        ["runs", id, "children" | "calls" | "tool-calls", ..] => Access::Run(id),
        _ => Access::Administrator,
    }
}

impl CurrentUser {
    /// Whether this user may make the request at all.
    pub(crate) async fn check(&self, state: &AppState, method: &Method, path: &str) -> Result<()> {
        let segments: Vec<_> = path.split('/').collect();
        match access(method, &segments) {
            Access::Handler => Ok(()),
            Access::Thread(id) => self.owns_thread(state, &decoded(id)?.into()).await,
            Access::Run(id) => self.owns_run(state, &decoded(id)?.into()).await,
            Access::Resource(id) if decoded(id)? == *self.resource_id => Ok(()),
            Access::Resource(_) => Err(Error::NotFound("resource does not exist".into())),
            Access::Administrator => Err(Error::Forbidden(
                "this needs the access token of the server".into(),
            )),
        }
    }

    pub(crate) async fn owns_thread(&self, state: &AppState, id: &ThreadId) -> Result<()> {
        let thread = state.runtime.get_thread(id).await?;
        if thread.resource_id != *self.resource_id {
            return Err(Error::NotFound("thread does not exist".into()));
        }
        Ok(())
    }

    pub(crate) async fn owns_run(&self, state: &AppState, id: &RunId) -> Result<()> {
        if state.runtime.resource_of_run(id).await? != *self.resource_id {
            return Err(Error::NotFound("run does not exist".into()));
        }
        Ok(())
    }

    /// Tools trust the private context to say who is asking, so users cannot write it.
    pub(crate) fn may_send(&self, request_context: &serde_json::Value) -> Result<()> {
        if request_context.as_object().is_some_and(|it| it.is_empty()) {
            return Ok(());
        }
        Err(Error::Forbidden(
            "`request_context` needs the access token of the server".into(),
        ))
    }
}

/// A path segment the way the router reads it.
fn decoded(segment: &str) -> Result<String> {
    percent_encoding::percent_decode_str(segment)
        .decode_utf8()
        .map(Into::into)
        .map_err(|_| Error::NotFound("the path is not valid".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn users_reach_only_what_is_listed() {
        let access = |method: Method, path: &'static str| {
            let segments: Vec<_> = path.split('/').collect();
            access(&method, &segments)
        };
        assert_eq!(access(Method::GET, "/v1/catalog"), Access::Handler);
        assert_eq!(access(Method::PUT, "/v1/threads/t"), Access::Thread("t"));
        assert_eq!(
            access(Method::DELETE, "/v1/threads/t/documents/d"),
            Access::Thread("t")
        );
        assert_eq!(
            access(Method::POST, "/v1/runs/r/tool-calls/c/approve"),
            Access::Run("r")
        );
        assert_eq!(access(Method::GET, "/v1/runs/r/scores"), Access::Run("r"));
        for (method, path) in [
            (Method::POST, "/v1/runs/r/scores"),
            (Method::POST, "/v1/runs/r/scores/exact"),
            (Method::POST, "/v1/runs/r/trace/export"),
            (Method::GET, "/v1/runs/r/something-new"),
            (Method::GET, "/v1/threads/t/something-new"),
            (Method::GET, "/v1/tasks"),
            (Method::GET, "/v1/background-tasks/b"),
            (Method::GET, "/v1/schedules"),
            (Method::GET, "/v1/providers"),
            (Method::GET, "/v1/model-sources"),
            (Method::PUT, "/v1/config/agents/a/draft"),
            (Method::GET, "/v1/definitions/agent/a/versions"),
            (Method::GET, "/v1/datasets"),
            (Method::GET, "/v1/experiments"),
            (Method::POST, "/v1/hooks/h"),
            (Method::GET, "/v1//threads"),
            (Method::GET, "/v2/threads"),
            (Method::POST, "/mcp"),
            (Method::GET, "/index.html"),
        ] {
            assert_eq!(access(method, path), Access::Administrator, "{path}");
        }
    }

    #[test]
    fn users_need_names_and_tokens_of_their_own() {
        assert!(User::new("a/b", "token").is_err());
        assert!(User::new("ann", "").is_err());
        assert!(User::new("ann", "two words").is_err());
        let user = |name, token| User::new(name, token).unwrap();
        assert!(validate(&[], None).is_ok());
        assert!(validate(&[user("ann", "a")], None).is_err());
        assert!(validate(&[user("ann", "a")], Some("a")).is_err());
        assert!(validate(&[user("ann", "a"), user("ann", "b")], Some("s")).is_err());
        assert!(validate(&[user("ann", "a"), user("bob", "a")], Some("s")).is_err());
        assert!(validate(&[user("ann", "a"), user("bob", "b")], Some("s")).is_ok());
    }
}
