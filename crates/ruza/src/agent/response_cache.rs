//! Reuse of a model's reply when an agent is about to send a request it has sent before.
//!
//! The key covers everything the model would receive, after memory, history, and the input
//! processors were applied, so a different conversation, prompt, tool, or model never matches. The
//! stored reply is the raw one: output processors, reviews, approvals, and tools run on a reused
//! reply as on a new one.
use super::{AgentModel, RIG_VERSION};
use crate::{Error, Result, RunId, Runtime};
use rig_agent::run::{ModelTurn, TurnPolicy};
use rig_core::completion::{CompletionRequest, FinishReason};
use serde::{Deserialize, Serialize};
use std::time::Duration;

const MAX_TTL_SECS: u64 = 30 * 24 * 60 * 60;
/// Larger replies are not kept.
const MAX_REPLY_BYTES: usize = 1024 * 1024;

pub(crate) const RESPONSE_CACHE_V23_DDL: [&str; 2] = [
    "CREATE TABLE model_replies(key TEXT NOT NULL,node_instance_id TEXT NOT NULL,run_id TEXT NOT NULL REFERENCES runs(id),reply TEXT NOT NULL,expires_at INTEGER NOT NULL,PRIMARY KEY(key,node_instance_id))",
    "CREATE INDEX model_replies_expiry ON model_replies(expires_at)",
];

/// Lets an agent reuse a model's reply to an identical request instead of asking again; see
/// [`AgentDefinition::with_response_cache`](crate::AgentDefinition::with_response_cache).
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ResponseCache {
    /// How long a reply may be reused, in seconds; at most 30 days.
    pub ttl_secs: u64,
    /// Reuse replies across thread resources, which often stand for users. Off by default.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub shared: bool,
}

impl ResponseCache {
    /// Reuses replies for `ttl`, rounded up to whole seconds, among threads of one resource.
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl_secs: ttl.as_secs() + u64::from(ttl.subsec_nanos() > 0),
            shared: false,
        }
    }

    /// Reuses replies among all threads, whatever resource they belong to.
    pub fn shared(mut self) -> Self {
        self.shared = true;
        self
    }

    pub fn validate(&self) -> Result<()> {
        if !(1..=MAX_TTL_SECS).contains(&self.ttl_secs) {
            return Err(Error::Invalid(
                "response cache lifetime must be between one second and 30 days".into(),
            ));
        }
        Ok(())
    }

    /// Finds the place of one request in the cache.
    pub(super) async fn slot<'a>(
        &self,
        runtime: &'a Runtime,
        run_id: &'a RunId,
        node_id: &'a str,
        model: &AgentModel,
        strict_tools: bool,
        request: &CompletionRequest,
    ) -> Result<Slot<'a>> {
        let resource: Option<String> = if self.shared {
            None
        } else {
            sqlx::query_scalar("SELECT json_extract(t.data,'$.resource_id') FROM runs r JOIN threads t ON t.id=r.thread_id WHERE r.id=?")
                .bind(run_id)
                .fetch_one(&runtime.inner.pool)
                .await?
        };
        let model = super::agent_model_snapshot(model);
        let content = serde_json::to_vec(&(RIG_VERSION, resource, model, strict_tools, request))?;
        Ok(Slot {
            runtime,
            run_id,
            node_id,
            key: crate::digest::sha256_hex(content),
            ttl_secs: self.ttl_secs,
        })
    }
}

pub(super) struct Slot<'a> {
    runtime: &'a Runtime,
    run_id: &'a RunId,
    node_id: &'a str,
    key: String,
    ttl_secs: u64,
}

impl Slot<'_> {
    /// A reply that led to a successful run, or that this very step received before a crash.
    ///
    /// Replies of failed runs are left alone so that trying again can turn out differently, and so
    /// are those of other steps of this run, so that a workflow that asks again gets a new answer.
    pub(super) async fn load(&self, policy: &TurnPolicy) -> Result<Option<ModelTurn>> {
        let reply: Option<String> = sqlx::query_scalar(
            "SELECT c.reply FROM model_replies c JOIN runs r ON r.id=c.run_id
             WHERE c.key=? AND c.expires_at>? AND (c.node_instance_id=? OR json_extract(r.data,'$.status')='success')
             ORDER BY c.expires_at DESC LIMIT 1",
        )
        .bind(&self.key)
        .bind(chrono::Utc::now().timestamp())
        .bind(self.node_id)
        .fetch_optional(&self.runtime.inner.pool)
        .await?;
        let turn = reply.and_then(|reply| serde_json::from_str::<ModelTurn>(&reply).ok());
        Ok(turn.map(|mut turn| {
            turn.policy = policy.clone();
            turn
        }))
    }

    /// Keeps a complete reply. One that was cut off or filtered is not kept.
    pub(super) async fn store(&self, turn: &ModelTurn) -> Result<()> {
        if !matches!(
            turn.finish_reason,
            Some(FinishReason::Stop | FinishReason::ToolCalls)
        ) {
            return Ok(());
        }
        let reply = serde_json::to_string(turn)?;
        if reply.len() > MAX_REPLY_BYTES {
            return Ok(());
        }
        let now = chrono::Utc::now().timestamp();
        let mut tx = self.runtime.write_tx().await?;
        sqlx::query("DELETE FROM model_replies WHERE expires_at<=?")
            .bind(now)
            .execute(tx.db())
            .await?;
        sqlx::query("INSERT OR REPLACE INTO model_replies(key,node_instance_id,run_id,reply,expires_at) VALUES (?,?,?,?,?)")
            .bind(&self.key)
            .bind(self.node_id)
            .bind(self.run_id)
            .bind(reply)
            .bind(now + self.ttl_secs as i64)
            .execute(tx.db())
            .await?;
        tx.commit().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AgentDefinition, Registry, RunStatus, ScriptedTurn, StartRun, Target, TargetKind};
    use serde_json::json;

    #[tokio::test]
    async fn an_unfinished_run_gives_its_reply_only_to_the_step_that_received_it() {
        let mut registry = Registry::new();
        let model = AgentModel::Scripted {
            turns: vec![ScriptedTurn::text("done")],
        };
        registry
            .register_agent(AgentDefinition::new("agent", "1", model))
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("db"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let target = Target::new(TargetKind::Agent, "agent");
        let run = runtime
            .start(StartRun::new("one", thread.id, target, json!("hello")))
            .await
            .unwrap();
        while runtime.get_run(&run.id).await.unwrap().status != RunStatus::Success {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let set_status = async |status: &str| {
            sqlx::query("UPDATE runs SET data=json_set(data,'$.status',?) WHERE id=?")
                .bind(status)
                .bind(&run.id)
                .execute(&runtime.inner.pool)
                .await
                .unwrap();
        };
        let slot = |node_id| Slot {
            runtime: &runtime,
            run_id: &run.id,
            node_id,
            key: "key".into(),
            ttl_secs: 60,
        };
        let policy = TurnPolicy::new(Default::default(), None, None).unwrap();
        let mut reply = ScriptedTurn::text("kept")
            .into_model_turn(policy.clone())
            .unwrap();
        // The process stops after the reply arrived and before the step was committed.
        set_status("running").await;
        slot("step").store(&reply).await.unwrap();
        assert!(slot("step").load(&policy).await.unwrap().is_none());
        reply.finish_reason = Some(FinishReason::Stop);
        slot("step").store(&reply).await.unwrap();
        let kept = slot("step").load(&policy).await.unwrap().unwrap();
        assert_eq!(kept.choice, reply.choice);
        assert!(slot("other").load(&policy).await.unwrap().is_none());
        set_status("failed").await;
        assert!(slot("other").load(&policy).await.unwrap().is_none());
        set_status("success").await;
        assert!(slot("other").load(&policy).await.unwrap().is_some());
    }
}
