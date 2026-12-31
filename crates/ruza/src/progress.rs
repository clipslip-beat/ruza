//! Live tool output for watchers.
//!
//! Progress is best-effort and in memory only: it is never written to the database, never replayed,
//! and subscribers that fall behind lose lines. The durable record of a tool call is still its
//! `tool-call` / `tool-result` events; progress only shows what a long call is doing right now.

use serde::Serialize;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

const CAPACITY: usize = 1024;
/// Longest single progress message; longer text is cut on a character boundary.
pub const MAX_PROGRESS_CHARS: usize = 4096;

/// One chunk of output from a running tool call.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ToolProgress {
    pub run_id: crate::RunId,
    pub call_id: crate::CallId,
    pub text: String,
}

/// Alias for a single live tool progress update.
pub type ProgressUpdate = ToolProgress;

#[derive(Clone)]
pub(crate) struct ProgressHub {
    sender: broadcast::Sender<ToolProgress>,
    runs: Arc<Mutex<HashMap<crate::RunId, broadcast::Sender<ToolProgress>>>>,
}

impl Default for ProgressHub {
    fn default() -> Self {
        Self {
            sender: broadcast::channel(CAPACITY).0,
            runs: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

impl ProgressHub {
    pub(crate) fn publish(&self, run_id: &crate::RunId, call_id: &crate::CallId, text: &str) {
        if text.is_empty() {
            return;
        }
        let has_global = self.sender.receiver_count() > 0;
        let run_sender = {
            let mut runs = self
                .runs
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match runs.get(run_id) {
                Some(sender) if sender.receiver_count() > 0 => Some(sender.clone()),
                Some(_) => {
                    runs.remove(run_id);
                    None
                }
                None => None,
            }
        };
        if !has_global && run_sender.is_none() {
            return;
        }
        let text = if text.len() <= MAX_PROGRESS_CHARS {
            text.to_owned()
        } else {
            match text.char_indices().nth(MAX_PROGRESS_CHARS) {
                Some((idx, _)) => text[..idx].to_owned(),
                None => text.to_owned(),
            }
        };
        let update = ToolProgress {
            run_id: run_id.to_owned(),
            call_id: call_id.to_owned(),
            text,
        };
        // Nobody listening is fine: progress is optional.
        match (has_global, run_sender) {
            (true, Some(run_tx)) => {
                let _ = self.sender.send(update.clone());
                let _ = run_tx.send(update);
            }
            (true, None) => {
                let _ = self.sender.send(update);
            }
            (false, Some(run_tx)) => {
                let _ = run_tx.send(update);
            }
            (false, None) => {}
        }
    }

    pub(crate) fn subscribe(&self) -> broadcast::Receiver<ToolProgress> {
        self.sender.subscribe()
    }

    pub fn subscribe_run(&self, run_id: &crate::RunId) -> broadcast::Receiver<ProgressUpdate> {
        let mut runs = self
            .runs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        runs.retain(|_, sender| sender.receiver_count() > 0);
        runs.entry(run_id.to_owned())
            .or_insert_with(|| broadcast::channel(CAPACITY).0)
            .subscribe()
    }

    #[cfg(test)]
    fn tracked_runs(&self) -> usize {
        self.runs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }
}

impl crate::Runtime {
    /// Subscribes to live tool output for a single run without waking on unrelated runs.
    ///
    /// Best-effort and in-memory only: slow subscribers lose lines and nothing is replayed.
    pub fn subscribe_run_progress(
        &self,
        run_id: &crate::RunId,
    ) -> broadcast::Receiver<ToolProgress> {
        self.inner.progress.subscribe_run(run_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn publishes_bounded_text_to_subscribers_only() {
        let hub = ProgressHub::default();
        hub.publish(&"run".into(), &"call".into(), "dropped without subscribers");
        let mut receiver = hub.subscribe();
        hub.publish(
            &"run".into(),
            &"call".into(),
            &"é".repeat(MAX_PROGRESS_CHARS + 10),
        );
        let progress = receiver.recv().await.unwrap();
        assert_eq!(progress.text.chars().count(), MAX_PROGRESS_CHARS);
        assert!(receiver.try_recv().is_err());
    }

    #[tokio::test]
    async fn per_run_subscription_isolates_runs_and_prunes_dead_channels() {
        let hub = ProgressHub::default();
        let publisher = hub.clone();

        let mut run_a = hub.subscribe_run(&"run-a".into());
        let run_b = hub.subscribe_run(&"run-b".into());
        assert_eq!(hub.tracked_runs(), 2);

        publisher.publish(&"run-b".into(), &"call-b".into(), "other run output");
        assert!(run_a.try_recv().is_err());

        publisher.publish(&"run-a".into(), &"call-a".into(), "watched run output");
        let received = run_a.recv().await.unwrap();
        assert_eq!(received.run_id, "run-a");
        assert_eq!(received.call_id, "call-a");
        assert_eq!(received.text, "watched run output");

        let mut global = hub.subscribe();
        publisher.publish(&"run-a".into(), &"call-a".into(), "both channels");
        assert_eq!(run_a.recv().await.unwrap().text, "both channels");
        assert_eq!(global.recv().await.unwrap().text, "both channels");

        drop(run_b);
        publisher.publish(&"run-b".into(), &"call-b".into(), "prunes dead run-b");
        assert_eq!(hub.tracked_runs(), 1);
        assert_eq!(global.recv().await.unwrap().run_id, "run-b");

        drop(run_a);
        let _run_c = hub.subscribe_run(&"run-c".into());
        assert_eq!(hub.tracked_runs(), 1);
    }
}
