//! Per-run event watermark notifications (`EventHub`).
//!
//! After a transaction commits, callers publish known watermarks or mark that a new commit occurred.
//! A single publisher task coalesces these marks, queries committed watermarks in bounded batches,
//! and advances each observed run without scanning its event history.
//! Publishes read-only committed WAL data, so notifications never precede commits; notifications only wake observers,
//! while SQLite events remain the source of truth—dropped or coalesced notifications do not affect correctness.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::sync::{Notify, watch};

/// Max number of runs bound per query to stay within SQLite variable limits.
const QUERY_CHUNK: usize = 256;

#[derive(Default)]
pub(crate) struct EventHub {
    runs: Mutex<HashMap<crate::RunId, watch::Sender<u64>>>,
    dirty: Notify,
}

impl EventHub {
    /// Marks that new commits occurred; multiple marks coalesce into one before the publisher runs.
    pub(crate) fn mark_dirty(&self) {
        self.dirty.notify_one();
    }

    fn subscribe(&self, run_id: &crate::RunId) -> watch::Receiver<u64> {
        let mut runs = self.runs.lock().unwrap();
        runs.entry(run_id.to_owned())
            .or_insert_with(|| watch::channel(0).0)
            .subscribe()
    }

    fn watch(self: &Arc<Self>, run_id: &crate::RunId) -> RunWatch {
        RunWatch {
            rx: Some(self.subscribe(run_id)),
            hub: Arc::downgrade(self),
            run_id: run_id.to_owned(),
        }
    }

    /// Returns runs that still have observers, pruning channels with no remaining watchers.
    fn watched(&self) -> Vec<crate::RunId> {
        let mut runs = self.runs.lock().unwrap();
        runs.retain(|_, sender| sender.receiver_count() > 0);
        runs.keys().cloned().collect()
    }

    /// Directly advances a single run's committed watermark in memory without querying SQLite.
    #[allow(dead_code)]
    pub(crate) fn publish_watermark(&self, run_id: &crate::RunId, seq: u64) {
        let mut runs = self.runs.lock().unwrap();
        let prune = match runs.get(run_id) {
            Some(sender) if sender.receiver_count() > 0 => {
                sender.send_if_modified(|current| {
                    if seq > *current {
                        *current = seq;
                        true
                    } else {
                        false
                    }
                });
                false
            }
            Some(_) => true,
            None => false,
        };
        if prune {
            runs.remove(run_id);
        }
    }

    /// Monotonically advances the watermark; wakes the run's observers only when `seq` increases.
    pub(crate) fn publish(&self, seqs: &[(crate::RunId, u64)]) {
        let runs = self.runs.lock().unwrap();
        for (run_id, seq) in seqs {
            if let Some(sender) = runs.get(run_id) {
                sender.send_if_modified(|current| {
                    if *seq > *current {
                        *current = *seq;
                        true
                    } else {
                        false
                    }
                });
            }
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.runs.lock().unwrap().len()
    }
}

/// Committed event watermark observer for a single run.
///
/// Usage: call `watch_run` first, then read events by cursor; once caught up, await `changed().await` for new commits.
/// Subscribing before reading guarantees no missed wakeups; occasional spurious wakeups only cause an extra query.
pub struct RunWatch {
    rx: Option<watch::Receiver<u64>>,
    hub: Weak<EventHub>,
    run_id: crate::RunId,
}

impl Drop for RunWatch {
    fn drop(&mut self) {
        if let Some(hub) = self.hub.upgrade() {
            let mut runs = hub.runs.lock().unwrap();
            // Drop under the map lock so concurrent last drops cannot miss cleanup.
            drop(self.rx.take());
            if runs
                .get(&self.run_id)
                .is_some_and(|sender| sender.receiver_count() == 0)
            {
                runs.remove(&self.run_id);
            }
        }
    }
}

impl RunWatch {
    /// Waits until the run's committed watermark advances; returns `false` once the runtime is dropped.
    pub async fn changed(&mut self) -> bool {
        self.rx.as_mut().unwrap().changed().await.is_ok()
    }

    /// Highest committed `seq` published so far (0 before first publish, which does not imply no events exist).
    pub fn last_seq(&self) -> u64 {
        *self.rx.as_ref().unwrap().borrow()
    }
}

impl crate::Runtime {
    /// Subscribes to a single run's committed event watermark; commits on other runs will not wake it.
    pub fn watch_run(&self, run_id: &crate::RunId) -> RunWatch {
        let watch = self.inner.hub.watch(run_id);
        // New observers should receive the current watermark promptly.
        self.inner.hub.mark_dirty();
        watch
    }
}

/// Spawns the publisher task; holds only a weak reference so it exits naturally when the runtime is dropped.
pub(crate) fn start_publisher(runtime: &crate::Runtime) -> crate::Result<()> {
    let weak: Weak<crate::runtime::Inner> = Arc::downgrade(&runtime.inner);
    let shutdown = runtime.inner.shutdown.clone();
    let hub = runtime.inner.hub.clone();
    let pool = runtime.inner.pool.clone();
    runtime.spawn_tracked(publish_updates(weak, shutdown, hub, pool))?;
    Ok(())
}

async fn publish_updates(
    weak: Weak<crate::runtime::Inner>,
    shutdown: tokio_util::sync::CancellationToken,
    hub: Arc<EventHub>,
    pool: sqlx::SqlitePool,
) {
    let mut retry = false;
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = hub.dirty.notified() => {},
            _ = tokio::time::sleep(Duration::from_millis(100)), if retry => {},
        }
        if weak.strong_count() == 0 {
            break;
        }
        retry = false;
        let watched = hub.watched();
        for chunk in watched.chunks(QUERY_CHUNK) {
            // A scalar MAX uses the (run_id, seq) index endpoint instead of scanning history.
            let marks = vec!["(?)"; chunk.len()].join(",");
            let sql = format!(
                "WITH watched(run_id) AS (VALUES {marks}) SELECT run_id, \
                 (SELECT MAX(seq) FROM events WHERE events.run_id=watched.run_id) FROM watched"
            );
            let mut query =
                sqlx::query_as::<_, (crate::RunId, Option<i64>)>(sqlx::AssertSqlSafe(sql));
            for run_id in chunk {
                query = query.bind(run_id);
            }
            // Preserve the dirty state on transient errors; observers need not poll.
            let Ok(rows) = query.fetch_all(&pool).await else {
                retry = true;
                continue;
            };
            let seqs: Vec<(crate::RunId, u64)> = rows
                .into_iter()
                .filter_map(|(id, seq)| u64::try_from(seq?).ok().map(|seq| (id, seq)))
                .collect();
            hub.publish(&seqs);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dropping_last_watch_removes_channel_without_another_commit() {
        let hub = Arc::new(EventHub::default());
        let first = hub.watch(&"run".into());
        let second = hub.watch(&"run".into());
        drop(first);
        assert_eq!(hub.len(), 1);
        hub.publish_watermark(&"run".into(), 4);
        assert_eq!(second.last_seq(), 4);
        drop(second);
        assert_eq!(hub.len(), 0);

        for index in 0..1_000 {
            let watch = hub.watch(&format!("run-{index}").into());
            drop(watch);
        }
        assert_eq!(hub.len(), 0);
        let next = hub.watch(&"run".into());
        hub.publish_watermark(&"run".into(), 5);
        assert_eq!(next.last_seq(), 5);
    }

    #[tokio::test]
    async fn publisher_retries_failed_reads_without_another_dirty_notification() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = crate::Runtime::open(dir.path().join("runtime.db"), crate::Registry::new())
            .await
            .unwrap();
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let hub = Arc::new(EventHub::default());
        let mut watch = hub.watch(&"run".into());
        let mut other = hub.watch(&"other".into());
        let mut missing = hub.watch(&"missing".into());
        let shutdown = tokio_util::sync::CancellationToken::new();
        let publisher = tokio::spawn(publish_updates(
            Arc::downgrade(&runtime.inner),
            shutdown.clone(),
            hub.clone(),
            pool.clone(),
        ));
        hub.mark_dirty();
        // The initial query fails because the table is temporarily unavailable.
        assert!(
            tokio::time::timeout(Duration::from_millis(250), watch.changed())
                .await
                .is_err()
        );
        sqlx::query("CREATE TABLE events(run_id TEXT, seq INTEGER)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO events VALUES ('run', 7), ('other', 9)")
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(2), watch.changed())
                .await
                .unwrap()
        );
        assert_eq!(watch.last_seq(), 7);
        assert!(
            tokio::time::timeout(Duration::from_secs(2), other.changed())
                .await
                .unwrap()
        );
        assert_eq!(other.last_seq(), 9);
        assert!(
            tokio::time::timeout(Duration::from_millis(150), missing.changed())
                .await
                .is_err()
        );
        shutdown.cancel();
        publisher.await.unwrap();
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    #[tokio::test]
    async fn publish_is_monotonic_per_run_and_prunes_idle_channels() {
        let hub = EventHub::default();
        let mut a = hub.subscribe(&"a".into());
        let b = hub.subscribe(&"b".into());
        hub.publish(&[("a".into(), 3)]);
        assert!(a.has_changed().unwrap());
        assert_eq!(*a.borrow_and_update(), 3);
        assert!(!b.has_changed().unwrap());
        // Watermark never moves backward; stale values do not wake observers.
        hub.publish(&[("a".into(), 2), ("a".into(), 3)]);
        assert!(!a.has_changed().unwrap());
        drop(b);
        assert_eq!(hub.watched(), vec!["a".to_owned()]);
        assert_eq!(hub.len(), 1);
    }

    #[tokio::test]
    async fn publish_watermark_advances_single_run_directly_and_prunes_dropped_watchers() {
        let hub = EventHub::default();
        hub.publish_watermark(&"unwatched".into(), 10);
        assert_eq!(hub.len(), 0);

        let mut a = hub.subscribe(&"a".into());
        let b = hub.subscribe(&"b".into());
        hub.publish_watermark(&"a".into(), 5);
        assert!(a.has_changed().unwrap());
        assert_eq!(*a.borrow_and_update(), 5);
        assert!(!b.has_changed().unwrap());

        hub.publish_watermark(&"a".into(), 4);
        hub.publish_watermark(&"a".into(), 5);
        assert!(!a.has_changed().unwrap());

        drop(b);
        hub.publish_watermark(&"b".into(), 1);
        assert_eq!(hub.len(), 1);
    }
}
