//! Lets background workers tell whether there is anything new for them without asking the database.
//!
//! Every commit wakes the workers, because a commit may have queued work for them, and nearly none
//! has. SQLite reports the rows that each connection changes, so a worker looks into its table only
//! after that table changed.

use crate::Result;
use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};

/// A table that a background worker takes its work from.
#[derive(Clone, Copy)]
#[repr(u8)]
pub(crate) enum Queue {
    Titles = 1,
    Compactions = 1 << 1,
    LiveScores = 1 << 2,
    ChildRuns = 1 << 3,
}

/// The queues that may hold work.
pub(crate) struct QueueChanges(AtomicU8);

impl Default for QueueChanges {
    /// An earlier process may have left work in any of them.
    fn default() -> Self {
        Self(AtomicU8::new(u8::MAX))
    }
}

impl QueueChanges {
    /// Called for every row that changes.
    pub(crate) fn table_changed(&self, table: &str) {
        let queues = match table {
            "thread_jobs" => Queue::Titles as u8 | Queue::Compactions as u8,
            "live_score_jobs" => Queue::LiveScores as u8,
            "child_invocations" => Queue::ChildRuns as u8,
            _ => return,
        };
        self.0.fetch_or(queues, Ordering::AcqRel);
    }

    fn may_have_work(&self, queue: Queue) -> bool {
        self.0.load(Ordering::Acquire) & queue as u8 != 0
    }
}

/// The queues of a workspace. Workers hold this while they wait for the database, not the runtime,
/// so that a workspace nobody uses any more can be closed.
#[derive(Clone)]
pub(crate) struct Queues {
    pub(crate) changes: Arc<QueueChanges>,
    pub(crate) writer: sqlx::SqlitePool,
}

impl Queues {
    /// Looks for work in `queue`, unless nothing changed there since a look that found none.
    ///
    /// Changes are reported before their transaction commits. Looking under the write lock rules out
    /// that such a transaction is open, so a change is never ticked off before it can be seen.
    pub(crate) async fn look<T>(
        &self,
        queue: Queue,
        look: impl AsyncFnOnce(&mut sqlx::SqliteConnection) -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        if !self.changes.may_have_work(queue) {
            return Ok(None);
        }
        let mut tx = self.writer.begin_with(crate::runtime::BEGIN_WRITE).await?;
        let found = look(&mut tx).await?;
        if found.is_none() {
            self.changes.0.fetch_and(!(queue as u8), Ordering::AcqRel);
        }
        tx.commit().await?;
        Ok(found)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_queue_is_asked_again_only_after_its_table_changed() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = crate::Runtime::open(dir.path().join("runtime.db"), crate::Registry::new())
            .await
            .unwrap();
        let mut looks = 0;
        let mut look = async || {
            runtime
                .inner
                .queues
                .look(Queue::Titles, async |db: &mut sqlx::SqliteConnection| {
                    looks += 1;
                    let id: Option<String> = sqlx::query_scalar("SELECT id FROM thread_jobs")
                        .fetch_optional(db)
                        .await?;
                    Ok(id)
                })
                .await
                .unwrap()
        };
        assert_eq!(look().await, None);
        assert_eq!(look().await, None);
        // Any thread is a change, but not of this table.
        let thread = runtime.create_thread(None, None).await.unwrap();
        assert_eq!(look().await, None);

        // The change is reported at once; until the commit nobody can take it as seen.
        let mut tx = runtime.begin_write().await.unwrap();
        sqlx::query("INSERT INTO thread_jobs(id,thread_id,kind,status,data,created_at,updated_at) VALUES ('job',?,'title','queued','{}',0,0)")
            .bind(&thread.id)
            .execute(&mut *tx)
            .await
            .unwrap();
        assert!(runtime.inner.queues.changes.may_have_work(Queue::Titles));
        {
            let mut waiting = std::pin::pin!(look());
            assert!(futures::poll!(waiting.as_mut()).is_pending());
            tx.commit().await.unwrap();
            assert_eq!(waiting.await.as_deref(), Some("job"));
        }
        // Work that was found stays until it is gone.
        assert_eq!(look().await.as_deref(), Some("job"));
        sqlx::query("DELETE FROM thread_jobs")
            .execute(&runtime.inner.pool)
            .await
            .unwrap();
        assert_eq!(look().await, None);
        assert_eq!(look().await, None);
        assert_eq!(looks, 4);
    }
}
