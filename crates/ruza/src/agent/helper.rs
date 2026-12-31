//! Hidden model runs that serve another run: reviews of its input and summaries of its steps.
//!
//! Each has its own thread and spends from the budget of the run it serves. The request ID is
//! derived from that run, so a restart picks up the same helper instead of paying for a second one,
//! and [`Runtime::get_run_usage`] can attribute it.

use crate::{Result, Run, RunId, Runtime, StartRun, Target, TargetKind, runtime::AdmissionOrigin};
use serde_json::Value;

/// Prefix of the request IDs of all helpers of one run.
pub(crate) fn request_prefix(run_id: &RunId) -> String {
    format!("obsjob:run:{run_id}:")
}

/// The part of a helper's request ID that names the node it serves, and what for.
pub(super) fn node_key(node_id: &str, purpose: &str) -> String {
    crate::digest::sha256_hex(format!("{node_id}:{purpose}"))[..16].to_owned()
}

impl Runtime {
    pub(super) async fn start_helper(
        &self,
        run_id: &RunId,
        key: &str,
        title: &str,
        agent: Target,
        input: Value,
    ) -> Result<Run> {
        debug_assert_eq!(agent.kind, TargetKind::Agent);
        let request_id = format!("{}{key}", request_prefix(run_id));
        let thread_id = crate::ThreadId::from(&request_id);
        let mut tx = self.write_tx().await?;
        crate::memory::compaction::insert_job_thread(tx.db(), &thread_id, title).await?;
        tx.commit().await?;
        self.start_internal(
            StartRun::new(request_id, thread_id, agent, input),
            AdmissionOrigin::Helper {
                parent_run_id: run_id,
            },
        )
        .await
    }
}
