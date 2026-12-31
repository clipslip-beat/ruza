//! Direct agent invocation and observation entry points backed by durable events.
use crate::{Error, Event, Result, Run, RunStatus, Runtime, StartRun, TargetKind};
use futures::Stream;
use std::collections::VecDeque;

fn at_boundary(status: &RunStatus) -> bool {
    matches!(
        status,
        RunStatus::Suspended
            | RunStatus::OutcomeUnknown
            | RunStatus::Success
            | RunStatus::Tripwire
            | RunStatus::Failed
            | RunStatus::Canceled
    )
}

struct Observer {
    runtime: Runtime,
    notify: crate::RunWatch,
    run_id: crate::RunId,
    after: u64,
    pending: VecDeque<Event>,
    done: bool,
}

impl Runtime {
    /// Starts an agent and waits until it reaches a terminal state or human-in-the-loop boundary, returning a durable snapshot with run ID.
    /// Duplicate requests follow `start` idempotency rules; this method does not approve, retry, or cancel runs.
    /// Returns the snapshot once a boundary is reached, or an error if the runtime shuts down beforehand.
    pub async fn generate_agent(&self, request: StartRun) -> Result<Run> {
        if request.target.kind != TargetKind::Agent {
            return Err(Error::Invalid("target must be an agent".into()));
        }
        let started = self.start(request).await?;
        // Subscribe before reading: any commit after subscribing is guaranteed to advance the watermark.
        let mut notify = self.watch_run(&started.id);
        loop {
            let run = self.get_run(&started.id).await?;
            if at_boundary(&run.status) {
                return Ok(run);
            }
            tokio::select! {
                _ = self.inner.shutdown.cancelled() => return Err(Error::Conflict("runtime is shut down".into())),
                open = notify.changed() => if !open {
                    return Err(Error::Internal("run event subscription closed".into()));
                }
            }
        }
    }

    /// Starts an agent and returns the run ID along with a stream of committed events read in durable cursor order.
    /// Ends once the run reaches a terminal or human-in-the-loop boundary and events are caught up; dropping the stream does not cancel the background run.
    /// Returns an error once before ending if the runtime shuts down; unread durable events can still be caught up after reopening.
    pub async fn stream_agent(
        &self,
        request: StartRun,
    ) -> Result<(
        crate::RunId,
        impl Stream<Item = Result<Event>> + Send + 'static,
    )> {
        if request.target.kind != TargetKind::Agent {
            return Err(Error::Invalid("target must be an agent".into()));
        }
        let run = self.start(request).await?;
        let run_id = run.id;
        let notify = self.watch_run(&run_id);
        let observer = Observer {
            runtime: self.clone(),
            notify,
            run_id: run_id.clone(),
            after: 0,
            pending: VecDeque::new(),
            done: false,
        };
        let stream = futures::stream::unfold(observer, |mut state| async move {
            if state.done {
                return None;
            }
            loop {
                if state.runtime.inner.shutdown.is_cancelled() {
                    state.done = true;
                    return Some((Err(Error::Conflict("runtime is shut down".into())), state));
                }
                if let Some(event) = state.pending.pop_front() {
                    state.after = event.seq;
                    return Some((Ok(event), state));
                }
                let page = match state.runtime.events(&state.run_id, state.after, 64).await {
                    Ok(page) => page,
                    Err(error) => {
                        state.done = true;
                        return Some((Err(error), state));
                    }
                };
                state.pending = page.events.into();
                if let Some(event) = state.pending.pop_front() {
                    state.after = event.seq;
                    return Some((Ok(event), state));
                }
                let run = match state.runtime.get_run(&state.run_id).await {
                    Ok(run) => run,
                    Err(error) => {
                        state.done = true;
                        return Some((Err(error), state));
                    }
                };
                if run.last_seq > state.after {
                    continue;
                }
                if at_boundary(&run.status) {
                    return None;
                }
                tokio::select! {
                    _ = state.runtime.inner.shutdown.cancelled() => {
                        state.done = true;
                        return Some((Err(Error::Conflict("runtime is shut down".into())), state));
                    },
                    open = state.notify.changed() => if !open {
                        state.done = true;
                        return Some((Err(Error::Internal("run event subscription closed".into())), state));
                    }
                }
            }
        });
        Ok((run_id, stream))
    }
}
