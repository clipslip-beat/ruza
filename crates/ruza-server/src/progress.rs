//! `GET /v1/runs/{id}/progress/ws`: live tool output of one run.
//!
//! Unlike `/events/ws`, nothing here is durable or replayable. Messages are sent while the
//! connection is open and lost otherwise; clients must treat them as a preview and rely on
//! `tool-result` events for the actual result.

use super::{ApiError, ApiResult, AppState, WsQuery};
use axum::{
    body::Bytes,
    extract::{
        Path, Query, State, WebSocketUpgrade,
        ws::{Message as WsMessage, WebSocket},
    },
    response::Response,
};
use ruza::{RunStatus, RunWatch, progress::ToolProgress};
use std::time::{Duration, Instant};
use tokio::sync::broadcast::{
    self,
    error::{RecvError, TryRecvError},
};

const IDLE_PING_INTERVAL: Duration = Duration::from_secs(15);

fn is_terminal(status: &RunStatus) -> bool {
    matches!(
        status,
        RunStatus::Success | RunStatus::Failed | RunStatus::Canceled | RunStatus::Tripwire
    )
}

pub(crate) async fn progress_ws(
    State(state): State<AppState>,
    Path(id): Path<ruza::RunId>,
    Query(query): Query<WsQuery>,
    ws: WebSocketUpgrade,
) -> ApiResult<Response> {
    if state.token.is_some() {
        let valid = query.ticket.as_ref().is_some_and(|ticket| {
            state
                .tickets
                .lock()
                .ok()
                .is_some_and(|mut tickets| tickets.consume(ticket, &id, Instant::now()))
        });
        if !valid {
            return Err(ApiError::Unauthorized);
        }
    }
    let progress = state.runtime.subscribe_run_progress(&id);
    let watch = state.runtime.watch_run(&id);
    // Reject unknown runs before upgrading.
    let run = state.runtime.get_run(&id).await?;
    if state.shutdown.is_cancelled() {
        return Err(ruza::Error::Conflict("server is stopping".into()).into());
    }
    let already_terminal = is_terminal(&run.status);
    let guard = state.sockets.token();
    Ok(ws.on_upgrade(move |socket| async move {
        let _guard = guard;
        stream(socket, state, id, progress, watch, already_terminal).await;
    }))
}

async fn drain_and_close(
    socket: &mut WebSocket,
    state: &AppState,
    id: &str,
    progress: &mut broadcast::Receiver<ToolProgress>,
) {
    loop {
        match progress.try_recv() {
            Ok(item) if item.run_id == id => {
                let Ok(text) = serde_json::to_string(&item) else {
                    continue;
                };
                let sent = tokio::select! {
                    biased;
                    _ = state.shutdown.cancelled() => return,
                    res = socket.send(WsMessage::Text(text.into())) => res.is_ok(),
                };
                if !sent {
                    return;
                }
            }
            Ok(_) | Err(TryRecvError::Lagged(_)) => {}
            Err(TryRecvError::Empty | TryRecvError::Closed) => break,
        }
    }
    let _ = tokio::select! {
        biased;
        _ = state.shutdown.cancelled() => return,
        _ = tokio::time::sleep(Duration::from_secs(1)) => return,
        res = socket.send(WsMessage::Close(None)) => res,
    };
}

async fn stream(
    mut socket: WebSocket,
    state: AppState,
    id: ruza::RunId,
    mut progress: broadcast::Receiver<ToolProgress>,
    mut watch: RunWatch,
    already_terminal: bool,
) {
    if already_terminal {
        drain_and_close(&mut socket, &state, &id, &mut progress).await;
        return;
    }
    loop {
        tokio::select! {
            biased;
            _ = state.shutdown.cancelled() => return,
            next = progress.recv() => match next {
                Ok(item) if item.run_id == id => {
                    let Ok(text) = serde_json::to_string(&item) else { continue };
                    if socket.send(WsMessage::Text(text.into())).await.is_err() {
                        return;
                    }
                }
                Ok(_) | Err(RecvError::Lagged(_)) => {}
                Err(RecvError::Closed) => return,
            },
            open = watch.changed() => {
                if !open {
                    drain_and_close(&mut socket, &state, &id, &mut progress).await;
                    return;
                }
                match state.runtime.run_status(&id).await {
                    Ok(status) if is_terminal(&status) => {
                        drain_and_close(&mut socket, &state, &id, &mut progress).await;
                        return;
                    }
                    Ok(_) => {}
                    Err(_) => {
                        drain_and_close(&mut socket, &state, &id, &mut progress).await;
                        return;
                    }
                }
            },
            _ = tokio::time::sleep(IDLE_PING_INTERVAL) => {
                match state.runtime.run_status(&id).await {
                    Ok(status) if is_terminal(&status) => {
                        drain_and_close(&mut socket, &state, &id, &mut progress).await;
                        return;
                    }
                    Ok(_) => {
                        if socket.send(WsMessage::Ping(Bytes::new())).await.is_err() {
                            return;
                        }
                    }
                    Err(_) => return,
                }
            },
            message = socket.recv() => match message {
                None | Some(Err(_)) | Some(Ok(WsMessage::Close(_))) => return,
                Some(Ok(WsMessage::Ping(payload))) => {
                    if socket.send(WsMessage::Pong(payload)).await.is_err() {
                        return;
                    }
                }
                _ => {}
            },
        }
    }
}
