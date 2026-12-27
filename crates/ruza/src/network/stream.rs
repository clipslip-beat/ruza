//! Native QUIC bidirectional streaming observation (`ruza/v1/agent-stream`).
//!
//! Streams incremental durable events (text deltas, tool calls, status updates), live ephemeral
//! tool progress, and authoritative [`ChildSnapshot`] updates over a single long-lived QUIC
//! bidirectional stream instead of short-lived polling frames.

use crate::{
    Event, RunStatus,
    delegation::{
        ChildSnapshot, DelegationPermissions, DelegationResponse, DelegationTransportError,
        InvocationKey, NodeIdentity, RemoteEventStream, RemoteStreamChunk,
    },
};
use iroh::{
    EndpointAddr, EndpointId,
    endpoint::{Accepting, Connection, RecvStream, SendStream},
    protocol::{AcceptError, ProtocolHandler},
};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::mpsc,
    task::JoinSet,
    time::timeout,
};

use super::{
    AgentVerb, RpcError,
    transport::{AgentClient, AgentProtocol},
};

/// Native streaming observation ALPN mounted alongside `AGENT_ALPN` on the shared Router.
pub const AGENT_STREAM_ALPN: &[u8] = b"ruza/v1/agent-stream";

const STREAM_MAGIC: &[u8; 4] = b"RAG2";
const STREAM_IO_TIMEOUT: Duration = Duration::from_secs(10);
const STREAM_MAX_FRAME_BYTES: usize = super::MAX_FRAME_BYTES;
const STREAM_IDLE_HEARTBEAT: Duration = Duration::from_secs(15);

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ObserveStreamRequest {
    version: u8,
    key: InvocationKey,
    after_cursor: u64,
    #[serde(default)]
    include_progress: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
enum StreamFrame {
    Chunk {
        version: u8,
        chunk: RemoteStreamChunk,
    },
    Error {
        version: u8,
        code: RpcError,
    },
}

pub(crate) async fn write_stream_frame<W: AsyncWrite + Unpin, T: Serialize>(
    writer: &mut W,
    value: &T,
    max_bytes: usize,
) -> Result<(), RpcError> {
    let payload = serde_json::to_vec(value).map_err(|_| RpcError::InvalidFrame)?;
    if payload.is_empty() || payload.len() > max_bytes {
        return Err(RpcError::LimitExceeded);
    }
    let mut header = [0u8; 8];
    header[..4].copy_from_slice(STREAM_MAGIC);
    header[4..].copy_from_slice(&(payload.len() as u32).to_be_bytes());
    writer
        .write_all(&header)
        .await
        .map_err(|_| RpcError::Unavailable)?;
    writer
        .write_all(&payload)
        .await
        .map_err(|_| RpcError::Unavailable)?;
    writer.flush().await.map_err(|_| RpcError::Unavailable)
}

/// Reads the next length-prefixed `RAG2` frame, returning `Ok(None)` on clean EOF at a frame boundary.
pub(crate) async fn read_stream_frame<R: AsyncRead + Unpin, T: serde::de::DeserializeOwned>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<T>, RpcError> {
    let mut first = [0u8; 1];
    match reader.read(&mut first).await {
        Ok(0) => return Ok(None),
        Ok(1) => {}
        Ok(_) => unreachable!(),
        Err(_) => return Err(RpcError::Unavailable),
    }
    let mut rest = [0u8; 7];
    reader.read_exact(&mut rest).await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            RpcError::InvalidFrame
        } else {
            RpcError::Unavailable
        }
    })?;
    let mut header = [0u8; 8];
    header[0] = first[0];
    header[1..].copy_from_slice(&rest);
    if &header[..4] != STREAM_MAGIC {
        return Err(RpcError::InvalidFrame);
    }
    let length = u32::from_be_bytes(header[4..].try_into().unwrap()) as usize;
    if length == 0 || length > max_bytes {
        return Err(RpcError::LimitExceeded);
    }
    let mut bytes = vec![0u8; length];
    reader.read_exact(&mut bytes).await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            RpcError::InvalidFrame
        } else {
            RpcError::Unavailable
        }
    })?;
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|_| RpcError::InvalidFrame)
}

/// Wrapper implementing [`ProtocolHandler`] for `AGENT_STREAM_ALPN` while sharing [`AgentProtocol`]'s
/// exact authorization, quotas, and shutdown lifecycle.
#[derive(Clone, Debug)]
pub(super) struct AgentStreamProtocol(pub(super) AgentProtocol);

impl ProtocolHandler for AgentStreamProtocol {
    async fn on_accepting(&self, accepting: Accepting) -> Result<Connection, AcceptError> {
        self.0.on_accepting(accepting).await
    }

    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        let peer = connection.remote_id();
        let Some(quota) = self.0.peer_quota(&peer) else {
            connection.close(1u32.into(), b"forbidden");
            return Ok(());
        };
        let Some(connections) = self.0.peer_connections(&peer) else {
            connection.close(1u32.into(), b"forbidden");
            return Ok(());
        };
        let Ok(_conn_slot) = connections.try_acquire_owned() else {
            connection.close(2u32.into(), b"busy");
            return Ok(());
        };
        let shutdown = self.0.shutdown_token();
        let mut tasks = JoinSet::new();
        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                joined = tasks.join_next(), if !tasks.is_empty() => { let _ = joined; },
                incoming = connection.accept_bi() => {
                    let Ok((send, recv)) = incoming else { break; };
                    let peer_slot = quota.clone().try_acquire_owned();
                    let global_slot = self.0.try_acquire_global_rpc();
                    match (peer_slot, global_slot) {
                        (Ok(peer_slot), Some(global_slot)) => {
                            let protocol = self.0.clone();
                            tasks.spawn(self.0.track_future(async move {
                                let (_peer_slot, _global_slot) = (peer_slot, global_slot);
                                serve_stream(protocol, peer, send, recv).await;
                            }));
                        }
                        _ => {
                            drop(recv);
                            let mut send = send;
                            let _ = timeout(
                                Duration::from_secs(1),
                                write_stream_frame(
                                    &mut send,
                                    &StreamFrame::Error { version: 1, code: RpcError::Busy },
                                    STREAM_MAX_FRAME_BYTES,
                                ),
                            )
                            .await;
                        }
                    }
                }
            }
        }
        if timeout(Duration::from_secs(10), async {
            while tasks.join_next().await.is_some() {}
        })
        .await
        .is_err()
        {
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
        }
        if shutdown.is_cancelled() && connection.close_reason().is_none() {
            connection.close(0u32.into(), b"shutdown");
        }
        Ok(())
    }

    async fn shutdown(&self) {
        self.0.stop_accepting();
    }
}

async fn send_error(send: &mut SendStream, code: RpcError) {
    let _ = timeout(
        STREAM_IO_TIMEOUT,
        write_stream_frame(
            send,
            &StreamFrame::Error { version: 1, code },
            STREAM_MAX_FRAME_BYTES,
        ),
    )
    .await;
    let _ = send.finish();
}

fn project_event(event: &Event) -> Option<RemoteStreamChunk> {
    let text_delta = if event.event_type == "text-delta" {
        event
            .payload
            .get("delta")
            .or_else(|| event.payload.get("text"))
            .and_then(|v| v.as_str())
            .map(str::to_owned)
    } else {
        None
    };
    let tool_name = if event.event_type == "tool-call" {
        event
            .payload
            .get("tool_name")
            .or_else(|| event.payload.get("tool_id"))
            .or_else(|| event.payload.get("toolName"))
            .and_then(|v| v.as_str())
            .map(str::to_owned)
    } else {
        None
    };
    let status = event
        .payload
        .get("status")
        .and_then(|v| serde_json::from_value::<RunStatus>(v.clone()).ok());
    if text_delta.is_none() && tool_name.is_none() && status.is_none() {
        return None;
    }
    Some(RemoteStreamChunk::Event {
        seq: event.seq,
        event_type: event.event_type.clone(),
        text_delta,
        tool_name,
        status,
    })
}

fn is_settled_or_paused(status: Option<&RunStatus>) -> bool {
    matches!(
        status,
        Some(
            RunStatus::Success
                | RunStatus::Failed
                | RunStatus::Canceled
                | RunStatus::Tripwire
                | RunStatus::Suspended
                | RunStatus::OutcomeUnknown
        )
    )
}

async fn serve_stream(
    protocol: AgentProtocol,
    peer: EndpointId,
    mut send: SendStream,
    mut recv: RecvStream,
) {
    let shutdown = protocol.shutdown_token();
    if shutdown.is_cancelled() {
        send_error(&mut send, RpcError::Unavailable).await;
        return;
    }
    let request: ObserveStreamRequest = match timeout(
        STREAM_IO_TIMEOUT,
        read_stream_frame::<_, ObserveStreamRequest>(&mut recv, STREAM_MAX_FRAME_BYTES),
    )
    .await
    {
        Ok(Ok(Some(req))) if req.version == 1 => req,
        Ok(Ok(_)) => {
            send_error(&mut send, RpcError::InvalidFrame).await;
            return;
        }
        Ok(Err(code)) => {
            send_error(&mut send, code).await;
            return;
        }
        Err(_) => {
            send_error(&mut send, RpcError::Unavailable).await;
            return;
        }
    };
    if !protocol.allows_peer(peer, &request.key.agent, AgentVerb::Observe) {
        send_error(&mut send, RpcError::Forbidden).await;
        return;
    }
    let permissions = DelegationPermissions {
        approve: protocol.allows_peer(peer, &request.key.agent, AgentVerb::DecideApproval),
        resolve: protocol.allows_peer(peer, &request.key.agent, AgentVerb::ResolveUnknown),
    };
    let runtime = protocol.runtime();
    let peer_str = peer.to_string();
    let Ok(workspace) = runtime.workspace_identity().await else {
        send_error(&mut send, RpcError::Internal).await;
        return;
    };
    if request.key.target != workspace {
        send_error(&mut send, RpcError::Conflict).await;
        return;
    }

    let initial = match runtime
        .delegation_snapshot(&peer_str, &request.key, permissions)
        .await
    {
        Ok(DelegationResponse::Snapshot { snapshot }) => snapshot,
        Ok(DelegationResponse::NotAccepted) => {
            send_error(&mut send, RpcError::NotFound).await;
            return;
        }
        Ok(_) => {
            send_error(&mut send, RpcError::Conflict).await;
            return;
        }
        Err(err) => {
            send_error(&mut send, RpcError::from_sdk_error(err)).await;
            return;
        }
    };
    let Some(receipt) = initial.receipt.clone() else {
        let _ = write_stream_frame(
            &mut send,
            &StreamFrame::Chunk {
                version: 1,
                chunk: RemoteStreamChunk::Snapshot {
                    snapshot: Box::new(initial),
                },
            },
            STREAM_MAX_FRAME_BYTES,
        )
        .await;
        let _ = send.finish();
        return;
    };

    let child_run_id = receipt.child_run_id.clone();
    // Subscribe BEFORE reading events so no commit or progress falls in the gap.
    let mut run_watch = runtime.watch_run(&child_run_id);
    let mut progress_rx = request
        .include_progress
        .then(|| runtime.subscribe_run_progress(&child_run_id));
    let mut cursor = request.after_cursor;
    let mut last_snapshot: Option<ChildSnapshot> = None;

    loop {
        // Drain newly committed durable events after `cursor`.
        loop {
            let Ok(page) = runtime.events(&child_run_id, cursor, 64).await else {
                send_error(&mut send, RpcError::Internal).await;
                return;
            };
            for event in &page.events {
                if let Some(chunk) = project_event(event)
                    && timeout(
                        STREAM_IO_TIMEOUT,
                        write_stream_frame(
                            &mut send,
                            &StreamFrame::Chunk { version: 1, chunk },
                            STREAM_MAX_FRAME_BYTES,
                        ),
                    )
                    .await
                    .is_err()
                {
                    return;
                }
            }
            if page.next_seq > cursor {
                cursor = page.next_seq;
            }
            if !page.has_more {
                break;
            }
        }

        let snapshot = match runtime
            .delegation_snapshot(&peer_str, &request.key, permissions)
            .await
        {
            Ok(DelegationResponse::Snapshot { snapshot }) => snapshot,
            _ => {
                send_error(&mut send, RpcError::Internal).await;
                return;
            }
        };
        let settled = is_settled_or_paused(snapshot.status.as_ref());
        if last_snapshot.as_ref() != Some(&snapshot) {
            if timeout(
                STREAM_IO_TIMEOUT,
                write_stream_frame(
                    &mut send,
                    &StreamFrame::Chunk {
                        version: 1,
                        chunk: RemoteStreamChunk::Snapshot {
                            snapshot: Box::new(snapshot.clone()),
                        },
                    },
                    STREAM_MAX_FRAME_BYTES,
                ),
            )
            .await
            .is_err()
            {
                return;
            }
            last_snapshot = Some(snapshot);
        }
        if settled {
            let _ = send.finish();
            return;
        }

        tokio::select! {
            biased;
            _ = shutdown.cancelled() => {
                let _ = send.finish();
                return;
            }
            changed = run_watch.changed() => {
                if !changed {
                    // Run watcher dropped; loop once more to emit final snapshot.
                }
            }
            progress = async {
                match progress_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                if let Ok(update) = progress
                    && timeout(
                        STREAM_IO_TIMEOUT,
                        write_stream_frame(
                            &mut send,
                            &StreamFrame::Chunk {
                                version: 1,
                                chunk: RemoteStreamChunk::Progress {
                                    call_id: update.call_id,
                                    text: update.text,
                                },
                            },
                            STREAM_MAX_FRAME_BYTES,
                        ),
                    )
                    .await
                    .is_err()
                {
                    return;
                }
            }
            _ = tokio::time::sleep(STREAM_IDLE_HEARTBEAT) => {
                // Re-check snapshot on heartbeat in case of out-of-band state change.
            }
        }
    }
}

impl AgentClient {
    /// Opens a persistent QUIC bidirectional stream to receive live events, tool progress, and
    /// authoritative snapshots from a remote delegated run without polling.
    pub async fn observe_stream(
        &self,
        node: &NodeIdentity,
        key: InvocationKey,
        after_cursor: u64,
        include_progress: bool,
    ) -> Result<RemoteEventStream, DelegationTransportError> {
        if key.target != node.workspace {
            return Err(DelegationTransportError::Integrity("conflict".into()));
        }
        let peer: EndpointId = node
            .public_key
            .parse()
            .map_err(|_| DelegationTransportError::Rejected("invalid_request".into()))?;
        let address = self
            .route_for(&peer)
            .unwrap_or_else(|| EndpointAddr::new(peer));
        let connection = timeout(
            Duration::from_secs(10),
            self.endpoint().connect(address, AGENT_STREAM_ALPN),
        )
        .await
        .map_err(|_| DelegationTransportError::Unreachable)?
        .map_err(|_| DelegationTransportError::Unreachable)?;
        let (mut send, mut recv) = connection
            .open_bi()
            .await
            .map_err(|_| DelegationTransportError::Unreachable)?;

        let request = ObserveStreamRequest {
            version: 1,
            key: key.clone(),
            after_cursor,
            include_progress,
        };
        timeout(
            STREAM_IO_TIMEOUT,
            write_stream_frame(&mut send, &request, STREAM_MAX_FRAME_BYTES),
        )
        .await
        .map_err(|_| DelegationTransportError::Unreachable)?
        .map_err(|_| DelegationTransportError::Unreachable)?;
        let _ = send.finish();

        let (tx, rx) = mpsc::channel(64);
        let expected_workspace = node.workspace.clone();
        tokio::spawn(async move {
            let _connection = connection;
            let mut last_seq = after_cursor;
            loop {
                match read_stream_frame::<_, StreamFrame>(&mut recv, STREAM_MAX_FRAME_BYTES).await {
                    Ok(None) => break,
                    Ok(Some(StreamFrame::Chunk { version: 1, chunk })) => {
                        let valid = match &chunk {
                            RemoteStreamChunk::Event { seq, .. } => {
                                if *seq <= last_seq {
                                    false
                                } else {
                                    last_seq = *seq;
                                    true
                                }
                            }
                            RemoteStreamChunk::Progress { .. } => true,
                            RemoteStreamChunk::Snapshot { snapshot } => {
                                snapshot.validate().is_ok()
                                    && snapshot.next_cursor >= after_cursor
                                    && snapshot.receipt.as_ref().is_none_or(|r| {
                                        r.key == key && r.key.target == expected_workspace
                                    })
                            }
                        };
                        if !valid {
                            let _ = tx
                                .send(Err(DelegationTransportError::Integrity(
                                    "invalid_stream_chunk".into(),
                                )))
                                .await;
                            break;
                        }
                        if tx.send(Ok(chunk)).await.is_err() {
                            break;
                        }
                    }
                    Ok(Some(StreamFrame::Error {
                        version: 1,
                        code: RpcError::Forbidden,
                    })) => {
                        let _ = tx
                            .send(Err(DelegationTransportError::Rejected("forbidden".into())))
                            .await;
                        break;
                    }
                    Ok(Some(StreamFrame::Error {
                        version: 1,
                        code: RpcError::Conflict,
                    })) => {
                        let _ = tx
                            .send(Err(DelegationTransportError::Integrity("conflict".into())))
                            .await;
                        break;
                    }
                    Ok(Some(StreamFrame::Error { .. })) => {
                        let _ = tx.send(Err(DelegationTransportError::Unreachable)).await;
                        break;
                    }
                    Ok(Some(_)) => {
                        let _ = tx
                            .send(Err(DelegationTransportError::Integrity(
                                "invalid_frame".into(),
                            )))
                            .await;
                        break;
                    }
                    Err(RpcError::InvalidFrame | RpcError::LimitExceeded) => {
                        let _ = tx
                            .send(Err(DelegationTransportError::Integrity(
                                "invalid_frame".into(),
                            )))
                            .await;
                        break;
                    }
                    Err(_) => {
                        let _ = tx.send(Err(DelegationTransportError::Unreachable)).await;
                        break;
                    }
                }
            }
        });
        Ok(RemoteEventStream::new(rx))
    }
}
