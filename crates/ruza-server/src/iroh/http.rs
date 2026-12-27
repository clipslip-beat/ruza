//! Drives standard HTTP/1.1 and WebSocket upgrades over a single bidirectional QUIC stream.

use std::{io, time::Duration};

use axum::Router;
use hyper::server::conn::http1;
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
use iroh::endpoint::{RecvStream, SendStream};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::sync::CancellationToken;

use super::io::QuicIo;

const DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// Each stream carries one complete HTTP/1.1 connection; upgraded WebSockets are tracked by the shared Router's task tracker.
///
/// This function owns only the current stream and never closes the shared Runtime, QUIC connection or Endpoint.
pub(crate) async fn serve_stream(
    recv: RecvStream,
    send: SendStream,
    router: Router,
    shutdown: CancellationToken,
) -> io::Result<()> {
    // `stopped` holds its own connection reference instead of borrowing `send`; after an HTTP upgrade takes the stream it keeps tracking until the WebSocket ends and the tail is acknowledged.
    let stopped = send.stopped();
    let drain = async {
        let result = serve_io(
            QuicIo::new(recv, send),
            router,
            shutdown.clone(),
            DRAIN_TIMEOUT,
        )
        .await;
        let acknowledged = stopped.await;
        result?;
        acknowledged.map(|_| ()).map_err(io::Error::other)
    };
    tokio::pin!(drain);
    tokio::select! {
        result = &mut drain => return result,
        _ = shutdown.cancelled() => {}
    }
    // `finish` only queues the FIN; from the shutdown signal onward one budget bounds HTTP/WS exit plus send acknowledgement.
    tokio::time::timeout(DRAIN_TIMEOUT, &mut drain)
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "iroh stream send-ack drain timed out",
            )
        })?
}

async fn serve_io<I>(
    io: I,
    router: Router,
    shutdown: CancellationToken,
    drain_timeout: Duration,
) -> io::Result<()>
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let io = TokioIo::new(io);
    let connection = http1::Builder::new()
        // Keep the standard upgrade headers; disabling keep-alive would make Hyper append `Connection: close` to the 101 response.
        .keep_alive(true)
        .half_close(true)
        .serve_connection(io, TowerToHyperService::new(router))
        .with_upgrades();
    tokio::pin!(connection);

    tokio::select! {
        biased;
        _ = shutdown.cancelled() => {}
        result = &mut connection => return result.map_err(io::Error::other),
    }

    // Let in-flight responses finish normally; a slow request that times out only releases the current stream.
    connection.as_mut().graceful_shutdown();
    tokio::time::timeout(drain_timeout, &mut connection)
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "iroh HTTP connection drain timed out",
            )
        })?
        .map_err(io::Error::other)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::{
        body::Body,
        extract::{WebSocketUpgrade, ws::Message as ServerMessage},
        http::StatusCode,
        routing::{get, post},
    };
    use futures_util::{SinkExt, StreamExt};
    use iroh::{
        Endpoint, RelayMode,
        endpoint::{Connection, QuicTransportConfig, presets},
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        sync::Notify,
    };
    use tokio_tungstenite::tungstenite::Message;
    use tokio_util::task::TaskTracker;

    use super::*;

    const TEST_TIMEOUT: Duration = Duration::from_secs(5);
    const TEST_DRAIN_TIMEOUT: Duration = Duration::from_millis(50);

    struct QuicPair {
        client_endpoint: Endpoint,
        server_endpoint: Endpoint,
        client: Connection,
        server: Connection,
    }

    impl QuicPair {
        async fn new() -> Self {
            let endpoint = || {
                Endpoint::builder(presets::Minimal)
                    .relay_mode(RelayMode::Disabled)
                    .clear_ip_transports()
                    .bind_addr("127.0.0.1:0")
                    .unwrap()
                    .alpns(vec![super::super::ALPN.to_vec()])
                    .transport_config(
                        QuicTransportConfig::builder()
                            .stream_receive_window(32_768u32.into())
                            .receive_window(65_536u32.into())
                            .send_window(4 * 1024 * 1024)
                            .build(),
                    )
            };
            let (client_endpoint, server_endpoint) = tokio::time::timeout(TEST_TIMEOUT, async {
                tokio::join!(endpoint().bind(), endpoint().bind())
            })
            .await
            .unwrap();
            let client_endpoint = client_endpoint.unwrap();
            let server_endpoint = server_endpoint.unwrap();
            let (client, server) = tokio::time::timeout(TEST_TIMEOUT, async {
                tokio::join!(
                    client_endpoint.connect(server_endpoint.addr(), super::super::ALPN),
                    async { server_endpoint.accept().await.unwrap().await }
                )
            })
            .await
            .unwrap();
            Self {
                client_endpoint,
                server_endpoint,
                client: client.unwrap(),
                server: server.unwrap(),
            }
        }

        async fn close(self) {
            self.client.close(0u32.into(), b"test complete");
            self.server.close(0u32.into(), b"test complete");
            tokio::time::timeout(TEST_TIMEOUT, async {
                tokio::join!(self.client_endpoint.close(), self.server_endpoint.close());
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn quic_http_tracker_waits_for_buffered_response_tail_acknowledgement() {
        let pair = QuicPair::new().await;
        let body = vec![b'x'; 256 * 1024 + 37];
        let response_body = body.clone();
        let consumed = Arc::new(Notify::new());
        let consumed_handler = consumed.clone();
        let router = Router::new().route(
            "/tail",
            get(move || {
                let body = response_body.clone();
                let consumed = consumed_handler.clone();
                async move {
                    let chunks =
                        futures_util::stream::iter([Ok::<_, io::Error>(body), Ok(Vec::new())]);
                    Body::from_stream(chunks.inspect(move |chunk| {
                        if chunk.as_ref().is_ok_and(Vec::is_empty) {
                            consumed.notify_one();
                        }
                    }))
                }
            }),
        );
        let streams = TaskTracker::new();
        let server = pair.server.clone();
        let task = streams.spawn(async move {
            let (send, recv) = server.accept_bi().await.unwrap();
            serve_stream(recv, send, router, CancellationToken::new()).await
        });
        streams.close();
        let (mut send, mut recv) = pair.client.open_bi().await.unwrap();
        send.write_all(b"GET /tail HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        send.shutdown().await.unwrap();
        tokio::time::timeout(TEST_TIMEOUT, consumed.notified())
            .await
            .expect("HTTP must have consumed full response body while receive window still blocks tail ack");
        assert!(
            tokio::time::timeout(TEST_DRAIN_TIMEOUT * 2, streams.wait())
                .await
                .is_err(),
            "receive window not released, queued HTTP response tail cannot be fully acked yet"
        );
        let mut response = Vec::new();
        tokio::time::timeout(
            TEST_TIMEOUT,
            AsyncReadExt::read_to_end(&mut recv, &mut response),
        )
        .await
        .unwrap()
        .unwrap();
        tokio::time::timeout(TEST_TIMEOUT, streams.wait())
            .await
            .unwrap();
        task.await.unwrap().unwrap();
        // Streaming bodies use chunked encoding; verify that both the data chunk and the terminating chunk are complete.
        let separator = response
            .windows(4)
            .position(|part| part == b"\r\n\r\n")
            .unwrap();
        let payload = &response[separator + 4..];
        let chunk_header = format!("{:X}\r\n", body.len());
        assert!(payload.starts_with(chunk_header.as_bytes()));
        assert_eq!(
            &payload[chunk_header.len()..chunk_header.len() + body.len()],
            &body
        );
        assert_eq!(
            &payload[chunk_header.len() + body.len()..],
            b"\r\n0\r\n\r\n"
        );
        pair.close().await;
    }

    #[tokio::test]
    async fn quic_peer_stop_finishes_send_tracking_without_waiting_for_shutdown() {
        let pair = QuicPair::new().await;
        let router = Router::new().route("/tail", get(|| async { vec![b'x'; 256 * 1024] }));
        let server = pair.server.clone();
        let task = tokio::spawn(async move {
            let (send, recv) = server.accept_bi().await.unwrap();
            serve_stream(recv, send, router, CancellationToken::new()).await
        });
        let (mut send, mut recv) = pair.client.open_bi().await.unwrap();
        recv.stop(9u32.into()).unwrap();
        send.write_all(b"GET /tail HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        send.shutdown().await.unwrap();
        let _result = tokio::time::timeout(TEST_TIMEOUT, task)
            .await
            .expect("peer STOP must terminate send-ack wait")
            .unwrap();
        pair.close().await;
    }

    #[tokio::test]
    async fn quic_upgraded_stream_stays_tracked_until_shared_shutdown_without_waiting_for_sockets()
    {
        let pair = QuicPair::new().await;
        let shutdown = CancellationToken::new();
        let sockets = TaskTracker::new();
        let sockets_handler = sockets.clone();
        let shutdown_handler = shutdown.clone();
        let router = Router::new().route(
            "/ws",
            get(move |upgrade: WebSocketUpgrade| {
                let guard = sockets_handler.token();
                let shutdown = shutdown_handler.clone();
                async move {
                    upgrade.on_upgrade(move |mut socket| async move {
                        let _guard = guard;
                        loop {
                            tokio::select! {
                                _ = shutdown.cancelled() => {
                                    let _ = socket.send(ServerMessage::Close(None)).await;
                                    return;
                                }
                                message = socket.recv() => match message {
                                    Some(Ok(ServerMessage::Text(text))) => {
                                        if socket.send(ServerMessage::Text(text)).await.is_err() {
                                            return;
                                        }
                                    }
                                    Some(Ok(ServerMessage::Close(_))) | None | Some(Err(_)) => return,
                                    _ => {}
                                }
                            }
                        }
                    })
                }
            }),
        );
        let streams = TaskTracker::new();
        let server = pair.server.clone();
        let stream_shutdown = shutdown.clone();
        let task = streams.spawn(async move {
            let (send, recv) = server.accept_bi().await.unwrap();
            serve_stream(recv, send, router, stream_shutdown).await
        });
        streams.close();
        let (send, recv) = pair.client.open_bi().await.unwrap();
        let (mut socket, response) = tokio::time::timeout(
            TEST_TIMEOUT,
            tokio_tungstenite::client_async("ws://local/ws", QuicIo::new(recv, send)),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
        assert!(
            tokio::time::timeout(TEST_DRAIN_TIMEOUT * 2, streams.wait())
                .await
                .is_err(),
            "unfinished send stream must still be tracked after HTTP upgrade returns"
        );
        socket
            .send(Message::Text("still-open".into()))
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(TEST_TIMEOUT, socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            Message::Text("still-open".into())
        );
        shutdown.cancel();
        // Same order as the top level: wait for streams first, then sockets, so they never wait on each other.
        tokio::time::timeout(TEST_TIMEOUT, streams.wait())
            .await
            .unwrap();
        task.await.unwrap().unwrap();
        sockets.close();
        tokio::time::timeout(TEST_TIMEOUT, sockets.wait())
            .await
            .unwrap();
        assert!(matches!(
            tokio::time::timeout(TEST_TIMEOUT, socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            Message::Close(_)
        ));
        drop(socket);
        pair.close().await;
    }

    #[tokio::test]
    async fn shutdown_releases_incomplete_headers_without_waiting_for_client() {
        let (mut client, server) = tokio::io::duplex(4096);
        let shutdown = CancellationToken::new();
        let mut driver = tokio::spawn(serve_io(
            server,
            Router::new(),
            shutdown.clone(),
            TEST_DRAIN_TIMEOUT,
        ));
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: incom")
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(25), &mut driver)
                .await
                .is_err()
        );
        shutdown.cancel();
        let result = tokio::time::timeout(TEST_TIMEOUT, driver)
            .await
            .expect("should not wait for client to complete request headers")
            .unwrap();
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        let mut response = Vec::new();
        tokio::time::timeout(TEST_TIMEOUT, client.read_to_end(&mut response))
            .await
            .expect("stream should end after exit")
            .unwrap();
    }

    #[tokio::test]
    async fn shutdown_bounds_inflight_request_with_incomplete_body() {
        let entered = Arc::new(Notify::new());
        let notify = entered.clone();
        let router = Router::new().route(
            "/body",
            post(move |body: Body| {
                let entered = notify.clone();
                async move {
                    entered.notify_one();
                    let _ = axum::body::to_bytes(body, 1024).await;
                    StatusCode::NO_CONTENT
                }
            }),
        );
        let (mut client, server) = tokio::io::duplex(4096);
        let shutdown = CancellationToken::new();
        let driver = tokio::spawn(serve_io(
            server,
            router,
            shutdown.clone(),
            TEST_DRAIN_TIMEOUT,
        ));
        client
            .write_all(b"POST /body HTTP/1.1\r\nHost: test\r\nContent-Length: 100\r\n\r\nx")
            .await
            .unwrap();
        tokio::time::timeout(TEST_TIMEOUT, entered.notified())
            .await
            .expect("handler should have started reading incomplete request body");
        shutdown.cancel();
        let error = tokio::time::timeout(TEST_TIMEOUT, driver)
            .await
            .expect("slow request must exit within bound")
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn complete_request_survives_client_write_half_close() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let entered_handler = entered.clone();
        let release_handler = release.clone();
        let router = Router::new().route(
            "/response",
            get(move || {
                let entered = entered_handler.clone();
                let release = release_handler.clone();
                async move {
                    entered.notify_one();
                    release.notified().await;
                    "half-close-response"
                }
            }),
        );
        let (mut client, server) = tokio::io::duplex(4096);
        let driver = tokio::spawn(serve_io(
            server,
            router,
            CancellationToken::new(),
            TEST_DRAIN_TIMEOUT,
        ));
        client
            .write_all(b"GET /response HTTP/1.1\r\nHost: test\r\n\r\n")
            .await
            .unwrap();
        tokio::time::timeout(TEST_TIMEOUT, entered.notified())
            .await
            .unwrap();
        client.shutdown().await.unwrap();
        release.notify_one();
        let mut response = Vec::new();
        tokio::time::timeout(TEST_TIMEOUT, client.read_to_end(&mut response))
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(TEST_TIMEOUT, driver)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let response = String::from_utf8(response).unwrap();
        assert!(response.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(response.ends_with("half-close-response"));
    }

    #[tokio::test]
    async fn standard_upgrade_outlives_http_driver_and_uses_router_shutdown() {
        let shutdown = CancellationToken::new();
        let sockets = TaskTracker::new();
        let sockets_handler = sockets.clone();
        let shutdown_handler = shutdown.clone();
        let router = Router::new().route(
            "/ws",
            get(move |upgrade: WebSocketUpgrade| {
                let guard = sockets_handler.token();
                let shutdown = shutdown_handler.clone();
                async move {
                    upgrade.on_upgrade(move |mut socket| async move {
                        let _guard = guard;
                        loop {
                            tokio::select! {
                                _ = shutdown.cancelled() => {
                                    let _ = socket.send(ServerMessage::Close(None)).await;
                                    return;
                                }
                                message = socket.recv() => match message {
                                    Some(Ok(ServerMessage::Text(text))) => {
                                        if socket.send(ServerMessage::Text(text)).await.is_err() {
                                            return;
                                        }
                                    }
                                    Some(Ok(ServerMessage::Close(_))) | None | Some(Err(_)) => return,
                                    _ => {}
                                }
                            }
                        }
                    })
                }
            }),
        );
        let (client, server) = tokio::io::duplex(4096);
        let driver = tokio::spawn(serve_io(
            server,
            router,
            shutdown.clone(),
            TEST_DRAIN_TIMEOUT,
        ));
        // Use a real client handshake and frame codec; a hand-written 101 response is not an acceptable substitute.
        let (mut socket, response) = tokio::time::timeout(
            TEST_TIMEOUT,
            tokio_tungstenite::client_async("ws://local/ws", client),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
        assert!(
            response.headers()["connection"]
                .to_str()
                .unwrap()
                .eq_ignore_ascii_case("upgrade")
        );
        tokio::time::timeout(TEST_TIMEOUT, driver)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(sockets.len(), 1);
        assert!(
            tokio::time::timeout(TEST_DRAIN_TIMEOUT * 2, socket.next())
                .await
                .is_err()
        );
        socket
            .send(Message::Text("still-open".into()))
            .await
            .unwrap();
        let echoed = tokio::time::timeout(TEST_TIMEOUT, socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(echoed, Message::Text("still-open".into()));
        shutdown.cancel();
        assert!(matches!(
            tokio::time::timeout(TEST_TIMEOUT, socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            Message::Close(_)
        ));
        sockets.close();
        tokio::time::timeout(TEST_TIMEOUT, sockets.wait())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn malformed_http_propagates_driver_error() {
        let (mut client, server) = tokio::io::duplex(4096);
        let driver = tokio::spawn(serve_io(
            server,
            Router::new(),
            CancellationToken::new(),
            TEST_DRAIN_TIMEOUT,
        ));
        client.write_all(b"BAD REQUEST LINE\r\n\r\n").await.unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(TEST_TIMEOUT, client.read_to_end(&mut response))
            .await
            .unwrap()
            .unwrap();
        let error = tokio::time::timeout(TEST_TIMEOUT, driver)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Other);
        assert!(
            String::from_utf8(response)
                .unwrap()
                .starts_with("HTTP/1.1 400")
        );
    }
}
