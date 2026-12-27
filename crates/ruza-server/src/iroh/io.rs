//! Adapts a pair of QUIC streams directly into a Tokio duplex byte stream.

use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};

use iroh::endpoint::{RecvStream, SendStream};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Adds no buffering; reads and writes are delegated to the receive and send halves.
///
/// `shutdown` only finishes the send half, and the receive half can keep reading; the transport finishing a send does not mean the peer acknowledged it.
/// Drop keeps the underlying semantics: the send half tries to finish, an unread receive half stops receiving, and the connection is never closed proactively.
pub(crate) struct QuicIo {
    recv: RecvStream,
    send: SendStream,
}

impl QuicIo {
    pub(crate) fn new(recv: RecvStream, send: SendStream) -> Self {
        Self { recv, send }
    }
}

impl AsyncRead for QuicIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        AsyncRead::poll_read(Pin::new(&mut self.get_mut().recv), cx, buf)
    }
}

impl AsyncWrite for QuicIo {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        AsyncWrite::poll_write(Pin::new(&mut self.get_mut().send), cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        AsyncWrite::poll_flush(Pin::new(&mut self.get_mut().send), cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        AsyncWrite::poll_shutdown(Pin::new(&mut self.get_mut().send), cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iroh::{
        Endpoint, RelayMode,
        endpoint::{Connection, QuicTransportConfig, ReadError, WriteError, presets},
    };
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::time::timeout;

    const ALPN: &[u8] = b"ruza/test/quic-io";
    const WINDOW: u32 = 32 * 1024;
    const DEADLINE: Duration = Duration::from_secs(15);

    struct Pair {
        client_endpoint: Endpoint,
        server_endpoint: Endpoint,
        client: Connection,
        server: Connection,
    }

    impl Pair {
        async fn new() -> Self {
            let endpoint = || {
                Endpoint::builder(presets::Minimal)
                    .relay_mode(RelayMode::Disabled)
                    .clear_ip_transports()
                    .bind_addr("127.0.0.1:0")
                    .unwrap()
                    .alpns(vec![ALPN.to_vec()])
                    .transport_config(
                        QuicTransportConfig::builder()
                            .stream_receive_window(WINDOW.into())
                            .receive_window((WINDOW * 2).into())
                            .send_window(u64::from(WINDOW * 2))
                            .build(),
                    )
            };
            let (client_endpoint, server_endpoint) = timeout(DEADLINE, async {
                tokio::join!(endpoint().bind(), endpoint().bind())
            })
            .await
            .expect("local Endpoint bind timed out");
            let client_endpoint = client_endpoint.unwrap();
            let server_endpoint = server_endpoint.unwrap();
            let (client, server) = timeout(DEADLINE, async {
                tokio::join!(
                    client_endpoint.connect(server_endpoint.addr(), ALPN),
                    async { server_endpoint.accept().await.unwrap().await }
                )
            })
            .await
            .expect("local QUIC handshake timed out");
            Self {
                client_endpoint,
                server_endpoint,
                client: client.unwrap(),
                server: server.unwrap(),
            }
        }

        async fn stream(&self) -> (QuicIo, SendStream, RecvStream) {
            timeout(DEADLINE, async {
                let (mut send, recv) = self.client.open_bi().await.unwrap();
                // QUIC only announces a new stream to the peer after its first byte is sent; consume this handshake byte before handing the stream to the test.
                send.write_all(&[0x5a]).await.unwrap();
                let (peer_send, mut peer_recv) = self.server.accept_bi().await.unwrap();
                let mut marker = [0];
                peer_recv.read_exact(&mut marker).await.unwrap();
                assert_eq!(marker, [0x5a]);
                (QuicIo::new(recv, send), peer_send, peer_recv)
            })
            .await
            .expect("local QUIC bidirectional stream creation timed out")
        }

        async fn close(self) {
            self.client.close(0u32.into(), b"test complete");
            self.server.close(0u32.into(), b"test complete");
            timeout(DEADLINE, async {
                tokio::join!(self.client_endpoint.close(), self.server_endpoint.close());
            })
            .await
            .expect("local Endpoint release timed out");
        }
    }

    fn bytes(length: usize, offset: u8) -> Vec<u8> {
        (0..length)
            .map(|index| (index % 251) as u8 ^ offset)
            .collect()
    }

    #[tokio::test]
    async fn transfers_both_directions_concurrently_beyond_flow_control_window() {
        let pair = Pair::new().await;
        let (client, send, recv) = pair.stream().await;
        let server = QuicIo::new(recv, send);
        let outgoing = bytes(WINDOW as usize * 33 + 19, 0x35);
        let response = bytes(WINDOW as usize * 35 + 37, 0xa7);
        let result = timeout(DEADLINE, async {
            let (mut client_read, mut client_write) = tokio::io::split(client);
            let (mut server_read, mut server_write) = tokio::io::split(server);
            let mut at_client = Vec::new();
            let mut at_server = Vec::new();
            tokio::try_join!(
                async {
                    client_write.write_all(&outgoing).await?;
                    client_write.flush().await?;
                    client_write.shutdown().await
                },
                async {
                    server_write.write_all(&response).await?;
                    server_write.flush().await?;
                    server_write.shutdown().await
                },
                client_read.read_to_end(&mut at_client),
                server_read.read_to_end(&mut at_server),
            )?;
            Ok::<_, io::Error>((at_client, at_server))
        })
        .await;
        pair.close().await;
        let (at_client, at_server) = result
            .expect("bidirectional flow-controlled transfer timed out")
            .unwrap();
        assert_eq!(at_server, outgoing);
        assert_eq!(at_client, response);
    }

    #[tokio::test]
    async fn sending_half_close_preserves_receiving_response() {
        let pair = Pair::new().await;
        let (mut client, send, recv) = pair.stream().await;
        let mut server = QuicIo::new(recv, send);
        let request = bytes(WINDOW as usize * 3 + 7, 0x12);
        let response = bytes(WINDOW as usize * 5 + 3, 0x89);
        let result = timeout(DEADLINE, async {
            tokio::try_join!(
                async {
                    client.write_all(&request).await?;
                    client.shutdown().await?;
                    let mut received = Vec::new();
                    client.read_to_end(&mut received).await?;
                    Ok::<_, io::Error>(received)
                },
                async {
                    let mut received = Vec::new();
                    server.read_to_end(&mut received).await?;
                    // The peer must read EOF on the send half before sending its response.
                    server.write_all(&response).await?;
                    server.shutdown().await?;
                    Ok::<_, io::Error>(received)
                },
            )
        })
        .await;
        pair.close().await;
        let (at_client, at_server) = result
            .expect("response read timed out after send half-close")
            .unwrap();
        assert_eq!(at_server, request);
        assert_eq!(at_client, response);
    }

    #[tokio::test]
    async fn peer_reset_and_stop_propagate_original_errors_without_hanging() {
        let pair = Pair::new().await;
        let (client, mut peer_send, mut peer_recv) = pair.stream().await;
        peer_send.reset(7u32.into()).unwrap();
        peer_recv.stop(9u32.into()).unwrap();
        let result = timeout(DEADLINE, async {
            let (mut read, mut write) = tokio::io::split(client);
            let mut received = Vec::new();
            // The payload exceeds the receive window, so writes cannot all complete before STOP arrives.
            let outgoing = bytes(WINDOW as usize * 8, 0x42);
            tokio::join!(read.read_to_end(&mut received), write.write_all(&outgoing))
        })
        .await;
        pair.close().await;
        let (read, write) = result.expect("peer reset/stop did not wake adapted stream");
        let read = read.unwrap_err();
        let write = write.unwrap_err();
        assert_eq!(read.kind(), io::ErrorKind::ConnectionReset);
        assert_eq!(write.kind(), io::ErrorKind::ConnectionReset);
        assert!(
            matches!(read.get_ref().and_then(|error| error.downcast_ref::<ReadError>()), Some(ReadError::Reset(code)) if *code == 7u32.into())
        );
        assert!(
            matches!(write.get_ref().and_then(|error| error.downcast_ref::<WriteError>()), Some(WriteError::Stopped(code)) if *code == 9u32.into())
        );
    }

    #[tokio::test]
    async fn dropping_adapter_finishes_send_and_stops_unread_receive() {
        let pair = Pair::new().await;
        let (mut client, peer_send, mut peer_recv) = pair.stream().await;
        let outgoing = bytes(4097, 0x54);
        client.write_all(&outgoing).await.unwrap();
        drop(client);
        let result = timeout(DEADLINE, async {
            let mut received = Vec::new();
            let (read, stopped) = tokio::join!(
                AsyncReadExt::read_to_end(&mut peer_recv, &mut received),
                peer_send.stopped(),
            );
            read.unwrap();
            (received, stopped.unwrap())
        })
        .await;
        drop(peer_recv);
        drop(peer_send);
        pair.close().await;
        let (received, stopped) = result.expect("Drop did not release peer waiting stream half");
        assert_eq!(received, outgoing);
        assert_eq!(stopped, Some(0u32.into()));
    }
}
