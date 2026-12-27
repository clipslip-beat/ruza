//! Forwards raw local TCP bytes to an iroh service identified by a trusted public key,
//! and pushes/pulls content-addressed workspace bundles over `ruza/v1/sync`.

use iroh::{Endpoint, EndpointAddr, EndpointId, RelayMap, RelayMode, RelayUrl, endpoint::presets};
use ruza::network::{
    PairingTicket, WorkspaceSyncClient, apply_workspace_bundle, pack_workspace_files,
};
use ruza_server::iroh::{ALPN, key::load_or_create};
use std::{future::Future, io, net::SocketAddr, path::Path, time::Duration};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
    task::JoinSet,
};

const MAX_CONNECTIONS: usize = 64;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

pub fn identity(key: &Path) -> io::Result<EndpointId> {
    if key.as_os_str().is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "key path must not be empty",
        ));
    }
    Ok(load_or_create(key)?.public())
}

fn resolve_target(
    endpoint: Option<EndpointId>,
    ticket: Option<&str>,
    relay: Option<RelayUrl>,
) -> io::Result<(EndpointAddr, Option<RelayUrl>)> {
    match (endpoint, ticket) {
        (Some(_), Some(_)) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "pass either --endpoint or --ticket, not both",
        )),
        (None, None) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "pass --endpoint or --ticket",
        )),
        (Some(target), None) => {
            let mut addr = EndpointAddr::new(target);
            if let Some(url) = relay.clone() {
                addr = addr.with_relay_url(url);
            }
            Ok((addr, relay))
        }
        (None, Some(raw)) => {
            let parsed = PairingTicket::decode(raw)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
            let ticket_relay = parsed
                .relay_url()
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
            let effective_relay = relay.or(ticket_relay);
            let mut addr = parsed
                .endpoint_addr()
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
            if let Some(url) = effective_relay.clone() {
                addr = addr.with_relay_url(url);
            }
            Ok((addr, effective_relay))
        }
    }
}

pub async fn run(
    target: Option<EndpointId>,
    ticket: Option<String>,
    key: &Path,
    bind: SocketAddr,
    relay: Option<RelayUrl>,
) -> io::Result<()> {
    if !bind.ip().is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "remote only allows loopback listening",
        ));
    }
    if key.as_os_str().is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "key path must not be empty",
        ));
    }
    let (target_addr, effective_relay) = resolve_target(target, ticket.as_deref(), relay)?;
    // Bind the listening port first so an invalid configuration or port conflict never produces an identity file.
    let listener = TcpListener::bind(bind).await?;
    let mut builder = Endpoint::builder(presets::N0).secret_key(load_or_create(key)?);
    if let Some(relay) = effective_relay {
        builder = builder.relay_mode(RelayMode::Custom(RelayMap::from(relay)));
    }
    let endpoint = builder.bind().await.map_err(io::Error::other)?;
    println!("http://{}", listener.local_addr()?);
    println!("{}", endpoint.id());
    serve(listener, endpoint, target_addr, shutdown_signal()).await
}

pub async fn sync_push(
    target: Option<EndpointId>,
    ticket: Option<String>,
    key: &Path,
    relay: Option<RelayUrl>,
    root: &Path,
    paths: Vec<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let (addr, effective_relay) = resolve_target(target, ticket.as_deref(), relay)?;
    let bundle = pack_workspace_files(root, &paths)?;
    let mut builder = Endpoint::builder(presets::N0).secret_key(load_or_create(key)?);
    if let Some(relay) = effective_relay {
        builder = builder.relay_mode(RelayMode::Custom(RelayMap::from(relay)));
    }
    let endpoint = builder.bind().await?;
    let client = WorkspaceSyncClient::new(endpoint.clone());
    let receipt = client.push_bundle(addr, bundle).await;
    endpoint.close().await;
    let receipt = receipt?;
    println!("{}", serde_json::to_string_pretty(&receipt)?);
    Ok(())
}

pub async fn sync_pull(
    target: Option<EndpointId>,
    ticket: Option<String>,
    key: &Path,
    relay: Option<RelayUrl>,
    out_dir: &Path,
    paths: Vec<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let (addr, effective_relay) = resolve_target(target, ticket.as_deref(), relay)?;
    let mut builder = Endpoint::builder(presets::N0).secret_key(load_or_create(key)?);
    if let Some(relay) = effective_relay {
        builder = builder.relay_mode(RelayMode::Custom(RelayMap::from(relay)));
    }
    let endpoint = builder.bind().await?;
    let client = WorkspaceSyncClient::new(endpoint.clone());
    let bundle = client.pull_bundle(addr, paths).await;
    endpoint.close().await;
    let bundle = bundle?;
    let receipt = apply_workspace_bundle(out_dir, &bundle)?;
    println!("{}", serde_json::to_string_pretty(&receipt)?);
    Ok(())
}

/// Each TCP connection maps to one QUIC bi stream; bytes are copied verbatim, no protocol or credential is inspected.
pub async fn serve<F>(
    listener: TcpListener,
    endpoint: Endpoint,
    target: EndpointAddr,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()> + Send,
{
    if !listener.local_addr()?.ip().is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "remote only allows loopback listening",
        ));
    }
    tokio::pin!(shutdown);
    let mut connections = JoinSet::new();
    let result = loop {
        tokio::select! {
            biased;
            _ = &mut shutdown => break Ok(()),
            result = connections.join_next(), if !connections.is_empty() => {
                if let Some(Err(error)) = result {
                    break Err(io::Error::other(error));
                }
            }
            accepted = listener.accept(), if connections.len() < MAX_CONNECTIONS => {
                let (socket, _) = match accepted {
                    Ok(socket) => socket,
                    Err(error) => break Err(error),
                };
                let endpoint = endpoint.clone();
                let target = target.clone();
                connections.spawn(async move {
                    if let Err(error) = forward(socket, endpoint, target).await {
                        tracing::debug!(target: "ruza_server", %error, "remote byte connection ended");
                    }
                });
            }
        }
    };
    drop(listener);
    // Active WebSockets have no lifetime limit; a bounded drain deadline starts only after the shutdown signal.
    if tokio::time::timeout(DRAIN_TIMEOUT, async {
        while connections.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    }
    endpoint.close().await;
    result
}

async fn forward(socket: TcpStream, endpoint: Endpoint, target: EndpointAddr) -> io::Result<()> {
    let (connection, mut send, mut recv) = tokio::time::timeout(CONNECT_TIMEOUT, async {
        let connection = endpoint
            .connect(target, ALPN)
            .await
            .map_err(io::Error::other)?;
        let (send, recv) = connection.open_bi().await.map_err(io::Error::other)?;
        Ok::<_, io::Error>((connection, send, recv))
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "iroh connection timed out"))??;
    let (mut read, mut write) = socket.into_split();
    let upload = async {
        tokio::io::copy(&mut read, &mut send).await?;
        send.shutdown().await?;
        Ok::<_, io::Error>(())
    };
    let download = async {
        tokio::io::copy(&mut recv, &mut write).await?;
        write.shutdown().await?;
        Ok::<_, io::Error>(())
    };
    tokio::try_join!(upload, download)?;
    // Keep the connection after the FIN is written until the peer acknowledges the sent data or the bounded wait ends.
    let _ = tokio::time::timeout(DRAIN_TIMEOUT, send.stopped()).await;
    drop(connection);
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    if let Ok(mut terminate) =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = terminate.recv() => {},
        }
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}
