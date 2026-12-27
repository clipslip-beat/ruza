//! Test-only TCP-to-iroh byte bridge; HTTP/WS data is never parsed, rewritten or replaced.
#![allow(dead_code)]
use iroh::{Endpoint, EndpointAddr, RelayMode, endpoint::presets};
use ruza::Runtime;
use ruza_server::{IrohTransport, ServerConfig, serve_with_iroh_shutdown};
use std::{io, sync::Arc, time::Duration};
use tokio::{
    io::AsyncWriteExt,
    net::TcpListener,
    task::{JoinHandle, JoinSet},
};
use tokio_util::sync::CancellationToken;

pub async fn endpoint() -> Endpoint {
    Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .bind_addr("127.0.0.1:0")
        .unwrap()
        .bind()
        .await
        .unwrap()
}

pub async fn bridge(
    listener: TcpListener,
    client: Endpoint,
    server: EndpointAddr,
    stop: CancellationToken,
) -> io::Result<()> {
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            _=stop.cancelled()=>break,
            result=tasks.join_next(), if !tasks.is_empty()=>{let _=result;},
            accepted=listener.accept()=>{
                let(socket,_)=accepted?;let client=client.clone();let server=server.clone();
                tasks.spawn(async move {
                    let connection=client.connect(server,b"ruza/v1/http").await.map_err(io::Error::other)?;
                    let(mut send,mut recv)=connection.open_bi().await.map_err(io::Error::other)?;
                    let(mut reader,mut writer)=socket.into_split();
                    let upload=async {tokio::io::copy(&mut reader,&mut send).await?;send.shutdown().await?;Ok::<_,io::Error>(())};
                    let download=async {tokio::io::copy(&mut recv,&mut writer).await?;writer.shutdown().await?;Ok::<_,io::Error>(())};
                    tokio::try_join!(upload,download)?;
                    drop(connection);
                    Ok::<_,io::Error>(())
                });
            }
        }
    }
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    Ok(())
}

pub struct Fixture {
    pub tcp_base: String,
    pub iroh_base: String,
    pub runtime: Arc<Runtime>,
    pub client_endpoint: Endpoint,
    pub server_addr: EndpointAddr,
    pub server_endpoint: Endpoint,
    pub stop: CancellationToken,
    server: Option<JoinHandle<io::Result<()>>>,
    bridge_task: Option<JoinHandle<io::Result<()>>>,
    bridge_stop: CancellationToken,
}
impl Fixture {
    pub async fn start(runtime: Arc<Runtime>, config: ServerConfig) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        Self::with_bridge(listener, runtime, config).await
    }
    pub async fn with_bridge(
        bridge_listener: TcpListener,
        runtime: Arc<Runtime>,
        config: ServerConfig,
    ) -> Self {
        let tcp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tcp_base = format!("http://{}", tcp_listener.local_addr().unwrap());
        let iroh_base = format!("http://{}", bridge_listener.local_addr().unwrap());
        let client_endpoint = endpoint().await;
        let server_endpoint = endpoint().await;
        let server_addr = server_endpoint.addr();
        let transport =
            IrohTransport::new(server_endpoint.clone(), vec![client_endpoint.id()]).unwrap();
        let stop = CancellationToken::new();
        let signal = stop.clone();
        let server = tokio::spawn(serve_with_iroh_shutdown(
            tcp_listener,
            runtime.clone(),
            config,
            transport,
            signal.cancelled_owned(),
        ));
        let bridge_stop = CancellationToken::new();
        let bridge_task = tokio::spawn(bridge(
            bridge_listener,
            client_endpoint.clone(),
            server_addr.clone(),
            bridge_stop.clone(),
        ));
        Self {
            tcp_base,
            iroh_base,
            runtime,
            client_endpoint,
            server_addr,
            server_endpoint,
            stop,
            server: Some(server),
            bridge_task: Some(bridge_task),
            bridge_stop,
        }
    }
    pub async fn wait_server(&mut self) -> io::Result<()> {
        tokio::time::timeout(Duration::from_secs(12), self.server.take().unwrap())
            .await
            .expect("dual-transport shutdown timed out")
            .unwrap()
    }
    pub async fn shutdown(mut self) {
        self.stop.cancel();
        if self.server.is_some() {
            self.wait_server().await.unwrap();
        }
        self.bridge_stop.cancel();
        tokio::time::timeout(Duration::from_secs(2), self.bridge_task.take().unwrap())
            .await
            .expect("byte bridge shutdown timed out")
            .unwrap()
            .unwrap();
        self.client_endpoint.close().await;
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.stop.cancel();
        self.bridge_stop.cancel();
    }
}

pub async fn serve_contract_over_iroh(
    listener: TcpListener,
    runtime: Arc<Runtime>,
    config: ServerConfig,
    stop: CancellationToken,
) -> io::Result<()> {
    let fixture = Fixture::with_bridge(listener, runtime, config).await;
    stop.cancelled().await;
    fixture.shutdown().await;
    Ok(())
}

/// Map multiple local TCP connections onto different bi streams of the same QUIC connection.
pub async fn bridge_existing_connection(
    listener: TcpListener,
    connection: iroh::endpoint::Connection,
    stop: CancellationToken,
) -> io::Result<()> {
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            _=stop.cancelled()=>break,
            result=tasks.join_next(),if !tasks.is_empty()=>{let _=result;},
            accepted=listener.accept()=>{
                let(socket,_)=accepted?;let connection=connection.clone();
                tasks.spawn(async move{
                    let(mut send,mut recv)=connection.open_bi().await.map_err(io::Error::other)?;
                    let(mut reader,mut writer)=socket.into_split();
                    let upload=async{tokio::io::copy(&mut reader,&mut send).await?;send.shutdown().await?;Ok::<_,io::Error>(())};
                    let download=async{tokio::io::copy(&mut recv,&mut writer).await?;writer.shutdown().await?;Ok::<_,io::Error>(())};
                    tokio::try_join!(upload,download)?;Ok::<_,io::Error>(())
                });
            }
        }
    }
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    Ok(())
}
