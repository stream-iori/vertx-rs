//! HTTP 示例与适配器集成测试共用的启动和客户端代码。

use axum::Router;
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use vertx_rs::{ExecutionInfo, Result, TcpServer, TcpServerOptions, Verticle, Vertx, VertxError};
use vertx_rs_axum::{serve_axum, serve_axum_with_options};

struct HttpStartup {
    addr: SocketAddr,
    router: Router,
    options: Option<TcpServerOptions>,
    ready: oneshot::Sender<(TcpServer, ExecutionInfo)>,
}

struct Http {
    startup: Option<HttpStartup>,
}

impl Verticle for Http {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let HttpStartup {
            addr,
            router,
            options,
            ready,
        } = self.startup.take().expect("start called once");
        let startup_result = match options {
            Some(options) => {
                // let startup = serve_axum_with_options(vertx, addr, router, options);
                // startup.await
                serve_axum_with_options(vertx, addr, router, options).await
            }
            None => {
                // let startup = serve_axum(vertx, addr, router);
                // startup.await
                serve_axum(vertx, addr, router).await
            }
        };
        let server = startup_result?;
        let execution = ExecutionInfo::current().expect("managed start");
        ready
            .send((server, execution))
            .map_err(|_| startup_channel_closed())
    }
}

fn startup_channel_closed() -> VertxError {
    VertxError::Other("HTTP service startup channel closed".into())
}

pub fn loopback() -> SocketAddr {
    (Ipv4Addr::LOCALHOST, 0).into()
}

pub async fn deploy(
    vertx: &Vertx,
    addr: SocketAddr,
    router: Router,
    options: Option<TcpServerOptions>,
) -> Result<(TcpServer, ExecutionInfo)> {
    let (ready, started) = oneshot::channel();
    let startup = HttpStartup {
        addr,
        router,
        options,
        ready,
    };
    let create_http = || Http {
        startup: Some(startup),
    };
    // let deployment = vertx.deploy(create_http);
    // let deployment_result = deployment.await;
    // deployment_result?;
    vertx.deploy(create_http).await?;

    // let start_result = started.await;
    // start_result.map_err(|_| startup_channel_closed())
    started.await.map_err(|_| startup_channel_closed())
}

pub async fn request(addr: SocketAddr) -> io::Result<String> {
    let exchange = async {
        // let connecting = TcpStream::connect(addr);
        // let connect_result = connecting.await;
        // let mut stream = connect_result?;
        let mut stream = TcpStream::connect(addr).await?;

        let request = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        // let writing = stream.write_all(request);
        // let write_result = writing.await;
        // write_result?;
        stream.write_all(request).await?;

        let mut raw = String::new();
        // let reading = stream.read_to_string(&mut raw);
        // let read_result = reading.await;
        // read_result?;
        stream.read_to_string(&mut raw).await?;
        let (headers, body) = raw
            .split_once("\r\n\r\n")
            .ok_or_else(|| io::Error::other("missing HTTP header terminator"))?;
        if !headers.starts_with("HTTP/1.1 200 ") {
            return Err(io::Error::other("expected HTTP 200"));
        }
        Ok(body.to_owned())
    };
    let limit = Duration::from_secs(5);
    // let timed_exchange = tokio::time::timeout(limit, exchange);
    // let timeout_result = timed_exchange.await;
    // timeout_result.map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
    tokio::time::timeout(limit, exchange)
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
}
