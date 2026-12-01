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
        let server = match options {
            Some(options) => serve_axum_with_options(vertx, addr, router, options).await?,
            None => serve_axum(vertx, addr, router).await?,
        };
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
    vertx
        .deploy(|| Http {
            startup: Some(startup),
        })
        .await?;
    started.await.map_err(|_| startup_channel_closed())
}

pub async fn request(addr: SocketAddr) -> io::Result<String> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut stream = TcpStream::connect(addr).await?;
        let request = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        stream.write_all(request).await?;

        let mut raw = String::new();
        stream.read_to_string(&mut raw).await?;
        let (headers, body) = raw
            .split_once("\r\n\r\n")
            .ok_or_else(|| io::Error::other("missing HTTP header terminator"))?;
        if !headers.starts_with("HTTP/1.1 200 ") {
            return Err(io::Error::other("expected HTTP 200"));
        }
        Ok(body.to_owned())
    })
    .await
    .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
}
