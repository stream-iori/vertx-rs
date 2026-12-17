//! HTTP 示例和适配器集成测试共用的本机客户端。

use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub fn loopback() -> SocketAddr {
    (Ipv4Addr::LOCALHOST, 0).into()
}

pub async fn request(addr: SocketAddr) -> io::Result<String> {
    let exchange = async {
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
    };
    let limit = Duration::from_secs(5);

    tokio::time::timeout(limit, exchange)
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
}
