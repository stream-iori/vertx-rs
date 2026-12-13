//! 在类型化请求地址上传输字节，调用方和消费任务各自编解码四字节大端整数。
//! cargo run -p vertx-rs-codec --example eventbus_bytes

mod support;

use vertx_rs_codec::ByteRequestAdapter;

use vertx_rs::{
    EventLoopContext, Result, Verticle, Vertx, VertxError, VertxRuntime, eventbus::Request,
    eventbus::RequestAddress,
};

const DOUBLE: RequestAddress<Vec<u8>, Vec<u8>> = RequestAddress::new("bytes.double");

fn encode(value: u32) -> Vec<u8> {
    value.to_be_bytes().to_vec()
}

fn decode(bytes: &[u8]) -> Option<u32> {
    let bytes: [u8; 4] = bytes.try_into().ok()?;
    Some(u32::from_be_bytes(bytes))
}

struct Double;
impl Verticle for Double {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        ctx.vertx().event_bus().on_request(&DOUBLE, double)?;
        Ok(())
    }
}

fn double(request: Request<Vec<u8>, Vec<u8>>) -> Result<()> {
    let Some(value) = decode(request.body()) else {
        return support::ignore_late_reply(request.fail(400, "expected exactly four bytes"));
    };
    let reply = match value.checked_mul(2) {
        Some(doubled) => request.reply(encode(doubled)),
        None => request.fail(422, "result exceeds u32"),
    };
    support::ignore_late_reply(reply)
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx.deploy(Double).await?;
    let adapter = ByteRequestAdapter::new(&vertx.event_bus(), DOUBLE);
    let response = adapter.request(&encode(21)).await?;
    assert_eq!(decode(&response), Some(42));

    let malformed = adapter.request(&[1, 2, 3]).await;
    assert!(matches!(
        malformed,
        Err(VertxError::RequestRejected { code: 400, .. })
    ));
    println!("21 encoded and decoded as 42; malformed input rejected");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    support::run_and_close(&mut runtime, run).await
}
