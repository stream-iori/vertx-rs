//! 在类型化请求地址上传输字节，调用方和消费任务各自编解码四字节大端整数。
//! cargo run --example eventbus_bytes
mod support;

use vertx_rs::{RequestAddress, RequestMessage, Result, Verticle, Vertx, VertxError};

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
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        // let bus = vertx.event_bus();
        // let consumer = bus.request_consumer(&DOUBLE)?;
        // consumer.handler(double)?;
        vertx
            .event_bus()
            .request_consumer(&DOUBLE)?
            .handler(double)?;
        Ok(())
    }
}

fn double(request: RequestMessage<Vec<u8>, Vec<u8>>) -> Result<()> {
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
    // let deployment = vertx.deploy(Double);
    // let deployment_result = deployment.await;
    // deployment_result?;
    vertx.deploy(Double).await?;
    let bus = vertx.event_bus();
    // let request = bus.request(&DOUBLE, encode(21));
    // let reply_result = request.await;
    // let response = reply_result?;
    let response = bus.request(&DOUBLE, encode(21)).await?;
    assert_eq!(decode(&response), Some(42));

    // let malformed_request = bus.request(&DOUBLE, vec![1, 2, 3]);
    // let malformed = malformed_request.await;
    let malformed = bus.request(&DOUBLE, vec![1, 2, 3]).await;
    assert!(matches!(
        malformed,
        Err(VertxError::RecipientFailure { code: 400, .. })
    ));
    println!("21 encoded and decoded as 42; malformed input rejected");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    // let scenario = run(&vertx);
    // let run_and_close = support::run_and_close(&vertx, scenario);
    // run_and_close.await
    support::run_and_close(&vertx, run(&vertx)).await
}
