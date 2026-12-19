//! 两个字节表示商品数量。解码后交给报价服务，返回四字节的总价。
//! cargo run -p vertx-rs-codec --example eventbus_codec

use vertx_rs::eventbus::{Request, RequestAddress};
use vertx_rs::{EventLoopContext, Result, Verticle, Vertx, VertxError};
use vertx_rs_codec::{ByteRequestAdapter, Codec, U32BeCodec};

struct Quantity(u16);

const QUOTE: RequestAddress<Quantity, u32> = RequestAddress::new("quote");
const UNIT_CENTS: u32 = 450;

mod wire {
    use super::Quantity;
    use vertx_rs::{Result, VertxError};
    use vertx_rs_codec::Codec;

    pub(super) struct QuantityCodec;

    impl Codec<Quantity> for QuantityCodec {
        fn encode(&self, quantity: Quantity) -> Result<Vec<u8>> {
            Ok(quantity.0.to_be_bytes().to_vec())
        }

        fn decode(&self, bytes: &[u8]) -> Result<Quantity> {
            let pair = bytes
                .try_into()
                .map_err(|_| VertxError::other("数量需要两个字节"))?;
            Ok(Quantity(u16::from_be_bytes(pair)))
        }
    }
}

fn quote(request: Request<Quantity, u32>) -> Result<()> {
    let units = request.body().0;
    if units == 0 {
        return request.fail(422, "数量必须大于零");
    }
    request.reply(u32::from(units) * UNIT_CENTS)
}

struct Quote;

impl Verticle for Quote {
    async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
        let event_bus = ctx.vertx().event_bus();
        event_bus.consumer(&QUOTE)?.register(quote)?;
        Ok(())
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx.deploy(Quote).await?;
    let event_bus = vertx.event_bus();
    let adapter =
        ByteRequestAdapter::with_codecs(&event_bus, QUOTE, wire::QuantityCodec, U32BeCodec);

    let order = wire::QuantityCodec.encode(Quantity(3))?;
    let reply = adapter.request(&order).await?;
    let cents = U32BeCodec.decode(&reply)?;
    assert_eq!(cents, 1350);
    println!("3 件商品共 {cents} 分");

    // 一个字节无法解码。两个零字节能解码，但数量为零，服务会拒绝。
    assert!(matches!(
        adapter.request(&[0]).await,
        Err(VertxError::Other(_))
    ));
    assert!(matches!(
        adapter.request(&[0, 0]).await,
        Err(VertxError::RequestRejected { code: 422, .. })
    ));
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let vertx = Vertx::try_new()?;
    let result = run(&vertx).await;
    let closed = vertx.close().await;
    result.and(closed)
}
