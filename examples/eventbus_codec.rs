//! 在应用边界处理二进制报价协议，EventBus 内传递类型化请求和回复。
//! cargo run --example eventbus_codec
mod support;

use std::collections::HashMap;
use std::future::{Ready, ready};
use vertx_rs::{
    Codec, Processor, RequestAdapter, RequestAddress, RequestMessage, Result, Verticle, Vertx,
    VertxError,
};

const QUOTE: RequestAddress<QuoteRequest, Quote> = RequestAddress::new("catalog.quote");

struct QuoteRequest {
    lines: Vec<LineItem>,
}

struct LineItem {
    sku: u16,
    quantity: u16,
}

struct Quote {
    total_units: u32,
    total_cents: u64,
}

mod wire {
    use super::{LineItem, Quote, QuoteRequest};
    use vertx_rs::{Codec, Result, VertxError};

    const VERSION: u8 = 1;
    const MAX_LINES: u8 = 16;

    pub(super) struct RequestCodec;
    pub(super) struct ReplyCodec;

    // Version and count, followed by count pairs of big-endian SKU and quantity.
    impl Codec<QuoteRequest> for RequestCodec {
        fn encode(&self, request: QuoteRequest) -> Result<Vec<u8>> {
            let count = u8::try_from(request.lines.len())
                .ok()
                .filter(|count| (1..=MAX_LINES).contains(count))
                .ok_or_else(|| VertxError::Other("invalid quote line count or length".into()))?;
            let mut bytes = Vec::with_capacity(2 + usize::from(count) * 4);
            bytes.extend([VERSION, count]);
            for line in request.lines {
                bytes.extend(line.sku.to_be_bytes());
                bytes.extend(line.quantity.to_be_bytes());
            }
            Ok(bytes)
        }

        fn decode(&self, frame: &[u8]) -> Result<QuoteRequest> {
            let &[version, count, ref payload @ ..] = frame else {
                return Err(VertxError::Other("quote header is incomplete".into()));
            };
            if version != VERSION {
                return Err(VertxError::Other("unsupported quote version".into()));
            }
            let (lines, remainder) = payload.as_chunks::<4>();
            if !(1..=MAX_LINES).contains(&count)
                || lines.len() != usize::from(count)
                || !remainder.is_empty()
            {
                return Err(VertxError::Other(
                    "invalid quote line count or length".into(),
                ));
            }
            let lines = lines
                .iter()
                .map(|&[sku_hi, sku_lo, qty_hi, qty_lo]| LineItem {
                    sku: u16::from_be_bytes([sku_hi, sku_lo]),
                    quantity: u16::from_be_bytes([qty_hi, qty_lo]),
                })
                .collect();
            Ok(QuoteRequest { lines })
        }
    }

    // Version, total units (u32) and total cents (u64), both big-endian.
    impl Codec<Quote> for ReplyCodec {
        fn encode(&self, quote: Quote) -> Result<Vec<u8>> {
            let mut frame = Vec::with_capacity(13);
            frame.push(VERSION);
            frame.extend(quote.total_units.to_be_bytes());
            frame.extend(quote.total_cents.to_be_bytes());
            Ok(frame)
        }

        fn decode(&self, frame: &[u8]) -> Result<Quote> {
            match frame {
                [VERSION, a, b, c, d, e, f, g, h, i, j, k, l] => Ok(Quote {
                    total_units: u32::from_be_bytes([*a, *b, *c, *d]),
                    total_cents: u64::from_be_bytes([*e, *f, *g, *h, *i, *j, *k, *l]),
                }),
                _ => Err(VertxError::Other("invalid quote reply".into())),
            }
        }
    }
}

struct Catalog;

impl Verticle for Catalog {
    async fn start(&mut self, vertx: &Vertx) -> Result<()> {
        let processor = QuoteProcessor {
            prices: HashMap::from([(101, 1299), (202, 450)]),
        };
        vertx
            .event_bus()
            .request_consumer(&QUOTE)?
            .processor(processor)?;
        Ok(())
    }
}

struct QuoteProcessor {
    prices: HashMap<u16, u32>,
}

impl Processor<RequestMessage<QuoteRequest, Quote>> for QuoteProcessor {
    type Future = Ready<Result<()>>;

    fn process(&mut self, request: RequestMessage<QuoteRequest, Quote>) -> Self::Future {
        let reply = match self.quote(request.body()) {
            Ok(quote) => request.reply(quote),
            Err(VertxError::RecipientFailure { code, message }) => request.fail(code, message),
            Err(error) => Err(error),
        };
        ready(support::ignore_late_reply(reply))
    }
}

impl QuoteProcessor {
    fn quote(&self, request: &QuoteRequest) -> Result<Quote> {
        let mut total_units = 0;
        let mut total_cents = 0;
        for line in &request.lines {
            if line.quantity == 0 {
                return Err(VertxError::RecipientFailure {
                    code: 422,
                    message: "quantity must be positive".into(),
                });
            }
            let Some(&unit_price) = self.prices.get(&line.sku) else {
                return Err(VertxError::RecipientFailure {
                    code: 404,
                    message: format!("unknown SKU {}", line.sku),
                });
            };
            total_units += u32::from(line.quantity);
            total_cents += u64::from(unit_price) * u64::from(line.quantity);
        }
        Ok(Quote {
            total_units,
            total_cents,
        })
    }
}

async fn run(vertx: &Vertx) -> Result<()> {
    vertx.deploy(Catalog).await?;
    let adapter = RequestAdapter::builder(&vertx.event_bus(), QUOTE)
        .request_codec(wire::RequestCodec)
        .reply_codec(wire::ReplyCodec)
        .build();

    // Two units of SKU 101 and three units of SKU 202.
    let order = [1, 2, 0, 101, 0, 2, 0, 202, 0, 3];
    let encoded_order = wire::RequestCodec.encode(QuoteRequest {
        lines: vec![
            LineItem {
                sku: 101,
                quantity: 2,
            },
            LineItem {
                sku: 202,
                quantity: 3,
            },
        ],
    })?;
    assert_eq!(encoded_order, order);
    let reply = adapter.request(&order).await?;
    assert_eq!(reply, [1, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0x0f, 0x6c]);
    let quote = wire::ReplyCodec.decode(&reply)?;
    println!(
        "{} units quoted at {} cents",
        quote.total_units, quote.total_cents
    );

    assert!(matches!(
        adapter.request(&[2, 1, 0, 101, 0, 1]).await,
        Err(VertxError::Other(message)) if message == "unsupported quote version"
    ));
    assert!(matches!(
        adapter.request(&[1, 2, 0, 101, 0, 1]).await,
        Err(VertxError::Other(message)) if message == "invalid quote line count or length"
    ));
    assert!(matches!(
        adapter.request(&[1, 1, 0, 99, 0, 1]).await,
        Err(VertxError::RecipientFailure { code: 404, .. })
    ));
    assert!(matches!(
        adapter.request(&[1, 1, 0, 101, 0, 0]).await,
        Err(VertxError::RecipientFailure { code: 422, .. })
    ));
    println!("wire errors rejected at the boundary; business errors returned by the catalog");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    support::init_tracing();
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(1)
        .build()?;
    support::run_and_close(&vertx, run(&vertx)).await
}
