#![doc = include_str!("../README.md")]
use vertx_rs::eventbus::{EventBus, RequestAddress, RequestOptions};
use vertx_rs::{Result, VertxError};

/// A byte representation of a typed value at an application protocol boundary.
pub trait Codec<T> {
    /// Encodes an owned value as bytes.
    fn encode(&self, value: T) -> Result<Vec<u8>>;

    /// Decodes bytes into an owned value.
    fn decode(&self, bytes: &[u8]) -> Result<T>;
}

/// Associates a type with its default byte representation.
pub trait DefaultCodec: Sized {
    /// Codec constructed when an adapter uses the default for this type.
    type Codec: Codec<Self> + Default;
}

/// Passes byte payloads through. Encoding returns the original vector.
#[derive(Default)]
pub struct BytesCodec;

impl Codec<Vec<u8>> for BytesCodec {
    fn encode(&self, value: Vec<u8>) -> Result<Vec<u8>> {
        Ok(value)
    }

    fn decode(&self, bytes: &[u8]) -> Result<Vec<u8>> {
        Ok(bytes.to_vec())
    }
}

impl DefaultCodec for Vec<u8> {
    type Codec = BytesCodec;
}

/// Encodes strings as UTF-8 and rejects invalid UTF-8 when decoding.
#[derive(Default)]
pub struct Utf8Codec;

impl Codec<String> for Utf8Codec {
    fn encode(&self, value: String) -> Result<Vec<u8>> {
        Ok(value.into_bytes())
    }

    fn decode(&self, bytes: &[u8]) -> Result<String> {
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|error| VertxError::other(format!("invalid UTF-8: {error}")))
    }
}

impl DefaultCodec for String {
    type Codec = Utf8Codec;
}

/// Encodes an unsigned 32-bit integer as four big-endian bytes.
#[derive(Default)]
pub struct U32BeCodec;

impl Codec<u32> for U32BeCodec {
    fn encode(&self, value: u32) -> Result<Vec<u8>> {
        Ok(value.to_be_bytes().to_vec())
    }

    fn decode(&self, bytes: &[u8]) -> Result<u32> {
        let bytes = bytes
            .try_into()
            .map_err(|_| VertxError::other("expected four bytes for u32"))?;
        Ok(u32::from_be_bytes(bytes))
    }
}

impl DefaultCodec for u32 {
    type Codec = U32BeCodec;
}

/// Byte boundary for one typed address.
pub struct ByteRequestAdapter<'a, Q, R, In, Out> {
    event_bus: EventBus,
    address: RequestAddress<'a, Q, R>,
    request_codec: In,
    reply_codec: Out,
}

impl<'a, Q, R> ByteRequestAdapter<'a, Q, R, Q::Codec, R::Codec>
where
    Q: DefaultCodec + Send + 'static,
    R: DefaultCodec + Send + 'static,
{
    /// Uses the default codec for each body type.
    pub fn new(event_bus: &EventBus, address: RequestAddress<'a, Q, R>) -> Self {
        Self::with_codecs(event_bus, address, Q::Codec::default(), R::Codec::default())
    }
}

impl<'a, Q: Send + 'static, R: Send + 'static, In: Codec<Q>, Out: Codec<R>>
    ByteRequestAdapter<'a, Q, R, In, Out>
{
    /// Supplies a decoder and an encoder, which can also be built-in codecs.
    pub fn with_codecs(
        event_bus: &EventBus,
        address: RequestAddress<'a, Q, R>,
        request_codec: In,
        reply_codec: Out,
    ) -> Self {
        Self {
            event_bus: event_bus.clone(),
            address,
            request_codec,
            reply_codec,
        }
    }

    /// Decodes a complete payload, requests a reply and encodes the response body.
    pub async fn request(&self, payload: &[u8]) -> Result<Vec<u8>> {
        let body = self.request_codec.decode(payload)?;
        self.reply_codec
            .encode(self.event_bus.request(&self.address, body).await?)
    }

    /// Passes the supplied headers and timeout to the EventBus request.
    pub async fn request_with_options(
        &self,
        payload: &[u8],
        options: RequestOptions,
    ) -> Result<Vec<u8>> {
        let body = self.request_codec.decode(payload)?;
        let reply = self
            .event_bus
            .requester(&self.address)
            .with_options(options)
            .request(body)
            .await?;
        self.reply_codec.encode(reply)
    }
}
