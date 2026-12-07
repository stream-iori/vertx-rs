use super::{EventBus, LocalTransform, RequestAddress, RequestOptions};
use crate::{Result, VertxError};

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
            .map_err(|error| VertxError::Other(format!("invalid UTF-8: {error}")))
    }
}

impl DefaultCodec for String {
    type Codec = Utf8Codec;
}

/// Binds a request address to its incoming and outgoing byte representations.
pub struct RequestAdapter<A, InCodec, OutCodec> {
    bus: EventBus,
    address: A,
    request_codec: InCodec,
    reply_codec: OutCodec,
}

impl<'a, Req, Resp, In, Out, InCodec, OutCodec>
    RequestAdapter<RequestAddress<'a, Req, Resp, In, Out>, InCodec, OutCodec>
where
    Req: Send + 'static,
    Resp: Send + 'static,
    In: LocalTransform<Output = Req>,
    Out: LocalTransform<Input = Resp>,
    InCodec: Codec<In::Input>,
    OutCodec: Codec<Out::Output>,
{
    /// Binds codecs to the sender-facing types of the address.
    pub fn new(
        bus: &EventBus,
        address: RequestAddress<'a, Req, Resp, In, Out>,
        request_codec: InCodec,
        reply_codec: OutCodec,
    ) -> Self {
        Self {
            bus: bus.clone(),
            address,
            request_codec,
            reply_codec,
        }
    }

    /// Decodes a complete payload, requests a reply and encodes the response body.
    pub async fn request(&self, payload: &[u8]) -> Result<Vec<u8>> {
        self.request_with(payload, RequestOptions::new()).await
    }

    /// Passes the supplied headers and timeout to the EventBus request.
    pub async fn request_with(&self, payload: &[u8], options: RequestOptions) -> Result<Vec<u8>> {
        let body = self.request_codec.decode(payload)?;
        let reply = self.bus.request_with(&self.address, body, options).await?;
        self.reply_codec.encode(reply)
    }
}

type CodecFor<T> = <T as DefaultCodec>::Codec;

impl<'a, Req, Resp, In, Out>
    RequestAdapter<
        RequestAddress<'a, Req, Resp, In, Out>,
        CodecFor<In::Input>,
        CodecFor<Out::Output>,
    >
where
    Req: Send + 'static,
    Resp: Send + 'static,
    In: LocalTransform<Output = Req>,
    Out: LocalTransform<Input = Resp>,
    In::Input: DefaultCodec,
    Out::Output: DefaultCodec,
{
    /// Binds the default codecs of the address's sender-facing types.
    pub fn with_default_codecs(
        bus: &EventBus,
        address: RequestAddress<'a, Req, Resp, In, Out>,
    ) -> Self {
        Self::new(bus, address, Default::default(), Default::default())
    }
}
