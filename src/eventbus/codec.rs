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
            .map_err(|_| VertxError::Other("expected four bytes for u32".into()))?;
        Ok(u32::from_be_bytes(bytes))
    }
}

impl DefaultCodec for u32 {
    type Codec = U32BeCodec;
}

mod selection {
    use super::{Codec, DefaultCodec};

    pub struct Override<C>(pub(super) C);

    pub trait Select<T> {
        type Codec: Codec<T>;

        fn select(self) -> Self::Codec;
    }

    impl<T: DefaultCodec> Select<T> for () {
        type Codec = T::Codec;

        fn select(self) -> Self::Codec {
            Default::default()
        }
    }

    impl<T, C: Codec<T>> Select<T> for Override<C> {
        type Codec = C;

        fn select(self) -> Self::Codec {
            self.0
        }
    }
}

use selection::{Override, Select};

type Selected<T, S> = <S as Select<T>>::Codec;
type BuiltAdapter<'a, Req, Resp, In, Out, Request, Reply> = RequestAdapter<
    RequestAddress<'a, Req, Resp, In, Out>,
    Selected<<In as LocalTransform>::Input, Request>,
    Selected<<Out as LocalTransform>::Output, Reply>,
>;

/// Configures the byte representations of an EventBus request address.
///
/// Each side uses its sender-facing type's [`DefaultCodec`] unless explicitly overridden.
#[must_use]
pub struct RequestAdapterBuilder<A, Request = (), Reply = ()> {
    bus: EventBus,
    address: A,
    request: Request,
    reply: Reply,
}

impl<'a, Req, Resp, In, Out, Request, Reply>
    RequestAdapterBuilder<RequestAddress<'a, Req, Resp, In, Out>, Request, Reply>
where
    Req: Send + 'static,
    Resp: Send + 'static,
    In: LocalTransform<Output = Req>,
    Out: LocalTransform<Input = Resp>,
{
    /// Overrides the codec used to decode the caller's request payload.
    pub fn request_codec<C: Codec<In::Input>>(
        self,
        codec: C,
    ) -> RequestAdapterBuilder<RequestAddress<'a, Req, Resp, In, Out>, Override<C>, Reply> {
        RequestAdapterBuilder {
            bus: self.bus,
            address: self.address,
            request: Override(codec),
            reply: self.reply,
        }
    }

    /// Overrides the codec used to encode the caller's reply payload.
    pub fn reply_codec<C: Codec<Out::Output>>(
        self,
        codec: C,
    ) -> RequestAdapterBuilder<RequestAddress<'a, Req, Resp, In, Out>, Request, Override<C>> {
        RequestAdapterBuilder {
            bus: self.bus,
            address: self.address,
            request: self.request,
            reply: Override(codec),
        }
    }

    /// Builds the adapter when each side has an override or a default codec.
    pub fn build(self) -> BuiltAdapter<'a, Req, Resp, In, Out, Request, Reply>
    where
        Request: Select<In::Input>,
        Reply: Select<Out::Output>,
    {
        RequestAdapter {
            bus: self.bus,
            address: self.address,
            request_codec: self.request.select(),
            reply_codec: self.reply.select(),
        }
    }
}

/// Binds a request address to its incoming and outgoing byte representations.
pub struct RequestAdapter<A, InCodec, OutCodec> {
    bus: EventBus,
    address: A,
    request_codec: InCodec,
    reply_codec: OutCodec,
}

impl<'a, Req, Resp, In, Out> RequestAdapter<RequestAddress<'a, Req, Resp, In, Out>, (), ()>
where
    Req: Send + 'static,
    Resp: Send + 'static,
    In: LocalTransform<Output = Req>,
    Out: LocalTransform<Input = Resp>,
{
    /// Starts an adapter configuration using default codecs on both sides.
    ///
    /// ```
    /// use vertx_rs::{EventBus, RequestAdapter, RequestAddress};
    /// const ECHO: RequestAddress<String, String> = RequestAddress::new("echo");
    /// fn configure(bus: &EventBus) {
    ///     let _adapter = RequestAdapter::builder(bus, ECHO).build();
    /// }
    /// ```
    ///
    /// ```compile_fail
    /// use vertx_rs::{EventBus, RequestAdapter, RequestAddress, Utf8Codec};
    /// struct CustomRequest;
    /// const CUSTOM: RequestAddress<CustomRequest, String> = RequestAddress::new("custom");
    /// fn configure(bus: &EventBus) {
    ///     let _adapter = RequestAdapter::builder(bus, CUSTOM).reply_codec(Utf8Codec).build();
    /// }
    /// ```
    pub fn builder(
        bus: &EventBus,
        address: RequestAddress<'a, Req, Resp, In, Out>,
    ) -> RequestAdapterBuilder<RequestAddress<'a, Req, Resp, In, Out>> {
        RequestAdapterBuilder {
            bus: bus.clone(),
            address,
            request: (),
            reply: (),
        }
    }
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
