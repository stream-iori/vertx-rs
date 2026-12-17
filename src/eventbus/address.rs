//! Address protocols accepted by consumers and manual receivers.
use super::envelope::Extract;
use super::{Message, Request};
use std::any::TypeId;
use std::marker::PhantomData;

/// A typed destination for [callback consumers](super::EventBus::consumer)
/// and [manual receivers](super::EventBus::receiver).
///
/// Only [`MessageAddress`] and [`RequestAddress`] implement this trait.
/// The address selects the received item without requiring type annotations.
///
/// ```
/// use vertx_rs::{Result, eventbus::{Address, EventBus, Receiver}};
///
/// fn inbox<A: Address>(bus: &EventBus, address: &A) -> Result<Receiver<A::Item>> {
///     bus.receiver(address)
/// }
/// ```
///
/// ```compile_fail,E0277
/// use vertx_rs::eventbus::Address;
/// struct Untyped;
/// impl Address for Untyped {
///     type Item = ();
/// }
/// ```
pub trait Address: Sealed<Self::Item> {
    /// [`Message<T>`](Message) for one-way messages or [`Request<Q, R>`](Request) for requests.
    type Item: Send + 'static;
}

// Neither the sealing trait nor the routing details are re-exported.
pub trait Sealed<M> {
    fn binding(&self) -> Binding<'_, M>;
}

pub struct Binding<'a, M> {
    pub(super) name: &'a str,
    pub(super) protocol: TypeId,
    pub(super) extract: Extract<M>,
}

/// An EventBus address shared by senders, publishers and consumers of `T`.
/// Live conflicts with an independently declared address are checked by the bus.
/// Pass the address to methods such as [`super::EventBus::consumer`] and
/// [`super::EventBus::send`].
/// Use [`super::RequestAddress`] to share a request and reply type.
///
/// ```
/// use vertx_rs::{eventbus::MessageAddress, Result, EventLoopContext};
///
/// const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
///
/// fn register(ctx: &EventLoopContext) -> Result<()> {
///     ctx.vertx().event_bus().consumer(&HEARTBEAT)?.register(|message| {
///         println!("heartbeat {}", message.into_body());
///         Ok(())
///     })?;
///     Ok(())
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{eventbus::EventBus, eventbus::MessageAddress};
///
/// const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
/// fn wrong_type(event_bus: &EventBus) {
///     let _ = event_bus.publish(&HEARTBEAT, String::from("1"));
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{eventbus::EventBus, eventbus::MessageAddress, Result};
///
/// const HEARTBEAT: MessageAddress<u32> = MessageAddress::new("heartbeat");
/// async fn request_from_message_address(event_bus: &EventBus) {
///     let _: Result<u32> = event_bus.request(&HEARTBEAT, 1).await;
/// }
/// ```
pub struct MessageAddress<'a, T> {
    address: &'a str,
    message_type: PhantomData<fn(T) -> T>,
}

impl<'a, T: Send + 'static> MessageAddress<'a, T> {
    /// Declares an address from a string literal or a borrowed runtime name.
    pub const fn new(address: &'a str) -> Self {
        Self {
            address,
            message_type: PhantomData,
        }
    }

    pub(super) fn protocol(&self) -> TypeId {
        TypeId::of::<MessageAddress<'static, T>>()
    }

    /// Returns the declared address.
    pub fn address(&self) -> &'a str {
        self.address
    }
}

impl<T: Send + 'static> Address for MessageAddress<'_, T> {
    type Item = Message<T>;
}

impl<T: Send + 'static> Sealed<Message<T>> for MessageAddress<'_, T> {
    fn binding(&self) -> Binding<'_, Message<T>> {
        Binding {
            name: self.address(),
            protocol: self.protocol(),
            extract: Message::take_trace,
        }
    }
}

pub(super) type RequestTypes<Req, Resp> = PhantomData<fn(Req, Resp) -> (Req, Resp)>;

/// An address shared by requesters and consumers, with one request and reply
/// type. Pass it to [`super::EventBus::request`] and [`super::EventBus::consumer`].
/// Independent declarations are checked at runtime.
///
/// ```
/// use vertx_rs::{eventbus::RequestAddress, Result, Verticle, EventLoopContext, Vertx};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
///
/// struct LengthService;
///
/// impl Verticle for LengthService {
///     async fn start(&mut self, ctx: &EventLoopContext) -> Result<()> {
///         ctx.vertx().event_bus().consumer(&LENGTH)?.register(|request| {
///             let length = request.body().len();
///             request.reply(length)
///         })?;
///         Ok(())
///     }
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<()> {
/// let vertx = Vertx::builder().event_loop_threads(1).worker_threads(1).build()?;
/// let result = async {
///     vertx.deploy(LengthService).await?;
///     vertx.event_bus().request(&LENGTH, String::from("rust")).await
/// }.await;
/// let closed = vertx.close().await;
/// assert_eq!(result?, 4);
/// closed
/// # }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{eventbus::EventBus, eventbus::RequestAddress};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
///
/// async fn wrong_request(event_bus: &EventBus) {
///     let _ = event_bus.request(&LENGTH, 42u32).await;
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{eventbus::EventBus, eventbus::RequestAddress, Result};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
/// async fn wrong_expected_reply(event_bus: &EventBus) -> Result<()> {
///     let _: String = event_bus.request(&LENGTH, String::from("rust")).await?;
///     Ok(())
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{EventLoopContext, eventbus::RequestAddress, Result};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
/// fn wrong_reply(ctx: &EventLoopContext) -> Result<()> {
///     ctx.vertx().event_bus().consumer(&LENGTH)?
///         .register(|request| request.reply(String::from("four")))?;
///     Ok(())
/// }
/// ```
///
/// ```compile_fail,E0631
/// use vertx_rs::{Result, eventbus::{EventBus, Message, RequestAddress}};
///
/// fn wrong_consumer(bus: &EventBus, address: &RequestAddress<'_, String, usize>) -> Result<()> {
///     bus.consumer(address)?.register(|_: Message<String>| Ok(()))?;
///     Ok(())
/// }
/// ```
///
/// ```compile_fail,E0308
/// use vertx_rs::{eventbus::EventBus, eventbus::RequestAddress};
///
/// const LENGTH: RequestAddress<String, usize> = RequestAddress::new("length");
/// fn publish_to_request_address(event_bus: &EventBus) {
///     let _ = event_bus.publish(&LENGTH, String::from("rust"));
/// }
/// ```
pub struct RequestAddress<'a, Req, Resp> {
    address: &'a str,
    types: RequestTypes<Req, Resp>,
}

impl<'a, Req: Send + 'static, Resp: Send + 'static> RequestAddress<'a, Req, Resp> {
    /// Declares an address from a string literal or a borrowed runtime name.
    pub const fn new(address: &'a str) -> Self {
        Self {
            address,
            types: PhantomData,
        }
    }

    pub(super) fn protocol(&self) -> TypeId {
        TypeId::of::<RequestAddress<'static, Req, Resp>>()
    }

    /// Returns the configured address.
    pub fn address(&self) -> &'a str {
        self.address
    }
}

impl<Q: Send + 'static, R: Send + 'static> Address for RequestAddress<'_, Q, R> {
    type Item = Request<Q, R>;
}

impl<Q: Send + 'static, R: Send + 'static> Sealed<Request<Q, R>> for RequestAddress<'_, Q, R> {
    fn binding(&self) -> Binding<'_, Request<Q, R>> {
        Binding {
            name: self.address(),
            protocol: self.protocol(),
            extract: Request::take_trace,
        }
    }
}
