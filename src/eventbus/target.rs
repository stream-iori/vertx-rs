use super::route::RouteKind;
use super::{Consumer, ConsumerOptions, EventBus, MessageAddress, RequestAddress, RequestConsumer};
use crate::Result;

mod sealed {
    use super::{ConsumerOptions, EventBus, Result};

    pub trait RegisterConsumer<C> {
        fn register(self, bus: &EventBus, options: ConsumerOptions) -> Result<C>;
    }
}

/// Address accepted by [`super::EventBus::consumer`], with its consumer type.
///
/// A [`MessageAddress`] reference selects [`Consumer`].
/// A [`RequestAddress`] reference selects [`RequestConsumer`], preserving the reply type.
pub trait ConsumerTarget<C>: sealed::RegisterConsumer<C> {}

impl<C, A: sealed::RegisterConsumer<C>> ConsumerTarget<C> for A {}

impl<T: Send + 'static> sealed::RegisterConsumer<Consumer<T>> for &MessageAddress<'_, T> {
    fn register(self, bus: &EventBus, options: ConsumerOptions) -> Result<Consumer<T>> {
        bus.register_consumer(self.address(), options, RouteKind::message::<T>())
            .map(Consumer::new)
    }
}

impl<Req: Send + 'static, Resp: Send + 'static> sealed::RegisterConsumer<RequestConsumer<Req, Resp>>
    for &RequestAddress<'_, Req, Resp>
{
    fn register(
        self,
        bus: &EventBus,
        options: ConsumerOptions,
    ) -> Result<RequestConsumer<Req, Resp>> {
        bus.register_consumer(self.address(), options, RouteKind::request::<Req, Resp>())
            .map(RequestConsumer::new)
    }
}
