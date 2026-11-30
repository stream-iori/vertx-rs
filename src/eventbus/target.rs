use super::consumer::ConsumerConfig;
use super::{Consumer, ConsumerOptions, EventBus, MessageAddress, RequestAddress, RequestConsumer};
use crate::Result;

mod sealed {
    use super::{ConsumerOptions, EventBus, Result};

    pub trait ConfigureConsumer<C> {
        fn configure(self, bus: &EventBus, options: ConsumerOptions) -> Result<C>;
    }
}

/// Address accepted by [`super::EventBus::consumer`], with its consumer type.
///
/// A [`MessageAddress`] reference selects [`Consumer`].
/// A [`RequestAddress`] reference selects [`RequestConsumer`], preserving the reply type.
pub trait ConsumerTarget<C>: sealed::ConfigureConsumer<C> {}

impl<C, A: sealed::ConfigureConsumer<C>> ConsumerTarget<C> for A {}

impl<T: Send + 'static> sealed::ConfigureConsumer<Consumer<T>> for &MessageAddress<'_, T> {
    fn configure(self, bus: &EventBus, options: ConsumerOptions) -> Result<Consumer<T>> {
        ConsumerConfig::new(bus, self.address(), options).map(Consumer::new)
    }
}

impl<Req: Send + 'static, Resp: Send + 'static>
    sealed::ConfigureConsumer<RequestConsumer<Req, Resp>> for &RequestAddress<'_, Req, Resp>
{
    fn configure(
        self,
        bus: &EventBus,
        options: ConsumerOptions,
    ) -> Result<RequestConsumer<Req, Resp>> {
        ConsumerConfig::new(bus, self.address(), options).map(RequestConsumer::new)
    }
}
