use crate::Result;
use std::marker::PhantomData;

/// A synchronous, type-level conversion associated with an EventBus address.
///
/// The conversion takes ownership of the input. It runs in the caller's task
/// outside the router's locks. Return an error to reject the conversion.
pub trait LocalTransform: 'static {
    /// Value supplied by the sender.
    type Input: Send + 'static;
    /// Value delivered to the receiver.
    type Output: Send + 'static;

    /// Converts an owned value for local delivery.
    fn transform(input: Self::Input) -> Result<Self::Output>;
}

/// The default local transform, which moves the original value.
pub struct Identity<T>(PhantomData<fn(T) -> T>);

impl<T: Send + 'static> LocalTransform for Identity<T> {
    type Input = T;
    type Output = T;

    fn transform(input: T) -> Result<T> {
        Ok(input)
    }
}
