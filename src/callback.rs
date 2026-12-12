use crate::Result;
use std::future::{Future, Ready, ready};

mod sealed {
    use super::{Future, Result};

    pub struct Immediate;
    pub struct Deferred;

    pub trait Convert<T, Mode> {
        const IMMEDIATE: bool;
        type Future: Future<Output = Result<T>>;

        fn into_callback_future(self) -> Self::Future;
    }
}

/// A result returned directly by a managed callback or produced by its Future.
///
/// The compiler infers the conversion mode from the callback's return type.
pub trait CallbackOutput<T, Mode>: sealed::Convert<T, Mode> {}

impl<T, Mode, Output: sealed::Convert<T, Mode>> CallbackOutput<T, Mode> for Output {}

// Distinct modes keep the Result and Future implementations disjoint.
impl<T> sealed::Convert<T, sealed::Immediate> for Result<T> {
    const IMMEDIATE: bool = true;
    type Future = Ready<Self>;

    fn into_callback_future(self) -> Self::Future {
        ready(self)
    }
}

impl<T, F: Future<Output = Result<T>>> sealed::Convert<T, sealed::Deferred> for F {
    const IMMEDIATE: bool = false;
    type Future = F;

    fn into_callback_future(self) -> Self::Future {
        self
    }
}
