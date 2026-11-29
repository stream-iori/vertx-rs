use super::request::RequestTypes;
use super::route::RouteKind;
use super::{MessageAddress, RequestAddress};
use std::marker::PhantomData;

/// Address argument for message operations. Strings use the message type at
/// the call site. [`MessageAddress`] supplies the type from its declaration.
pub struct MessageTarget<'a, T> {
    pub(super) address: &'a str,
    types: PhantomData<fn(T) -> T>,
}

impl<'a, T, A: AsRef<str> + ?Sized> From<&'a A> for MessageTarget<'a, T> {
    fn from(address: &'a A) -> Self {
        Self {
            address: address.as_ref(),
            types: PhantomData,
        }
    }
}

impl<'a, T: Send + 'static> From<&'a MessageAddress<T>> for MessageTarget<'a, T> {
    fn from(address: &'a MessageAddress<T>) -> Self {
        Self::from(address.address())
    }
}

/// Address argument for request operations. [`RequestAddress`] binds the
/// request and reply types to the same declaration. Strings select a message
/// route and use the reply type inferred at the call site.
pub struct RequestTarget<'a, Req, Resp> {
    pub(super) address: &'a str,
    pub(super) kind: RouteKind,
    types: RequestTypes<Req, Resp>,
}

impl<'a, Req: 'static, Resp, A: AsRef<str> + ?Sized> From<&'a A> for RequestTarget<'a, Req, Resp> {
    fn from(address: &'a A) -> Self {
        Self {
            address: address.as_ref(),
            kind: RouteKind::message::<Req>(),
            types: PhantomData,
        }
    }
}

impl<'a, Req: Send + 'static, Resp: Send + 'static> From<&'a RequestAddress<Req, Resp>>
    for RequestTarget<'a, Req, Resp>
{
    fn from(address: &'a RequestAddress<Req, Resp>) -> Self {
        Self {
            address: address.address(),
            kind: RouteKind::request::<Req, Resp>(),
            types: PhantomData,
        }
    }
}
