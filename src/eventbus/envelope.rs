use super::Headers;

/// A received one-way message with headers.
///
/// ```compile_fail,E0599
/// use vertx_rs::{EventLoopContext, eventbus::MessageAddress, Result};
///
/// const NEWS: MessageAddress<u32> = MessageAddress::new("news");
/// fn reply_to_broadcast(ctx: &EventLoopContext) -> Result<()> {
///     ctx.vertx().event_bus().consumer(&NEWS)?.register(|message| message.reply(2))?;
///     Ok(())
/// }
/// ```
pub struct Message<T> {
    body: T,
    headers: Option<Box<Headers>>,
}

impl<T> Message<T> {
    pub(super) fn new(body: T, headers: Headers) -> Self {
        let headers = (!headers.is_empty()).then(|| Box::new(headers));
        Self { body, headers }
    }

    /// Borrows the typed message body.
    pub fn body(&self) -> &T {
        &self.body
    }

    /// Borrows the body mutably.
    pub fn body_mut(&mut self) -> &mut T {
        &mut self.body
    }

    /// Returns the headers attached by the sender.
    pub fn headers(&self) -> &Headers {
        static EMPTY: Headers = Headers::new();
        self.headers.as_deref().unwrap_or(&EMPTY)
    }

    /// Takes both the body and headers.
    pub fn into_parts(self) -> (T, Headers) {
        (
            self.body,
            self.headers.map(|headers| *headers).unwrap_or_default(),
        )
    }

    /// Takes the body.
    pub fn into_body(self) -> T {
        self.body
    }
}

/// The body and headers of a completed EventBus request.
///
/// ```compile_fail,E0599
/// use vertx_rs::eventbus::Response;
///
/// fn reply_again(response: Response<u32>) {
///     let _ = response.reply(42);
/// }
/// ```
#[derive(Debug)]
pub struct Response<T> {
    body: T,
    headers: Headers,
}

impl<T> From<T> for Response<T> {
    fn from(body: T) -> Self {
        Self::new(body, Headers::new())
    }
}

impl<T> Response<T> {
    /// Creates a response with the supplied body and headers.
    pub fn new(body: T, headers: Headers) -> Self {
        Self { body, headers }
    }

    /// Borrows the response body.
    pub fn body(&self) -> &T {
        &self.body
    }

    /// Borrows the headers attached to the response.
    pub fn headers(&self) -> &Headers {
        &self.headers
    }

    /// Takes the response body.
    pub fn into_body(self) -> T {
        self.body
    }

    /// Takes both the body and headers.
    pub fn into_parts(self) -> (T, Headers) {
        (self.body, self.headers)
    }
}

#[cfg(all(test, target_pointer_width = "64"))]
#[test]
fn plain_mail_is_two_words() {
    assert_eq!(size_of::<Message<usize>>(), 16);
    assert!(Message::new(1usize, Headers::new()).headers.is_none());
}
