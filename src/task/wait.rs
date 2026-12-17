use crate::{Result, VertxError};
use std::future::poll_fn;
use std::pin::pin;
use std::task::Poll;
use tokio::sync::watch;

pub(crate) async fn wait_for_completion(
    mut done: watch::Receiver<Option<Result<()>>>,
    on_closed: impl FnOnce() -> VertxError,
) -> Result<()> {
    loop {
        if let Some(result) = done.borrow_and_update().clone() {
            return result;
        }
        if done.changed().await.is_err() {
            return Err(on_closed());
        }
    }
}

pub(crate) async fn wait_with_context_check<T>(
    check: impl Fn() -> Result<()>,
    future: impl Future<Output = Result<T>>,
) -> Result<T> {
    let mut future = pin!(future);
    poll_fn(|cx| match check() {
        Ok(()) => future.as_mut().poll(cx),
        Err(error) => Poll::Ready(Err(error)),
    })
    .await
}
