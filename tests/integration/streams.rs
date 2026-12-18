//! Backpressure and ending policies for pipe transfers.

use super::support::{PipeProbe, ProbeSink};
use rstest::rstest;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::oneshot;
use vertx_rs::VertxError;

#[tokio::test]
async fn pipe_applies_backpressure_and_waits_for_flush_and_close() {
    let probe = Arc::new(PipeProbe::default());
    let reads = Arc::new(AtomicUsize::new(0));
    let count = reads.clone();
    let source = futures::stream::poll_fn(move |_| {
        let n = count.fetch_add(1, Ordering::SeqCst);
        std::task::Poll::Ready((n < 3).then_some(Ok(n as u32)))
    });
    let mut sink = ProbeSink::new(probe.clone());
    let (flush, flushed) = oneshot::channel();
    let (close, closed) = oneshot::channel();
    sink.flush_gate = Some(flushed);
    sink.close_gate = Some(closed);
    let mut pipe = Box::pin(vertx_rs::stream::pipe_to(source, sink));
    for _ in 0..3 {
        assert!(futures::poll!(pipe.as_mut()).is_pending());
    }
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    probe.ready.store(true, Ordering::SeqCst);
    probe.wake.lock().unwrap().take().unwrap().wake();
    assert!(futures::poll!(pipe.as_mut()).is_pending());
    assert_eq!(*probe.values.lock().unwrap(), vec![0, 1, 2]);
    assert!(probe.calls.lock().unwrap().is_empty());
    flush.send(()).unwrap();
    assert!(futures::poll!(pipe.as_mut()).is_pending());
    assert_eq!(*probe.calls.lock().unwrap(), vec!["flush"]);
    close.send(()).unwrap();
    pipe.await.unwrap();
    assert_eq!(*probe.calls.lock().unwrap(), vec!["flush", "close"]);
}

#[rstest]
#[case::close_error(None, true)]
#[case::read_error(Some("read"), false)]
#[case::read_and_close_errors(Some("read"), true)]
#[case::readiness_error(Some("ready"), false)]
#[case::write_error(Some("write"), false)]
#[case::flush_error(Some("flush"), false)]
#[tokio::test]
async fn pipe_preserves_primary_and_cleanup_failures(
    #[case] failure: Option<&'static str>,
    #[case] close_failure: bool,
) {
    let probe = Arc::new(PipeProbe::default());
    probe.ready.store(true, Ordering::SeqCst);
    let mut sink = ProbeSink::new(probe.clone());
    sink.fail = failure.filter(|stage| *stage != "read");
    sink.fail_close = close_failure;
    let item = if failure == Some("read") {
        Err(VertxError::other("read"))
    } else {
        Ok(1)
    };
    let result = vertx_rs::stream::pipe_to(futures::stream::iter([item]), sink)
        .await
        .map_err(VertxError::from);
    match (failure, close_failure, result) {
        (None, true, Err(VertxError::Other(error))) => assert_eq!(error.message, "close"),
        (Some(stage), false, Err(VertxError::Other(error))) => assert_eq!(error.message, stage),
        (Some(stage), true, Err(VertxError::LifecycleFailed { cause, cleanup })) => {
            assert!(matches!(*cause, VertxError::Other(error) if error.message == stage));
            assert!(matches!(&cleanup[..], [VertxError::Other(error)] if error.message == "close"));
        }
        (_, _, unexpected) => panic!("unexpected pipe outcome: {unexpected:?}"),
    }
    assert_eq!(probe.calls.lock().unwrap().last(), Some(&"close"));
}

#[rstest]
#[case::close_on_eof(false, true, false)]
#[case::keep_open_on_eof(false, false, true)]
#[case::close_on_error(true, false, true)]
#[case::keep_open_on_error(true, true, false)]
#[tokio::test]
async fn pipe_ending_policy(
    #[case] read_error: bool,
    #[case] close_on_success: bool,
    #[case] close_on_failure: bool,
) {
    let probe = Arc::new(PipeProbe::default());
    probe.ready.store(true, Ordering::SeqCst);
    let item = if read_error {
        Err(VertxError::other("read"))
    } else {
        Ok(1)
    };
    let result = vertx_rs::stream::pipe_to_with_options(
        futures::stream::iter([item]),
        ProbeSink::new(probe.clone()),
        vertx_rs::stream::PipeOptions::default()
            .with_close_on_success(close_on_success)
            .with_close_on_failure(close_on_failure),
    )
    .await;
    assert_eq!(result.is_err(), read_error);
    let should_close = if read_error {
        close_on_failure
    } else {
        close_on_success
    };
    let calls = probe.calls.lock().unwrap();
    assert_eq!(calls.contains(&"flush"), !read_error);
    assert_eq!(calls.contains(&"close"), should_close);
}

#[tokio::test]
async fn pipe_can_reuse_sink_when_automatic_ending_is_disabled() {
    use futures::SinkExt;
    let probe = Arc::new(PipeProbe::default());
    probe.ready.store(true, Ordering::SeqCst);
    let mut sink = ProbeSink::new(probe.clone());
    let options = vertx_rs::stream::PipeOptions::default()
        .with_close_on_success(false)
        .with_close_on_failure(false);
    vertx_rs::stream::pipe_to_with_options(futures::stream::empty(), &mut sink, options)
        .await
        .unwrap();
    assert_eq!(*probe.calls.lock().unwrap(), vec!["flush"]);
    sink.send(2).await.unwrap();
    let result = vertx_rs::stream::pipe_to_with_options(
        futures::stream::iter([Err(VertxError::other("read"))]),
        &mut sink,
        options,
    )
    .await;
    assert!(result.is_err());
    assert_eq!(*probe.calls.lock().unwrap(), vec!["flush", "flush"]);
}

#[tokio::test]
async fn pipe_yields_for_always_ready_streams_and_sinks() {
    let probe = Arc::new(PipeProbe::default());
    probe.ready.store(true, Ordering::SeqCst);
    let source = futures::stream::iter((0..130u32).map(Ok));
    let mut pipe = Box::pin(vertx_rs::stream::pipe_to(
        source,
        ProbeSink::new(probe.clone()),
    ));
    assert!(futures::poll!(pipe.as_mut()).is_pending());
    assert_eq!(probe.values.lock().unwrap().len(), 64);
    pipe.await.unwrap();
    assert_eq!(probe.values.lock().unwrap().len(), 130);
}

#[tokio::test]
async fn pipe_keeps_non_framework_errors() {
    use vertx_rs::stream::{PipeError, pipe_to};
    let source = futures::stream::iter([Ok(1), Err("invalid input")]);
    let sink = futures::sink::unfold((), |(), _: u32| async { Ok::<_, &'static str>(()) });
    assert!(matches!(
        pipe_to(source, sink).await,
        Err(PipeError::Transfer("invalid input"))
    ));
}
