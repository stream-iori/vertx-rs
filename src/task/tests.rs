use super::wait_for_completion;
use crate::VertxError;
use tokio::sync::watch;

#[tokio::test]
async fn completion_wait_reads_the_final_result_after_the_sender_exits() {
    let (tx, rx) = watch::channel(None);
    tx.send_replace(Some(Err(VertxError::WouldDeadlock)));
    drop(tx);
    assert!(matches!(
        wait_for_completion(rx, || VertxError::VertxClosed).await,
        Err(VertxError::WouldDeadlock)
    ));
}

#[tokio::test]
async fn completion_wait_uses_the_fallback_if_the_sender_exits_without_a_result() {
    let (tx, rx) = watch::channel(None);
    drop(tx);
    assert!(matches!(
        wait_for_completion(rx, || VertxError::VertxClosed).await,
        Err(VertxError::VertxClosed)
    ));
}
