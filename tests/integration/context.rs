//! Logical context isolation, physical thread affinity and managed dispatch.

use super::support::{capture, local, vertx, worker};
use rstest::rstest;
use std::cell::Cell;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;
use vertx_rs::deployment::{Deployment, DeploymentId};
use vertx_rs::diagnostics::{ExecutionInfo, ExecutorThread, ThreadingModel};
use vertx_rs::eventbus::{MessageAddress, RequestAddress};
use vertx_rs::{Result, Verticle, Vertx, VertxError};

#[rstest]
#[tokio::test]
async fn verticle_pinned_to_single_thread(vertx: Vertx) {
    const AFFINITY: RequestAddress<(), u64> = RequestAddress::new("affinity");
    struct Affinity {
        samples: Arc<Mutex<Vec<std::thread::ThreadId>>>,
        non_send: Rc<Cell<u64>>,
    }
    impl Drop for Affinity {
        fn drop(&mut self) {
            self.samples
                .lock()
                .unwrap()
                .push(std::thread::current().id());
            assert!(ExecutionInfo::current().is_some());
        }
    }
    impl Verticle for Affinity {
        async fn start(&mut self, ctx: &vertx_rs::EventLoopContext) -> Result<()> {
            self.samples
                .lock()
                .unwrap()
                .push(std::thread::current().id());
            let (samples, count) = (self.samples.clone(), self.non_send.clone());
            let context_handle = ctx.handle();
            ctx.event_bus()
                .consumer(&AFFINITY)?
                .register_local(move |request| {
                    let (samples, count, context_handle) =
                        (samples.clone(), count.clone(), context_handle.clone());
                    async move {
                        samples.lock().unwrap().push(std::thread::current().id());
                        tokio::task::yield_now().await;
                        context_handle.spawn_blocking(|| 42)?.await?;
                        samples.lock().unwrap().push(std::thread::current().id());
                        count.set(count.get() + 1);
                        request.reply(count.get())
                    }
                })?;
            Ok(())
        }
        async fn stop(&mut self, _ctx: &vertx_rs::StopContext) -> Result<()> {
            tokio::task::yield_now().await;
            self.samples
                .lock()
                .unwrap()
                .push(std::thread::current().id());
            Ok(())
        }
    }
    let samples = Arc::new(Mutex::new(Vec::new()));
    let s = samples.clone();
    let id = vertx
        .deployment_builder()
        .deploy_with_factory(move || {
            s.lock().unwrap().push(std::thread::current().id());
            Affinity {
                samples: s,
                non_send: Rc::new(Cell::new(0)),
            }
        })
        .await
        .unwrap();
    for i in 1..=20 {
        assert_eq!(vertx.event_bus().request(&AFFINITY, ()).await.unwrap(), i);
    }
    id.stop().await.unwrap();
    {
        let s = samples.lock().unwrap();
        assert!(s.len() >= 44);
        assert!(s.iter().all(|t| *t == s[0]));
    }
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn verticle_can_hold_non_send_state_directly(vertx: Vertx) {
    const INC: RequestAddress<(), u64> = RequestAddress::new("inc");
    vertx
        .deploy(local(|ctx| async move {
            let count = Cell::new(0u64);
            ctx.event_bus().consumer(&INC)?.register(move |request| {
                count.set(count.get() + 1);
                request.reply(count.get())
            })?;
            Ok(())
        }))
        .await
        .unwrap();
    for n in 1..=3 {
        assert_eq!(vertx.event_bus().request(&INC, ()).await.unwrap(), n);
    }
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn context_current_is_none_outside_vertx() {
    assert!(ExecutionInfo::current().is_none());
}

#[rstest]
#[tokio::test]
async fn context_introspection_event_loop_full(vertx: Vertx) {
    let (deployment, info) = capture(&vertx).await;
    assert_eq!(info.threading_model, ThreadingModel::EventLoop);
    assert_eq!(info.deployment_id, Some(deployment.id()));
    assert_eq!(
        info.executor_thread,
        ExecutorThread::EventLoop(info.event_loop_id.unwrap())
    );
    assert!(ExecutionInfo::current().is_none());
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn context_introspection_worker_full(vertx: Vertx) {
    vertx
        .deploy_worker(worker(|_| async move {
            let current = ExecutionInfo::current().unwrap();
            assert_eq!(current.threading_model, ThreadingModel::Worker);
            assert!(current.event_loop_id.is_none());
            assert!(matches!(
                ExecutionInfo::current().map(|info| info.executor_thread),
                Some(ExecutorThread::Worker)
            ));
            let id = ExecutionInfo::current().unwrap().deployment_id;
            tokio::task::yield_now().await;
            assert_eq!(ExecutionInfo::current().unwrap().deployment_id, id);
            Ok(())
        }))
        .await
        .unwrap();
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn event_loop_and_worker_share_the_instance_bus(vertx: Vertx) {
    const OWNER: RequestAddress<(), DeploymentId> = RequestAddress::new("owner");
    let (source, event_bus) =
        super::support::start_local(&vertx, |ctx| async move { Ok(ctx.event_bus()) }).await;
    let receiver = vertx
        .deploy_worker(worker(|ctx| async move {
            ctx.event_bus().consumer(&OWNER)?.register(|request| {
                let owner = ExecutionInfo::current().unwrap().deployment_id.unwrap();
                request.reply(owner)
            })?;
            Ok(())
        }))
        .await
        .unwrap();

    source.stop().await.unwrap();
    assert_eq!(event_bus.request(&OWNER, ()).await.unwrap(), receiver.id());
    assert_eq!(
        vertx.event_bus().request(&OWNER, ()).await.unwrap(),
        receiver.id()
    );

    receiver.stop().await.unwrap();
    assert!(matches!(
        event_bus.request(&OWNER, ()).await,
        Err(VertxError::NoConsumer(_))
    ));
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn two_contexts_on_one_event_loop_never_leak_identity() {
    const A: RequestAddress<(), DeploymentId> = RequestAddress::new("a");
    const B: RequestAddress<(), DeploymentId> = RequestAddress::new("b");

    async fn start(
        vertx: &Vertx,
        address: &'static RequestAddress<'static, (), DeploymentId>,
    ) -> Deployment {
        vertx
            .deploy(local(move |ctx| async move {
                let startup = ExecutionInfo::current().unwrap();
                let id = startup.deployment_id.unwrap();
                let thread = std::thread::current().id();
                ctx.event_bus()
                    .consumer(address)?
                    .register(move |request| async move {
                        assert_eq!(ExecutionInfo::current(), Some(startup));
                        tokio::task::yield_now().await;
                        assert_eq!(ExecutionInfo::current(), Some(startup));
                        assert_eq!(std::thread::current().id(), thread);
                        request.reply(id)
                    })?;
                Ok(())
            }))
            .await
            .unwrap()
    }

    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()
        .unwrap();
    let first = start(&vertx, &A).await;
    let second = start(&vertx, &B).await;
    let event_bus = vertx.event_bus();
    let (a, b) = tokio::join!(event_bus.request(&A, ()), event_bus.request(&B, ()));
    assert_eq!(a.unwrap(), first.id());
    assert_eq!(b.unwrap(), second.id());

    first.stop().await.unwrap();
    assert!(matches!(
        event_bus.request(&A, ()).await,
        Err(VertxError::NoConsumer(address)) if address == A.address()
    ));
    assert_eq!(event_bus.request(&B, ()).await.unwrap(), second.id());
    vertx.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn raw_tokio_spawn_has_no_logical_context(vertx: Vertx) {
    vertx
        .deploy(local(|_| async move {
            let own = ExecutionInfo::current().unwrap().deployment_id;
            let thread = std::thread::current().id();
            tokio::spawn(async move {
                assert!(ExecutionInfo::current().is_none());
                assert_eq!(std::thread::current().id(), thread);
            })
            .await?;
            assert_eq!(ExecutionInfo::current().unwrap().deployment_id, own);
            Ok(())
        }))
        .await
        .unwrap();
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn local_spawn_and_subscription_ownership_on_one_event_loop() {
    const FIRST: MessageAddress<()> = MessageAddress::new("first");
    let vertx = Vertx::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()
        .unwrap();
    let (first, consumer) =
        super::support::start_local(
            &vertx,
            |ctx| async move { ctx.event_bus().consumer(&FIRST) },
        )
        .await;
    let (processed, ready) = oneshot::channel();
    let (second, handler) = super::support::start_local(&vertx, move |ctx| async move {
        let execution = ExecutionInfo::current().unwrap();
        let thread = std::thread::current().id();
        let state = Rc::new(Cell::new(0));
        let result = ctx
            .spawn(async move {
                tokio::task::yield_now().await;
                assert_eq!(ExecutionInfo::current(), Some(execution));
                state.set(42);
                state
            })?
            .await?;
        assert_eq!(result.get(), 42);

        let processed = Rc::new(Cell::new(Some(processed)));
        assert!(matches!(
            consumer.register(|_| Ok(())),
            Err(VertxError::ContextMismatch)
        ));
        ctx.event_bus().consumer(&FIRST)?.register_local(move |_| {
            assert_eq!(ExecutionInfo::current(), Some(execution));
            assert_eq!(std::thread::current().id(), thread);
            if let Some(processed) = processed.take() {
                processed.send(()).unwrap();
            }
            Ok(())
        })
    })
    .await;
    let owner = first.id();
    let receiver = second.id();
    let event_bus = vertx.event_bus();
    event_bus.send(&FIRST, ()).await.unwrap();
    ready.await.unwrap();
    first.stop().await.unwrap();
    assert_ne!(owner, receiver);
    assert!(event_bus.send(&FIRST, ()).await.is_ok());
    second.stop().await.unwrap();
    assert!(matches!(
        handler.wait_closed().await,
        Err(VertxError::DeploymentUnavailable(id)) if id == receiver
    ));
    vertx.close().await.unwrap();
}

#[tokio::test]
async fn worker_cannot_obtain_a_local_context() {
    let vertx = vertx();
    vertx
        .deploy_worker(worker(|ctx| async move {
            assert!(vertx_rs::EventLoopContext::try_current().is_err());
            ctx.spawn(async {})?.await?;

            Ok(())
        }))
        .await
        .unwrap();
    vertx.close().await.unwrap();
}
