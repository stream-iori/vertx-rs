//! Logical context isolation, physical thread affinity and managed dispatch.

use super::support::{capture, local, runtime, worker};
use rstest::rstest;
use std::cell::Cell;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;
use vertx_rs::{
    Deployment, DeploymentId, ExecutionInfo, ExecutorThread, MessageAddress, RequestAddress,
    Result, ThreadingModel, Verticle, Vertx, VertxError, VertxRuntime,
};

#[rstest]
#[tokio::test]
async fn verticle_pinned_to_single_thread(runtime: VertxRuntime) {
    let vx = runtime.vertx();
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
        async fn start(&mut self, vertx: &Vertx) -> Result<()> {
            self.samples
                .lock()
                .unwrap()
                .push(std::thread::current().id());
            let (samples, count) = (self.samples.clone(), self.non_send.clone());
            let instance = vertx.clone();
            vertx
                .event_bus()
                .request_consumer(&AFFINITY)?
                .handler_local(move |request| {
                    let (samples, count, instance) =
                        (samples.clone(), count.clone(), instance.clone());
                    async move {
                        samples.lock().unwrap().push(std::thread::current().id());
                        tokio::task::yield_now().await;
                        instance.execute_blocking(|| Ok(42)).await?;
                        samples.lock().unwrap().push(std::thread::current().id());
                        count.set(count.get() + 1);
                        request.reply(count.get())
                    }
                })?;
            Ok(())
        }
        async fn stop(&mut self, _vertx: &Vertx) -> Result<()> {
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
    let id = vx
        .deploy_local(move || {
            s.lock().unwrap().push(std::thread::current().id());
            Affinity {
                samples: s,
                non_send: Rc::new(Cell::new(0)),
            }
        })
        .await
        .unwrap();
    for i in 1..=20 {
        assert_eq!(vx.event_bus().request(&AFFINITY, ()).await.unwrap(), i);
    }
    id.stop().await.unwrap();
    {
        let s = samples.lock().unwrap();
        assert!(s.len() >= 44);
        assert!(s.iter().all(|t| *t == s[0]));
    }
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn verticle_can_hold_non_send_state_directly(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    const INC: RequestAddress<(), u64> = RequestAddress::new("inc");
    vx.deploy(local(|vertx| async move {
        let count = Cell::new(0u64);
        vertx
            .event_bus()
            .request_consumer(&INC)?
            .handler(move |request| {
                count.set(count.get() + 1);
                request.reply(count.get())
            })?;
        Ok(())
    }))
    .await
    .unwrap();
    for n in 1..=3 {
        assert_eq!(vx.event_bus().request(&INC, ()).await.unwrap(), n);
    }
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn context_current_is_none_outside_vertx() {
    assert!(ExecutionInfo::current().is_none());
}

#[rstest]
#[tokio::test]
async fn context_introspection_event_loop_full(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    let (deployment, info) = capture(vx).await;
    assert_eq!(info.threading_model, ThreadingModel::EventLoop);
    assert_eq!(info.deployment_id, Some(deployment.id()));
    assert_eq!(
        info.thread,
        ExecutorThread::EventLoop(info.event_loop_id.unwrap())
    );
    assert!(ExecutionInfo::current().is_none());
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn context_introspection_worker_full(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    vx.deploy_worker(worker(|_| async move {
        let current = ExecutionInfo::current().unwrap();
        assert_eq!(current.threading_model, ThreadingModel::Worker);
        assert!(current.event_loop_id.is_none());
        assert!(matches!(
            ExecutionInfo::current().map(|info| info.thread),
            Some(ExecutorThread::Worker)
        ));
        let id = ExecutionInfo::current().unwrap().deployment_id;
        tokio::task::yield_now().await;
        assert_eq!(ExecutionInfo::current().unwrap().deployment_id, id);
        Ok(())
    }))
    .await
    .unwrap();
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn two_contexts_on_one_event_loop_never_leak_identity() {
    const A: RequestAddress<(), DeploymentId> = RequestAddress::new("a");
    const B: RequestAddress<(), DeploymentId> = RequestAddress::new("b");

    async fn start(
        vx: &Vertx,
        address: &'static RequestAddress<'static, (), DeploymentId>,
    ) -> Deployment {
        let group = vx
            .deploy(local(move |vertx| async move {
                let startup = ExecutionInfo::current().unwrap();
                let id = startup.deployment_id.unwrap();
                let thread = std::thread::current().id();
                vertx.event_bus().request_consumer(address)?.handler(
                    move |request| async move {
                        assert_eq!(ExecutionInfo::current(), Some(startup));
                        tokio::task::yield_now().await;
                        assert_eq!(ExecutionInfo::current(), Some(startup));
                        assert_eq!(std::thread::current().id(), thread);
                        request.reply(id)
                    },
                )?;
                Ok(())
            }))
            .await
            .unwrap();
        group.single_member().unwrap().clone()
    }

    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let first = start(vx, &A).await;
    let second = start(vx, &B).await;
    let bus = vx.event_bus();
    let (a, b) = tokio::join!(bus.request(&A, ()), bus.request(&B, ()));
    assert_eq!(a.unwrap(), first.id());
    assert_eq!(b.unwrap(), second.id());

    first.stop().await.unwrap();
    assert!(matches!(
        bus.request(&A, ()).await,
        Err(VertxError::NoConsumer(address)) if address == A.address()
    ));
    assert_eq!(bus.request(&B, ()).await.unwrap(), second.id());
    runtime.close().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn raw_tokio_spawn_has_no_logical_context(runtime: VertxRuntime) {
    let vx = runtime.vertx();
    vx.deploy(local(|_| async move {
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
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn local_spawn_and_subscription_ownership_on_one_event_loop() {
    const FIRST: MessageAddress<()> = MessageAddress::new("first");
    let runtime = VertxRuntime::builder()
        .event_loop_threads(1)
        .worker_threads(2)
        .build()
        .unwrap();
    let vx = runtime.vertx();
    let (first, consumer) =
        super::support::start_local(
            vx,
            |vertx| async move { vertx.event_bus().consumer(&FIRST) },
        )
        .await;
    let (processed, ready) = oneshot::channel();
    let (second, handler) = super::support::start_local(vx, move |vertx| async move {
        let execution = ExecutionInfo::current().unwrap();
        let thread = std::thread::current().id();
        let state = Rc::new(Cell::new(0));
        let result = vertx
            .spawn_local(async move {
                tokio::task::yield_now().await;
                assert_eq!(ExecutionInfo::current(), Some(execution));
                state.set(42);
                Ok(state)
            })?
            .await?;
        assert_eq!(result.get(), 42);

        let processed = Rc::new(Cell::new(Some(processed)));
        consumer.handler_local(move |_| {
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
    let bus = vx.event_bus();
    bus.send(&FIRST, ()).await.unwrap();
    ready.await.unwrap();
    first.stop().await.unwrap();
    assert_ne!(owner, receiver);
    assert!(bus.send(&FIRST, ()).await.is_ok());
    second.stop().await.unwrap();
    assert!(matches!(
        handler.closed().await,
        Err(VertxError::DeploymentTerminated(id)) if id == receiver
    ));
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn spawn_local_requires_the_event_loop() {
    let runtime = runtime();
    let vx = runtime.vertx();
    vx.deploy_worker(worker(|vertx| async move {
        assert!(matches!(
            vertx.spawn_local(async { Ok(()) }),
            Err(VertxError::ContextMismatch)
        ));
        Ok(())
    }))
    .await
    .unwrap();
    runtime.close().await.unwrap();
}
