# 生命周期与关闭

[返回文档索引](index.md)

```rust
use std::future::{Future, ready};
use vertx_rs::Result;

pub trait Verticle: 'static {
    fn start(&mut self) -> impl Future<Output = Result<()>>;
    fn stop(&mut self) -> impl Future<Output = Result<()>> {
        ready(Ok(()))
    }
}
```

```text
Starting → start 成功 → Running → 请求停止 → Stopping → Stopped
    └─ 失败或取消 ────────────────────────────┘
```

- `Vertx::deploy(|| MyVerticle::new()).await` 把 Send factory 送到目标 EventLoop，在那里创建 Verticle。Verticle 及其生命周期 Future 可以持有 `Rc`。用 `deploy_worker` 部署 Worker 时，两者都要求 `Send`。
- 从生命周期和受管任务调用 `managed::deploy` 或 `managed::deploy_worker` 会使用当前实例。父部署在调用时选定，首次 poll 才登记和派发。同一实例的受管部署创建子部署。应用、实例级任务及其他实例创建根部署。父部署已停止时，延后 poll 的 Future 返回 `DeploymentTerminated`。
- 成功返回 `Deployment` 时，异步 `start` 已完成。`start` 中已注册的订阅可以继续由 `managed::spawn_local` 或 `managed::spawn` 启动的消费任务读取。
- 丢弃部署等待 Future 会请求停止，后台销毁用户状态和注销资源。start 返回错误或被取消时仍尝试 stop。factory 或 start panic 时框架继续清理，跳过用户 stop。
- 生命周期隔离回调构造、每次 poll 及析构时的 panic。stop 的这些阶段都恢复清理用 Context，保留首次错误及后续清理错误。

## 部署组

`Vertx` 和 `managed` 都提供 `deploy_with` 和 `deploy_worker_with`。两者逐个创建成员，工厂通过 `Arc<C>` 共享类型化配置，调用时确定整组的父部署。
成功返回 `DeploymentGroup`。用 `members()` 查看以启动顺序排列的成员，例如选择一个部署调用 `spawn()`。

- `request_stop()` 会先通知所有成员。`stop().await` 用一个 `shutdown_grace` 等待整组，超时后可用 `wait_stopped()` 读取最终结果。组内或成员的子孙部署等待整组时返回 `WouldDeadlock`。
- 启动失败时，框架请求停止本批各成员并等待回滚。`DeploymentFailed` 保留启动错误和各成员的回滚错误。取消等待会发出停止请求，由各自作用域继续清理。

[成功批量部署](examples.md#pipeline配置多实例与背压) · [批量启动失败](examples.md#deployment_rollback失败实例也需要清理)

## 受管任务

| 入口 | 约束 |
|---|---|
| `Vertx::spawn` | Send Future 和结果。在本实例的受管执行中继承当前目标，框架外派发到实例的 EventLoop |
| `managed::spawn` | Send Future 和结果，提交到当前受管执行的作用域和执行器 |
| `managed::spawn_local` | 在所属 EventLoop 上提交。Future 和结果可以持有 `Rc` |
| `Deployment::spawn` | 从任意线程定向提交 Send Future，到指定部署的 EventLoop 或 Worker |
| `execute_blocking` / `execute_blocking_unordered` | 闭包返回 `Result<T>`，调用方一次 `.await?` 获取结果。共用固定 Worker 池，有序入口按来源 Context 排队 |
| `managed::stopping()` / `Vertx::stopping()` | 返回可移入任务的等待信号。调用时选定当前部署或实例作用域 |

`TaskHandle<T>` 等待得到 `Result<T>`。丢弃句柄会分离等待者，任务继续由作用域管理。
调用 `abort()` 或共享 `abort_handle()` 可以请求中止，等待结果发生在用户 Future 析构之后。
任务提交时分配一次 `TaskId`，诊断和执行器使用同一个 ID。提交失败释放登记，关闭期间迟到的取消句柄会收到已请求的中止。
普通任务向部署或实例报告失败，等待句柄也能读到错误。消费任务可用 `MessageProcessing::run` 上报单条错误并继续接收。

## 停止部署

`deployment.request_stop()` 幂等发起停止。`stop().await` 发起停止并按 `shutdown_grace` 等待，默认 1 秒。
超时可用 `wait_stopped().await` 接着等。两种等待均返回最终清理结果，部署从登记表移除之后仍可查询。
当前部署可通过 `request_stop()` 发起自身或祖先部署的停止。等待自身或祖先停止返回 `WouldDeadlock`。

1. 封住部署准入，向子部署发停止信号。取出订阅与监听登记，在锁外逐项注销。
2. 给子任务半个关闭宽限期协作退出，再中止剩余异步任务，等待用户 Future 析构。
3. 等待子部署清理和已经开始的 blocking，再执行用户 stop。只有实际 stop 回调中创建并首次 poll 的 blocking Future 能提交清理操作。
4. 析构 Verticle，等待清理期间提交的 blocking，封存并析构异常 hook，移除部署记录并发布结果。封存后设置或清除部署 hook 会返回 `DeploymentTerminated`。

中止只能在执行器取得控制权后生效，已开始的 blocking 会自然结束。丢弃 `TcpIncoming` 会注销监听。最后一个登记退出时释放端口。
已接收的 socket 由调用者持有，可交给受管任务随任务清理。
子部署在开始派发前登记，父部署的失败或取消也会等待尚在启动的子部署。清理错误沿部署树汇总，异常回调由发生错误的部署调用。 [父子部署示例](examples.md#nested_deployment-父子部署)

## 关闭实例与服务

- `TcpServer::request_shutdown(grace)` 通知服务停止接收、排空连接，调用后立即返回。服务可以在所属 Context 中发起关闭。首个有效请求确定期限，零宽限期会立即请求中止剩余连接。
- 从外部或其他 Context 调用 `wait_closed()`，可以等到监听登记和连接清理完成，并读取终止接收的错误。`shutdown(grace)` 同时发起关闭并等待到同一个期限，超时返回 `ShutdownTimeout`。清理继续在所属 EventLoop 执行，仍可用 `wait_closed()` 等结果。在所属 Context 中等待任一接口都会返回 `WouldDeadlock`。
- `Vertx::request_shutdown(&services, grace)` 或 `managed::request_shutdown(&services, grace)` 发起显式排空。传入同一实例的 `TcpServer` 句柄，重复句柄按同一个服务处理。空列表或零期限走普通关闭。请求参数错误时实例继续运行。
- 排空期间，选中的服务停止接收连接。在途请求可继续用 EventBus、派发任务和执行 blocking。新部署及监听返回 `VertxDraining`。其他服务在正式关闭时停止。共同截止时间到期会请求中止剩余连接，最终结果保留实例排空超时及服务错误。已单独发起排空的服务也受实例截止时间约束。
- `Vertx::request_close()` 和 `managed::request_close()` 发起普通关闭。首次请求选定方式和参数。后续请求共享同一过程。两个发起接口都可以从实例自身的 EventLoop 或 Worker 调用。
- `Vertx::wait_closed().await` 等待最终结果，可以先开始等待，再由其他任务请求关闭。EventLoop 在清理期间继续驱动任务、I/O 和停止回调。所有 Worker 和 EventLoop 完成 join 后才返回成功。
- `Vertx::close().await` 在首次调用时发起普通关闭，已有关闭请求时等待该请求。等待期限是 `shutdown_grace`。等待超时或丢弃 Future 后，清理继续，外部仍可用 `wait_closed()` 读取最终结果。`CleanupFailed` 汇总服务、根部署及线程回收中的失败。
- 在本实例的受管执行或任一 EventLoop OS 线程上，`close()` 和 `wait_closed()` 都返回 `WouldDeadlock`。受管执行可用 `managed::request_close()` 发起关闭。其他实例可以异步等待。
- `is_admission_closed()` 在正式关闭准入时变为 `true`。排空阶段可从诊断中读取 `draining`。释放最后一个 `Vertx` 会发起尽力清理。

[执行模型](execution-model.md) · [错误与诊断](diagnostics.md)
