# 生命周期与关闭

[返回文档索引](index.md)

```rust
use std::future::{Future, ready};
use vertx_rs::{Result, Vertx};

pub trait Verticle: 'static {
    fn start(&mut self, vertx: &Vertx) -> impl Future<Output = Result<()>>;
    fn stop(&mut self, _vertx: &Vertx) -> impl Future<Output = Result<()>> {
        ready(Ok(()))
    }
}
```

```text
Starting → start 成功 → Running → 请求停止 → Stopping → Stopped
    └─ 失败或取消 ────────────────────────────┘
```

- `Vertx::deploy(|| MyVerticle::new()).await` 把 Send factory 送到目标 EventLoop，在那里创建 Verticle。Verticle 及其生命周期 Future 可以持有 `Rc`。用 `deploy_worker` 部署 Worker 时，两者都要求 `Send`。
- 部署成功时，异步 `start` 已完成。在 `start` 里调用订阅的 `handler` 会启动受管消费任务，持续接收消息。 [EventBus 消费循环](eventbus.md#消费循环)
- 丢弃部署等待 Future 会请求停止，后台销毁用户状态和注销资源。start 返回错误或被取消时仍尝试 stop。factory 或 start panic 时框架继续清理，跳过用户 stop。
- 生命周期隔离回调构造、每次 poll 及析构时的 panic。stop 的这些阶段都恢复清理用 Context，保留首次错误及后续清理错误。

## 父子部署

一个根部署可以启动多个直接子部署。四个部署入口都遵守同一规则。

```text
根部署
├─ 子部署 A
└─ 子部署 B
```

| 调用部署方法的位置 | 结果 |
|---|---|
| 应用、实例级任务或其他实例的部署 | 在目标实例创建根部署 |
| 同一实例的根部署 | 创建该根部署的直接子部署 |
| 同一实例的子部署 | 拒绝创建，错误为 `DeploymentDepthExceeded(子部署 ID)` |

调用时记录归属，首次 poll 才校验、登记和派发。把 Future 移到外部等待仍按原归属处理。原部署已结束时返回 `DeploymentTerminated`。多成员部署把拒绝原因放在 `DeploymentFailed.cause` 中，因深度限制被拒绝时回滚列表为空。 [父子部署示例](examples.md#nested_deployment-父子部署)

## 部署组

| 入口 | 工厂 | 成员数量 |
|---|---|---|
| `deploy` / `deploy_worker` | 调用一次的 `FnOnce() -> V` | 1 |
| `deploy_with` / `deploy_worker_with` | 每个成员调用一次的 `Fn(Arc<C>) -> V` | `DeploymentOptions` 默认 1，可指定更多 |

四个入口都返回 `DeploymentGroup`。成员按顺序启动，共用调用时确定的父部署。用 `group.stop().await` 停止整组。
需要查看 ID、设置异常回调或用 `spawn()` 定向派发时，从 `group.members()` 选择一个 `Deployment`。要求恰好一个成员时用 `group.single_member()`。部署内部用 `vertx.current_deployment()` 获取当前成员。

- `request_stop()` 会先通知所有成员。`stop().await` 用一个 `ShutdownOptions.wait_timeout` 等待整组，超时后可用 `wait_stopped()` 读取最终结果。组内成员或成员的直接子部署等待整组时返回 `WouldDeadlock`。
- 单成员组直接返回该成员的启动或清理错误。多成员组启动失败会等待回滚，`DeploymentFailed` 保留启动错误和回滚错误。停止多成员组时用 `CleanupFailed` 汇总清理错误。两个汇总入口都按启动顺序用 `DeploymentCleanupFailed` 携带成员 ID 和原始错误。取消启动等待会发出停止请求，由各自作用域继续清理。

[成功批量部署](examples.md#pipeline配置多实例与背压) · [批量启动失败](examples.md#deployment_rollback失败实例也需要清理)

## 受管任务

| 入口 | 约束 |
|---|---|
| `Vertx::run_on_context` | Send 闭包、Future 和结果。在本实例的执行中继承当前目标，框架外派发到实例的 EventLoop。闭包接收 `Vertx` |
| `Vertx::run_on_context_with(DispatchTarget::Instance, ...)` | 显式派发到实例级 EventLoop。提交成功的任务由实例管理。停止中的部署无法继续提交 |
| `Vertx::spawn_local` | 在所属 EventLoop 上提交。Future 和结果可以持有 `Rc` |
| `Deployment::spawn` | 从任意线程定向提交 Send Future，到指定部署的 EventLoop 或 Worker |
| `execute_blocking` / `execute_blocking_with` | 闭包返回 `Result<T>`，调用方一次 `.await?` 获取结果。默认按来源 Context 排队，传 `false` 允许并行 |
| `Vertx::stopping()` | 返回可移入任务的等待信号。调用时选定当前部署或实例作用域 |

`TaskHandle<T>` 等待得到 `Result<T>`。丢弃句柄会分离等待者，任务继续由作用域管理。
调用 `abort()` 或共享 `abort_handle()` 可以请求中止，等待结果发生在用户 Future 析构之后。
任务提交时分配一次 `TaskId`，诊断和执行器使用同一个 ID。提交失败释放登记，关闭期间迟到的取消句柄会收到已请求的中止。
普通任务向部署或实例报告失败，等待句柄也能读到错误。EventBus 的 `handler` 通过 `MessageProcessing::run` 上报单条错误并继续接收。

## 停止部署

`deployment.request_stop()` 幂等发起停止。`stop().await` 发起停止并按 `ShutdownOptions.wait_timeout` 等待，默认 1 秒。
超时可用 `wait_stopped().await` 接着等。两种等待均返回最终清理结果，部署从登记表移除之后仍可查询。
当前部署可通过 `request_stop()` 发起自身或父部署的停止。等待自身或父部署停止返回 `WouldDeadlock`。

1. 封住部署准入，向子部署发停止信号。取出订阅与监听登记，在锁外逐项注销。
2. 让受管任务在 `ShutdownOptions.task_drain_grace` 内协作退出，再中止剩余异步任务，等待用户 Future 析构。默认 500 毫秒，设为零会立即发出中止请求。
3. 等待子部署清理和已经开始的 blocking，再执行用户 stop。只有实际 stop 回调中创建并首次 poll 的 blocking Future 能提交清理操作。
4. 析构 Verticle，等待清理期间提交的 blocking，封存并析构异常 hook，移除部署记录并发布结果。封存后设置或清除部署 hook 会返回 `DeploymentTerminated`。

中止只能在执行器取得控制权后生效，已开始的 blocking 会自然结束。丢弃 `TcpIncoming` 会注销监听。最后一个登记退出时释放端口。
已接收的 socket 由调用者持有，可交给受管任务随任务清理。
子部署在开始派发前登记，父部署的失败或取消也会等待尚在启动的子部署。子部署的清理错误汇总到父部署，异常回调由发生错误的部署调用。 [父子部署示例](examples.md#nested_deployment-父子部署)

## 关闭实例与服务

- `TcpServer::request_shutdown(grace)` 通知服务停止接收、排空连接，调用后立即返回。服务可以在所属 Context 中发起关闭。首个有效请求确定期限，零宽限期会立即请求中止剩余连接。
- 连接处理器可用 `connection.stopping()` 等待服务排空信号，并继续使用该连接完成在途工作。
- `TcpServer::shutdown(grace)` 发起排空并等待实际清理，`wait_closed()` 读取同一份结果。到截止时间时若服务仍未清理，框架请求中止，等监听登记和连接都清理后返回 `TcpDrainTimeout`。终止接收错误仍保留，和排空超时并存时作为主因。
- 调用方可以用 `tokio::time::timeout` 给自己的 TCP 等待设限。丢弃等待 Future 后清理继续。在服务所属 Context 中，等待任一接口都会返回 `WouldDeadlock`，可用 `request_shutdown(grace)` 发起。
- `vertx.request_shutdown(&services, grace)` 发起显式排空。传入同一实例的 `TcpServer` 句柄，重复句柄按同一个服务处理。空列表或零期限走普通关闭。请求参数错误时实例继续运行。
- 排空期间，选中的服务停止接收连接。在途请求可继续用 EventBus、派发任务和执行 blocking。新部署及监听返回 `VertxDraining`。其他服务在正式关闭时停止。已单独发起排空的服务取两者中较早的截止点。启动排空时以标准单调时钟计算截止点，由所属 EventLoop 驱动定时。实例汇总每个选中服务的最终结果。
- `vertx.request_close()` 发起普通关闭，可从实例自己的 EventLoop 或 Worker 调用。首次请求选定方式和参数，后续请求共享同一过程。
- `Vertx::wait_closed().await` 等待最终结果，可以先开始等待，再由其他任务请求关闭。部署和业务任务清理后，框架启动单线程内部池回收 Worker，EventLoop 在等待期间继续驱动 I/O。Worker、内部清理池、EventLoop 和已启用的阻塞检查线程都完成 join 后才返回成功。
- `Vertx::close().await` 在首次调用时发起普通关闭，已有关闭请求时等待该请求。等待期限是 `ShutdownOptions.wait_timeout`。等待超时或丢弃 Future 后，清理继续，外部仍可用 `wait_closed()` 读取最终结果。`CleanupFailed` 汇总服务、根部署及线程回收中的失败。
- 实例级任务也使用 `ShutdownOptions.task_drain_grace`。需要为单次等待设限时，可给 `wait_closed()` 或 `wait_stopped()` 加 `tokio::time::timeout`。 [默认值与配置](timers-and-config.md#关闭选项)
- 在本实例的受管执行、EventLoop 线程或阻塞检查线程上，`close()` 和 `wait_closed()` 返回 `WouldDeadlock`。可在这些线程调用 `request_close()`，由外部异步等待。
- `is_admission_closed()` 在正式关闭准入时变为 `true`。排空阶段可从诊断中读取 `CloseStage::Draining`。
- `build()` 或 `try_new()` 创建的 `Vertx` 及其克隆共享关闭所有权。最后一个这样的句柄释放时，实例发起后台关闭。生命周期和 `run_on_context` 传入的句柄及其克隆可以继续访问实例状态、从外部等待关闭，后台关闭仍由应用侧句柄触发。需要把 `Vertx` 移入常驻任务时，克隆框架传入的句柄。

[执行模型](execution-model.md) · [错误与诊断](diagnostics.md)
