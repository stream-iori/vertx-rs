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

- `vertx.deploy(MyVerticle::new()).await` 把已构造的 `Send` 对象交给 EventLoop，生命周期 Future 可以是 `!Send`。对象本身含有 `Rc` 等线程私有状态时，用 `vertx.deploy_local(|| MyVerticle::new()).await` 在目标线程创建它。Worker 对象及生命周期 Future 都要求 `Send`。
- 部署成功时，异步 `start` 已完成。在 `start` 里用 `handler` 或 `handler_local` 注册的订阅已就绪。 [EventBus 消费循环](eventbus.md#消费循环)
- 丢弃已提交部署的等待 Future 会请求停止，后台销毁用户状态和注销资源。start 返回错误或被取消时仍尝试 stop。在框架调用构造闭包或 start 时 panic，框架会跳过用户 stop 并继续清理。
- 生命周期隔离回调构造、每次 poll 及析构时的 panic。stop 的这些阶段都恢复清理用 Context，保留首次错误及后续清理错误。

## 父子部署

一个根部署可以启动多个直接子部署，当前深度上限为一层。所有部署入口都遵守同一规则。 [与 Vert.x 5 的对照](scope.md#父子部署对照)

```text
根部署
├─ 子部署 A
└─ 子部署 B
```

| 调用部署方法的位置               | 结果                                                  |
| -------------------------------- | ----------------------------------------------------- |
| 应用、实例级任务或其他实例的部署 | 在目标实例创建根部署                                  |
| 同一实例的根部署                 | 创建该根部署的直接子部署                              |
| 同一实例的子部署                 | 拒绝创建，错误为 `DeploymentDepthExceeded(子部署 ID)` |

调用时记录归属，首次 poll 才校验、登记和派发。把 Future 移到外部等待仍按原归属处理。原部署已结束时返回 `DeploymentTerminated`。多成员部署把拒绝原因放在 `DeploymentFailed.cause` 中，因深度限制被拒绝时回滚列表为空。 [父子部署示例](examples.md#nested_deployment-父子部署)

## 部署组

| 入口 | 参数 | 执行位置 |
| --- | --- | --- |
| `deploy(verticle)` | 一个已构造的 `Send` 对象 | EventLoop |
| `deploy_local(factory)` | 构造一个对象的闭包 | EventLoop |
| `deploy_worker(verticle)` | 一个已构造的 Worker 对象 | Worker |
| `deploy_many(count, factory)` / `deploy_worker_many(count, factory)` | 成员数及接收序号的构造闭包 | EventLoop / Worker |

批量部署从序号 0 开始，等前一个成员启动成功后再构造下一个。共享配置可由闭包捕获。成员数为 0 时返回 `InvalidOptions`。
所有入口都返回 `DeploymentGroup`，组内成员共用调用时确定的父部署。用 `group.stop().await` 停止整组。
用 `group.members()` 选择成员，查看 ID、设置异常回调或管理单个部署的停止。要求恰好一个成员时用 `group.single_member()`。部署内部用 `vertx.current_deployment()` 获取当前成员。

- `stop()` 在调用时通知所有成员，返回的 Future 等待整组清理。`stopped()` 可独立观察结果。组内成员或成员的直接子部署等待整组时返回 `WouldDeadlock`。
- 单成员组直接返回该成员的启动或清理错误。多成员组启动失败会等待回滚，`DeploymentFailed` 保留启动错误和回滚错误。停止多成员组时用 `CleanupFailed` 汇总清理错误。两个汇总入口都按启动顺序用 `DeploymentCleanupFailed` 携带成员 ID 和原始错误。取消启动等待会发出停止请求，由各自作用域继续清理。

[成功批量部署](examples.md#pipeline配置多实例与背压) · [批量启动失败](examples.md#deployment_rollback失败实例也需要清理)

## 受管任务

| 入口                                         | 约束                                                                                                                    |
| -------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| `Vertx::run_on_context`                      | 将一次返回 `()` 的回调排进目标 Context，方法返回 `()`。所有权归目标作用域                                                |
| `Vertx::spawn` | 立即提交 Send Future。同实例继承当前 Context，其他调用创建目标实例级 EventLoop 任务 |
| `Vertx::until_stopping` | 在当前任务等待，停止返回 None，同轮停止优先 |
| `Vertx::spawn_local`                         | 在所属 EventLoop 上提交。Future 和结果可以持有 `Rc`                                                                     |
| EventBus `handler` / `handler_local`            | 处理发往 Verticle 地址的业务消息，使用注册订阅时的 Context |
| `execute_blocking` / `execute_blocking_with` | 闭包返回 `Result<T>`，调用方一次 `.await?` 获取结果。默认按来源 Context 排队，传 `false` 允许并行                       |
| `Vertx::stopping()`                          | 返回可移入任务的等待信号。调用时选定当前部署或实例作用域                                                                |

`run_on_context` 继承本实例当前的 Context 和作用域，框架外调用时按调用线程选择实例级 EventLoop。目标作用域停止接收任务后，新的回调会跳过。回调执行时的 panic 走部署或实例的异常路径。 [执行模型](execution-model.md#业务入口和资源归属) · [异常路由](diagnostics.md#异常路由)

`TaskHandle<T>` 等待得到 `Result<T>`。丢弃句柄会分离等待者，任务继续由作用域管理。
调用 `cancel()` 请求取消。正在执行的 poll 若返回结果，就保留这个结果。若任务尚未开始或该 poll 返回 `Pending`，取消后等待得到 `TaskCancelled`。结果发布晚于用户 Future 析构。
任务提交时分配一次 `TaskId`，诊断和执行器使用同一个 ID。提交失败释放登记，关闭期间迟到的取消句柄会收到已请求的中止。
普通任务向部署或实例报告失败，等待句柄也能读到错误。[受管 Handler](eventbus.md#消费循环)用订阅句柄注销。手动接收用 `Receiver::close` 或丢弃接收器。[周期任务](timers-and-config.md)复用普通任务的停止和错误处理。

## 停止部署

| 用法                           | 行为                                                                 |
| ------------------------------ | -------------------------------------------------------------------- |
| 外部 `deployment.stop().await` | 在调用时发起停止，等待最终清理结果                                   |
| 内部 `drop(deployment.stop())` | 发起自身或父部署的停止，然后退出当前任务。也可把 Future 交给外部等待 |
| `deployment.stopped().await`   | 观察最终清理结果，可以在停止发起前或部署从登记表移除后等待           |

`stop()` 的 Future 即使从未 poll，已发起的清理也会继续。重复调用共享最终结果。
每次 poll 都检查等待位置。等待自身或父部署返回 `WouldDeadlock`。用 `stop()` 发起的停止已经生效，该错误只返回给当前等待者。
应用可用 `tokio::time::timeout` 限制等待时间，再通过 `stopped()` 继续观察。调用方超时后，后台清理继续。

1. 封住部署准入，向子部署发停止信号。取出订阅与监听登记，在锁外逐项注销。
2. 让受管任务在 `ShutdownOptions.task_drain_grace` 内协作退出，再中止剩余异步任务，等待用户 Future 析构。默认 500 毫秒，设为零会立即发出中止请求。
3. 等待子部署清理和已经开始的 blocking，再执行用户 stop。只有实际 stop 回调中创建并首次 poll 的 blocking Future 能提交清理操作。
4. 析构 Verticle，等待清理期间提交的 blocking，封存并析构异常 hook，移除部署记录并发布结果。封存后设置或清除部署 hook 会返回 `DeploymentTerminated`。

中止只能在执行器取得控制权后生效，已开始的 blocking 会自然结束。丢弃 `TcpIncoming` 会注销监听。最后一个登记退出时释放端口。
已接收的 socket 由调用者持有，可交给受管任务随任务清理。
子部署在开始派发前登记，父部署的失败或取消也会等待尚在启动的子部署。子部署的清理错误汇总到父部署，异常回调由发生错误的部署调用。 [父子部署示例](examples.md#nested_deployment-父子部署)

## 关闭实例与服务

- `TcpServer::shutdown(grace)` 在调用时通知服务停止接收、排空连接，返回完成 Future。服务可以在所属 Context 中发起关闭。首个有效请求确定期限，零宽限期会立即请求中止剩余连接。
- 连接处理器可用 `connection.stopping()` 等待服务排空信号，并继续使用该连接完成在途工作。
- `TcpServer::closed()` 观察同一份清理结果，也能读取终止接收引发的清理结果。到截止时间时若服务仍未清理，框架请求中止，等监听登记和连接都清理后返回 `TcpDrainTimeout`。终止接收错误和排空超时并存时，终止接收错误作为主因。
- 服务所属 Context 可以调用 `shutdown(grace)` 发起排空，然后把 Future 交给外部或丢弃。该 Context 中等待 `shutdown(grace)` 或 `closed()` 的结果会返回 `WouldDeadlock`。
- `runtime.close_with_drain(&services, grace)` 在调用时发起指定服务的排空，之后关闭实例。传入同一实例的 `TcpServer` 句柄，重复句柄按同一个服务处理。空列表直接走普通关闭，忽略 `grace`。非空列表在校验服务归属后，零期限也走普通关闭。参数校验失败时，实例保持运行，错误由返回的 Future 报告。
- 排空期间，选中的服务停止接收连接。在途请求可继续用 EventBus、派发任务和执行 blocking。新部署及监听返回 `VertxDraining`。其他服务在正式关闭时停止。已单独发起排空的服务取两者中较早的截止点。启动排空时以标准单调时钟计算截止点，由所属 EventLoop 驱动定时。实例汇总每个选中服务的最终结果。
- `runtime.close()` 在调用时发起普通关闭。首个有效请求选定方式和参数，后续调用观察同一个结果。`CleanupFailed` 汇总服务、根部署及线程回收中的失败。
- `VertxRuntime::closed()` 可在关闭发起前开始等待。部署和业务任务清理后，框架启动单线程内部池回收 Worker，EventLoop 在等待期间继续驱动 I/O。Worker、内部清理池、EventLoop 和已启用的阻塞检查线程都完成 join 后，关闭 Future 才返回成功。
- 实例级任务也使用 `ShutdownOptions.task_drain_grace`。调用方可用 `tokio::time::timeout` 限制单次等待。超时或丢弃 Future 后，清理继续。 [默认值与配置](timers-and-config.md#关闭选项)
- 在本实例的受管执行、EventLoop 线程或阻塞检查线程中 poll 关闭 Future 会返回 `WouldDeadlock`。业务任务可通过应用提供的通道通知外层，由外层发起并等待关闭。
- `is_admission_closed()` 在正式关闭准入时变为 `true`。排空阶段可从诊断中读取 `CloseStage::Draining`。

### 应用所有权和停止信号

`VertxRuntime::builder().build()` 或 `VertxRuntime::try_new()` 返回唯一的所有者。
`runtime.vertx()` 借出业务句柄。传入 Verticle 或回调的 `Vertx` 和应用取得的句柄权限相同，可以克隆，均无实例关闭入口。

```text
业务任务 ── 应用提供的 oneshot ──→ 应用持有的 VertxRuntime
   ↑                                  │ runtime.close()
   └── vertx.stopping().await ←── 关闭准入
                                      ↓
                               清理资源 → join → 返回关闭结果
```

正常退出时显式等待 `runtime.close().await`。提前释放 `VertxRuntime` 会请求后台关闭，
即使任务仍持有 `Vertx` 克隆也会清理。析构不等待线程退出，也无法返回错误。
需要跨所有者生命周期观察结果时，先取得 `runtime.closed()` 返回的 Future，再在外部等待。

框架隔离部署和关闭阶段日志事件的可展开 panic，继续执行清理。
[关闭示例](../examples/graceful_shutdown.rs) · [执行模型](execution-model.md) · [错误与诊断](diagnostics.md)
