# 变更记录

## 未发布

### API 变更

- 时间统一用 `tokio::time`。删除框架的定时器、定时回调、句柄和专用取消错误。用 `Vertx::spawn` 提交受管 Future，用 `until_stopping` 组合停止信号。
- EventBus 新增 `subscribe`、`serve`、`try_send`、`respond` 及本地自动回复。每个 Handler 默认在途 1 条。可在 `eventbus::ConsumerOptions` 上显式设置并发。
- 消息类型与配置集中到 `vertx_rs::eventbus`，显式请求和回复使用 `Request`、`Reply`。地址只描述数据类型，应用在边界转换。字节适配器单独放在 `vertx-rs-codec`。
- EventBus 增加可克隆的 `bus.sender(&address)`。普通发送和预绑定发送共用容量、轮询和关闭检查。
- 逐条消息计时改为可选的有界批次。用 `message_tracing` 选择采样或全量，应用用 `take_message_traces` 获取唯一读端。默认关闭计时，发送方的日志上下文仍会传播。
- 诊断增加在途处理数、迟到回复、自动回复投递失败和立即发送拒绝计数。
- 应用持有不可克隆的 `VertxRuntime`，负责构建、实例异常回调、排空和关闭。通过 `runtime.vertx()` 取得可克隆的业务句柄。业务任务通过应用通道请求退出。

### 修复

- 串行处理器同步等待自身请求时，在入队前返回 `WouldDeadlock`。调用方离开后，自动回复只记诊断，手动回复仍返回 `ReplyClosed`。
- 外部保留的有序 blocking 等待 Future 不再阻止部署停止、清理闭包执行或实例关闭。
- EventBus 处理器返回子任务的 `TaskCancelled` 时，异常回调收到错误，订阅继续处理下一条消息。
- 部署和关闭阶段的日志订阅器发生可展开的 panic 时，框架继续执行生命周期清理。
- 手动邮箱在最后一次已提交的发送退出并释放队列后才完成部署清理。保留 Receiver 不延长部署寿命。
- 消息处理和丢弃路径在创建 span 的追踪器中释放父子引用，避免跨追踪器取消时 panic。

### 验证

- 新增独立的 Axum 接入项目、可执行的 README 示例和 Linux、macOS CI。
