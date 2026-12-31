# 验收与测试组织

[返回文档索引](index.md)

## 验收

以下是整体行为要求，每次修改按涉及的风险选择回归场景；必跑检查见 [AGENTS.md](../AGENTS.md)。

- 同一个 EventLoop 上多 Context 交替 await 不串线；跨 OS 线程 poll 后 TLS 不残留。
- 普通 Verticle 的框架内构造闭包、start、受管任务、stop 和析构始终位于所属 OS 线程与 Context。
- blocking 保留来源 Context，物理线程为 `Blocking`。默认和具名池互相隔离，满载时返回 `Overloaded`，容量包含排队和运行的任务。
- 验证单线程阻塞池和有序队列的重入等待。EventLoop 上的 Future 可异步等待 blocking，嵌套提交的句柄能交给外部等待。
- 阻塞池可等待独立 EventLoop 上的 Future。验证已完成任务与跨实例等待。结果析构退出 Context 后仍拒绝在本实例执行线程上等待关闭。
- EventLoop 与阻塞池的 ThreadId 集合互不相交。验证默认池和具名池各自的限额与回收。
- 在 EventLoop 上验证真实异步 I/O、Timer 和 timeout。取消与析构 panic 不影响后续任务和 Context。
- EventLoop 同线程派发不内联；跨线程早到取消、运行中取消及关闭入队竞争不遗失任务结果。
- 共享 TCP 监听验证同批端口 0 共享、跨批独立分配、单成员多次绑定、部署组地址查询、同端口分流、等待取消和端口重绑。受管 TCP 服务验证端口级连接额度、排空超时和连接析构。
- [实例测试](../tests/integration/facade.rs)验证克隆共享实例，丢弃创建时的句柄后仍能提交任务，通过另一份句柄显式关闭后所有句柄拒绝提交。后台任务返回业务错误后，部署仍由应用控制。
- 阻塞作业检查许可随实际作业释放。请求测试分别检查等待准入、等待回复、超时、取消和迟到回复。
- 部署管理覆盖启动中、运行和停止中，检查禁用诊断时仍可按 ID 停止，名称回调 panic 时无残留。
- 验证 `ctx.event_bus()` 与 `vertx.event_bus()` 共享总线，停止取得句柄的部署不影响其他部署的订阅。
- 填满邮箱后测试取消等待、停止及同名重绑。等待中的发送不能转投同名新订阅。消息流在错误 Context 读取后回到原 Context，应能取出原消息。
- 同一个消费入口覆盖回调和手动收件。验证最终容量、跨 Context 激活、手动收件拒绝并发配置，以及失败后订阅数不变。
- `Sender::publish` 覆盖新增、注销和重新绑定的订阅。检查多个接收者共享消息头，修改其中一份后各自独立。复用请求句柄时核对接收方与原始字符串的指针。
- 发送句柄覆盖默认消息头、重复键、克隆和单次覆盖。验证 `try_send` 失败时保留原值，显式传入空配置只清空本次消息头。
- 请求句柄覆盖动态地址、重复请求头、重新选路和超时。调用方丢弃请求后，等待中的 `ReplySender::wait_closed` 必须被唤醒。
- 用两个独立的请求地址验证请求命中指定部署。等待部署停止后，它的地址返回 `NoConsumer`，其余部署仍可应答。
- 从外部线程复用 `ctx.handle()` 返回的 `ContextHandle`，检查 EventLoop 的 Context ID 和线程 ID。验证 `vertx.new_context()?` 返回的句柄在创建它的部署停止后仍可提交任务，实例关闭后拒绝提交。阻塞池与裸 Tokio 任务不能取得本地执行权限。
- 在同一部署内分别用 `vertx.spawn` 和 `ctx.spawn`，停止部署后只保留实例任务。单 EventLoop 下，等待 blocking 时验证心跳、TCP 接收和请求进度。
- 用受管任务覆盖首次 poll 前的取消、Context 恢复和析构后通知。
- 验证 `run_until_stopping` 捕获调用时的部署，移出部署后仍按原停止信号退出。
- TCP 和 Axum 覆盖应用直接启动，并验证未交付的 TCP 启动结果释放监听。Axum 适配测试校验 HTTP handler 在 await 前后保持 Context 和线程，实例排空期间在途请求仍能使用 EventBus 和默认阻塞池。
- 实例排空验证同端口只暂停选中服务、首次请求优先、跨实例校验和共同期限。覆盖重复句柄、独立和实例截止点交叠、调用方虚拟时钟、等待取消，以及实际清理后的唯一超时结果。
- 初始化部分失败回收已创建线程。close 成功时所有执行器线程已 join。显式关闭 `Vertx` 时，持有注入句柄的 Verticle 和挂起任务也会清理，持有 `EventBus`、`Receiver`、`Deployment`、任务句柄或 Waker 时，实例仍可关闭。
- start/stop 错误、panic、取消、关闭、批量回滚和自身撤销均有回归覆盖。
- 显式开启任务 Span 后，在 EventLoop 延迟创建任务时注入 Span 构造 panic。验证批量回滚、父部署停止与关闭竞争能保留错误且不残留登记。
- 单 EventLoop 内自发送 10,000 条消息，验证消费结束前同一 Context 的心跳能持续推进。覆盖同步、串行异步、并发异步和途中注销。
- [部署提交单测](../src/vertx/submission.rs)控制登记与提交之间的时序，覆盖命令丢弃、提交失败、panic、父部署停止和实例关闭。
- 父子部署验证调用时归属、各部署入口拒绝孙部署、跨实例部署、子启动与父停止竞态、子部署等待父部署时返回 `WouldDeadlock` 及清理错误归并。部署组验证共享配置、`begin_stop` 立即通知全组、外部限时等待后继续观察，以及同样的错误保留各自成员 ID。
- 覆盖构造、poll 和析构生命周期 Future 的 panic，以及原始错误和清理错误同时保留。
- 验证两种入口取得的 `EventBus` 都支持回调跨 await 持有 `Rc`，且线程与 Context 保持不变。拒绝从其他实例、阻塞池或裸 Tokio 任务注册。
- EventBus 验证同步与异步回调、本地状态、并发上限以及处理单条异常后继续接收。[请求测试](../tests/integration/typed_request.rs)区分 `Ok(())` 和 `reply(())`，检查迟到的回复和拒绝各计数一次，且不触发异常回调。
- TCP 验证同地址服务的连接错误、后续接收、原始 I/O 错误和 `wait_closed()`。
- [日志归属测试](../tests/integration/tracing_propagation.rs)验证发送方和接收方使用不同订阅器时，回调、手动收件与取消析构沿用接收任务的 Dispatch。默认沿用应用 Span，任务、blocking、发送和请求均不创建额外 Span。
- 验证 Context 优先、实例回退、缺省日志、原线程身份和业务错误直返。覆盖回调内替换、清除、回调 panic、析构失败以及持有作用域时关闭。

- 验证诊断回调重入准入、任务提交失败、abort 句柄迟到和 TCP 同地址重绑后的旧登记。
- 禁用的 select 分支无副作用。同步请求立即开始清理，异步方法首次 poll 发起。取消等待后仍可读最终结果。自等待在发出请求前被拒绝。
- 路由注册、清扫和最后订阅注销竞争后不残留路由。`send` 等待选中的满邮箱，`request` 的超时覆盖入队和回复。
- `send` 投给当前订阅时，满邮箱返回 `WouldDeadlock` 并保持等待数为零。有空位时验证 `Sender::send_with_options` 正常投递并保留 headers。同一 Context 的不同订阅依然可以等待空位。
- [异常策略测试](../tests/integration/errors.rs)覆盖关闭诊断时的堆栈、任务与异常回调共享现场，以及子进程内默认隔离和主动 abort 的区别。用 `cargo test --test integration errors::` 单独运行。
- 业务失败、重复 headers、完整响应、迟到回复和广播报告有回归覆盖。验证诊断关闭时仍能读取本次广播报告，同步和异步回调都能在迟到回复后继续消费，`late_replies` 按投递失败次数计数，返回 `ReplyClosed` 不触发异常回调。
- Rustdoc 验证地址和调用方法匹配、消息体和回复类型、一次性回复。集成测试验证运行时地址名、同名协议冲突、队列容量和广播。
- 等空位的 `send` 重复轮询只登记一个等待者。丢弃、超时、受管任务取消、注销和实例关闭会释放等待。publish 先获得许可再 Clone。
- pipe 验证背压、有限 EOF、异步 flush/close、主错与清理错误、!Send/!Unpin、取消析构及 Context/Span 隔离。
- [阻塞检测测试](../src/deployment/tests/diagnostics.rs)同时阻塞 EventLoop、默认阻塞池和具名阻塞池，检查快照能区分三个任务，独立检查线程能在操作返回前告警，同一次阻塞只告警一次。覆盖[线程记录切换与嵌套](../src/diagnostics/thread.rs)和[任务详情上限与 Waker 转发](../src/diagnostics/task/tests.rs)。
- 队列快照区分 queued/reserved/waiting，详情受限；并发关闭/注销后活跃计数归零。
- 虚拟时间下验证绝对期限和 Burst、Skip、Delay。真实 EventLoop 验证任务归属与协作停止。
- Receiver 覆盖跨 Context 拒绝、取消安全和外部保留句柄。Handler 覆盖默认并发与积压告警、串行自请求、显式限额和迟到回复。
- 全 workspace 的单测、集成测试、Rustdoc、Clippy 和格式检查通过。跨业务门面的改动实际运行全部核心、Codec 和 Axum 示例。
- 不以未经测量的性能或完整 Vert.x Core 兼容率作承诺。

## 测试组织

继续使用标准 Rust test harness 和 Tokio 测试入口，用 [rstest](https://docs.rs/rstest/0.28.0/rstest/) 补充命名参数用例与 fixture。
同一次操作的多项断言放进同一个用例。公共行为优先由集成测试覆盖，单测用于故障注入、内部副作用和其他需要访问内部状态的断言。
参数化在编译时生成独立测试，支持 `--list`、按名称筛选及逐例失败报告。

| JUnit 5 中的需求 | 本项目做法 |
|---|---|
| 参数化、方法提供测试数据 | `#[rstest]` + `#[case::场景名(...)]`，每例独立创建资源 |
| 多维组合 | 用显式 case 覆盖影响结果的分支。维度之间的交互会改变结果时，再用 `#[values(...)]` 展开组合 |
| 每例初始化 | `#[fixture]` 提供独立 `Vertx`，有特殊线程数、诊断或关闭配置时在测试里显式 builder |
| 每例清理 | 显式等待 `vertx.close().await` 或池 shutdown。丢弃实例句柄只释放引用 |
| 职责分组 | 通过外部 `mod` 按文件拆分，保留单一 integration target 和测试名称 |
| 动态测试工厂 | 暂无运行时扫描文件或协议数据生成用例的需求；未来需要时单独评估自定义 harness |

```text
tests/
 ├─ integration.rs：仅声明职责模块，保留 integration target
 └─ integration/
      ├─ support.rs：独立 fixture、Verticle 适配、日志缓冲及可控 Sink
      ├─ configuration.rs / lifecycle.rs / deployment_tree.rs / shutdown.rs
      ├─ facade.rs / context.rs / blocking.rs
      ├─ blocking/pools.rs：容量、资源隔离、停止和回收
      ├─ eventbus/：delivery、broadcast、consumer、backpressure
      ├─ receiver.rs / typed_request.rs / shared_state.rs / timers.rs
      └─ errors.rs / diagnostics.rs / tracing_propagation.rs / streams.rs

src/* 的 #[cfg(test)]：内部不变量，保留在实现所在模块
 └─ EventLoop 内再按调度、取消、关闭及 panic 恢复分组
```

需要直接提交私有 Context 任务的用例放在 `src/deployment/tests/`，通过 `cargo test --lib deployment::tests` 运行。

职责文件通过入口的 `#[path = "integration/…"] mod …;` 加载，不放在 tests 根目录作为独立 target。
各模块显式导入所需类型和 support 帮助，不依赖入口的通配导入。保留同一测试进程，避免重复编译辅助代码及改变 tracing 测试的进程隔离方式。

用 `cargo test --test integration eventbus::` 运行整组。按主题筛选时，在 `eventbus::` 后加子模块名。

| 子模块 | 覆盖范围 |
|---|---|
| [delivery](../tests/integration/eventbus/delivery.rs) | 地址、跨部署投递、订阅归属 |
| [broadcast](../tests/integration/eventbus/broadcast.rs) | 广播、轮询、投递报告和克隆 |
| [consumer](../tests/integration/eventbus/consumer.rs) | 处理器注册、串行与并发、EventLoop 上的心跳 |
| [backpressure](../tests/integration/eventbus/backpressure.rs) | 邮箱满、等待取消和自发送 |

fixture 不使用 `#[once]` 共享 Vertx、Context、runtime 或当前 Dispatch；每例持有独立资源。
fixture 只消除重复创建，时序、消息、断言和清理保留在测试主体，公共帮助放 support；不增加统一动态类型场景执行器。
`#[rstest]` 放在 `#[tokio::test]` 之前，`start_paused` 等属性继续显式写在 Tokio 入口上。
保留 barrier/channel 握手、重复 wake 和注册竞争压力循环：它们构成同一个并发场景，不能拆成彼此独立的 case。
不为压缩行数把 !Send 测试改成 Send。

## 测试编写与验证

- 并发时序使用 channel、barrier 或明确的就绪信号，不仅靠 sleep 碰竞态。
- 可能造成同步死锁的回归在独立测试子进程执行，父进程设置期限并负责回收。
- 线程亲和性同时检查实际 `ThreadId` 和 Context。跨线程回派前后核对原部署身份。
- Timer 优先用暂停时间测试；与独立 runtime 配合时明确控制虚拟时间推进，或在关闭前恢复时间。
- 测试使用小线程池，同时覆盖同 Context 串行与不同 Context 并行。
- 简单无参数用例可用原生 test，不必强制添加 rstest。
- 按修改风险补充失败、panic、取消、析构、满队列、超时及注册/清扫或关闭竞争的回归。
- 文档示例用 `cargo test --workspace --doc` 验证。公共库目标通过 `RUSTFLAGS="-D missing-docs" cargo check --workspace --lib`。
- 用 `cargo run --example <示例名>` 验证[示例目录](../examples/README.md)里的预期结果。`deployment_rollback` 会打印预期的启动和清理错误，成功时退出码为 0。回归用例放在测试目录或对应的实现模块。
- 区分断言失败、超时与环境拦截，准确报告实际执行的命令和结果，不绕过验证。当前工具链通过不代表 MSRV 已验证。
- 已通过的检查只在新增改动、失败或未解决疑点需要时补验。

## 常用命令

核心库的 `unwrap()` 检查只编译生产库，测试和文档示例豁免。锁中毒测试覆盖拒绝新工作、保留原始错误、唤醒等待者、回收资源和诊断降级。析构期间再次 panic 会终止进程，相关测试在子进程中运行。

```sh
cargo clippy -p vertx-rs --lib -- -D warnings -D clippy::unwrap_used
cargo test --lib poison
```

测试名称支持子串匹配。

```sh
cargo test --test integration -- --list
cargo test --test integration streams::
cargo test --test integration tcp::
cargo test --test integration tcp_server::
cargo test --test integration deployment_tree::
cargo test --test integration blocking::
cargo run --example ping_pong
cargo run -p vertx-rs-codec --example tcp_framed_request
cargo test --test integration receiver::
cargo bench --bench messaging
cargo test -p vertx-rs-axum --test service
cargo test --test integration read_and_close_errors
cargo test --lib eventloop::tests::cancellation::
```

网络示例先运行 `cargo run --example tcp_server`，共享监听运行 `cargo run --example tcp_shared_listener`，HTTP 路由运行 `cargo run -p vertx-rs-axum --example axum_http1`。
[示例说明](examples.md#tcp-与-http-示例)

## 独立项目与 CI

```sh
cargo run --manifest-path tests/downstream/Cargo.toml
```

[独立项目](../tests/downstream/src/main.rs) 使用自己的 Cargo workspace，仅通过公开 API 接入。
每轮启动 HTTP 服务，经 EventBus 调用具名阻塞池，验证业务错误、并发请求、满队列超时、在途请求排空、资源计数归零和端口复用，连续执行 10 轮。

[CI](../.github/workflows/ci.yml) 在 Linux 上检查 MSRV 和 stable，在 macOS 上检查 stable。
每个组合运行格式、Clippy、构建、测试、文档检查、全部示例和独立项目。
回归测试覆盖外部保留有序 blocking 句柄、子任务取消后继续消费、部署日志 panic 后继续清理。全局日志订阅器测试用子进程隔离。

## 性能基准

`cargo bench --bench runtime` 在 release 模式测量同时存活的 1,000 和 10,000 个任务。每组使用 1、2 或 4 个 EventLoop，分别关闭诊断、使用默认诊断、开启任务和队列详情。
提交耗时包含所有任务到达首次 poll，清理耗时从发出完成信号到全部任务已析构并返回。快照耗时是在后台任务持续让出并重新排队时，采样 128 次得到的均值。
每组先预热两次，再取七次样本的中位数。前后对比在同一台机器使用相同参数。

`stop_close_ms` 单独统计任务回收以后，停止各部署并关闭实例所用的时间。

`cargo bench --bench execution` 比较 1/1、2/2 和 4/4 的 EventLoop 线程数与每个阻塞池的线程数配置。每组预热一轮，取七轮中位数。默认池和有序池各设置 2000 个名额，任务与 blocking 批量提交 2000 项后等待，部署逐次启动与停止 100 次，消息错误用 2000 条同步 Handler 失败，最后投递一条确认消息并核对完成数量。该组用空异常回调接收错误，包含现场捕获开销，排除终端输出耗时。输出为每项摊销微秒。

### EventBus

```sh
# 五个独立进程，每个进程都检查两项 80% 门槛
for run in 1 2 3 4 5; do cargo bench --bench messaging -- gate || exit 1; done
cargo bench --bench messaging
cargo bench --bench messaging_load
```

第一条命令只验收公开的 `event_bus.send` 到手动 Receiver 和默认同步 Handler。每个进程的三条路径轮换顺序，预热 2 轮、统计 11 轮各自的吞吐中位数。每轮 15 万条 usize，单外部发送方、一个 EventLoop、一个订阅、容量 256，逐条核对顺序，计时到最后一次接收确认。开启默认诊断，不安装日志订阅器。选择空闲机器，避免同时编译或运行其他基准。

第二条额外对比开关诊断、请求并发 1 和 16、满队列等待取消。第三条的单消息头和多消息头场景在循环外绑定 Sender，循环内逐次传入投递配置。该基准单列预绑定、串行异步、四发送方、轮询、地址切换、headers、大消息、关闭耗时和尾延迟。测试丢包或顺序错误时基准失败。吞吐折算的单条时间不代表请求延迟。详见[执行记录](../todo/eventbus-performance.md#执行记录)。

### 补充性能场景

在同一台机器上固定工具链和 Cargo.lock，用 `cargo bench --locked --no-run` 预编译，再逐个运行。设置 `VERTX_BENCH_RAW=1` 保留每轮数据。跨版本对比时交替运行两版，记录负载、退出码和失败轮次。正式门禁单独运行，以下场景不计入门禁。

| `cargo bench --bench` 后的参数 | 测量内容 | 预热 + 采样 |
|---|---|---|
| `execution -- deployment` | 分别配置 1、2、4 条 EventLoop 线程，每轮串行启动并停止 100 个空部署 | 1 + 7 |
| `runtime -- drivers` | 每条 EventLoop 自唤醒 10,000 次、定时等待 16 次或 UDP 回环 500 次 | 2 + 7 |
| `runtime -- dispatch` | 一万次外部回派，输出首次 poll 等待 p50/p95/p99、心跳与 UDP 往返次数、最大定时器延迟和关闭时间 | 首轮预热，后 5 轮逐行输出 |
| `messaging -- explore` | 按正式场景轮换四条路径，另测首次 poll 就绪的异步 Handler | 2 + 11 |
| `messaging_load -- async` | 串行挂起 0、1、3 次和并发上限 16 挂起 1 次。逐条从发送前计到处理完毕 | round=0 预热，后 5 轮逐行输出 |
| `messaging_load -- logging` | 对照 mpsc 和固定地址同步 Handler，检查普通日志配置对吞吐的影响 | 1 + 5 |
| `messaging_load -- broadcast` | 预绑定 Sender，每次广播重新构造投递配置，向 1、2、4 个订阅者广播 16,384 次，标头 0、1、3 个。每个邮箱放得下整轮消息，发完后逐条核对重复键和顺序 | round=0 预热，后 5 轮逐行输出 |

`deployment` 从实例外提交。每轮按单次部署计算平均微秒数，`start_us` 计到启动成功，`stop_us` 计到 `stop().await` 返回，`cycle_us` 覆盖两段。三列各取七轮中位数，完整周期取同轮两段之和再求中位数。实例创建和关闭在计时范围外。见[部署基准与结果通道评估](../todo/runtime-performance.md#部署基准与结果通道评估)。

`dispatch` 中普通轮在任务回收后计关闭耗时。积压关闭轮从请求关闭计到线程回收，只统计成功返回的任务延迟，监测任务被取消时心跳和延迟列为 0。

日志对照用独立进程运行 `explore` 和 `logging`。默认不装订阅器，设置 `VERTX_BENCH_LOG=warn` 或 `debug` 安装写入空设备的订阅器。分配采样与吞吐测试分开，下面的命令会输出 PID 并停留 5 秒，方便读取分配栈。

```sh
VERTX_BENCH_PROFILE=wake cargo bench --bench runtime -- drivers
# scope 测量 ContextHandle::spawn，另可选 local、instance、ordered、blocking
VERTX_BENCH_PROFILE=scope cargo bench --bench execution
# 另可选 tokio、receiver、ready
VERTX_BENCH_LOG=warn VERTX_BENCH_PROFILE=handler cargo bench --bench messaging -- explore
# 两个订阅者，标头数可选 0、1、3
VERTX_BENCH_PROFILE=3 cargo bench --bench messaging_load -- broadcast
```

分配进程使用 2,000 个任务或 2,048 条消息。自唤醒进程保留 Waker 副本，避免采样工具合并相邻分配和释放。各阶段实测见[性能实施记录](../todo/runtime-performance.md#实施与验收记录)。

### EventBus 消费入口与消息头共享

对比 `495f34c` 和统一消费入口后的实现。macOS arm64、Rust 1.100.0、Tokio 1.54.1，使用同一份 Cargo.lock。运行 `messaging_load` 和 `messaging_load -- broadcast`，四对进程交替先后顺序。单发取四个进程各自中位数的中位数，广播取去掉预热后的 20 轮中位数。表中单位为万次调用/秒。

| 场景 | 改前 | 改后 | 变化 |
|---|---:|---:|---:|
| 广播，1 个订阅者、3 个消息头 | 382.1 | 417.0 | +9.1% |
| 广播，2 个订阅者、3 个消息头 | 203.8 | 245.4 | +20.4% |
| 广播，4 个订阅者、3 个消息头 | 101.6 | 145.3 | +43.0% |
| 广播，2 个订阅者、无消息头 | 377.3 | 365.1 | −3.2% |
| 单发，预绑定地址 | 851.0 | 851.4 | +0.0% |
| 单发，每条设置 1 个消息头 | 634.1 | 614.8 | −3.0% |
| 单发，每条设置 3 个消息头 | 490.0 | 473.0 | −3.5% |
| 单发，两个订阅者轮询 | 1306.5 | 1189.6 | −8.9% |
| 单发，正文 1024 字节 | 371.9 | 346.6 | −6.8% |

旧版直接指定地址和投递配置，新版在计时前绑定 `Sender`。两版广播都在循环内构造消息头，计时包含接收和顺序校验。上述数据反映整条调用路径的差异，不能单独归因于消息头共享。复用请求句柄时的字符串分配另由[请求测试](../tests/integration/typed_request.rs)核对。

### 早期任务登记优化

在 Apple M4、macOS 27.2.1、Rust 1.100.0 上，对比基线 `158ec91` 与重构后的实现。

| EventLoop | 诊断 | 任务数 | 提交 ms | 清理 ms | 快照 µs |
|---:|---|---:|---:|---:|---:|
| 1 | 关 | 1,000 | 2.920 → 1.164 | 0.468 → 0.895 | 0.036 → 0.030 |
| 1 | 关 | 10,000 | 249.246 → 5.753 | 5.883 → 5.459 | 0.041 → 0.015 |
| 1 | 开 | 1,000 | 2.862 → 0.731 | 0.718 → 0.671 | 0.050 → 0.081 |
| 1 | 开 | 10,000 | 252.293 → 7.156 | 8.046 → 7.219 | 0.051 → 0.084 |
| 2 | 关 | 1,000 | 2.159 → 0.446 | 0.461 → 0.400 | 0.032 → 0.018 |
| 2 | 关 | 10,000 | 137.250 → 3.823 | 4.671 → 3.723 | 0.040 → 0.018 |
| 2 | 开 | 1,000 | 2.214 → 0.668 | 0.905 → 0.844 | 0.042 → 0.082 |
| 2 | 开 | 10,000 | 137.131 → 6.067 | 9.751 → 8.994 | 0.089 → 0.112 |

任务登记改为按 ID 插入、完成时删除，提交耗时随任务规模增长。单 EventLoop、诊断关闭、1,000 个任务的清理耗时增加。
诊断开启时快照有几十纳秒额外耗时，保留当前诊断锁与采样模型。

运行时动态生成独立用例可参考 [libtest-mimic](https://docs.rs/libtest-mimic/latest/libtest_mimic/)，需要自定义 harness，且不支持标准输出捕获。
当前用例在编译期可枚举，保留标准 harness 能继续直接使用现有 cargo/IDE 测试发现和日志捕获。

## 相关主题

[生命周期与关闭](lifecycle.md)、[错误与可观测性](diagnostics.md)。
