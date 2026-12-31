# 示例运行顺序

[示例目录和运行命令](../examples/README.md) · [第一个服务](getting-started.md)

读服务示例时先找 `run`，它写的是调用顺序。再看服务的 `start` 方法，里面注册了收到消息时要执行的代码。`main` 负责创建实例，最后等待关闭。

## 一次请求和多次请求

[ping_pong](../examples/ping_pong.rs) 和 [counter](../examples/counter.rs) 的区别在于回调有没有自己的状态。

```text
调用方                                   计数服务
vertx.deploy(Counter).await           ──→ 创建 total = 0，注册回调
                                      ←── 启动完成
counter.request(3).await              ──→ total += 3
                                      ←── request.reply(3)
counter.request(4).await              ──→ total += 4
                                      ←── request.reply(7)
```

`total` 写在回调外，启动时只创建一次。`move` 把它交给回调保存。同步回调逐条执行，第二次请求能读到第一次留下的 3。加法和回复都是同步操作，回调直接返回 `request.reply(total)`。

两个回调共享列表的例子见 [local_state](../examples/local_state.rs)。两个回调都用 `ctx.event_bus().consumer(&address)?.register(...)?` 注册在同一个 EventLoop 上，通过 `Rc` 共享列表。收到 `add` 的回复后再发 `read`，就能读到刚添加的值。

## 两个服务互相调用

[verticle_to_verticle](../examples/verticle_to_verticle.rs) 中，Greeter 和 Uppercase 都用 `ctx.event_bus()` 注册消费者。Greeter 还用同一份总线句柄创建 `Requester`，在 `greet` 中等待 Uppercase 回复。

```text
应用 ─── "  vertx  " ─→ Greeter ─── "vertx" ─→ Uppercase
应用 ←─ Hello, VERTX! ── Greeter ←── "VERTX" ── Uppercase
```

两个部署只用一条 EventLoop 线程。Greeter 等待回复时让出线程，Uppercase 就能处理请求，Greeter 也可以接收下一条请求。

## 定时广播

[timers](../examples/timers.rs) 用 `consumer(&HEARTBEAT)?.receiver()?` 创建两个独立邮箱。复用带有 `source=timer` 消息头的 `Sender`，每隔 10 毫秒广播一次。

```text
等待 tick → sender.publish(n) ─┬→ monitor.recv() → n
                              └→ audit.recv()   → n
```

示例只发三次。需要一直运行到部署停止时，见[在部署里启动周期工作](timers-and-config.md#在部署里启动周期工作)。

## 邮箱满了怎么办

[admission_limits](../examples/admission_limits.rs) 用 `consumer(&FILES)?.queue_capacity(1).receiver()?` 限制文件邮箱只能排队一份。取出文件就会腾出空位，即使文件还没处理完。

```text
生产者                            消费者
send(1) 入队
send(2) 等空位      ←──────────── 取走文件 1，等待继续指令
文件 2 入队
try_send(3) 得到 Full(3)
send(&RESUME, ()) ──────────────→ 收到指令，处理完文件 1
                                 取走文件 2
```

`tokio::try_join!(producer, consumer)` 让双方一起推进。若先 `producer.await?` 再 `consumer.await?`，生产者会一直等文件 1 被取走，消费者却还没有开始。[Future 和顺序等待](../learning/rust-async-fn.md)

## 等待回复时发生了什么

| 示例 | 接收方 | 调用方 |
|---|---|---|
| [typed_service](../examples/typed_service.rs) | 用 `reply` 发送业务结果 | `.await?` 之后仍得到 `Ok(42)` 或 `Err(Overflow)` |
| [error_handling](../examples/error_handling.rs) | 主动 `fail(400, ...)`，或回调自身出错 | 前者得到 `RequestRejected`，后者打印故障位置和调用栈，请求方得到 `ReplyClosed` |
| [request_timeout](../examples/request_timeout.rs) | 超时后仍可取出消息，`reply.wait_closed().await` 已就绪，回复失败 | 等待 30 毫秒后得到 `RequestTimeout` |

### 延迟回复

[deferred_reply](../examples/deferred_reply.rs) 先从请求取出正文、请求头和回复句柄。定时器先到就带原来的关联消息头回复。调用方先取消或部署先停止，就提前结束。

```text
请求 "alpha" → 等待 100 毫秒 → 回复 "ALPHA"
请求头 job-0 ─────────────────→ 回复头 job-0
```

`max_concurrency(4)` 允许最多四个回调同时在等待，`queue_capacity(8)` 允许另有八条请求排队。调用方用 `Requester::request_full` 同时读取正文和回复头。

## 两个实例分担计算

[pipeline](../examples/pipeline.rs) 先看 `run`。它用 `deploy_many(2, ...)` 启动两个 `Calculator` 实例，向同一个地址 `square` 发两个请求。

```text
request(3) → 一个实例计算 3 × 3 → 回复  9 ─┐
                                         ├→ 9 + 16 = 25
request(4) → 另一个实例计算 4 × 4 → 回复 16 ─┘
```

- `Calculator::start` 注册回调。每次收到一个数，算出平方并用 `request.reply` 返回。
- `try_join!` 同时推进两个请求。先收到哪份回复都可以，返回值按请求顺序排列，所以 `a` 是 9，`b` 是 16。
- `group.stop().await` 停止两个实例，最后由 `main` 关闭 Vertx。

## 父子部署与关闭

| 示例 | 运行顺序 |
|---|---|
| [deployment_management](../examples/deployment_management.rs) | 应用启动 catalog → catalog 用 `ctx.deployment_builder()` 启动子部署 lookup → 应用按 ID 停止 catalog → 两个部署都被清理 |
| [deployment_rollback](../examples/deployment_rollback.rs) | 第一个实例启动成功 → 第二个启动失败 → 第一个回滚又出错 → 应用读到两种错误，两个订阅均已注销 |
| [graceful_shutdown](../examples/graceful_shutdown.rs) | 业务通知应用 → 应用 `begin_close()` → 等待超时 → 放行清理 → `close().await` 等到所有线程退出 |

单文件示例先保存业务结果，再等待 `vertx.close().await`。`result.and(closed)` 在两者都失败时优先返回业务错误。[部署回滚示例的辅助函数](../examples/support/mod.rs) 还会保留清理错误，为业务设置 5 秒超时。下面的命令会打印预期的启动和回滚错误。

```sh
RUST_LOG=vertx_rs=debug LOG_FORMAT=json cargo run --example deployment_rollback
```

## TCP 与 HTTP 示例

所有服务都在本机启动，端口由系统分配。程序自带客户端。

| 示例 | 数据怎么走 |
|---|---|
| [tcp_server](../examples/tcp_server.rs) | `serve_tcp` 接收连接，原样写回四字节 `ping` |
| [tcp_shared_listener](../examples/tcp_shared_listener.rs) | `deploy_many` 一次启动两个实例，都监听端口 0，共享随机端口，各自在自己的 EventLoop 上接收一条连接 |
| [axum_http1](../adapters/axum/examples/axum_http1.rs) | `serve_axum` 启动 Router，`GET /` 返回 `hello`，应用用 `close_with_drain` 排空并关闭 |

### TCP 分帧与类型化请求

[tcp_framed_request](../adapters/codec/examples/tcp_framed_request.rs) 的客户端和服务端都用 `LengthDelimitedCodec` 读写帧。每个帧体刚好四字节，同一连接上的 21 和 7 分别收到 42 和 14。

```text
TCP → 读出一帧 → 解码 u32 → EventBus 请求 → 编码 u32 → 写回一帧
```

自定义格式见[报价示例](../adapters/codec/examples/eventbus_codec.rs)。请求用两个字节表示商品数量，回复用四个字节表示总价。字节数不对会在投递前报错，数量为零则由业务服务拒绝。

[执行模型](execution-model.md) · [生命周期](lifecycle.md) · [消息通信](eventbus.md) · [流传输](streams.md)
