# 00　怎样判断一次优化真的有效

[返回目录](README.md) · [下一篇，Worker 唤醒](01-worker-wakeup.md)

**先写清楚什么算完成。** 如果发送方把消息塞进队列就停表，消费者即使一直没运行，也可能测出很高的吞吐。

## 从一组会改变结论的数字开始

在 4 条 EventLoop 上，每条用一个 UDP socket 给自己发数据，核对收到的字节。两组实验只比较各自组内的前后版本。

| 每条循环的往返次数 | 交替对照组数 | 改前，万次/s | 改后，万次/s | 差异 |
|---:|---:|---:|---:|---:|
| 500 | 3 | 30.03 | 26.58 | −11.5% |
| 5,000 | 6 | 36.65 | 36.53 | −0.3% |

短测里，改前有一个进程的 7 轮结果从 18.48 到 34.10 万次/s。组内波动已经超过改前、改后的差距。于是把每条循环的工作量放大十倍，再交替测量。原先的降幅没有持续出现，现有数据不足以断言 I/O 驱动退化。

## 先读计时的两端

```text
调用 send ── 等空位 ── 入队 ── 排队 ── 收到消息 ── 处理完成
             └ 入队前等待 ┘             ↑           ↑
                                   手动接收确认    回调确认
```

| 指标 | 这个仓库怎样测 | 容易误读的地方 |
|---|---|---|
| 消息吞吐 | 发送前开始，等最后一条接收或回调确认后结束 | 吞吐的倒数只表示摊销时间 |
| 调度等待 | 从提交前到任务首次执行 | 用户代码后续等待 I/O 的时间另算 |
| p99 | 将单轮延迟排序，读接近第 99 百分位的值 | 平均值低时，排在队尾的任务仍可能等很久 |
| 分配 | 另开进程看分配栈，比较相同数量的任务或消息 | 次数、累计字节和峰值内存是三个指标 |
| 取锁耗时 | 加锁前后计时，按锁汇总 | 多线程的时间会重叠，且包含计时开销 |

例如 [基准源码](../../benches/messaging/gate.rs) 把最后一条消息的确认放在计时区间里，把关闭放在计时区间外。

```rust
let now = Instant::now();
// 发送 n 条，接收方逐条核对顺序
done.await.unwrap();
let rate = n as f64 / now.elapsed().as_secs_f64();
rt.close().await.unwrap();
```

## 动手做一次前后对照

以 Worker 为例。用临时目录放旧实现，给它复制同一套基准。当前目录保留改后实现。以下命令适用于本次依赖不变的对照。先确认本地有 `6d5195a` 和 `Cargo.lock`。全新检出时若缺锁文件，可在根目录运行一次 `cargo generate-lockfile`，这时两版会共用新解析的依赖，版本可能与本文实测不同。

```sh
before=$(mktemp -d) &&
git archive 6d5195a | tar -xf - -C "$before" &&
cp Cargo.lock "$before/" &&
cp -R benches/. "$before/benches/" &&
(cd "$before" && cargo bench --locked --bench execution --no-run) &&
cargo bench --locked --bench execution --no-run
```

两次预编译都成功后，在同一个终端交替运行，先旧后新，再先新后旧。避免同时编译其他项目。保留每轮原始输出，先看 `20,1,Short`，再看 `4,4,Short`。

```sh
for dir in "$before" . . "$before"; do
    echo "$dir"
    uptime
    (cd "$dir" && VERTX_BENCH_RAW=1 cargo bench --locked --bench execution -- worker)
done
```

这个练习比较基线和整个工作树。想确认某一行代码贡献了多少，需再准备只含那一处改动的版本。[下一篇](01-worker-wakeup.md)有逐步加回三项改动的实测表。

## 练习　五轮都通过，能说比原来快吗

正式测试每轮 15 万条消息，单发送方、单 EventLoop、容量 256。每个进程轮换 mpsc、Receiver、同步 Handler 的运行顺序，预热 2 轮，测 11 轮。各路径先取中位数，再除以同进程 mpsc 中位数。

```sh
failed=0
for run in 1 2 3 4 5; do
    if ! VERTX_BENCH_RAW=1 cargo bench --locked --bench messaging -- gate; then
        echo "第 $run 个进程失败"
        failed=1
    fi
done
test "$failed" -eq 0
```

| 五个进程的比值中位数 | 改前 | 改后 |
|---|---:|---:|
| Receiver | 87.49% | 85.42% |
| 同步 Handler | 86.32% | 83.12% |

**答案**　两版的五个进程都达到了两条路径各自 ≥ 80% 的验收要求。两项相对吞吐的中位数却都下降了。要判断绝对吞吐，还得看各自每秒处理的条数。带日志和异步处理的实验应单列。

[计时实现](../../benches/runtime/probes.rs) · [各场景预热与采样次数](../../docs/testing.md#补充性能场景) · [门禁逐轮结果](../../todo/runtime-performance.md#正式门禁与探索目标)
