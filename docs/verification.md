# 验证记录

在同一个 WSL2 Ubuntu 24.04 实例内完成验证。环境为 x86-64，Linux 可见 32 个逻辑 CPU，GCC 13.3.0，Protobuf 3.21.12，MySQL 8.0.46。构建类型为 `RelWithDebInfo`。进程通过本机 TCP 和 Unix socket 通信。

## 可复现的功能验证

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo
cmake --build build
ctest --test-dir build --output-on-failure
python3 scripts/run_demo.py --verify
```

本地 CTest 的两项测试均通过。

| 验证 | 本地结果 |
|---|---|
| RPC 收发 | 将请求头和正文分段写入，验证 48 KiB 二进制回包。客户端超时后服务仍可继续响应。 |
| 真实任务 | 两个 Worker 各成功执行一项环境匹配的 C++ 回归任务，日志包含 0 到 65,536 字节的测试结果。 |
| 并发领取与通知 | 两个并发 RPC 调用只获得一次分配，重发领取拿到同一个执行 ID。等待中的任务订阅收到运行状态更新。 |
| 失联与重跑 | 测试客户端停止心跳后，执行记录变成 `UNKNOWN`，已上传日志保留。重跑获得新 ID，迟到回报无法覆盖。 |
| 重复回报 | 重发相同日志或结果不会造成重复写入。内容冲突时被拒绝。 |
| 服务重启 | 重启调度服务后，待执行任务、成功结果、日志和留言仍可查询。 |

## 小规模性能观测

```bash
python3 scripts/run_demo.py --benchmark 40
```

同一个环境标签下启动两个 Worker，通过命令行依次提交 40 项固定的 C++ RPC 回归测试。排队时间取 MySQL 中执行记录创建到首次领取的差，包含节点领取间隔和前序任务占用的时间。执行时间取首次领取到持久化最终结果的差，包含子进程启动、6 次真实 RPC 调用、日志上传和结果上报。

| 40 项任务，全部成功 | P50 | P95 |
|---|---:|---:|
| 排队时间 | 1,188.0 ms | 1,934.3 ms |
| 执行时间 | 114.8 ms | 189.3 ms |

以上是同一台机器上的一次观测。两个 Worker 是独立进程，测试仍处于相同 WSL 实例，数据适用于复现这组本地负载。
