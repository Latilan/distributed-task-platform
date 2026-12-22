# 分布式任务执行与协作平台

这是一套用 C++17 编写的任务执行工具。提交一项 `rpc-regression` 测试并指定环境，调度服务将任务留给符合环境的 Worker 领取。测试的状态、日志、退出码和讨论记录可以从命令行查看。它运行真实的 RPC 测试，检查空数据、二进制数据和 64 KiB 响应能否正确收发。

```text
taskctl ── Protobuf RPC ──► platformd ──► MySQL
                               ▲
                               │ 领取 / 心跳 / 日志 / 结果
                         platform_worker
                               │ 启动
                         platform_regression
```

## 在 Cursor 中打开

1. 在 Windows 打开 Cursor，按 `Ctrl+Shift+P`，选择 `WSL: Connect to WSL using Distro...`，再选择 `Ubuntu-24.04`。
2. 在连接到 WSL 的窗口中打开文件夹 `/mnt/e/technical standard/distributed-task-platform`。
3. 在该窗口的集成终端里编译和运行下方演示。Cursor 负责编辑，CMake、编译器和 MySQL 都在 Ubuntu 中运行。

## 运行演示

在 WSL2 Ubuntu 的项目目录中安装编译和数据库依赖。开发机器已装好这些依赖。

```bash
sudo apt-get install g++ cmake ninja-build protobuf-compiler libprotobuf-dev \
  libmysqlclient-dev mysql-client-core-8.0 mysql-server-core-8.0 python3
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo
cmake --build build
python3 scripts/run_demo.py --verify
```

演示启动一个私有的临时 MySQL 实例、一个调度服务和两个真实 Worker。两个 Worker 使用不同的环境标签，执行的是同一个测试。随后，测试客户端通过同一套 RPC 复现并发领取、心跳停止、手动重跑和迟到回报。演示结束后会关闭这些进程及临时 MySQL，系统中的其他数据库实例不受影响。两种标签用于验证分配规则，当前演示中的两个 Worker 都运行在同一个 WSL 环境。

```bash
ctest --test-dir build --output-on-failure
python3 scripts/run_demo.py --benchmark 40
```

CTest 包含 TCP 分段、较大响应、超时测试以及需要 MySQL 的端到端测试。基准命令测量固定回归任务的排队与执行耗时，结果取决于当前机器和负载。

## 手动操作

在不同的 WSL 终端里进入项目目录。第一条命令以前台方式运行一个用当前 Linux 用户权限启动的 MySQL 实例，数据持久保存于 Linux 主目录。脚本要求数据库目录权限为 0700，MySQL 只监听 Unix socket。应用默认以数据库 `root` 用户连接这个独立的开发实例。

```bash
# 终端 1：启动本项目的 MySQL
python3 scripts/local_mysql.py

# 终端 2：启动调度服务
./build/platformd "$HOME/.local/state/distributed-task-platform/mysql/mysql.sock"

# 终端 3：启动一个 Worker
./build/platform_worker 127.0.0.1 7400 worker-a linux

# 可选终端：启动第二个 Worker
./build/platform_worker 127.0.0.1 7400 worker-b linux
```

再开一个终端，通过命令行操作。样例中的 ID 适用于一个空库里的第一次提交，请以实际返回的 ID 为准。

```bash
./build/taskctl 127.0.0.1 7400 submit linux
./build/taskctl 127.0.0.1 7400 workers
./build/taskctl 127.0.0.1 7400 watch 1
./build/taskctl 127.0.0.1 7400 status 1
./build/taskctl 127.0.0.1 7400 logs 1
./build/taskctl 127.0.0.1 7400 comment 1 dev "64 KiB response verified"
./build/taskctl 127.0.0.1 7400 comments 1
```

`status`、`watch` 和 `retry` 使用任务 ID。`logs`、`comment` 和 `comments` 使用一次执行的 ID。从 `status` 可以查到一个任务下的执行 ID。命令 `retry <任务 ID>` 只接受最近一次执行为 `FAILED` 或 `UNKNOWN` 的任务，并创建一条新的排队记录。结束时用 Ctrl+C 停止各个进程。MySQL 数据保留，下一次启动后可以继续查询。

`status` 按执行记录显示排队、开始和结束时间，均为 UTC（带 `Z`）。未发生的阶段不会填入时间。`PROCESS_EXITED` 表示收到了进程退出结果。`LEASE_EXPIRED` 表示 Worker 心跳过期，所显示的结束时间是调度服务记录「结果未知」的时间。

## 任务与故障

| 情况 | 平台行为 |
|---|---|
| 没有空闲的匹配节点 | 任务保留在 `QUEUED`，节点按环境标签领取 |
| 两个节点同时领取 | MySQL 事务内锁定待领取记录。同一次执行只交给一个节点 |
| Worker 运行期间停止心跳 | 租约过期后，下一次相关 RPC 会把执行标记为 `UNKNOWN`，保留已收到的日志 |
| 人工重跑后，原 Worker 回报 | 旧回报按执行 ID、所属会话和实际状态校验，无法更新新执行 |
| 调度服务重启 | 从 MySQL 查询历史和队列。正在运行的执行以数据库存储的租约为准 |
| 用户运行 `watch` | 服务端短时间挂起订阅，状态或日志长度有变化就响应。客户端用偏移继续读日志 |

当前范围是可信开发网络中的单调度服务与多个执行节点。默认只监听本机，RPC 未实现用户鉴权。Worker 只启动随项目编译的固定回归程序。日志保存在 MySQL，单次执行上限 1 MiB。记录失联代表结果不确定，平台由用户决定是否重跑。调度过程使用同步数据库访问，适合这个规模的开发演示。

代码阅读顺序见 [学习指南](docs/learning.md)，实测条件与结果见 [验证记录](docs/verification.md)。
