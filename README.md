# 分布式任务执行与协作平台

基于 C++17、Reactor、Protobuf 和 MySQL 的分布式任务执行与协作平台

> 我用来练习和学习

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

## 步骤 2 · 本机任务执行

在 Cursor 的 WSL 终端进入项目根目录。下面只编译 `local_task`，无需 MySQL、Protobuf 或调度服务。运行自动测试需要 Python 3。

```bash
cmake -S . -B build-local -G Ninja -DLOCAL_TASK_ONLY=ON
cmake --build build-local
./build-local/local_task /usr/bin/wc -l src/worker.cpp
ctest --test-dir build-local --output-on-failure
```

第一条任务统计源文件行数。接着故意让同一个程序读一个不存在的文件，观察日志和退出码。

```bash
./build-local/local_task /usr/bin/wc -l missing-file.cpp > build-local/task.log
echo $?
cat build-local/task.log
```

`local_task <可执行文件路径> [参数...]` 按路径直接执行程序，请传入绝对路径或 `./` 开头的路径。子进程的标准输出和标准错误合并后实时转发到标准输出。执行摘要单独写到标准错误，包含成败、退出码和耗时。上一例中，终端会显示 `FAILED exit=1`，错误详情在日志文件里。要查看退出码，请紧接任务执行 `echo $?`。

本机模式适合会自行结束的前台任务，使用当前用户权限，无自动超时。只有本机命令行允许指定程序。远程 Worker 仍然只运行固定的回归程序。

## 步骤 3 · RPC 通信和单节点 Worker

在 WSL 项目根目录运行。这个版本需要 C++17、CMake、Ninja、Protobuf 和用于演示的 Python 3，无需 MySQL。

```bash
cmake -S . -B build-single -G Ninja -DSINGLE_WORKER_ONLY=ON -DCMAKE_BUILD_TYPE=Debug
cmake --build build-single
python3 scripts/run_single_worker.py
ctest --test-dir build-single --output-on-failure
```

演示脚本先在本机临时端口启动调度服务，提交一项任务并确认它处于 `QUEUED`。随后启动一个 Worker，检查退出码、六组回显数据以及 `watch` 和 `logs` 的内容。看到 `PASS single-worker RPC execution, status, watch and logs` 表示通过。脚本退出时会关闭服务和 Worker。完整构建可用 `python3 scripts/run_single_worker.py --build build`。

想自己观察排队过程，可以按顺序在三个 WSL 终端操作。每个终端都从项目根目录开始。

```bash
# 终端 1，启动调度服务，保留此窗口观察 RPC
./build-single/single_worker_server 7403

# 终端 2，先提交任务，此时还没有 Worker
./build-single/taskctl 127.0.0.1 7403 submit linux
./build-single/taskctl 127.0.0.1 7403 watch 1

# 终端 3，启动一个 Worker，观察终端 2 的变化
./build-single/platform_worker 127.0.0.1 7403 worker-a linux

# 回到终端 2，查看任务结果、执行日志和在线节点
./build-single/taskctl 127.0.0.1 7403 status 1
./build-single/taskctl 127.0.0.1 7403 logs 1
./build-single/taskctl 127.0.0.1 7403 workers
```

这里的 `1` 对应新服务第一次提交的编号。再次提交时，`watch`、`status` 用返回的 `task`，`logs` 用 `attempt`。任务很快时，`watch` 可能从排队直接显示成功，终端 1 仍会打印领取和回传过程。结束时先在终端 3、再在终端 1 按 Ctrl+C。

单节点服务仅监听 `127.0.0.1`，只允许运行内置的 `rpc-regression`。同一时间只接受一个在线 Worker 会话，按提交顺序领取环境标签匹配的任务。5 秒没有收到领取请求或心跳后，下一次查询或调度会将失联节点上的运行中任务标为 `UNKNOWN`。服务最多在内存保存 64 项任务，每项日志上限 1 MiB，重启即清空。需要持久化、重跑和留言时，请使用下方的完整平台。

## 步骤 4 · MySQL 数据持久化

在 WSL 的项目根目录使用完整构建 `build`。首次编译所需的依赖见下方「运行完整平台演示」。步骤 3 的 `build-single` 没有编译 MySQL 调度服务。

### 日常运行，保留历史

在终端 1 启动一个独立 MySQL 实例、调度服务和一个环境标签为 `linux` 的 Worker。已编译过的项目可直接运行最后一条命令。

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo
cmake --build build
python3 scripts/start_platform.py
```

看到 `Ready on 127.0.0.1:7404` 后，在终端 2 提交一项任务。首次使用空库时，返回值通常是 `task=1 attempt=1`。请把下方的编号换成实际返回值。

```bash
./build/taskctl 127.0.0.1 7404 submit linux
./build/taskctl 127.0.0.1 7404 watch 1
./build/taskctl 127.0.0.1 7404 status 1
./build/taskctl 127.0.0.1 7404 logs 1
```

等任务完成后，在终端 1 按 Ctrl+C，等命令退出，再执行 `python3 scripts/start_platform.py`。启动时会列出最近 50 项任务。在终端 2 直接重复 `status` 和 `logs`，即可查看上次的记录。再次执行 `submit` 会创建新任务。

数据默认保存在 WSL 的 `~/.local/state/distributed-task-platform/step4/mysql`。该目录独立于下方手动启动的数据库。MySQL 只使用 Unix socket，调度服务只监听本机。启动脚本会自动领取队列中匹配 `linux` 的任务。要在运行期间直接查看表中的数据，可在终端 2 执行只读查询。

```bash
mysql --no-defaults --protocol=socket --user=root \
  --socket="$HOME/.local/state/distributed-task-platform/step4/mysql/mysql.sock" \
  taskplatform < sql/task_history.sql
```

### 自动演练，使用临时数据库

```bash
python3 scripts/run_persistence.py
```

脚本用临时目录启动独立实例，验证事务回滚、MySQL 断线重连、调度进程被强制结束后的数据恢复，以及排队任务能否沿用原编号执行。看到 `PASS MySQL persistence` 表示演练通过。临时目录随演练结束清理，日常运行的数据不受影响。

## 步骤 5 · 多节点 Worker 与任务调度

### 一键验证

在 WSL 项目根目录使用完整构建。演练使用独立的临时 MySQL 和三个真实 Worker 进程，结束后会关闭它启动的进程。它只暂停自己启动的测试 Worker。

```bash
cmake --build build
python3 scripts/run_multi_worker.py
```

看到 `PASS multi-worker scheduling` 表示通过。演练覆盖同一队列的竞争领取、环境匹配、跳过锁定记录、暂停接单、心跳过期和指定任务重跑。可对照[验证记录](docs/verification.md)查看实测结果。

### 自己调度一批任务

先关闭步骤 4 的启动脚本。在终端 1 用同一个数据目录和端口启动三个进程。每个 `--worker` 的格式为 `节点名=环境标签`，名字必须唯一。省略这些参数时仍按步骤 4 启动一个 Worker。

```bash
python3 scripts/start_platform.py --worker worker-a=linux --worker worker-b=linux --worker worker-c=canary
```

在终端 2 查看节点并提交任务。两个 `linux` 节点共享队列，`canary` 任务只交给第三个节点。每个 Worker 一次处理一个执行，空闲时主动领取最早的、环境匹配且未被锁定的执行。分配数量取决于谁先空闲。

```bash
./build/taskctl 127.0.0.1 7404 workers
for i in {1..12}; do ./build/taskctl 127.0.0.1 7404 submit linux; done
./build/taskctl 127.0.0.1 7404 submit canary rpc-soak
./build/taskctl 127.0.0.1 7404 list
```

默认模板 `rpc-regression` 校验 6 种大小的回显。完整平台还支持 `rpc-soak`，每轮间隔 1 秒，共 9 轮，通常需要约 8 秒，适合观察续租。两个模板只执行内置程序。升级时请重新编译调度服务、客户端和所有 Worker。启动脚本会自动补建 `worker_drains` 表，手动管理 MySQL 的用户应先在项目数据库执行 [schema.sql](sql/schema.sql)。

### 维护一个节点

```bash
./build/taskctl 127.0.0.1 7404 drain worker-a
./build/taskctl 127.0.0.1 7404 workers
./build/taskctl 127.0.0.1 7404 submit linux
./build/taskctl 127.0.0.1 7404 resume worker-a
```

`draining` 表示节点停止领取新任务，已有执行会继续。等 `workers` 输出中该节点的 `attempt=` 消失后再停机维护。暂停状态按节点名存进 MySQL，重启后仍然有效，需显式执行 `resume`。某个本地 Worker 退出时，启动器会报告退出状态，调度服务与其他 Worker 继续运行。要重新加入可在独立终端运行 `./build/platform_worker 127.0.0.1 7404 worker-a linux`，同名旧会话未过期时新进程会等待。

运行中断联的任务在租约到期后的下一次相关请求中标为 `UNKNOWN`。确认可以重复执行后，用 `./build/taskctl 127.0.0.1 7404 retry 18` 重跑，示例中的 18 换成自己的任务 ID。新执行单独记录结果和日志。平台无法保证外部操作只发生一次。

本次验证使用同一台 WSL 中的独立进程，通过回环 TCP 通信。跨主机部署时，在可信隔离网络中按下方手动方式启动 MySQL，给 `platformd` 传入监听的内网 IPv4 地址，如 `./build/platformd "$HOME/.local/state/distributed-task-platform/mysql/mysql.sock" 7400 10 192.168.1.10`。其他机器使用相同版本的 `platform_worker` 和同目录下的 `platform_regression`，将连接地址换成调度机实际地址。RPC 尚未实现认证和加密，请勿暴露到公网。

## 步骤 6 · 任务协作与实时通知

两位同事可以在各自的终端跟进同一项任务。比如测试失败后，一人指出缺少哪个程序，另一人修好环境后重跑。两人都能看见新执行的日志和结果，原来的讨论仍然标有旧执行编号。

### 一键演示

在 WSL 项目根目录使用完整构建。下方脚本在临时 MySQL 上启动两个聊天客户端，演示中文留言、调度服务重启、失败重跑和断点续收。脚本会故意让第一次执行找不到测试程序，最后显示 `PASS task collaboration` 表示验证通过。

```bash
cmake --build build
python3 scripts/run_collaboration.py
```

### 两个人一起操作

先退出旧版启动器并重新编译。终端 1 执行 `python3 scripts/start_platform.py`，看到 `Ready` 后，在终端 2 执行以下命令。使用步骤 5 的多节点启动方式也可以。

```bash
./build/taskctl 127.0.0.1 7404 submit linux rpc-soak
```

假设返回 `task=18 attempt=19`，两人都用任务编号 18。实际使用时请换成这次返回的 `task`。

```bash
# 终端 2
./build/taskctl 127.0.0.1 7404 chat 18 alice

# 终端 3
./build/taskctl 127.0.0.1 7404 chat 18 bob
```

直接输入中文留言，回车发送。输入 `/quit` 退出。每个客户端先显示历史，再持续接收新状态、日志和留言。任务完成后仍可继续讨论。发送时留言归入当前已显示的最新执行，重跑后会跟随新执行。若需补充旧执行的说明，用 `comment` 指明执行编号。

| 需求 | 在 `./build/taskctl 127.0.0.1 7404` 后追加 |
|---|---|
| 查看任务的完整事件记录并退出 | `events 18` |
| 持续观察，按 Ctrl+C 结束 | `follow 18` |
| 上次最后看到 `event=42`，只接收此后的事件 | `follow 18 42`，或 `events 18 42` 只补一次 |
| 只关注当前执行，结束后退出 | `watch 18` |
| 给指定执行留言或查讨论记录 | `comment 19 alice "已补齐测试程序"` 或 `comments 19` |
| 取回未转义的原始日志 | `logs 19` |

**使用边界**。消息通过平台的 RPC 长轮询显示在终端。持续订阅建立后，调度服务短暂中断时会自动重连。手动关闭客户端后，重新启动可传入同一任务的最后一个事件编号。发送留言若提示未确认，请先查历史，以免重复发送。署名只用于显示，可用 1 至 48 个英文字母、数字、点、横线或下划线，消息为单行纯文本，最多 1000 字节。当前没有用户认证，请只在可信环境使用。

**升级旧库**。项目启动器会执行 [schema.sql](sql/schema.sql) 并自动补建事件表和触发器。手动部署需先在项目库执行该脚本，建表账户需有创建触发器的权限。本机使用 MySQL 8.0.46 验证。旧执行会补一条升级时的状态快照，之前的日志和留言仍通过 `logs`、`comments` 查询。步骤 3 的纯内存服务仅支持原有的 `watch`，协作功能需要 MySQL 版 `platformd`。

## 步骤 7 · 高性能网络层

先在 WSL 的项目目录里运行下面几条命令。测试和压测会自行启动回环服务，无需启动 MySQL 或 Worker。

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo
cmake --build build
ctest --test-dir build -R 'rpc_transport|reactor_concurrency' --output-on-failure
./build/rpc_bench 16 500 2
```

三个数字依次指定并发客户端数、每个客户端的调用次数、服务端 I/O 线程数。先看每行的 `replies` 是否为 8000，再比较 `short`（每次新建连接）和 `session`（复用连接）的吞吐量和 P99 延迟。两组都使用当前版本的服务端，只测 256 字节回显。详见[验证记录](docs/verification.md)。

怎么用在平台里？

- Worker 领取任务、续租、上传日志和提交结果时复用 TCP 连接。协作客户端单独用一条连接接收通知，发言无需等待订阅返回。传输失败后会丢弃连接，RPC 层不会自动重发未确认的请求。
- `platformd` 默认启用 2 个 I/O 线程。按[手动操作](#手动操作)启动数据库后，可以用 `./build/platformd "$HOME/.local/state/distributed-task-platform/mysql/mysql.sock" 7400 10 127.0.0.1 4` 改用 4 个线程。最后一项可选，范围为 1 到 16。
- 每个 I/O 线程最多管理 128 条连接。单帧正文上限为 256 KiB。每条连接按顺序处理请求，慢读时暂停后续请求，空闲约 4 秒会断开。所有线程都满时关闭新连接。业务队列最多容纳 128 个待处理请求，满时返回 `INTERNAL / server busy`。
- 无状态回显在 I/O 线程直接完成。步骤 8 为涉及任务和 MySQL 的操作增加独立业务线程池。纯内存版本仍使用单个业务线程。

在 Cursor 中可以按[课程 9 对照路线](docs/learning.md)追踪一条连接从建立到回包的过程。

## 步骤 8 · 并行调度、跨虚拟机运行和故障验证

先按下方[完整演示](#运行完整平台演示)安装编译和 MySQL 依赖、完成构建。以下命令均在 WSL Linux 的项目根目录运行，测试各自使用独立的临时数据库，退出后关闭测试进程。

| 想验证什么 | 命令 |
|---|---|
| 全套回归，含数据库并发、故障注入和小批量任务 | `ctest --test-dir build -j 3 --output-on-failure` |
| 只测并发事务、断网、丢失领取响应与调度器崩溃 | `python3 scripts/run_faults.py` |
| 4 个提交客户端、4 个 Worker、4 条数据库连接 | `python3 scripts/benchmark_tasks.py --tasks 200 --clients 4 --workers 4 --pool 4` |
| 两台独立 Linux 虚拟机同时执行任务，关闭一台后显式重跑 | `python3 scripts/run_vm_cluster.py` |

**调节并发度**。完整平台默认启用 2 个 I/O 线程、4 个业务线程和 4 条 MySQL 连接。在[手动操作](#手动操作)里可替换第二条命令，最后两个参数依次控制 I/O 线程数（1–16）和连接池大小（1–32）。业务线程数等于池大小，设成 1 可以观察串行处理。启动时需要能建立相应数量的数据库连接。

```bash
./build/platformd "$HOME/.local/state/distributed-task-platform/mysql/mysql.sock" 7400 10 127.0.0.1 2 4
```

**双虚拟机演练**。此项单独运行，不在默认 CTest 里。当前 WSL 用户已准备好测试工具。换到新的 Ubuntu 24.04 x86-64 环境后，在 Linux 用户目录有足够空间且 APT 索引可用时，先执行一次 `python3 scripts/prepare_vm.py`。脚本下载 Ubuntu 软件包并解压到 `~/.cache/distributed-task-platform/vm`，不安装系统服务。默认使用 `6.8.0-31-generic` 测试内核。若使用其他可用版本，两个脚本都传相同的 `--kernel` 和全新的 `--root` 目录，内核包需包含压缩的 e1000 模块。

演练用 QEMU 软件模拟，无需 KVM。两个临时来宾各有自己的内核、内存文件系统、网卡和 Worker。调度器与 MySQL 留在 WSL，来宾通过各自的用户态网络访问宿主机回环端口。看到两个不同的 `boot=` 和最终的 `PASS vm-1 lost` 即通过。退出时清理临时镜像和数据，保留工具缓存。两台虚拟机共享物理宿主机。

**读懂结果**。任务压测包含提交、排队、启动子进程、真实 RPC、回传日志和落库。它与步骤 7 的纯网络回显口径不同。查看[验证记录](docs/verification.md)了解延迟、CPU 与内存统计范围，或按[学习指南](docs/learning.md)复盘并发处理时发现的死锁。

## 运行完整平台演示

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

完整构建也提供 `./build/local_task`。可以用它执行项目自带的 RPC 测试，测试会自行启动本机回环服务。

```bash
./build/local_task /usr/bin/ctest --test-dir build -R '^rpc_transport$' --output-on-failure
```

CTest 包含本机执行、RPC 收发、多线程网络并发、单节点队列和执行、MySQL 持久化、多节点调度、任务协作与完整平台集成测试。`run_demo.py --benchmark 40` 测量固定回归任务的排队与执行耗时，结果取决于当前机器和负载。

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
| 运行中 MySQL 断线 | 受影响的请求可能收到 `INTERNAL`。调度服务在后续数据库请求到来时尝试重连。Worker 可以重试领取、心跳、日志和结果回报。提交结果不明时先用 `list` 核对，再决定是否重新提交 |
| 用户运行 `watch` | 服务端短时间挂起订阅，状态或日志长度有变化就响应。客户端用偏移继续读日志 |

当前范围是可信开发网络中的单调度服务与多个执行节点。默认只监听本机，RPC 未实现用户鉴权。Worker 只启动随项目编译的固定回归程序。日志保存在 MySQL，单次执行上限 1 MiB。记录失联代表结果不确定，平台由用户决定是否重跑。业务线程使用独立数据库会话执行同步查询。调度器和 MySQL 各自仍是单点，故障期间服务会中断。

代码阅读顺序见 [学习指南](docs/learning.md)，实测条件与结果见 [验证记录](docs/verification.md)。
