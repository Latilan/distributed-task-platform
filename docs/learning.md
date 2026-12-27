# 从一次真实任务开始读代码

## 步骤 2 · 跟着本机任务走一遍

先跑 [README](../README.md) 的两个 `wc` 例子。把 `local_task` 理解成负责收集结果的父进程，实际统计文件行数的是子进程 `wc`。

1. 从 [local_task.cpp](../src/local_task.cpp) 的 `main` 开始。看它如何跳过自己的名字，把剩余参数交给 `ChildProcess`。
2. 打开 [child_process.cpp](../src/child_process.cpp) 的构造函数。`pipe2` 建立管道，`fork` 创建子进程。子进程用 `dup2` 把两个输出都接到管道，再用 `execv` 运行 `wc`。
3. 回到 `main`。父进程循环执行 `read_chunk()`，直到写端全部关闭、日志读完。想想如果先等子进程退出，子进程又恰好把管道写满，两边各自在等什么。
4. 跟进 `exit_code()` 看 `waitpid` 怎样确认任务结束。文件不存在时，`wc` 会输出错误并返回 1。试着直接运行一个不存在的程序，此时启动失败会返回 127。若任务由信号终止，返回值为 128 加信号编号。

最后看 [Worker::execute](../src/worker.cpp)。它复用同一个 `ChildProcess`，采用非阻塞模式，暂时没有日志时可以继续发送心跳。本机程序用阻塞模式，专心等这一项任务完成。

## 步骤 3 · 跟着一条 RPC 看任务怎样跑起来

运行 `python3 scripts/run_single_worker.py`，找到调度服务打印的 `SUBMIT` 和 `CLAIM`。两次请求都发给调度服务，发起方分别是命令行客户端和 Worker。调度服务把任务放进队列，Worker 主动来取。

| 终端里看到的操作 | 从哪里读 | 重点 |
|---|---|---|
| `SUBMIT` | [cli.cpp](../src/cli.cpp) → [platform.proto](../proto/platform.proto) → [rpc.cpp](../src/rpc.cpp) | 先看请求中的任务模板和环境，再看 `RpcClient::call` 如何把 Protobuf 消息加上 4 字节长度头发到 TCP 连接。 |
| `CLAIM` | [调度入口](../src/single_worker_server.cpp) → [内存队列](../src/single_worker_store.cpp) 的 `claim` | 看 Worker 的名字、会话和环境怎样参与领取。相同会话重发请求时，为什么不能把下一项任务也分给它？ |
| `HEARTBEAT`、`ECHO` | [Worker::execute](../src/worker.cpp) → [回归程序](../src/regression.cpp) | Worker 用步骤 2 的子进程执行器启动回归程序。Worker 发送心跳，子进程发送六次回显请求，逐字节比较响应。 |
| `APPEND_LOG`、`FINISH` | [内存队列](../src/single_worker_store.cpp) 的 `report` | 日志偏移表示已经确认的字节数。读完管道、确认日志并得到退出码后，Worker 才上报结果。 |
| `watch`、`logs` | [状态订阅](../src/task_service.hpp) → [命令行](../src/cli.cpp) | 状态没有变化时服务端可暂缓回复。命令行收到变化后，按上次读取的位置继续取日志。 |

在 [单节点测试](../tests/single_worker_test.cpp) 中找 `now += 4s`，观察它怎样用可控制的时间验证心跳续期和过期。完整平台沿用相同的客户端、Worker 和 RPC，只把这些任务记录存进 MySQL，并增加多个节点、重跑及留言。

## 步骤 4 · 找到重启前的那一行数据

先按 README 的步骤 4 启动平台，提交一次任务，记下 `task` 和 `attempt` 两个编号。用 [task_history.sql](../sql/task_history.sql) 查看结果，关闭并重启平台后再查一次。比较编号、排队时间、退出码和日志字节数。

| [schema.sql](../sql/schema.sql) 中的表 | 用它回答的问题 |
|---|---|
| `tasks` | 用户要跑什么模板？需要哪个环境？ |
| `attempts` | 这次由谁执行？什么时候开始和结束？退出码和日志是什么？同一任务可以关联多次执行。 |
| `workers` | 这个名字对应哪个 Worker 会话？最近一次联系是什么时间？ |
| `comments` | 谁对哪次执行留了什么话？ |

接着打开 [platform_store.cpp](../src/platform_store.cpp)，用 Cursor 搜索以下函数。

1. **提交与事务**。在 `submit` 中，先插入任务，再把新生成的 ID 交给 `insert_attempt`。两条写入共用一个事务。`commit` 成功前如果抛出异常，栈上的 `Transaction` 在析构时尝试回滚。演练脚本在临时库中让第二条写入失败，用另一个连接核对任务表中也没有多余的行。自增编号即使跳号也不代表任务丢失。
2. **领取与行锁**。从 `claim` 进入 `next_job`，找到 `FOR UPDATE SKIP LOCKED`。事务先检查当前会话已有的执行，再找环境匹配的排队记录，最后更新归属和租约。对照 `attempts_queue(state, id)` 与 `attempts_expiry(state, lease_until)`，分别看按编号取队列和查过期记录需要哪些列。要判断实际使用哪个索引，可对对应的 SELECT 执行 EXPLAIN。
3. **日志与结果**。在 `append_log` 里看为什么用 `OCTET_LENGTH` 对照偏移。日志按字节保存，重复收到相同片段会返回原确认位置。`finish` 记录退出码和完成时间。`status` 查任务及其执行历史，`logs` 按执行 ID 分块读取。
4. **连接恢复**。在 `Database::fail` 和 `StoreSession::handle` 中看断线标记。新请求可以新建连接并重新设置 UTC 时区、隔离级别和锁等待超时。提交响应丢失时，原事务可能已经生效。服务端不会自动重放这次提交。Worker 的领取、日志和结果回报各自有会话、偏移或执行 ID 校验。

对照 [恢复演练](../scripts/run_persistence.py) 的两次查询，找出从 `QUEUED` 变为 `SUCCEEDED` 的那一行。它的执行编号与排队时间应保持不变。运行中的任务若失去心跳，平台会在租约过期后标为 `UNKNOWN`，由用户决定是否重跑。

## 步骤 5 · 两个 Worker 为什么不会领走同一个执行

先运行 `python3 scripts/run_multi_worker.py`，对照 [演练脚本](../scripts/run_multi_worker.py) 和 [调度逻辑](../src/platform_store.cpp)。按下面的顺序跟踪一次调度。

1. **竞争领取**。两个 `linux` Worker 各自发送 `CLAIM`。在 `claim` 里，调度器锁定节点记录，检查名字和会话。若上次分配的响应丢了，原会话可以查回已经分配的执行。单个 Worker 一次只处理一项任务。
2. **选择任务**。没有现有分配时，在匹配环境的待执行记录里按执行编号取一项。事务内的 `FOR UPDATE SKIP LOCKED` 会跳过其他事务已锁住的记录。演练另开一个 MySQL 会话锁住队首，观察下一项先完成。由此也能看出，执行完成顺序不一定等于提交顺序。
3. **暂停接单**。对照 `set_draining` 和 `claim`。二者先锁定同一条节点记录，维护标记放在 `worker_drains` 表中。已经分配的任务可以继续续租，新任务等其他匹配节点领取。暂停接单的节点可以保持在线。
4. **确认与续租**。在 [Worker::run](../src/worker.cpp) 里找到第一次 `HEARTBEAT`，看它为什么发生在启动子进程前。执行期间约每 750 毫秒续租一次。演练的租约是 5 秒，长任务运行约 8 秒，足以观察一次续租是否生效。
5. **断联与重跑**。脚本用 `SIGSTOP` 暂停一个 Worker，它启动的测试子进程仍可能继续运行。失去心跳只能说明结果不确定。演练显式调用 `retry` 创建新执行，再用 `SIGCONT` 恢复旧进程。在 `owned_attempt`、`heartbeat`、`append_log` 和 `finish` 里找出执行 ID、节点名、会话以及状态的校验。

最后对照 [RPC 故障测试](../tests/scenario_test.cpp)，看同名节点抢占、重复重跑、过期心跳、旧日志和迟到结果分别在哪里被拒绝。能解释同一个任务为什么可以有两条执行记录，以及为什么不对所有失联任务自动重跑，就掌握了这一步的核心。

## 步骤 6 · 为什么两个人看到的任务记录能保持一致

先跑 `python3 scripts/run_collaboration.py`。找一条 `event=… task=… attempt=…` 的输出，分别回答三个问题。现在读到了哪里？关注的是哪件事？讨论的是哪一次执行？

1. **记录变化**。看 [schema.sql](../sql/schema.sql) 里的三个触发器。创建执行、状态变化、追加日志和新增留言都会写入 `task_events`。这些操作随原事务一起提交或回滚。心跳续租不改变状态，重复确认完全相同的日志片段也不会增加日志长度，因此不会产生新通知。日志事件只保存起始位置和长度，依赖执行日志只追加的约定。
2. **按编号补读**。在 [PlatformStore::events](../src/platform_store.cpp) 查找 `after_event_id`。事件编号由所有任务共享，某个任务内部出现跳号很正常。服务端校验编号归属，再通过 `(task_id, id)` 索引读取后续事件。一次最多返回 8 条，多取一行判断是否还有下一页。即使全是 16 KiB 日志片段，也为 256 KiB 的 RPC 帧留出了空间。
3. **空闲时等待**。在 [task_service.hpp](../src/task_service.hpp) 里找到 `wait_for_events`。暂时没有新事件时，服务端保留请求，事件循环约每 180 毫秒复查，最多等待约 1.2 秒。空响应后客户端再次订阅。这里有定期查询 MySQL 的成本，适合当前演示规模。
4. **边看边发言**。在 [task_feed.cpp](../src/task_feed.cpp) 里跟踪 `Feed::history`、`Feed::follow` 和 `chat`。接收线程打印完事件才推进进度。主线程读取输入，按已看到的最大执行 ID 发送留言。新留言可能讨论旧执行，不能简单拿最后一条事件的执行编号当回复目标。
5. **验证恢复**。看 [双客户端演练](../scripts/run_collaboration.py) 中的 `checkpoint`。两位参与者各自打印的内容，要与历史回放逐字相同。断线补读使用最后已输出的事件编号。消息发送若未确认，客户端不会自动重发，避免相同留言被写入两次。

可以自己观察一次快任务。等任务结束后再启动 `watch` 和 `events`，前者显示当前状态和日志，后者能回看排队、领取、日志及完成的先后顺序。

## 步骤 7 · 跟踪一条长连接

在 Cursor 里并排打开 [reactor.cpp](../src/reactor.cpp) 和 [reactor_test.cpp](../tests/reactor_test.cpp)。先看测试中的 `pipeline`。客户端先发一条需要等待的 `WATCH`，紧跟 40 条回显请求，再多发下条消息头的前两个字节。想一想，先收到的应该是哪条回复？

1. **谁接收连接？** 在 `IoLoop::accept_batch` 找到 `accept4`。第一个循环兼管监听套接字，轮流选择有容量的循环。分给其他线程时，先把套接字放进对方的队列，再写 `eventfd` 唤醒它。接手的线程在 `drain` 中取出套接字，调用 `attach` 绑定到自己的 `epoll`。
2. **如何拆出第一条请求？** 在 `receive` 看 4 字节长度头，再去 [NetworkBuffer::consume](../src/network_buffer.cpp) 看读下标。完整帧解析后只移动下标，后续帧及残缺的头仍留在缓冲区。需要继续读取时才整理空间。
3. **为什么回显不能插队？** 一条连接同一时刻只处理一个请求。`WATCH` 经 `DispatchQueue` 送到业务线程。暂时没有变化时，`tick` 定期重新排队。等第一条响应发完，`on_socket` 才继续处理缓冲区里的回显。其他连接在此期间可以继续收发。
4. **客户端读得很慢怎么办？** 看 `on_socket` 的 `sent` 和 `update`。写不完时保留发送位置，关注 `EPOLLOUT`，暂停读取新请求。单轮最多尝试 8 次发送。对照测试里的 `slow_reader`，观察另一个客户端能否及时收到回复。
5. **怎样防止串包？** 连接在所属线程有独立递增编号。即使系统复用文件描述符，旧请求的迟到结果也找不到新连接。在 [RpcSession::call](../src/rpc.cpp) 中，客户端出错时也会关闭旧连接。可在 [rpc_test.cpp](../tests/rpc_test.cpp) 里看超时后的下一次调用。

最后运行 `./build/rpc_bench 16 500 2`。把最后一个参数改为 1 再试一次，记录两次的 P99。想一想，这个程序有没有经过数据库连接池？

## 步骤 8 · 数据库并发和故障恢复

先运行 `python3 scripts/run_faults.py`。把调度器的 I/O 线程、业务线程和独立的 Worker 进程区分开。可以沿着下面四个问题阅读。

1. **一个查询慢了，另一个任务还能查状态吗？** 在 [RpcServer::run](../src/reactor.cpp) 找到 `consume`。默认四个消费者从同一个有界队列取请求。在 [PlatformStore::Pool](../src/platform_store.cpp) 找到两次加锁，分别用于借出、归还会话。SQL 在锁外执行，每个请求独占一个会话，异常退出也会通过析构归还。长轮询等待期间已释放会话。所有连接都忙时，新的数据库操作仍要排队。
2. **为什么开启并发后出现死锁？** 在一次真实压测里，清理租约的 UPDATE 先持有 `attempts_expiry` 二级索引记录锁，再请求主键锁。同时 `FINISH` 先持有同一行的主键锁，更新状态时又需要二级索引锁。现在 `expire_attempts` 用普通查询取候选编号，逐条从主键进入更新，在 UPDATE 条件里再次检查状态和到期时间。思考在这两步之间心跳恰好续租时会发生什么。
3. **两个节点同时看见待执行记录，谁能拿到？** 会话使用 `READ COMMITTED`。`next_job` 每页筛选 16 条环境匹配的候选，再按主键锁定并复查 `state=0`。其他节点已经锁住的行会被跳过。领取和心跳都先锁 Worker 再锁执行。对照 [scenario_test.cpp](../tests/scenario_test.cpp) 的两客户端竞争测试，以及 [run_multi_worker.py](../scripts/run_multi_worker.py) 中人为锁定队首的测试。
4. **消息编号为什么可能跳过一条尚未提交的留言？** 自增编号可以先分配后提交。若同一任务的两个事务乱序提交，订阅者可能先读到较大编号。现在 `comment` 先共享锁定任务行以协调重跑，再独占锁定最新执行行，与状态、日志的写入排队。给旧执行留言也遵循相同顺序。对照 [run_faults.py](../scripts/run_faults.py) 中实时订阅和历史回放的比较。

再对比两种故障。`run_faults.py` 丢弃已提交的领取回复，Worker 在租约内重连并复用原分配。`run_vm_cluster.py` 让一台虚拟机直接消失，调度器无法确认进程结果。测试脚本等到 `UNKNOWN` 才主动调用 `retry`。同一业务动作可能已有外部副作用，平台没有承诺任意任务全局只执行一次。

## 继续阅读完整平台

跑 README 中的完整演示，记下它输出的两个编号。任务 ID 代表「我要做的事」，执行 ID 代表「具体哪一次尝试」。重跑同一个任务时，任务 ID 保持不变，执行 ID 会增加。

| 顺序 | 看哪里 | 实际去验证什么 |
|---|---|---|
| 1 | [CLI](../src/cli.cpp)、[协议定义](../proto/platform.proto) | 从 `taskctl submit linux` 找到 `SUBMIT` 请求，看环境标签如何进入请求，返回的两个 ID 如何显示。 |
| 2 | [MySQL 表](../sql/schema.sql)、[任务数据和状态](../src/platform_store.cpp) | 跟着 `submit` 和 `claim` 看任务如何落库、怎样锁定一条待执行记录。再看 `retry` 为什么新增执行记录。 |
| 3 | [Worker](../src/worker.cpp)、[回归程序](../src/regression.cpp) | 找到子进程启动、标准输出管道、退出码、心跳和日志偏移。对照演示里打印的 6 个数据大小。 |
| 4 | [RPC](../src/rpc.cpp)、[事件循环](../src/reactor.cpp)、[网络缓冲区](../src/network_buffer.cpp) | 跟踪一次请求如何编码成长度头和 Protobuf，如何累计分段到达的数据，再从 `epoll` 事件中写回响应。 |
| 5 | [调度入口](../src/server.cpp)、[CLI 的 watch](../src/cli.cpp) | 状态与日志还没变化时，服务端保留这个请求。用 `watch` 观察一次真实任务从排队到结束。 |
| 6 | [故障场景测试](../tests/scenario_test.cpp)、[启动脚本](../scripts/run_demo.py) | 看两个测试客户端同时领取时的断言，再跟到心跳停止、结果未知、创建新执行和拒绝旧回报。启动脚本另外用两个真实 Worker 完成任务。 |

## 和课程 7、8、9 的关系

- **7 集群聊天**提供多人订阅、讨论和离线补读的思路。这里按任务 ID 订阅，按执行 ID 归档留言，用事件编号补读。消息保存在 MySQL，通过 RPC 长轮询送到各个终端。
- **8 RPC 框架**提供 Protobuf 请求封装和方法分发的思路。这里把请求和响应都改为 4 字节网络序长度加完整消息，使用任务命令分发并设定超时。两套程序的线上协议不同，当前项目使用自己的 RPC 实现和固定地址。
- **9 手写 Muduo**提供每线程一个事件循环、跨线程唤醒、非阻塞收发与双缓冲 `readv` 的思路。本项目独立实现这些机制，用 `IoLoop` 直接管理连接状态，未引入 Muduo 依赖。

### 在 Cursor 里对照课程源码

课程资料在项目的上一级目录。项目 8 打开 [mprpc 项目代码.zip](<../../8.【高级】C++项目-实现分布式网络通信框架-rpc通信原理/资料 (3)/C  实现分布式网络通信框架项目资料/C++实现分布式网络通信框架项目资料/mprpc项目代码.zip>)，项目 9 打开 [mymuduo.zip](<../../9.【高级】手写C++ Muduo网络库项目-掌握高性能网络库实现原理/资料 (4)/muduo项目资料/muduo项目资料/mymuduo.zip>)。解压到项目目录之外，在 Cursor 里用分栏同时打开课程文件和本项目文件。

| 想弄懂什么 | 课程源码入口 | 本项目对应位置与取舍 |
|---|---|---|
| 客户端如何完成一次调用 | `mprpc/src/mprpcchannel.cc` 的 `MprpcChannel::CallMethod` | [RpcClient::exchange](../src/rpc.cpp) 同样走序列化、连接、发送和接收的顺序。这里给整个调用设定截止时间，读完响应长度和完整正文后再解析。 |
| 服务端怎样拆包和分发 | `mprpc/src/rpcprovider.cc` 的 `RpcProvider::OnMessage` 和 `mprpc/src/rpcheader.proto` | [IoLoop::receive](../src/reactor.cpp) 在缓冲区积累出完整的一帧后解析 [Request](../proto/platform.proto)，再由 [PlatformStore](../src/platform_store.cpp) 按任务命令分发。两边的消息格式不同。 |
| 连接如何分配 | `TcpServer::newConnection`、`EventLoopThreadPool::getNextLoop` | [IoLoop::accept_batch](../src/reactor.cpp) 按轮询分配，跳过已满的线程。第一个线程同时接收连接和处理部分连接的读写。 |
| 线程之间如何交接 | `EventLoop::queueInLoop`、`EventLoop::wakeup`、`EPollPoller::poll` | [IoLoop::wake 和 drain](../src/reactor.cpp) 用队列传递新连接及业务结果，用 `eventfd` 唤醒等待中的 `epoll`。 |
| 响应只写了一半怎么办 | `TcpConnection::handleWrite` 和输出缓冲区 | [IoLoop::on_socket](../src/reactor.cpp) 按已写字节数续发，写完就取消写事件。每条连接只保留一个待发送响应。 |
| `readv` 的两块缓冲各做什么 | `mymuduo/Buffer.cc` 的 `Buffer::readFd` | [NetworkBuffer::read_from](../src/network_buffer.cpp) 同样先把数据读到现有空间，装不下的部分读到临时缓冲，再合并。这里还给单帧缓冲设了上限。 |

先对照前两行，再看 [分段收发测试](../tests/rpc_test.cpp#L30)。它把一条请求拆开发送，最后检查收到的响应和原数据是否一致。当前平台使用 Ubuntu 安装的 Protobuf 和固定地址，课程归档里的 Protobuf 源码和 ZooKeeper 用于对照学习。

## 可以逐步接手的改动

1. 在回归程序里增加一种数据长度，验证新日志出现在任务记录中。
2. 在命令行打印出距最后一次心跳的时间，追踪数据库、协议和界面三个修改点。
3. 写一个新的固定测试模板，明确它在 Worker 超时之后会怎样结束，再把模板名和结果显示接入平台。

简历中优先写你能独立复现和解释的实现与后续改动。故障演示的关键问题是心跳消失时平台知道什么、怎样保证旧执行的回报不会写到新执行上。
