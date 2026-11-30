# 主从 Reactor 高性能网络模型（C++17，可直接运行）

> 依据课程文档《基于 Reactor 高性能网络模型》实现的可运行工程：
> 主 Reactor 负责 `accept`，N 个从 Reactor 各持一个事件循环线程负责连接读写，
> 业务处理可下沉到线程池。**Linux 下走 epoll，Windows 下自动切 select 便于本地验证。**

---

## 1. 特性一览

| 能力 | 说明 |
|---|---|
| 事件分离器抽象 | `Demultiplexer` 接口 + `EpollDemultiplexer`（Linux）/ `SelectDemultiplexer`（可移植） |
| 事件分发器 | `Reactor`：`registerHandler` / `modifyHandler` / `removeHandler` / `eventLoop` |
| 处理机抽象 | `EventHandler`：`handleRead` / `handleWrite` / `handleError` / `handleClose` |
| 监听器 | `Acceptor`：只做 `accept`，并把新连接交给从 Reactor |
| 连接处理器 | `ConnectionHandler`：非阻塞读写、应用层缓冲区、半包/粘包切分、echo 回显 |
| **主从 Reactor** | `ReactorPool`：N 个从 Reactor，轮询分发连接，一个连接只属于一个 IO 线程 |
| **业务线程池** | `ThreadPool`：`handleRead` 只收数据，耗时处理交给线程池，结果回投 IO 线程写回 |
| 应答保序 | 线程池并行处理同一连接的多条请求时，按序号重排，保证"应答顺序 = 请求顺序" |
| 线程安全 | 跨线程只允许"投递任务 + 唤醒 fd"，`fd -> Handler` 表只在所属 IO 线程访问 |
| 优雅退出 | `SIGINT/SIGTERM` → 唤醒所有事件循环 → join 全部线程 → 打印统计 |
| 零第三方依赖 | 仅 C++17 + pthread / Win32 + ws2_32 |

---

## 2. 架构图

```
                        客户端
                          │  connect
                          ▼
        ┌──────────────────────────────────────┐
        │      Main Reactor（main 线程）        │
        │  epoll/select：只监听 listen fd       │
        │  Acceptor::handleRead                 │
        │    ├─ 循环 accept 到 EAGAIN           │
        │    └─ ReactorPool::next() 轮询选从 Reactor
        └───────────────┬──────────────────────┘
                        │ runInLoop(创建 + 注册 ConnectionHandler)
        ┌───────────────┼───────────────┬──────────────────┐
        ▼               ▼               ▼                  ▼
  ┌───────────┐   ┌───────────┐   ┌───────────┐     ┌───────────┐
  │ SubReactor│   │ SubReactor│   │ SubReactor│ ... │ SubReactor│
  │   #0      │   │   #1      │   │   #2      │     │   #N-1    │
  │ 独立线程  │   │ 独立线程  │   │ 独立线程  │     │ 独立线程  │
  │ 独立 epoll│   │ 独立 epoll│   │ 独立 epoll│     │ 独立 epoll│
  │ 连接 0,4,8│   │ 连接 1,5,9│   │ 连接 2,6,..│    │ 连接 3,7,..│
  └─────┬─────┘   └─────┬─────┘   └─────┬─────┘     └─────┬─────┘
        │  耗时业务下沉  │               │                 │
        └───────────────┴──────► ThreadPool（可选）◄────────┘
                                     │ 处理完 runInLoop 回投
                                     └────► 原 IO 线程写回客户端
```

**线程模型**：`1（main）+ N（从 Reactor）+ M（业务线程池）`。
同一个连接的所有读写只发生在它所属的那一个 IO 线程上，因此连接内部状态无需加锁。

---

## 3. 目录结构

```
Reactor/
├── include/rx/                     # 公共头文件，按组件分组
│   ├── core/                       # 基础设施层（不依赖任何业务模块）
│   │   ├── Config.h                # 平台/编译期配置
│   │   ├── Platform.h              # 线程原语薄封装（pthread / Win32）
│   │   └── Logger.h                # 线程安全日志
│   ├── net/                        # 网络基础件
│   │   ├── SocketUtil.h            # socket 跨平台封装
│   │   ├── Buffer.h                # 应用层缓冲区
│   │   └── WakeupPipe.h            # 事件循环唤醒通道
│   ├── demux/                      # 事件分离器（Reactor 的 demultiplexer 角色）
│   │   ├── Demultiplexer.h         # 抽象接口 + 工厂
│   │   ├── EpollDemultiplexer.h    # Linux epoll 后端
│   │   └── SelectDemultiplexer.h   # select 后端（可移植）
│   ├── reactor/                    # 反应器层
│   │   ├── EventHandler.h          # 事件处理器抽象
│   │   ├── Reactor.h               # 事件循环 + 事件分发
│   │   └── ReactorPool.h           # 从 Reactor 池（主从架构中的"从"）
│   └── server/                     # 服务器装配层
│       ├── Acceptor.h              # 监听器（主 Reactor 上的角色）
│       ├── ConnectionHandler.h     # 连接处理器（读写 + 业务分流）
│       ├── ThreadPool.h            # 业务线程池
│       ├── ServerStats.h           # 运行统计
│       └── TcpServer.h             # 整体装配（主从 Reactor 服务器）
├── src/                            # 对应实现，目录与 include/rx 一一对应
│   ├── core/                       # Platform.cpp  Logger.cpp
│   ├── net/                        # SocketUtil.cpp  WakeupPipe.cpp
│   ├── demux/                      # Demultiplexer.cpp  EpollDemultiplexer.cpp  SelectDemultiplexer.cpp
│   ├── reactor/                    # Reactor.cpp  ReactorPool.cpp
│   └── server/                     # Acceptor.cpp  ConnectionHandler.cpp  ThreadPool.cpp  TcpServer.cpp
├── examples/
│   ├── echo_server.cpp             # 服务器入口
│   └── echo_client.cpp             # 压测/回显校验客户端
├── tests/                          # 单元测试（自带断言框架，无第三方依赖）
│   ├── TestFramework.h             # 极简断言 + 用例注册（可自动发现）
│   ├── TestUtil.h / TestUtil.cpp   # 回环 socket 对、带超时读写
│   ├── test_foundation.cpp         # Buffer / ThreadPool / 线程原语
│   ├── test_events.cpp             # Demultiplexer / Reactor
│   └── test_server.cpp             # ConnectionHandler / TcpServer
├── scripts/
│   ├── smoke_test.sh               # Linux 一键构建 + 全量测试
│   └── smoke_test.ps1              # Windows 一键构建 + 全量测试
├── tools/
│   ├── stress_test.py              # 短连接 / RST / 半包 / 吞吐 压测
│   └── epoll_emulation/            # 用 select 模拟 epoll，便于在 Windows 上验证 epoll 分支
├── CMakeLists.txt
├── Makefile
└── README.md
```

依赖方向是单向的，只能由外层指向内层：

```
core  ←  net  ←  demux  ←  reactor  ←  server
```

也就是说 `demux` 不会反向依赖 `reactor`，`reactor` 也不认识 `server`；
想替换事件分离器或换一套服务器装配方式，都不需要改动内层组件。

`include` 与 `src` 的目录一一对应，只有 4 个头文件是纯头文件、没有同名 `.cpp`：
`Config.h`（全是宏与平台判断）、`Buffer.h`、`EventHandler.h`（纯抽象接口）、`ServerStats.h`。

---

## 4. 快速开始

### 4.1 Linux（课程要求的方式）

```bash
# 方式一：直接 g++
SRC=$(find src -name '*.cpp')
g++ -std=c++17 -O2 -pthread -Iinclude $SRC examples/echo_server.cpp -o echo_server
g++ -std=c++17 -O2 -pthread -Iinclude $SRC examples/echo_client.cpp -o echo_client

./echo_server --port 9527 --sub 4            # 启动：4 个从 Reactor
./echo_client --port 9527 --conns 32 --messages 200 --pipeline 8

# 方式二：Makefile
make && make run

# 方式三：CMake
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build -j
./build/bin/echo_server --port 9527 --sub 4
```

启动日志里会明确打印当前使用的后端：

```
事件分离器 : epoll
主 Reactor : 1 个（main 线程，只负责 accept）
从 Reactor : 4 个（各 1 个 IO 线程，管理连接读写）
```

一键全量测试（编译 + 单连接 + 200 并发 + 大报文 + 异常断开）：

```bash
bash scripts/smoke_test.sh
```

### 4.2 Windows（MinGW-w64 / MSVC 均可）

```powershell
powershell -ExecutionPolicy Bypass -File scripts\smoke_test.ps1
```

或手工：

```powershell
$src = (Get-ChildItem -Recurse -Filter *.cpp src).FullName
New-Item -ItemType Directory -Force build | Out-Null
g++ -std=c++17 -O2 -Iinclude -o build\echo_server.exe $src examples\echo_server.cpp -lws2_32
g++ -std=c++17 -O2 -Iinclude -o build\echo_client.exe $src examples\echo_client.cpp -lws2_32
.\build\echo_server.exe --port 9527 --sub 4
.\build\echo_client.exe --port 9527 --conns 32 --messages 200 --pipeline 8
```

> Windows 上没有 epoll，`DemuxKind::kAuto` 会自动选择 select 后端；
> 同一份 Reactor / 主从架构代码在 Linux 上则使用 epoll。

### 4.3 服务器参数

| 参数 | 默认 | 说明 |
|---|---|---|
| `--ip` | `0.0.0.0` | 监听地址 |
| `--port` | `9527` | 监听端口，`0` 表示系统分配 |
| `--sub` | `4` | 从 Reactor 个数（建议 = CPU 核数） |
| `--workers` | `0` | 业务线程池线程数，`0` 表示 IO 线程内联处理 |
| `--backlog` | `1024` | listen backlog |
| `--max-events` | `1024` | 单轮取就绪事件上限 |
| `--demux` | `auto` | `auto` / `epoll` / `select` |
| `--upper` | 关 | 回显时转大写（演示业务处理） |
| `--reuseport` | 关 | `SO_REUSEPORT`（Linux） |
| `--keepalive` | 关 | `SO_KEEPALIVE` |
| `--log` | `info` | `trace/debug/info/warn/error` |
| `--run-seconds` | `0` | N 秒后自动退出（自动化测试用） |

### 4.4 客户端参数

| 参数 | 默认 | 说明 |
|---|---|---|
| `--conns` | `1` | 并发连接数（每连接一个线程） |
| `--messages` | `100` | 每连接消息数 |
| `--pipeline` | `1` | 一次连发多少条再收（流水线深度） |
| `--payload` | `8` | 每条消息负载字节数 |
| `--upper` | 关 | 期望服务端返回大写 |
| `--timeout` | `10000` | 接收超时（毫秒） |

---

## 5. 核心设计说明

### 5.1 事件分离器：接口 + 两种实现

`Demultiplexer` 抽象出四个动作，正好对应作业第 1 项要求：

```cpp
bool addEvent(Handle fd, EventMask events);     // 注册
bool modifyEvent(Handle fd, EventMask events);  // 修改
bool removeEvent(Handle fd);                    // 移除
int  waitEvents(ReadyEvent* ready, int maxEvents, int timeoutMs);  // 等待
```

* `EpollDemultiplexer`：`epoll_create1` 建实例，`EPOLL_CTL_ADD/MOD/DEL` 增删改，
  `epoll_wait` 取就绪事件，`data.fd` 直接带回句柄；就绪事件数组在 `init()` 时
  **一次分配、循环复用**，事件循环里零分配。
* `SelectDemultiplexer`：维护 `fd -> 事件掩码` 映射，每次 `wait` 重建三个 `fd_set`
  （select 会改写集合，无法长期保存），并用 `FD_SETSIZE` 做了越界保护。

### 5.2 Reactor：一个 Reactor = 一个 IO 线程 + 一张 Handler 表

```cpp
eventLoop():
  while (!quit_) {
    n = demux_->waitEvents(buf, maxEvents, timeout);   // 阻塞
    for (每个就绪事件) dispatchEvent(event);            // 分发到 Handler
    runPendingTasks();                                  // 执行跨线程任务
  }
```

* **Handler 表**：`unordered_map<Handle, shared_ptr<EventHandler>>`，只在 IO 线程访问。
* **回调期间对象存活**：分发前把 `shared_ptr` 拷到局部变量，即使回调里
  `removeHandler` 把对象从表中摘掉，正在执行的成员函数也不会被析构。
* **跨线程注册**：从非 IO 线程调用 `registerHandler` 时，会转成任务投递到
  IO 线程执行，从根上避免数据竞争。
* **唤醒通道**：Linux 用 `eventfd`，Windows 用 loopback socket 对模拟 `socketpair`。
  外部线程往任务队列放东西后写一个字节把阻塞中的 `epoll_wait/select` 叫醒。

### 5.3 主从 Reactor 的连接分发

```cpp
void Acceptor::handleRead() {
  for (;;) {
    Handle fd = accept(listenFd_, &peer);          // 循环到 EAGAIN
    if (fd == kInvalidHandle) break;
    setNonBlocking(fd);
    auto sub = reactorPool_->next();               // 轮询挑从 Reactor
    sub->runInLoop([=] {                           // 投递到该从 Reactor 线程
      auto conn = make_shared<ConnectionHandler>(sub, fd, ...);
      sub->registerHandler(fd, conn, kEventRead);  // 从此刻起只由该线程读写
    });
  }
}
```

关键点：**连接的创建、注册、后续所有读写都在同一个线程内完成**，
所以 `ConnectionHandler` 内部不需要任何锁，也不会出现两个线程同时写一个 socket。

### 5.4 连接处理器：非阻塞 + 缓冲区 + 半包

* 读：循环 `recv` 直到 `EAGAIN`，数据追加到 `input_`；
  按 `'\n'` 切出完整行（行协议），未成行的留在缓冲里等下次。
* 写：先 `send`，内核缓冲区满（`EAGAIN`）就把剩余数据留在 `output_`，
  并通过 `modifyHandler(fd, EPOLLIN|EPOLLOUT)` 关注可写事件，等 `handleWrite`
  续发；发完再撤掉 `EPOLLOUT`，避免空转。
* 保护：输入/输出缓冲各有 16 MB 上限，超限即断开，防止恶意连接吃掉内存。

### 5.5 业务线程池与应答保序（加分项）

```cpp
// IO 线程：只收数据，不处理
workerPool_->submit([=] {
    std::string resp = callback(line);        // 耗时业务：编解码/查库/计算
    reactor->runInLoop([=] { self->onBusinessReply(seq, resp); });  // 回投 IO 线程
});
```

同一连接的多条请求会被多个 worker 并发处理，完成顺序无法保证，
因此 `ConnectionHandler` 用请求序号做重排：只有"下一个该发的序号"到了才写回，
既保留了并行处理能力，又保证**应答顺序与请求顺序一致**。

### 5.6 资源与生命周期

* Reactor 由 `shared_ptr` 持有；连接处理器用 `weak_ptr<Reactor>` 回投任务，
  避免"Reactor ↔ Handler"的循环引用，也避免关闭后投递到已销毁对象。
* 关闭顺序固定为：`removeHandler`（撤事件）→ `close(fd)`，绝不反过来。
* `TcpServer::shutdown()` 的顺序：关监听 → 停从 Reactor（各自关闭连接）→ 停线程池。

---

## 6. 从零实现：组件顺序与验收方式

如果要自己手写这套代码（或者面试白板重写），按"依赖方向"自底向上推进，
每一步都留一个可执行的验收点，就不会出现"写到一半跑不起来、也不知道哪层错了"。

| 阶段 | 先写什么 | 为什么是这个顺序 | 完成标志（可执行的验收） |
|---|---|---|---|
| 0 地基 | `Config.h`、`Platform`（Mutex/Thread/CondVar） | 所有并发组件都踩在它上面；先隔离平台差异 | 线程原语用例通过（互斥+条件变量握手、join 可重复） |
| 1 工具 | `Logger`、`SocketUtil` | 没有日志就看不见问题；socket 封装隔离两端错误码差异 | 一个 5 行的自连接程序能收发字节 |
| 2 数据 | `Buffer` | 纯逻辑、零 IO，先写实现还是先写测试都行 | 追加/切行/搬移/扩容四类用例全绿 |
| 3 事件源 | `Demultiplexer` 接口 + **select 实现** | select 好调试，能在任何平台立刻验证"注册/等待/移除"语义 | socketpair 上跑通 add → wait → modify → remove |
| 4 事件源（真） | `EpollDemultiplexer` | 接口已被 select 验证过，换实现基本是填空 | 同一套模板化用例在 epoll 上也绿（这就是抽象成立的证据） |
| 5 核心 | `EventHandler` 接口、`Reactor` | 全项目的心脏：事件循环、分发、跨线程投递 | 收数据能触发回调；跨线程 `runInLoop` 在 IO 线程执行；`stop` 能退出 |
| 6 主从 | `ReactorPool`、`Acceptor` | 主从架构的骨架，此时还没有业务逻辑干扰 | 启动 4 个从 Reactor，accept 能轮询把连接分下去 |
| 7 业务 | `ConnectionHandler`、`ThreadPool` | 有了连接才谈读写，有了并发才谈线程池 | 半包/粘包/回显/超长行/保序用例全绿 |
| 8 装配 | `TcpServer` | 把前面所有组件按正确顺序启动与关闭 | 端到端：起服务 → echo → stop，统计自洽 |
| 9 演示 | `echo_server` / `echo_client`、压测脚本 | 交付与验证 | 688 连接、2 万消息全部正确 |

三条经验（都是这套代码里真实踩到的点）：

1. **先接口、后实现**：`Demultiplexer` 先用 select 跑通，再写 epoll。接口一旦被第二种实现验证过，
   就说明抽象没漏（这一步同时是最省事的"设计评审"）。
2. **先单线程正确，再并发正确，最后才谈性能**。Reactor 的跨线程投递是最后加的，
   加之前单线程版本的所有用例必须仍然全绿。
3. **写启动的同时写关闭**。关闭顺序比启动顺序更容易出 bug：`撤事件 → 关 fd → join 线程`，
   顺序一旦反了就是 use-after-free 或 fd 复用错乱。

> 如果是面试白板/手撕版（约 600 行），路径可以砍成：
> epoll 封装 → Reactor（loop + fd→handler map）→ EventHandler → Acceptor →
> ConnectionHandler（固定 64KB 缓冲的 echo）→ main。
> 砍掉：跨平台、线程池、日志分级、统计、缓冲区扩容。

---

## 7. 单元测试

### 7.1 怎么跑

```bash
# CMake + CTest（推荐）
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure

# 或者直接 make
make test-unit
```

测试不依赖 gtest/catch：`tests/TestFramework.h` 用 80 行实现了断言 + 用例自动注册，
`RX_TEST(name) { ... }` 写用例，`RX_CHECK/RX_CHECK_EQ` 写断言，失败不中断、最后汇总。

### 7.2 覆盖范围

| 套件 | 用例数 | 覆盖点 |
|---|---|---|
| `foundation` | 11 | Buffer（追加/切行/搬移/扩容/越界 retrieve）、ThreadPool（执行/队列满背压/停止后拒绝）、Mutex+CondVar 握手、Thread join 可重复、日志级别 |
| `events` | 7（+1 epoll） | 分离器契约（超时/可读/可写/移除）、Reactor 事件分发、跨线程 `runInLoop`、启动前投递任务、回调内自我注销、停止后拒绝注册、`requestStop` |
| `server` | 6 | 单行回显、半包拼包、粘包拆包、超长行断连、线程池并行下应答保序、TcpServer 端到端（端口 0） |

三个设计决定让这套代码"天然好测"：

* **单测边界取在 fd**：一个回环 socket 对就是"网线"（`tests/TestUtil.h`），
  不需要真网络、不需要 mock 框架，就能驱动完整的读写路径。
* **同一套断言跑两个实现**：`runDemultiplexerSuite<T>()` 模板同时跑 select 和 epoll，
  换实现不改测试。
* **Reactor 的跨线程投递是唯一同步点**：测试可以精确地"在 IO 线程上执行断言"
  （把 lambda 丢进 `runInLoop` 里读 `handlerCount()`），不需要 sleep 猜时序。

### 7.3 诚实的边界：哪些还需要改造才能测

| 现状 | 影响 | 改造代价 |
|---|---|---|
| `Reactor::init` 内部 `new` 具体分离器 | 无法注入假分离器来模拟"就绪顺序错乱 / EPOLLERR"等极端事件 | 加一个接受 `unique_ptr<Demultiplexer>` 的 `init` 重载，约 10 行 |
| `SocketUtil` 是自由函数集合 | 无法注入 `send/recv` 失败（EINTR/EPIPE 等分支），只能靠真实内核缓冲塞满来制造 EAGAIN | 抽 `ISocketOps` 接口做依赖注入，约 100 行 |
| 没有时钟抽象 | 现在没有定时器所以不痛；将来加空闲超时/心跳时需要注入假时钟 | 引入 `IClock`，约 30 行 |
| 日志是全局单例 | 测试里 `setLevel(kOff)` 关掉即可，可接受 | 无需改造 |

**结论**：当前大约 80% 的代码可以直接单测（上表已覆盖），剩下 20% 集中在系统调用边缘，
靠集成测试（`tcp_server_end_to_end`）和异常脚本（`tools/stress_test.py` 的 RST/半包场景）兜住。
真要做到"零 syscall 依赖"，再补上表里的三个缝即可。

---

## 8. 与课程文档的对应关系

| 文档中的类/要求 | 本工程实现 | 说明 |
|---|---|---|
| `Reactor`（接口类、单例、`imp` 桥接、`regist/remove/event_loop`） | `Reactor` | 改为"每线程一个实例"（`one loop per thread`），主从架构必需；无需单例，用 `shared_ptr` 管理生命周期 |
| `EventDemultiplexer`（抽象基类） | `Demultiplexer` | 四个纯虚函数，`waitEvents` 改为回填就绪事件数组，由 Reactor 统一分发（对应作业第 2 项） |
| `EpollDemultiplexer` / `SelectDemultiplexer` | 同名两个实现 | 保留两套后端，便于对比 epoll 与 select 的差异 |
| `EventHandler`（`get_handle/handle_read/handle_write/handle_error`） | `EventHandler` | 增加 `handleClose()`（作业第 2 项要求） |
| `listen_handle` | `Acceptor` | 只负责 accept，把新 fd 交给连接处理器 |
| `sock_handle`（1024 字节缓冲 + echo） | `ConnectionHandler` | 改为可增长缓冲区、支持半包/粘包、支持 `EPOLLOUT` 续发 |
| 作业 1：封装 epoll | `EpollDemultiplexer` | `addEvent/modifyEvent/removeEvent/waitEvents`，缓冲区复用、返回值检查 |
| 作业 2：Reactor 类 | `Reactor` | `registerHandler/removeHandler/modifyHandler/eventLoop`，`fd->Handler` 映射 |
| 作业 3：Handler + Acceptor + 连接 Handler | `EventHandler` / `Acceptor` / `ConnectionHandler` | 四个回调齐全，Echo 回显 |
| 作业 4（加分）：多线程 / 主从 Reactor | `ReactorPool` + `ThreadPool` | 主 Reactor + N 从 Reactor + 可选业务线程池，均做了线程安全处理 |

---

## 9. 验证结果

以下数据来自本机实跑（Windows 10 + MinGW g++ 9.2，**select 后端**；
Linux 上走 epoll，高连接数场景下表现会更好）：

| 用例 | 规模 | 结果 |
|---|---|---|
| 单连接回显 | 1 连接 × 20 条 | 20/20 通过，RTT 0.13 ms |
| 并发吞吐 | 32 连接 × 5000 条（pipeline=16） | 160000/160000 通过，≈22.0 万 msg/s |
| 高并发吞吐 | 200 连接 × 500 条（pipeline=8） | 100000/100000 通过，≈19.7 万 msg/s |
| 单连接吞吐 | 1 连接 × 20000 条（pipeline=64） | 20000/20000 通过，≈13.7 万 msg/s |
| 业务线程池 + 大写 | 16 连接 × 300 条（pipeline=8） | 4800/4800 通过，应答严格保序 |
| 大报文 | 4 连接 × 10 条 × 200 KB | 80/80 通过，验证输出缓冲与 `EPOLLOUT` 续发 |
| 短连接风暴 | 300 次 connect→发一条→close | 300/300 通过，无 fd 泄漏（结束后活跃连接 0） |
| 异常断开 | 50 次 RST + 50 次半包断开 | 服务端无崩溃、无内存/句柄泄漏，之后仍能正常回显 |
| 连接分布 | 200 连接 / 4 从 Reactor | 50 / 50 / 50 / 50，轮询完全均衡 |
| 优雅退出 | `--run-seconds` / Ctrl+C | 所有线程 join，统计自洽（accepted = closed，active = 0） |

`epoll` 分支的验证：在 Windows 上用 select 模拟了 epoll 的内核接口
（`tools/epoll_emulation/`），让**真实的 `EpollDemultiplexer` 代码**跑完整套用例，
64 连接 × 200 条、200 KB 大报文、RST/短连接风暴全部通过——确认事件掩码转换、
`data.fd` 回填、`ADD/MOD/DEL` 生命周期与 Reactor 分发逻辑正确。

---

## 10. 可扩展方向

* **定时器**：Reactor 增加 `TimerQueue`（最小堆），可用于连接空闲超时、心跳检测。
* **边缘触发**：把 `EPOLLIN` 换成 `EPOLLIN | EPOLLET`；读取侧已经"循环到 EAGAIN"，
  具备 ET 的前提，但写侧需要更严格的 `EPOLLOUT` 管理。
* **多进程**：多个进程各自 `SO_REUSEPORT` 监听同一端口，进一步横向扩展。
* **协议层**：把 `ConnectionHandler` 中的行协议替换为长度字段或 Protobuf，
  业务回调抽成 `Codec + Dispatcher`。
* **零拷贝 / 内存池**：`Buffer` 可接入 slab 分配器，减少高频小对象的分配开销。

---

## 11. 附：本地验证用工具（非交付代码）

* `tools/epoll_emulation/`：用 select 模拟 epoll 内核接口，仅用于在 Windows 上
  验证 `EpollDemultiplexer` 分支，**不参与 Linux 构建**。
* `tools/stress_test.py`：短连接、RST、半包、吞吐四类压测，可单独运行：
  `python tools/stress_test.py --port 9527 --mode all`。
