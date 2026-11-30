// =============================================================================
//  TcpServer.h  —  主从 Reactor 服务器（整体装配）
//
//  架构总览（作业的"加分项：主从 Reactor"）：
//
//                     ┌──────────────────────────────┐
//                     │  Main Reactor（main 线程）    │
//   客户端连接 ──────► │  epoll: listen fd            │
//                     │  Acceptor::handleRead         │
//                     │  accept + 轮询选择 SubReactor │
//                     └───────────┬──────────────────┘
//                                 │ runInLoop(创建并注册 ConnectionHandler)
//          ┌──────────────────────┼──────────────────────┐
//          ▼                      ▼                      ▼
//   ┌─────────────┐        ┌─────────────┐        ┌─────────────┐
//   │ SubReactor0 │        │ SubReactor1 │  ...   │ SubReactorN │
//   │ epoll +线程 │        │ epoll +线程 │        │ epoll +线程 │
//   │ 连接 0,3,6  │        │ 连接 1,4,7  │        │ 连接 2,5,8  │
//   └──────┬──────┘        └──────┬──────┘        └──────┬──────┘
//          │ 耗时业务             │                      │
//          └──────────► 业务线程池（可选）◄───────────────┘
//                       处理完 runInLoop 写回
//
//  线程数 = 1（main）+ N（sub）+ M（worker），各线程职责清晰、互不阻塞。
// =============================================================================
#pragma once

#include "rx/server/Acceptor.h"
#include "rx/core/Config.h"
#include "rx/server/ConnectionHandler.h"
#include "rx/reactor/Reactor.h"
#include "rx/reactor/ReactorPool.h"
#include "rx/server/ServerStats.h"
#include "rx/server/ThreadPool.h"

#include <cstdint>
#include <memory>
#include <string>

namespace rx {

struct ServerOptions {
    std::string bindIp = "0.0.0.0";     // 监听地址
    std::uint16_t port = 9527;          // 监听端口（0 表示由系统分配）
    int subReactorCount = 4;            // 从 Reactor 个数（建议 = CPU 核数）
    int workerThreads = 0;              // 业务线程池线程数，0 表示不使用线程池
    int backlog = 1024;                 // listen backlog
    int maxEvents = 1024;               // 单轮事件上限
    DemuxKind demux = DemuxKind::kAuto; // 事件分离器类型
    bool reuseAddr = true;
    bool reusePort = false;
    bool tcpNoDelay = true;
    bool keepAlive = false;
    bool upperCase = false;             // 演示业务处理：把回显内容转大写
    std::size_t maxPendingTasks = 100000;
};

class TcpServer {
public:
    explicit TcpServer(ServerOptions options);
    ~TcpServer();

    // 初始化并启动所有线程（不阻塞）
    bool start(std::string* error);

    // 在主线程运行主 Reactor 的事件循环（阻塞直到 stop）
    void run();

    // 请求停止：异步信号安全，可放进 signal handler
    void requestStop();

    // 收尾：关闭监听、停止所有线程
    void shutdown();

    std::uint16_t listenPort() const;
    const ServerOptions& options() const { return options_; }
    ServerStats& stats() { return stats_; }
    const ServerStats& stats() const { return stats_; }
    bool started() const { return started_; }

    // 一次性的统计摘要字符串
    std::string statsSummary() const;

private:
    ServerOptions options_;
    ServerStats stats_;

    std::shared_ptr<Reactor> mainReactor_;
    std::unique_ptr<ReactorPool> subReactors_;
    std::unique_ptr<ThreadPool> workerPool_;
    // Acceptor 以 shared_ptr 持有：它同时被主 Reactor 的 Handler 表引用
    std::shared_ptr<Acceptor> acceptor_;

    bool started_;
};

}  // namespace rx
