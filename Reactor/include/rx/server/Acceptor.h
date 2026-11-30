// =============================================================================
//  Acceptor.h  —  监听器（主 Reactor 上的 Handler）
//
//  在 Reactor 模型中的定位：
//    对应作业里的 Acceptor 角色 —— 只负责"接受新连接"，不碰业务读写。
//
//  主从 Reactor 的连接分发流程：
//    1. listen fd 注册在主 Reactor 上，只关注可读（新连接到来）；
//    2. handleRead 里循环 accept，直到 EAGAIN；
//    3. 用 ReactorPool::next() 轮询挑一个从 Reactor；
//    4. 通过 runInLoop 把"创建 ConnectionHandler + 注册到从 Reactor"
//       这个动作投递到该从 Reactor 的 IO 线程执行。
//    这样 ConnectionHandler 从创建、注册到后续读写，全程只在一个线程里，
//    完全不需要为连接内部状态加锁。
// =============================================================================
#pragma once

#include "rx/core/Config.h"
#include "rx/server/ConnectionHandler.h"
#include "rx/reactor/EventHandler.h"
#include "rx/reactor/Reactor.h"
#include "rx/reactor/ReactorPool.h"
#include "rx/server/ServerStats.h"

#include <cstdint>
#include <string>

namespace rx {

class ThreadPool;

// Acceptor 需要的连接参数
struct AcceptorOptions {
    bool tcpNoDelay = true;
    bool keepAlive = false;
};

class Acceptor : public EventHandler {
public:
    Acceptor(Reactor* reactor, ReactorPool* reactorPool, ThreadPool* workerPool,
             MessageCallback callback, ServerStats* stats,
             const AcceptorOptions& options);
    ~Acceptor() override;

    // 创建监听 socket（bind + listen + 非阻塞）
    bool listen(const std::string& ip, std::uint16_t port, int backlog,
                bool reusePort, std::string* error);

    Handle getHandle() const override { return listenFd_; }
    void handleRead() override;
    void handleWrite() override {}
    void handleError() override;
    void handleClose() override;
    const char* typeName() const override { return "Acceptor"; }

    // 实际监听端口（port 传 0 时用于获取系统分配的端口）
    std::uint16_t localPort() const { return localPort_; }

private:
    Reactor* reactor_;
    ReactorPool* reactorPool_;
    ThreadPool* workerPool_;
    MessageCallback callback_;
    ServerStats* stats_;
    AcceptorOptions options_;

    Handle listenFd_;
    std::uint16_t localPort_;
};

}  // namespace rx
