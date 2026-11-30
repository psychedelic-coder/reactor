// =============================================================================
//  Acceptor.cpp
// =============================================================================
#include "rx/server/Acceptor.h"

#include "rx/core/Logger.h"
#include "rx/net/SocketUtil.h"
#include "rx/server/ThreadPool.h"

#include <memory>

namespace rx {

Acceptor::Acceptor(Reactor* reactor, ReactorPool* reactorPool,
                   ThreadPool* workerPool, MessageCallback callback,
                   ServerStats* stats, const AcceptorOptions& options)
    : reactor_(reactor),
      reactorPool_(reactorPool),
      workerPool_(workerPool),
      callback_(std::move(callback)),
      stats_(stats),
      options_(options),
      listenFd_(kInvalidHandle),
      localPort_(0) {}

Acceptor::~Acceptor() {
    if (listenFd_ != kInvalidHandle) {
        SocketUtil::closeSocket(listenFd_);
        listenFd_ = kInvalidHandle;
    }
}

bool Acceptor::listen(const std::string& ip, std::uint16_t port, int backlog,
                      bool reusePort, std::string* error) {
    listenFd_ = SocketUtil::createTcpSocket();
    if (listenFd_ == kInvalidHandle) {
        if (error != nullptr) {
            *error = "创建监听 socket 失败";
        }
        return false;
    }

    SocketUtil::setReuseAddr(listenFd_, true);
    if (reusePort) {
        SocketUtil::setReusePort(listenFd_, true);
    }

    if (!SocketUtil::bindAndListen(listenFd_, ip, port, backlog)) {
        if (error != nullptr) {
            *error = "绑定/监听 " + ip + ":" + std::to_string(port) + " 失败";
        }
        SocketUtil::closeSocket(listenFd_);
        listenFd_ = kInvalidHandle;
        return false;
    }

    // 监听 socket 也必须非阻塞：否则 accept 在连接被抢走时会阻塞整个主 Reactor
    SocketUtil::setNonBlocking(listenFd_, true);

    // 记录实际端口（port == 0 时由系统分配）
    InetAddress bound;
    SockLen len = static_cast<SockLen>(sizeof(bound));
    if (::getsockname(listenFd_, reinterpret_cast<::sockaddr*>(&bound), &len) == 0) {
        localPort_ = ntohs(bound.sin_port);
    } else {
        localPort_ = port;
    }

    RX_INFO("监听已启动: %s:%u（backlog=%d）", ip.c_str(),
            static_cast<unsigned>(localPort_), backlog);
    return true;
}

void Acceptor::handleRead() {
    if (listenFd_ == kInvalidHandle) {
        return;
    }

    // 一次可读事件可能对应多个已完成三次握手的连接，必须循环 accept 到 EAGAIN
    for (;;) {
        InetAddress peer;
        const Handle fd = SocketUtil::accept(listenFd_, &peer);
        if (fd == kInvalidHandle) {
            const int error = SocketUtil::lastError();
            if (SocketUtil::wouldBlock(error)) {
                break;  // 已取完
            }
            if (SocketUtil::interrupted(error)) {
                continue;
            }
            // EMFILE/ENFILE 等资源不足：记录后返回，让主循环缓一口气
            RX_ERROR("accept 失败: %s", SocketUtil::errorString(error).c_str());
            break;
        }

        // 新连接一律非阻塞（Reactor 的基本前提）
        SocketUtil::setNonBlocking(fd, true);

        if (stats_ != nullptr) {
            stats_->accepted.fetch_add(1, std::memory_order_relaxed);
        }

        // ---- 主从分流：轮询选择一个从 Reactor ----
        std::shared_ptr<Reactor> subReactor =
            reactorPool_ ? reactorPool_->next() : nullptr;
        if (!subReactor) {
            RX_ERROR("没有可用的从 Reactor，关闭新连接");
            SocketUtil::closeSocket(fd);
            continue;
        }

        // 把连接交给从 Reactor 的 IO 线程创建并注册
        const bool posted = subReactor->runInLoop(
            [subReactor, fd, peer, workerPool = workerPool_,
             callback = callback_, stats = stats_,
             tcpNoDelay = options_.tcpNoDelay,
             keepAlive = options_.keepAlive]() {
                std::shared_ptr<ConnectionHandler> connection(
                    new ConnectionHandler(subReactor, fd, peer, workerPool,
                                          callback, stats, tcpNoDelay,
                                          keepAlive));
                if (!subReactor->registerHandler(fd, connection, kEventRead)) {
                    RX_WARN("注册新连接失败 fd=%ld", static_cast<long>(fd));
                    connection->handleClose();
                }
            });

        if (!posted) {
            // 从 Reactor 已停止（正在关闭），直接丢弃该连接
            SocketUtil::closeSocket(fd);
            if (stats_ != nullptr) {
                stats_->closed.fetch_add(1, std::memory_order_relaxed);
            }
        }
    }
}

void Acceptor::handleError() {
    RX_ERROR("监听 socket 发生错误，准备关闭");
    handleClose();
}

void Acceptor::handleClose() {
    if (listenFd_ == kInvalidHandle) {
        return;
    }
    if (reactor_ != nullptr) {
        reactor_->removeHandler(listenFd_);
    }
    SocketUtil::closeSocket(listenFd_);
    listenFd_ = kInvalidHandle;
    RX_INFO("监听已关闭（端口 %u）", static_cast<unsigned>(localPort_));
}

}  // namespace rx
