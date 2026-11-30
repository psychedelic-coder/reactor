// =============================================================================
//  TcpServer.cpp
// =============================================================================
#include "rx/server/TcpServer.h"

#include "rx/core/Logger.h"
#include "rx/net/SocketUtil.h"

#include <cctype>
#include <cstdio>

namespace rx {

namespace {

// 演示用业务处理：原样回显，或转成大写
MessageCallback makeBusinessCallback(const ServerOptions& options) {
    if (options.upperCase) {
        return [](const std::string& request) {
            std::string response(request);
            for (char& ch : response) {
                const unsigned char uch = static_cast<unsigned char>(ch);
                if (uch < 128u) {
                    ch = static_cast<char>(std::toupper(uch));
                }
            }
            return response;
        };
    }
    return [](const std::string& request) { return request; };
}

}  // namespace

TcpServer::TcpServer(ServerOptions options)
    : options_(std::move(options)), started_(false) {}

TcpServer::~TcpServer() {
    shutdown();
}

bool TcpServer::start(std::string* error) {
    if (started_) {
        return true;
    }
    if (!SocketUtil::startup()) {
        if (error != nullptr) {
            *error = "网络库初始化失败";
        }
        return false;
    }

    if (options_.subReactorCount <= 0) {
        options_.subReactorCount = 1;
    }
    if (options_.maxEvents <= 0) {
        options_.maxEvents = 1024;
    }

    // ---- 1. 主 Reactor ----
    ReactorConfig config;
    config.demux = options_.demux;
    config.maxEvents = options_.maxEvents;
    config.timeoutMs = -1;  // 由唤醒通道负责唤醒，无需轮询超时

    mainReactor_.reset(new Reactor(0, "main"));
    if (!mainReactor_->init(config, error)) {
        mainReactor_.reset();
        return false;
    }

    // ---- 2. 从 Reactor 池 ----
    subReactors_.reset(new ReactorPool("sub", options_.subReactorCount, config));
    if (!subReactors_->init(error)) {
        subReactors_.reset();
        mainReactor_.reset();
        return false;
    }

    // ---- 3. 业务线程池（可选）----
    workerPool_.reset(
        new ThreadPool("worker", options_.workerThreads, options_.maxPendingTasks));
    if (options_.workerThreads > 0 && !workerPool_->start()) {
        if (error != nullptr) {
            *error = "业务线程池启动失败";
        }
        return false;
    }
    if (options_.workerThreads <= 0) {
        workerPool_.reset();  // 未启用线程池
    }

    // ---- 4. 监听并注册到主 Reactor ----
    AcceptorOptions acceptorOptions;
    acceptorOptions.tcpNoDelay = options_.tcpNoDelay;
    acceptorOptions.keepAlive = options_.keepAlive;

    acceptor_.reset(new Acceptor(mainReactor_.get(), subReactors_.get(),
                                 workerPool_.get(),
                                 makeBusinessCallback(options_), &stats_,
                                 acceptorOptions));
    if (!acceptor_->listen(options_.bindIp, options_.port, options_.backlog,
                           options_.reusePort, error)) {
        acceptor_.reset();
        if (workerPool_) {
            workerPool_->stop();
            workerPool_.reset();
        }
        subReactors_.reset();
        mainReactor_.reset();
        return false;
    }

    // 从 Reactor 线程在监听成功后再启动，避免"端口没起来线程先跑"的尴尬
    if (!subReactors_->start()) {
        if (error != nullptr) {
            *error = "从 Reactor 线程启动失败";
        }
        return false;
    }

    if (!mainReactor_->registerHandler(acceptor_->getHandle(), acceptor_,
                                       kEventRead)) {
        if (error != nullptr) {
            *error = "注册监听 socket 失败";
        }
        return false;
    }

    started_ = true;

    std::string workerDesc = "未启用（IO 线程内联处理）";
    if (options_.workerThreads > 0) {
        workerDesc = std::to_string(options_.workerThreads) + " 个线程";
    }

    RX_INFO("======================================================================");
    RX_INFO("主从 Reactor 服务器已启动");
    RX_INFO("  监听地址   : %s:%u", options_.bindIp.c_str(),
            static_cast<unsigned>(acceptor_->localPort()));
    RX_INFO("  事件分离器 : %s", mainReactor_->demuxName());
    RX_INFO("  主 Reactor : 1 个（main 线程，只负责 accept）");
    RX_INFO("  从 Reactor : %d 个（各 1 个 IO 线程，管理连接读写）",
            options_.subReactorCount);
    RX_INFO("  业务线程池 : %s", workerDesc.c_str());
    RX_INFO("======================================================================");
    return true;
}

void TcpServer::run() {
    if (!started_ || !mainReactor_) {
        RX_ERROR("服务器尚未启动，无法进入事件循环");
        return;
    }
    // 主 Reactor 在调用者线程（通常是 main）中跑事件循环
    mainReactor_->eventLoop();
}

void TcpServer::requestStop() {
    if (mainReactor_) {
        mainReactor_->requestStop();
    }
    if (subReactors_) {
        subReactors_->requestStopAll();
    }
}

void TcpServer::shutdown() {
    // 说明：shutdown 必须在主 Reactor 循环退出之后调用（或由主线程调用）
    if (acceptor_) {
        acceptor_->handleClose();
        acceptor_.reset();
    }
    if (subReactors_) {
        subReactors_->stop();
    }
    // 先停从 Reactor 再停线程池：池中任务投递结果时若 Reactor 已停，
    // runInLoop 会安全地返回 false，不会访问已销毁对象
    if (workerPool_) {
        workerPool_->stop();
        workerPool_.reset();
    }
    started_ = false;
}

std::uint16_t TcpServer::listenPort() const {
    return acceptor_ ? acceptor_->localPort() : 0;
}

std::string TcpServer::statsSummary() const {
    char buffer[512];
    std::snprintf(buffer, sizeof(buffer),
                  "接受连接 %lu / 关闭 %lu / 当前活跃 %lu | "
                  "消息 IN %lu OUT %lu | 字节 IN %lu OUT %lu",
                  static_cast<unsigned long>(
                      stats_.accepted.load(std::memory_order_relaxed)),
                  static_cast<unsigned long>(
                      stats_.closed.load(std::memory_order_relaxed)),
                  static_cast<unsigned long>(
                      stats_.active.load(std::memory_order_relaxed)),
                  static_cast<unsigned long>(
                      stats_.messagesIn.load(std::memory_order_relaxed)),
                  static_cast<unsigned long>(
                      stats_.messagesOut.load(std::memory_order_relaxed)),
                  static_cast<unsigned long>(
                      stats_.bytesIn.load(std::memory_order_relaxed)),
                  static_cast<unsigned long>(
                      stats_.bytesOut.load(std::memory_order_relaxed)));
    return std::string(buffer);
}

}  // namespace rx
