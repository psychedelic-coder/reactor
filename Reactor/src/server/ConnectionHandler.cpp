// =============================================================================
//  ConnectionHandler.cpp
// =============================================================================
#include "rx/server/ConnectionHandler.h"

#include "rx/core/Logger.h"
#include "rx/net/SocketUtil.h"
#include "rx/server/ThreadPool.h"

#include <utility>

namespace rx {

ConnectionHandler::ConnectionHandler(std::shared_ptr<Reactor> reactor, Handle fd,
                                     const InetAddress& peer,
                                     ThreadPool* workerPool,
                                     MessageCallback callback,
                                     ServerStats* stats, bool tcpNoDelay,
                                     bool keepAlive)
    : reactorWeak_(reactor),
      reactor_(reactor.get()),
      fd_(fd),
      peerText_(SocketUtil::addressToString(peer)),
      workerPool_(workerPool),
      callback_(std::move(callback)),
      stats_(stats),
      requestSequence_(0),
      replySequence_(0),
      writeInterest_(false),
      closed_(false),
      bytesRead_(0),
      bytesWritten_(0) {
    if (tcpNoDelay) {
        SocketUtil::setTcpNoDelay(fd_, true);
    }
    if (keepAlive) {
        SocketUtil::setKeepAlive(fd_, true);
    }
    if (stats_ != nullptr) {
        stats_->active.fetch_add(1, std::memory_order_relaxed);
    }
    RX_DEBUG("[%s] 新连接 fd=%ld", peerText_.c_str(),
             static_cast<long>(fd_));
}

ConnectionHandler::~ConnectionHandler() {
    // 兜底：即使没有走 handleClose，也不能泄漏 fd
    if (fd_ != kInvalidHandle) {
        SocketUtil::closeSocket(fd_);
        fd_ = kInvalidHandle;
    }
}

// ---------------------------------------------------------------------------
// 可读：循环 recv 直到 EAGAIN，把数据攒进输入缓冲，再切分完整报文
// ---------------------------------------------------------------------------
void ConnectionHandler::handleRead() {
    if (closed_ || fd_ == kInvalidHandle) {
        return;
    }

    char buffer[kReadChunk];
    for (;;) {
        const int n = SocketUtil::recvData(fd_, buffer, static_cast<int>(sizeof(buffer)));
        if (n > 0) {
            input_.append(buffer, static_cast<std::size_t>(n));
            bytesRead_ += static_cast<std::uint64_t>(n);
            if (stats_ != nullptr) {
                stats_->bytesIn.fetch_add(static_cast<std::uint64_t>(n),
                                          std::memory_order_relaxed);
            }
            if (input_.readableBytes() > kMaxInputBuffer) {
                RX_WARN("[%s] 输入缓冲超过上限(%lu)，主动断开", peerText_.c_str(),
                        static_cast<unsigned long>(kMaxInputBuffer));
                handleClose();
                return;
            }
            // 非阻塞 socket：继续读，直到内核缓冲被掏空
            continue;
        }
        if (n == 0) {
            // 对端有序关闭（FIN）
            RX_DEBUG("[%s] 对端关闭连接", peerText_.c_str());
            handleClose();
            return;
        }

        const int error = SocketUtil::lastError();
        if (SocketUtil::wouldBlock(error)) {
            break;  // 数据读完了，这是正常退出点
        }
        if (SocketUtil::interrupted(error)) {
            continue;  // 被信号打断，重试
        }
        RX_DEBUG("[%s] recv 失败: %s", peerText_.c_str(),
                 SocketUtil::errorString(error).c_str());
        handleClose();
        return;
    }

    processInput();
}

// ---------------------------------------------------------------------------
// 报文切分：行协议（'\n' 结尾）
// ---------------------------------------------------------------------------
void ConnectionHandler::processInput() {
    while (!closed_) {
        const std::size_t pos = input_.find('\n');
        if (pos == Buffer::npos) {
            if (input_.readableBytes() > kMaxLineLength) {
                RX_WARN("[%s] 单行报文超过上限，断开", peerText_.c_str());
                handleClose();
            }
            return;
        }

        const std::size_t lineLength = pos + 1;
        if (lineLength > kMaxLineLength) {
            RX_WARN("[%s] 单行报文超过上限，断开", peerText_.c_str());
            handleClose();
            return;
        }

        std::string line = input_.retrieveAsString(lineLength);
        if (stats_ != nullptr) {
            stats_->messagesIn.fetch_add(1, std::memory_order_relaxed);
        }

        if (workerPool_ != nullptr && callback_) {
            // ---- 交给业务线程池：IO 线程只负责收发 ----
            std::weak_ptr<ConnectionHandler> weakSelf = shared_from_this();
            std::weak_ptr<Reactor> weakReactor = reactorWeak_;
            MessageCallback callback = callback_;
            const std::uint64_t sequence = requestSequence_++;
            const bool dispatched = workerPool_->submit(
                [weakSelf, weakReactor, callback, line = std::move(line),
                 sequence]() {
                    std::string response =
                        callback ? callback(line) : std::string(line);
                    // 结果必须回到该连接所属的 IO 线程再写，避免多线程写同一 socket
                    std::shared_ptr<Reactor> reactor = weakReactor.lock();
                    if (!reactor) {
                        return;
                    }
                    reactor->runInLoop(
                        [weakSelf, response = std::move(response), sequence]() {
                            if (std::shared_ptr<ConnectionHandler> self =
                                    weakSelf.lock()) {
                                if (!self->closed()) {
                                    self->onBusinessReply(sequence,
                                                          std::string(response));
                                }
                            }
                        });
                });
            if (!dispatched) {
                // 线程池队列已满：回压，直接断开，避免内存无限增长
                RX_WARN("[%s] 业务线程池繁忙，拒绝任务并断开连接",
                        peerText_.c_str());
                handleClose();
                return;
            }
        } else {
            // ---- 内联处理：无需线程池时直接在 IO 线程完成 ----
            send(callback_ ? callback_(line) : line);
        }
    }
}

// ---------------------------------------------------------------------------
// 业务线程池返回的应答：按序号归位，保证与请求同序
// ---------------------------------------------------------------------------
void ConnectionHandler::onBusinessReply(std::uint64_t sequence,
                                        std::string response) {
    if (closed_) {
        return;
    }
    if (pendingReplies_.size() > 100000) {
        RX_WARN("[%s] 乱序应答积压过多，主动断开", peerText_.c_str());
        handleClose();
        return;
    }

    pendingReplies_.emplace(sequence, std::move(response));

    // 只要"下一个该发的序号"在袋子里，就连续吐出，直到出现空洞
    for (;;) {
        auto it = pendingReplies_.find(replySequence_);
        if (it == pendingReplies_.end()) {
            break;
        }
        std::string ready = std::move(it->second);
        pendingReplies_.erase(it);
        ++replySequence_;
        send(std::move(ready));
        if (closed_) {
            return;
        }
    }
}

// ---------------------------------------------------------------------------
// 发送与 EPOLLOUT
// ---------------------------------------------------------------------------
void ConnectionHandler::send(std::string data) {
    if (closed_ || fd_ == kInvalidHandle || data.empty()) {
        return;
    }

    output_.append(data);
    if (stats_ != nullptr) {
        stats_->messagesOut.fetch_add(1, std::memory_order_relaxed);
    }
    if (output_.readableBytes() > kMaxOutputBuffer) {
        RX_WARN("[%s] 输出缓冲超过上限(%lu)，主动断开", peerText_.c_str(),
                static_cast<unsigned long>(kMaxOutputBuffer));
        handleClose();
        return;
    }

    flushOutput();
}

void ConnectionHandler::flushOutput() {
    if (closed_ || fd_ == kInvalidHandle) {
        return;
    }

    while (output_.readableBytes() > 0) {
        const int n = SocketUtil::sendData(
            fd_, output_.peek(), static_cast<int>(output_.readableBytes()));
        if (n > 0) {
            output_.retrieve(static_cast<std::size_t>(n));
            bytesWritten_ += static_cast<std::uint64_t>(n);
            if (stats_ != nullptr) {
                stats_->bytesOut.fetch_add(static_cast<std::uint64_t>(n),
                                           std::memory_order_relaxed);
            }
            continue;
        }
        if (n == 0) {
            break;
        }

        const int error = SocketUtil::lastError();
        if (SocketUtil::wouldBlock(error)) {
            // 内核发送缓冲满了：剩下的数据等可写事件再发
            enableWriteInterest();
            return;
        }
        if (SocketUtil::interrupted(error)) {
            continue;
        }
        RX_DEBUG("[%s] send 失败: %s", peerText_.c_str(),
                 SocketUtil::errorString(error).c_str());
        handleClose();
        return;
    }

    // 数据已经全部写出去，取消对可写事件的关注，避免空转
    disableWriteInterest();
}

void ConnectionHandler::enableWriteInterest() {
    if (writeInterest_ || closed_ || !reactor_) {
        return;
    }
    if (reactor_->modifyHandler(fd_, kEventRead | kEventWrite)) {
        writeInterest_ = true;
    }
}

void ConnectionHandler::disableWriteInterest() {
    if (!writeInterest_ || closed_ || !reactor_) {
        return;
    }
    if (reactor_->modifyHandler(fd_, kEventRead)) {
        writeInterest_ = false;
    }
}

void ConnectionHandler::handleWrite() {
    flushOutput();
}

// ---------------------------------------------------------------------------
// 错误与关闭
// ---------------------------------------------------------------------------
void ConnectionHandler::handleError() {
    if (closed_) {
        return;
    }
    RX_DEBUG("[%s] socket 发生错误，准备关闭", peerText_.c_str());
    handleClose();
}

void ConnectionHandler::handleClose() {
    if (closed_) {
        return;
    }
    closed_ = true;

    if (stats_ != nullptr) {
        stats_->closed.fetch_add(1, std::memory_order_relaxed);
        stats_->active.fetch_sub(1, std::memory_order_relaxed);
    }

    // 先撤销事件注册，再关闭 fd，顺序不能反
    if (reactor_) {
        reactor_->removeHandler(fd_);
    }
    if (fd_ != kInvalidHandle) {
        SocketUtil::closeSocket(fd_);
        fd_ = kInvalidHandle;
    }

    input_.retrieveAll();
    output_.retrieveAll();
    RX_DEBUG("[%s] 连接关闭（读 %lu 字节 / 写 %lu 字节）", peerText_.c_str(),
             static_cast<unsigned long>(bytesRead_),
             static_cast<unsigned long>(bytesWritten_));
}

}  // namespace rx
