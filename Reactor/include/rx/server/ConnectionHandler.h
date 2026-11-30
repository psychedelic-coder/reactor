// =============================================================================
//  ConnectionHandler.h  —  连接处理器（每个客户端连接一个）
//
//  职责：
//    · 非阻塞读取数据，写入应用层输入缓冲；
//    · 按 '\n' 切分完整报文（行协议），逐条交付业务处理；
//    · 业务处理可以在 IO 线程内联完成，也可以交给线程池；
//    · 发送时先写内核，写不完的部分留在输出缓冲，等 EPOLLOUT 续发。
//
//  线程安全：
//    本类所有方法都只在所属 Reactor 的 IO 线程上执行（线程池回调除外，
//    它只通过网络投递的结果回到 IO 线程），因此成员变量无需加锁。
// =============================================================================
#pragma once

#include "rx/net/Buffer.h"
#include "rx/core/Config.h"
#include "rx/reactor/EventHandler.h"
#include "rx/reactor/Reactor.h"
#include "rx/server/ServerStats.h"

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>

namespace rx {

class ThreadPool;

// 业务回调：输入一行请求，返回要回写给客户端的内容
using MessageCallback = std::function<std::string(const std::string&)>;

class ConnectionHandler : public EventHandler,
                          public std::enable_shared_from_this<ConnectionHandler> {
public:
    // 单次 recv 的缓冲区大小（栈上，随事件处理函数临时存在）
    static constexpr std::size_t kReadChunk = 16 * 1024;
    // 输入/输出缓冲上限，超限说明对端异常或消费过慢，直接断开保护内存
    static constexpr std::size_t kMaxInputBuffer = 16 * 1024 * 1024;
    static constexpr std::size_t kMaxOutputBuffer = 16 * 1024 * 1024;
    // 单行报文上限，防止恶意构造超长行
    static constexpr std::size_t kMaxLineLength = 1024 * 1024;

    ConnectionHandler(std::shared_ptr<Reactor> reactor, Handle fd,
                      const InetAddress& peer, ThreadPool* workerPool,
                      MessageCallback callback, ServerStats* stats,
                      bool tcpNoDelay, bool keepAlive);
    ~ConnectionHandler() override;

    Handle getHandle() const override { return fd_; }
    void handleRead() override;
    void handleWrite() override;
    void handleError() override;
    void handleClose() override;
    const char* typeName() const override { return "ConnectionHandler"; }

    // 把数据追加到输出缓冲并尽力发送（IO 线程调用）
    void send(std::string data);

    const std::string& peerText() const { return peerText_; }
    bool closed() const { return closed_; }

private:
    // 从输入缓冲中切出所有完整行并交付处理
    void processInput();
    // 业务线程池返回的应答：按序号归位后顺序写回
    void onBusinessReply(std::uint64_t sequence, std::string response);
    // 尽力把输出缓冲写进 socket
    void flushOutput();
    void enableWriteInterest();
    void disableWriteInterest();

    std::weak_ptr<Reactor> reactorWeak_;  // 用于线程池回调里安全地投递结果
    Reactor* reactor_;                    // 所属 IO 线程，生命周期由 TcpServer 保证
    Handle fd_;
    std::string peerText_;

    ThreadPool* workerPool_;
    MessageCallback callback_;
    ServerStats* stats_;

    Buffer input_;
    Buffer output_;

    // 业务线程池会并发处理同一连接的多条请求，完成顺序无法保证，
    // 这里用序号做一次重排，保证"应答顺序 == 请求顺序"
    std::uint64_t requestSequence_;
    std::uint64_t replySequence_;
    std::map<std::uint64_t, std::string> pendingReplies_;

    bool writeInterest_;
    bool closed_;
    std::uint64_t bytesRead_;
    std::uint64_t bytesWritten_;
};

}  // namespace rx
