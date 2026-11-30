// =============================================================================
//  Reactor.h  —  反应器（事件循环 + 事件分发）
//
//  一个 Reactor 实例 = 一个 IO 线程 + 一个事件分离器 + 一张 fd->Handler 表。
//  这正是 "one loop per thread" 的经典实现，也是主从 Reactor 的构件：
//
//        主 Reactor（main 线程）          从 Reactor x N（各自一个线程）
//        ┌──────────────────┐            ┌──────────────┐
//        │ listen fd        │  accept    │ 连接 fd ...  │
//        │ Acceptor         │ ─────────► │ Handler 表   │
//        │ 轮询选择从 Reactor│  投递任务   │ epoll/select │
//        └──────────────────┘            └──────────────┘
//
//  线程安全约定：
//    · registerHandler / modifyHandler / removeHandler / eventLoop
//      必须在 IO 线程内调用（从其他线程调用会被自动转成任务投递）；
//    · runInLoop / stop / requestStop 可以在任意线程调用。
// =============================================================================
#pragma once

#include "rx/core/Config.h"
#include "rx/demux/Demultiplexer.h"
#include "rx/reactor/EventHandler.h"
#include "rx/core/Platform.h"
#include "rx/net/WakeupPipe.h"

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

namespace rx {

// Reactor 的构造参数
struct ReactorConfig {
    DemuxKind demux = DemuxKind::kAuto;  // 事件分离器类型
    int maxEvents = 1024;                // 一轮最多取多少个就绪事件
    int timeoutMs = -1;                  // epoll_wait/select 超时，<0 表示永久阻塞
};

class Reactor {
public:
    using HandlerPtr = std::shared_ptr<EventHandler>;
    using Task = std::function<void()>;

    Reactor(int id, std::string name);
    ~Reactor();

    // 创建事件分离器与唤醒管道
    bool init(const ReactorConfig& config, std::string* error);

    // --- 事件注册（Reactor 的核心接口）---
    bool registerHandler(Handle fd, HandlerPtr handler, EventMask events);
    bool removeHandler(Handle fd);
    bool modifyHandler(Handle fd, EventMask events);

    // --- 事件循环：阻塞直到 stop() ---
    void eventLoop();

    // 请求停止：仅设置标志 + 唤醒，可安全地在信号处理函数里调用
    void requestStop();

    // 请求停止：投递到 IO 线程执行（任意线程可调）
    void stop();

    // 向 IO 线程投递任务；Reactor 已停止时返回 false
    bool runInLoop(Task task);

    // 当前线程是否是本 Reactor 的 IO 线程
    bool isInLoopThread() const;

    int id() const { return id_; }
    const std::string& name() const { return name_; }
    const char* demuxName() const;
    bool stopped() const { return quit_.load(std::memory_order_acquire); }
    std::size_t handlerCount() const { return handlers_.size(); }
    std::uint64_t dispatchedEvents() const {
        return dispatched_.load(std::memory_order_relaxed);
    }

private:
    void dispatchEvent(const ReadyEvent& event);
    void runPendingTasks();
    void closeAllHandlers();
    void wakeup();
    void drainWakeup();

    int id_;
    std::string name_;
    ReactorConfig config_;

    std::unique_ptr<Demultiplexer> demux_;
    WakeupPipe wakeup_;

    // 就绪事件缓冲区：init 时分配，循环中复用
    std::vector<ReadyEvent> readyEvents_;

    // fd -> Handler，只在 IO 线程内访问，因此不需要加锁
    std::unordered_map<Handle, HandlerPtr> handlers_;

    // 跨线程任务队列
    platform::Mutex pendingMutex_;
    std::vector<Task> pendingTasks_;

    std::atomic<bool> quit_;
    std::atomic<std::uint64_t> loopThreadId_;
    std::atomic<std::uint64_t> dispatched_;

    Reactor(const Reactor&) = delete;
    Reactor& operator=(const Reactor&) = delete;
};

}  // namespace rx
