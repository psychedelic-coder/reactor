// =============================================================================
//  Reactor.cpp  —  事件循环与事件分发
// =============================================================================
#include "rx/reactor/Reactor.h"

#include "rx/core/Logger.h"

#include <utility>

namespace rx {

Reactor::Reactor(int id, std::string name)
    : id_(id),
      name_(std::move(name)),
      quit_(false),
      loopThreadId_(0),
      dispatched_(0) {}

Reactor::~Reactor() {
    // 析构时若还有残留 Handler，一并关闭，避免 fd 泄漏
    quit_.store(true, std::memory_order_release);
    closeAllHandlers();
    // demux_ / wakeup_ 由成员析构函数负责释放
}

bool Reactor::init(const ReactorConfig& config, std::string* error) {
    if (demux_) {
        if (error != nullptr) {
            *error = "Reactor 已经初始化过";
        }
        return false;
    }

    config_ = config;
    if (config_.maxEvents <= 0) {
        config_.maxEvents = 1024;
    }

    demux_ = createDemultiplexer(config_.demux, error);
    if (!demux_) {
        return false;
    }
    if (!demux_->init(error)) {
        demux_.reset();
        return false;
    }

    // 唤醒通道是事件循环能"被外部叫醒"的前提
    if (!wakeup_.init(error)) {
        demux_.reset();
        return false;
    }
    if (!demux_->addEvent(wakeup_.readHandle(), kEventRead)) {
        if (error != nullptr) {
            *error = "注册唤醒通道失败";
        }
        demux_.reset();
        return false;
    }

    readyEvents_.resize(static_cast<std::size_t>(config_.maxEvents));

    // 允许"先 init 再注册 handler，最后才进 eventLoop"的用法：
    // 初始化阶段把当前线程视为 IO 线程
    loopThreadId_.store(platform::currentThreadId());
    return true;
}

const char* Reactor::demuxName() const {
    return demux_ ? demux_->name() : "none";
}

bool Reactor::isInLoopThread() const {
    return loopThreadId_.load(std::memory_order_acquire) ==
           platform::currentThreadId();
}

// ---------------------------------------------------------------------------
// 事件注册
//
// 跨线程调用时不会直接操作 handlers_（那是 IO 线程的数据），
// 而是把操作封装成任务投递过去，从根本上避免数据竞争。
// ---------------------------------------------------------------------------
bool Reactor::registerHandler(Handle fd, HandlerPtr handler, EventMask events) {
    if (fd == kInvalidHandle || !handler) {
        return false;
    }
    if (quit_.load(std::memory_order_acquire)) {
        return false;
    }

    if (!isInLoopThread()) {
        return runInLoop([this, fd, handler, events]() {
            if (quit_.load(std::memory_order_acquire)) {
                return;
            }
            if (handlers_.find(fd) != handlers_.end()) {
                RX_WARN("[%s] fd=%ld 已经注册过，忽略本次注册", name_.c_str(),
                        static_cast<long>(fd));
                return;
            }
            if (!demux_->addEvent(fd, events)) {
                // 注册失败也要把 fd 关掉，否则句柄泄漏
                handler->handleClose();
                return;
            }
            handlers_.emplace(fd, handler);
            RX_DEBUG("[%s] 注册 fd=%ld events=0x%x，当前连接数=%lu",
                     name_.c_str(), static_cast<long>(fd),
                     static_cast<unsigned>(events),
                     static_cast<unsigned long>(handlers_.size()));
        });
    }

    if (handlers_.find(fd) != handlers_.end()) {
        RX_WARN("[%s] fd=%ld 已经注册过，忽略本次注册", name_.c_str(),
                static_cast<long>(fd));
        return false;
    }
    if (!demux_->addEvent(fd, events)) {
        return false;
    }
    handlers_.emplace(fd, handler);
    RX_DEBUG("[%s] 注册 fd=%ld events=0x%x，当前连接数=%lu", name_.c_str(),
             static_cast<long>(fd), static_cast<unsigned>(events),
             static_cast<unsigned long>(handlers_.size()));
    return true;
}

bool Reactor::removeHandler(Handle fd) {
    if (fd == kInvalidHandle) {
        return false;
    }
    if (!isInLoopThread()) {
        return runInLoop([this, fd]() { removeHandler(fd); });
    }

    auto it = handlers_.find(fd);
    if (it == handlers_.end()) {
        return false;
    }
    // 先摘掉内核事件，再删除 Handler 引用（此时 Handler 可能被销毁）
    demux_->removeEvent(fd);
    handlers_.erase(it);
    RX_DEBUG("[%s] 注销 fd=%ld，当前连接数=%lu", name_.c_str(),
             static_cast<long>(fd),
             static_cast<unsigned long>(handlers_.size()));
    return true;
}

bool Reactor::modifyHandler(Handle fd, EventMask events) {
    if (fd == kInvalidHandle) {
        return false;
    }
    if (!isInLoopThread()) {
        return runInLoop(
            [this, fd, events]() { modifyHandler(fd, events); });
    }
    if (handlers_.find(fd) == handlers_.end()) {
        return false;
    }
    return demux_->modifyEvent(fd, events);
}

// ---------------------------------------------------------------------------
// 事件循环
// ---------------------------------------------------------------------------
void Reactor::eventLoop() {
    if (!demux_) {
        RX_ERROR("[%s] Reactor 未初始化，事件循环无法启动", name_.c_str());
        return;
    }

    loopThreadId_.store(platform::currentThreadId(), std::memory_order_release);
    RX_INFO("[%s] 事件循环启动 (id=%d, demux=%s, maxEvents=%d)", name_.c_str(),
            id_, demux_->name(), config_.maxEvents);

    // 进入循环前先执行一遍启动阶段投递的任务（例如注册 Acceptor）
    runPendingTasks();

    while (!quit_.load(std::memory_order_acquire)) {
        const int readyCount = demux_->waitEvents(
            readyEvents_.data(), static_cast<int>(readyEvents_.size()),
            config_.timeoutMs);

        if (readyCount < 0) {
            if (SocketUtil::interrupted(SocketUtil::lastError())) {
                continue;
            }
            RX_ERROR("[%s] waitEvents 失败: %s", name_.c_str(),
                     SocketUtil::errorString(SocketUtil::lastError()).c_str());
            break;
        }

        for (int i = 0; i < readyCount; ++i) {
            dispatchEvent(readyEvents_[static_cast<std::size_t>(i)]);
            dispatched_.fetch_add(1, std::memory_order_relaxed);
            if (quit_.load(std::memory_order_acquire)) {
                break;
            }
        }

        // 每轮事件处理完后统一执行积压的跨线程任务
        runPendingTasks();
    }

    closeAllHandlers();
    RX_INFO("[%s] 事件循环退出 (id=%d)", name_.c_str(), id_);
}

void Reactor::dispatchEvent(const ReadyEvent& event) {
    const Handle fd = event.fd;

    // 唤醒通道不是业务连接，只做排空
    if (fd == wakeup_.readHandle()) {
        drainWakeup();
        return;
    }

    auto it = handlers_.find(fd);
    if (it == handlers_.end()) {
        return;
    }

    // 拷贝一份 shared_ptr：即使回调里把 Handler 从表中移除，
    // 当前对象也不会在成员函数执行到一半时被析构
    HandlerPtr handler = it->second;

    if ((event.events & kEventError) != 0u) {
        handler->handleError();
        if (handlers_.find(fd) == handlers_.end()) {
            return;
        }
    }

    if ((event.events & kEventRead) != 0u) {
        handler->handleRead();
        if (handlers_.find(fd) == handlers_.end()) {
            return;
        }
    }

    if ((event.events & kEventWrite) != 0u) {
        handler->handleWrite();
    }
}

void Reactor::runPendingTasks() {
    std::vector<Task> tasks;
    {
        platform::MutexLocker locker(pendingMutex_);
        if (pendingTasks_.empty()) {
            return;
        }
        tasks.swap(pendingTasks_);
    }
    for (auto& task : tasks) {
        if (task) {
            task();
        }
    }
}

void Reactor::closeAllHandlers() {
    if (handlers_.empty()) {
        return;
    }
    // 先把表整体换出来，避免 handleClose 里调用 removeHandler 破坏迭代器
    std::unordered_map<Handle, HandlerPtr> victims;
    victims.swap(handlers_);
    for (auto& item : victims) {
        if (item.second) {
            item.second->handleClose();
        }
    }
}

// ---------------------------------------------------------------------------
// 停止与唤醒
// ---------------------------------------------------------------------------
void Reactor::requestStop() {
    // 只做 atomic 写 + 唤醒，不取任何锁，可安全用于信号处理函数
    quit_.store(true, std::memory_order_release);
    wakeup_.notify();
}

void Reactor::stop() {
    runInLoop([this]() { quit_.store(true, std::memory_order_release); });
}

void Reactor::wakeup() {
    wakeup_.notify();
}

void Reactor::drainWakeup() {
    wakeup_.drain();
}

bool Reactor::runInLoop(Task task) {
    if (!task) {
        return false;
    }
    if (quit_.load(std::memory_order_acquire)) {
        return false;
    }

    {
        platform::MutexLocker locker(pendingMutex_);
        pendingTasks_.push_back(std::move(task));
    }

    // 若本来就在 IO 线程上，本轮事件处理结束后自然会执行到 runPendingTasks，
    // 无需额外的系统调用；否则必须唤醒阻塞中的分离器
    if (!isInLoopThread()) {
        wakeup_.notify();
    }
    return true;
}

}  // namespace rx
