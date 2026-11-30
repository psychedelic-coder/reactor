// =============================================================================
//  ThreadPool.cpp
// =============================================================================
#include "rx/server/ThreadPool.h"

#include "rx/core/Logger.h"

#include <utility>

namespace rx {

ThreadPool::ThreadPool(std::string name, int threadCount,
                       std::size_t maxPendingTasks)
    : name_(std::move(name)),
      threadCount_(threadCount > 0 ? threadCount : 0),
      maxPendingTasks_(maxPendingTasks),
      running_(false) {}

ThreadPool::~ThreadPool() {
    stop();
}

bool ThreadPool::start() {
    if (threadCount_ <= 0) {
        return true;  // 0 表示不启用线程池
    }
    if (running_) {
        return true;
    }
    running_ = true;
    threads_.reserve(static_cast<std::size_t>(threadCount_));
    for (int i = 0; i < threadCount_; ++i) {
        std::unique_ptr<platform::Thread> thread(new platform::Thread());
        thread->start([this]() { workerLoop(); });
        threads_.push_back(std::move(thread));
    }
    RX_INFO("[%s] 业务线程池启动，工作线程数=%d", name_.c_str(), threadCount_);
    return true;
}

void ThreadPool::stop() {
    {
        platform::MutexLocker locker(mutex_);
        if (!running_ && threads_.empty()) {
            return;
        }
        running_ = false;
    }
    cond_.notifyAll();
    for (auto& thread : threads_) {
        thread->join();
    }
    threads_.clear();

    std::size_t dropped = 0;
    {
        platform::MutexLocker locker(mutex_);
        dropped = tasks_.size();
        tasks_.clear();
    }
    if (dropped > 0) {
        RX_WARN("[%s] 线程池关闭，丢弃未执行任务 %lu 个", name_.c_str(), static_cast<unsigned long>(dropped));
    }
}

bool ThreadPool::submit(Task task) {
    if (!task) {
        return false;
    }
    {
        platform::MutexLocker locker(mutex_);
        if (!running_) {
            return false;
        }
        if (maxPendingTasks_ > 0 && tasks_.size() >= maxPendingTasks_) {
            return false;  // 队列已满，交给上层做背压
        }
        tasks_.push_back(std::move(task));
    }
    cond_.notifyOne();
    return true;
}

std::size_t ThreadPool::pendingTasks() const {
    platform::MutexLocker locker(mutex_);
    return tasks_.size();
}

void ThreadPool::workerLoop() {
    for (;;) {
        Task task;
        {
            platform::MutexLocker locker(mutex_);
            while (running_ && tasks_.empty()) {
                cond_.wait(mutex_);
            }
            if (tasks_.empty()) {
                // 已停止且没有剩余任务
                return;
            }
            task = std::move(tasks_.front());
            tasks_.pop_front();
        }
        if (task) {
            task();
        }
    }
}

}  // namespace rx
