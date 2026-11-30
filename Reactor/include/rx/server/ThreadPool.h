// =============================================================================
//  ThreadPool.h  —  业务线程池
//
//  在 Reactor 模型里的定位：
//    IO 线程只负责"收/发"，凡是耗时的业务处理（编解码、查库、复杂计算）
//    都丢给线程池，避免阻塞事件循环 —— 这就是作业里"加分项"要求的
//    "在 handleRead() 中只做数据读取，把数据交给线程池处理，处理完再写回"。
//
//  线程安全：
//    任务队列由 mutex + condition_variable 保护；
//    处理结果通过 Reactor::runInLoop 投递回 IO 线程写回 socket，
//    保证"同一个连接的所有读写只发生在它所属的那个 IO 线程"上。
// =============================================================================
#pragma once

#include "rx/core/Config.h"
#include "rx/core/Platform.h"

#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace rx {

class ThreadPool {
public:
    using Task = std::function<void()>;

    ThreadPool(std::string name, int threadCount,
               std::size_t maxPendingTasks = 100000);
    ~ThreadPool();

    // 创建并启动工作线程
    bool start();

    // 停止：通知所有线程退出并 join（未执行完的任务会被丢弃）
    void stop();

    // 提交任务；线程池已停止或队列已满时返回 false（调用方可据此做背压）
    bool submit(Task task);

    int threadCount() const { return threadCount_; }
    std::size_t pendingTasks() const;
    const std::string& name() const { return name_; }

    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

private:
    void workerLoop();

    std::string name_;
    int threadCount_;
    std::size_t maxPendingTasks_;

    std::vector<std::unique_ptr<platform::Thread>> threads_;
    std::deque<Task> tasks_;

    mutable platform::Mutex mutex_;
    platform::ConditionVariable cond_;
    bool running_;
};

}  // namespace rx
