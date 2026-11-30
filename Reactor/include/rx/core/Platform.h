// =============================================================================
//  Platform.h  —  跨平台线程原语封装
//
//  为什么不用 std::thread / std::mutex？
//    · Linux 下 g++ 完全支持，用起来最舒服；
//    · 但部分 Windows 工具链（例如 MinGW.org 的 win32 线程模型）并没有实现
//      <thread> / <mutex>，会导致同一份代码无法在 Windows 上编译验证。
//    为了让工程既能用 g++ -lpthread 在 Linux 上跑，也能在 Windows 上编译演示，
//    这里用一层极薄的封装统一两端差异：
//        POSIX   -> pthread_mutex_t / pthread_cond_t / pthread_create
//        Windows -> CRITICAL_SECTION / CONDITION_VARIABLE / CreateThread
//
//    这层封装只暴露 Mutex / ConditionVariable / Thread 三个类，
//    业务代码（Reactor、ThreadPool 等）对其余细节完全无感。
// =============================================================================
#pragma once

#include "rx/core/Config.h"

#include <cstdint>
#include <functional>
#include <string>

namespace rx {
namespace platform {

// 当前线程的唯一标识，用于判断"是否在 Reactor 的 IO 线程上"
std::uint64_t currentThreadId();

// 睡眠指定毫秒数
void sleepMs(int milliseconds);

// 让出当前线程的时间片
void yieldThread();

// ---------------------------------------------------------------------------
// 互斥量（不可重入，语义等价于 std::mutex）
// ---------------------------------------------------------------------------
class Mutex {
public:
    Mutex();
    ~Mutex();

    void lock();
    void unlock();

    Mutex(const Mutex&) = delete;
    Mutex& operator=(const Mutex&) = delete;

private:
    friend class ConditionVariable;
    struct Impl;
    Impl* impl_;
};

// RAII 加锁，语义等价于 std::lock_guard
class MutexLocker {
public:
    explicit MutexLocker(Mutex& mutex) : mutex_(mutex) { mutex_.lock(); }
    ~MutexLocker() { mutex_.unlock(); }

    MutexLocker(const MutexLocker&) = delete;
    MutexLocker& operator=(const MutexLocker&) = delete;

private:
    Mutex& mutex_;
};

// ---------------------------------------------------------------------------
// 条件变量（语义等价于 std::condition_variable）
// ---------------------------------------------------------------------------
class ConditionVariable {
public:
    ConditionVariable();
    ~ConditionVariable();

    // 等待通知。调用前必须已持有 mutex，wait 内部会原子地释放并重新获取它。
    void wait(Mutex& mutex);

    // 带超时的等待，返回 true 表示被唤醒，false 表示超时。
    bool timedWait(Mutex& mutex, int timeoutMs);

    void notifyOne();
    void notifyAll();

    ConditionVariable(const ConditionVariable&) = delete;
    ConditionVariable& operator=(const ConditionVariable&) = delete;

private:
    struct Impl;
    Impl* impl_;
};

// ---------------------------------------------------------------------------
// 线程（语义等价于 std::thread：start 之后必须 join）
// ---------------------------------------------------------------------------
class Thread {
public:
    Thread();
    explicit Thread(std::function<void()> fn);
    ~Thread();

    // 启动线程；若已在运行会先 join 旧线程。
    void start(std::function<void()> fn);

    // 等待线程结束（可重复调用）。
    void join();

    bool joinable() const;

    Thread(const Thread&) = delete;
    Thread& operator=(const Thread&) = delete;

private:
    struct Impl;
    Impl* impl_;
};

}  // namespace platform
}  // namespace rx
