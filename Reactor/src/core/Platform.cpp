// =============================================================================
//  Platform.cpp  —  跨平台线程原语实现
// =============================================================================
#include "rx/core/Platform.h"

#if defined(RX_PLATFORM_WINDOWS)
#  include <windows.h>
#else
#  include <pthread.h>
#  include <sched.h>
#  include <time.h>
#  include <unistd.h>
#endif

#include <utility>

namespace rx {
namespace platform {

// ---------------------------------------------------------------------------
// 基础工具
// ---------------------------------------------------------------------------
std::uint64_t currentThreadId() {
#if defined(RX_PLATFORM_WINDOWS)
    return static_cast<std::uint64_t>(::GetCurrentThreadId());
#else
    // pthread_t 在不同平台上可能是整数或指针，统一转成无符号整型
    return static_cast<std::uint64_t>(
        reinterpret_cast<std::uintptr_t>(::pthread_self()));
#endif
}

void sleepMs(int milliseconds) {
    if (milliseconds <= 0) {
        return;
    }
#if defined(RX_PLATFORM_WINDOWS)
    ::Sleep(static_cast<DWORD>(milliseconds));
#else
    struct timespec ts;
    ts.tv_sec = milliseconds / 1000;
    ts.tv_nsec = static_cast<long>(milliseconds % 1000) * 1000000L;
    while (::nanosleep(&ts, &ts) == -1) {
        // 被信号打断时继续睡剩余时间
    }
#endif
}

void yieldThread() {
#if defined(RX_PLATFORM_WINDOWS)
    ::SwitchToThread();
#else
    ::sched_yield();
#endif
}

// ===========================================================================
//  Windows 实现
// ===========================================================================
#if defined(RX_PLATFORM_WINDOWS)

struct Mutex::Impl {
    CRITICAL_SECTION cs;
};

Mutex::Mutex() : impl_(new Impl()) {
    ::InitializeCriticalSection(&impl_->cs);
}

Mutex::~Mutex() {
    ::DeleteCriticalSection(&impl_->cs);
    delete impl_;
}

void Mutex::lock() {
    ::EnterCriticalSection(&impl_->cs);
}

void Mutex::unlock() {
    ::LeaveCriticalSection(&impl_->cs);
}

struct ConditionVariable::Impl {
    CONDITION_VARIABLE cv;
};

ConditionVariable::ConditionVariable() : impl_(new Impl()) {
    ::InitializeConditionVariable(&impl_->cv);
}

ConditionVariable::~ConditionVariable() {
    delete impl_;
}

void ConditionVariable::wait(Mutex& mutex) {
    ::SleepConditionVariableCS(&impl_->cv, &mutex.impl_->cs, INFINITE);
}

bool ConditionVariable::timedWait(Mutex& mutex, int timeoutMs) {
    if (timeoutMs < 0) {
        wait(mutex);
        return true;
    }
    ::SleepConditionVariableCS(&impl_->cv, &mutex.impl_->cs,
                               static_cast<DWORD>(timeoutMs));
    return ::GetLastError() != ERROR_TIMEOUT;
}

void ConditionVariable::notifyOne() {
    ::WakeConditionVariable(&impl_->cv);
}

void ConditionVariable::notifyAll() {
    ::WakeAllConditionVariable(&impl_->cv);
}

// --- 线程 ---
namespace {

struct ThreadStartup {
    std::function<void()> fn;
};

DWORD WINAPI threadTrampoline(LPVOID param) {
    ThreadStartup* startup = static_cast<ThreadStartup*>(param);
    std::function<void()> fn = std::move(startup->fn);
    delete startup;
    if (fn) {
        fn();
    }
    return 0;
}

}  // namespace

struct Thread::Impl {
    HANDLE handle = nullptr;
    DWORD threadId = 0;
};

Thread::Thread() : impl_(new Impl()) {}

Thread::Thread(std::function<void()> fn) : impl_(new Impl()) {
    start(std::move(fn));
}

Thread::~Thread() {
    join();
    delete impl_;
}

void Thread::start(std::function<void()> fn) {
    join();
    ThreadStartup* startup = new ThreadStartup();
    startup->fn = std::move(fn);
    impl_->handle = ::CreateThread(nullptr, 0, &threadTrampoline, startup, 0,
                                   &impl_->threadId);
    if (impl_->handle == nullptr) {
        delete startup;
    }
}

void Thread::join() {
    if (impl_->handle != nullptr) {
        ::WaitForSingleObject(impl_->handle, INFINITE);
        ::CloseHandle(impl_->handle);
        impl_->handle = nullptr;
        impl_->threadId = 0;
    }
}

bool Thread::joinable() const {
    return impl_->handle != nullptr;
}

// ===========================================================================
//  POSIX 实现
// ===========================================================================
#else

struct Mutex::Impl {
    pthread_mutex_t mutex;
};

Mutex::Mutex() : impl_(new Impl()) {
    ::pthread_mutex_init(&impl_->mutex, nullptr);
}

Mutex::~Mutex() {
    ::pthread_mutex_destroy(&impl_->mutex);
    delete impl_;
}

void Mutex::lock() {
    ::pthread_mutex_lock(&impl_->mutex);
}

void Mutex::unlock() {
    ::pthread_mutex_unlock(&impl_->mutex);
}

struct ConditionVariable::Impl {
    pthread_cond_t cond;
};

ConditionVariable::ConditionVariable() : impl_(new Impl()) {
    ::pthread_cond_init(&impl_->cond, nullptr);
}

ConditionVariable::~ConditionVariable() {
    ::pthread_cond_destroy(&impl_->cond);
    delete impl_;
}

void ConditionVariable::wait(Mutex& mutex) {
    ::pthread_cond_wait(&impl_->cond, &mutex.impl_->mutex);
}

bool ConditionVariable::timedWait(Mutex& mutex, int timeoutMs) {
    if (timeoutMs < 0) {
        wait(mutex);
        return true;
    }
    struct timespec ts;
    ::clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += timeoutMs / 1000;
    ts.tv_nsec += static_cast<long>(timeoutMs % 1000) * 1000000L;
    if (ts.tv_nsec >= 1000000000L) {
        ts.tv_sec += 1;
        ts.tv_nsec -= 1000000000L;
    }
    return ::pthread_cond_timedwait(&impl_->cond, &mutex.impl_->mutex, &ts) == 0;
}

void ConditionVariable::notifyOne() {
    ::pthread_cond_signal(&impl_->cond);
}

void ConditionVariable::notifyAll() {
    ::pthread_cond_broadcast(&impl_->cond);
}

// --- 线程 ---
namespace {

void* threadTrampoline(void* param) {
    std::function<void()>* fn = static_cast<std::function<void()>*>(param);
    if (*fn) {
        (*fn)();
    }
    delete fn;
    return nullptr;
}

}  // namespace

struct Thread::Impl {
    pthread_t tid = 0;
    bool running = false;
};

Thread::Thread() : impl_(new Impl()) {}

Thread::Thread(std::function<void()> fn) : impl_(new Impl()) {
    start(std::move(fn));
}

Thread::~Thread() {
    join();
    delete impl_;
}

void Thread::start(std::function<void()> fn) {
    join();
    std::function<void()>* heapFn = new std::function<void()>(std::move(fn));
    if (::pthread_create(&impl_->tid, nullptr, &threadTrampoline, heapFn) != 0) {
        delete heapFn;
        impl_->running = false;
        return;
    }
    impl_->running = true;
}

void Thread::join() {
    if (impl_->running) {
        ::pthread_join(impl_->tid, nullptr);
        impl_->running = false;
        impl_->tid = 0;
    }
}

bool Thread::joinable() const {
    return impl_->running;
}

#endif  // RX_PLATFORM_WINDOWS

}  // namespace platform
}  // namespace rx
