// =============================================================================
//  test_foundation.cpp  —  地基组件单元测试
//
//  覆盖：Buffer / ThreadPool / 线程原语。
//  这些组件不碰网络，属于最容易单测的一层，应该最先写、最先跑通。
// =============================================================================
#include "tests/TestFramework.h"
#include "tests/TestUtil.h"

#include "rx/core/Logger.h"
#include "rx/core/Platform.h"
#include "rx/net/Buffer.h"
#include "rx/server/ThreadPool.h"

#include <atomic>
#include <string>

// ---------------------------------------------------------------------------
// Buffer
// ---------------------------------------------------------------------------
RX_TEST(buffer_basic_append_and_retrieve) {
    rx::Buffer buffer;
    RX_CHECK(buffer.empty());

    buffer.append("hello", 5);
    RX_CHECK_EQ(buffer.readableBytes(), std::size_t(5));
    RX_CHECK_EQ(std::string(buffer.peek(), 5), std::string("hello"));

    buffer.append(std::string(" world"));
    RX_CHECK_EQ(buffer.readableBytes(), std::size_t(11));

    buffer.retrieve(6);
    RX_CHECK_EQ(std::string(buffer.peek(), buffer.readableBytes()),
                std::string("world"));

    buffer.retrieveAll();
    RX_CHECK(buffer.empty());
    RX_CHECK_EQ(buffer.prependableBytes(), std::size_t(0));
}

RX_TEST(buffer_find_and_line_split) {
    rx::Buffer buffer;
    buffer.append("line1\nline2\npart", 16);

    const std::size_t first = buffer.find('\n');
    RX_CHECK_EQ(first, std::size_t(5));

    std::string line1 = buffer.retrieveAsString(first + 1);
    RX_CHECK_EQ(line1, std::string("line1\n"));

    const std::size_t second = buffer.find('\n');
    RX_CHECK_EQ(second, std::size_t(5));
    RX_CHECK_EQ(buffer.retrieveAsString(second + 1), std::string("line2\n"));

    // 剩余是不完整的半行
    RX_CHECK_EQ(buffer.readableBytes(), std::size_t(4));
    RX_CHECK_EQ(buffer.find('\n'), rx::Buffer::npos);
}

RX_TEST(buffer_compaction_when_prependable) {
    rx::Buffer buffer(16);
    buffer.append(std::string(10, 'a'));
    buffer.retrieve(4);           // 读掉 4 字节，前面留出 4 字节空洞
    RX_CHECK_EQ(buffer.prependableBytes(), std::size_t(4));
    RX_CHECK_EQ(buffer.readableBytes(), std::size_t(6));

    // 再追加 10 字节：剩余可写空间只有 6，必须把已读数据搬到头部（memmove）
    buffer.append(std::string(10, 'b'));
    RX_CHECK_EQ(buffer.prependableBytes(), std::size_t(0));
    RX_CHECK_EQ(buffer.readableBytes(), std::size_t(16));
    RX_CHECK_EQ(std::string(buffer.peek(), 6), std::string(6, 'a'));
    RX_CHECK_EQ(std::string(buffer.peek() + 6, 10), std::string(10, 'b'));
}

RX_TEST(buffer_grows_beyond_initial_capacity) {
    rx::Buffer buffer(8);
    const std::string big(5000, 'x');
    buffer.append(big);
    RX_CHECK_EQ(buffer.readableBytes(), std::size_t(5000));
    RX_CHECK_EQ(std::string(buffer.peek(), buffer.readableBytes()), big);
}

RX_TEST(buffer_retrieve_more_than_available) {
    rx::Buffer buffer;
    buffer.append("abc", 3);
    buffer.retrieve(100);  // 超过可读长度时应安全地清空
    RX_CHECK(buffer.empty());
}

// ---------------------------------------------------------------------------
// ThreadPool
// ---------------------------------------------------------------------------
RX_TEST(threadpool_runs_all_tasks) {
    rx::ThreadPool pool("ut-pool", 4);
    RX_CHECK(pool.start());

    std::atomic<int> counter(0);
    for (int i = 0; i < 500; ++i) {
        const bool ok = pool.submit([&counter]() {
            counter.fetch_add(1, std::memory_order_relaxed);
        });
        RX_CHECK(ok);
    }

    // 等所有任务执行完
    for (int i = 0; i < 2000 && counter.load() < 500; ++i) {
        rx::platform::sleepMs(1);
    }
    RX_CHECK_EQ(counter.load(), 500);
    pool.stop();
}

RX_TEST(threadpool_rejects_after_stop) {
    rx::ThreadPool pool("ut-pool", 1);
    RX_CHECK(pool.start());
    pool.stop();
    RX_CHECK(!pool.submit([]() {}));
}

RX_TEST(threadpool_rejects_when_queue_full) {
    // 队列上限 1，先用一个"卡住"的任务占满队列
    rx::ThreadPool pool("ut-pool", 1, 1);
    RX_CHECK(pool.start());

    rx::platform::Mutex mutex;
    rx::platform::ConditionVariable cond;
    bool release = false;

    RX_CHECK(pool.submit([&]() {
        rx::platform::MutexLocker locker(mutex);
        while (!release) {
            cond.wait(mutex);
        }
    }));

    // 等 worker 取走任务（此时"正在执行"占 1 个线程，队列空）
    rx::platform::sleepMs(20);

    // 再塞一个进队列，应成功
    const bool queued = pool.submit([]() {});
    RX_CHECK(queued);
    // 队列已满，再塞应被拒绝（回压）
    const bool rejected = pool.submit([]() {});
    RX_CHECK(!rejected);

    {
        rx::platform::MutexLocker locker(mutex);
        release = true;
    }
    cond.notifyAll();
    pool.stop();
}

// ---------------------------------------------------------------------------
// 线程原语
// ---------------------------------------------------------------------------
RX_TEST(mutex_and_condvar_handoff) {
    rx::platform::Mutex mutex;
    rx::platform::ConditionVariable cond;
    bool ready = false;
    int payload = 0;

    rx::platform::Thread producer;
    producer.start([&]() {
        rx::platform::MutexLocker locker(mutex);
        payload = 42;
        ready = true;
        cond.notifyAll();
    });

    {
        rx::platform::MutexLocker locker(mutex);
        int spins = 0;
        while (!ready && spins < 500) {
            cond.timedWait(mutex, 10);
            ++spins;
        }
        RX_CHECK(ready);
        RX_CHECK_EQ(payload, 42);
    }
    producer.join();
}

RX_TEST(thread_join_is_repeatable) {
    std::atomic<bool> ran(false);
    rx::platform::Thread thread;
    thread.start([&ran]() { ran.store(true); });
    thread.join();
    RX_CHECK(ran.load());
    thread.join();  // 重复 join 不应崩溃
    RX_CHECK(!thread.joinable());
}

// ---------------------------------------------------------------------------
// 日志：只验证开关行为，不校验输出
// ---------------------------------------------------------------------------
RX_TEST(logger_level_switch) {
    rx::Logger& logger = rx::Logger::instance();
    const rx::LogLevel original = logger.level();
    logger.setLevel(rx::LogLevel::kError);
    RX_CHECK(logger.level() == rx::LogLevel::kError);
    logger.setLevel(rx::LogLevel::kOff);
    RX_CHECK(logger.level() == rx::LogLevel::kOff);
    logger.setLevel(original);
}

// ---------------------------------------------------------------------------
// 入口
// ---------------------------------------------------------------------------
int main() {
    rx::SocketUtil::startup();
    // 关掉 INFO 噪音，失败信息仍然会打印
    rx::Logger::instance().setLevel(rx::LogLevel::kWarn);
    const int code = rxtest::runAll();
    rx::SocketUtil::cleanup();
    return code;
}
