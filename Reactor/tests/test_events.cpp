// =============================================================================
//  test_events.cpp  —  事件层单元测试（事件分离器 + Reactor）
//
//  这一层是全项目最该先测的：它决定了"事件能不能被正确收集和分发"。
//  测试手法：用一对回环 TCP socket 当"网线"，一端交给被测代码，
//  另一端由测试代码写入/读取，完全不需要真实网络和外部进程。
// =============================================================================
#include "tests/TestFramework.h"
#include "tests/TestUtil.h"

#include "rx/core/Logger.h"
#include "rx/core/Platform.h"
#include "rx/demux/SelectDemultiplexer.h"
#include "rx/net/SocketUtil.h"
#include "rx/reactor/EventHandler.h"
#include "rx/reactor/Reactor.h"

#if RX_HAVE_EPOLL
#  include "rx/demux/EpollDemultiplexer.h"
#endif

#include <atomic>
#include <chrono>
#include <memory>
#include <cstring>
#include <string>

namespace {

// 轮询等待条件成立（测试里用 2ms 粒度足够，且不依赖时钟抽象）
template <typename Predicate>
bool waitUntil(Predicate predicate, int timeoutMs) {
    for (int elapsed = 0; elapsed < timeoutMs; elapsed += 2) {
        if (predicate()) {
            return true;
        }
        rx::platform::sleepMs(2);
    }
    return predicate();
}

long long nowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

// ---------------------------------------------------------------------------
// 事件分离器的通用契约测试
//
// 用模板把同一套断言同时跑在 select / epoll 两个实现上，
// 这样"接口抽象是否站得住"就有了可执行的证据。
// ---------------------------------------------------------------------------
template <typename DemuxT>
void runDemultiplexerSuite() {
    DemuxT demux;
    std::string error;
    RX_CHECK(demux.init(&error));

    rx::Handle client = rx::kInvalidHandle;
    rx::Handle server = rx::kInvalidHandle;
    RX_CHECK(rxtest::makeConnectedPair(&client, &server));
    rxtest::setRecvTimeout(client, 1000);

    // 1) 没有事件时应当超时返回 0
    {
        const long long begin = nowMs();
        rx::ReadyEvent events[4];
        RX_CHECK_EQ(demux.waitEvents(events, 4, 120), 0);
        RX_CHECK(nowMs() - begin >= 100);
    }

    // 2) 注册可读，对端写入后应上报可读
    RX_CHECK(demux.addEvent(server, rx::kEventRead));
    RX_CHECK(rxtest::writeAll(client, "hi", 2));
    {
        rx::ReadyEvent events[4];
        const int count = demux.waitEvents(events, 4, 1000);
        RX_CHECK_EQ(count, 1);
        if (count == 1) {
            RX_CHECK(events[0].fd == server);
            RX_CHECK((events[0].events & rx::kEventRead) != 0u);
        }
        // 读掉数据，避免水平触发下反复上报
        char buffer[8];
        RX_CHECK_EQ(rx::SocketUtil::recvData(server, buffer, sizeof(buffer)), 2);
    }

    // 3) 改成只关注可写：socket 空闲时立刻可写
    RX_CHECK(demux.modifyEvent(server, rx::kEventWrite));
    {
        rx::ReadyEvent events[4];
        const int count = demux.waitEvents(events, 4, 1000);
        RX_CHECK_EQ(count, 1);
        if (count == 1) {
            RX_CHECK((events[0].events & rx::kEventWrite) != 0u);
        }
    }

    // 4) 移除之后不应再上报任何事件
    RX_CHECK(demux.removeEvent(server));
    RX_CHECK(rxtest::writeAll(client, "noise", 5));
    {
        rx::ReadyEvent events[4];
        RX_CHECK_EQ(demux.waitEvents(events, 4, 150), 0);
    }

    rx::SocketUtil::closeSocket(client);
    rx::SocketUtil::closeSocket(server);
}

// ---------------------------------------------------------------------------
// 测试用 Handler：统计回调次数，可配置"读完后自我注销"
// ---------------------------------------------------------------------------
class CountingHandler : public rx::EventHandler {
public:
    CountingHandler(rx::Handle fd, rx::Reactor* reactor, bool removeOnRead)
        : fd_(fd), reactor_(reactor), removeOnRead_(removeOnRead) {}

    rx::Handle getHandle() const override { return fd_; }

    void handleRead() override {
        char buffer[512];
        for (;;) {
            const int n = rx::SocketUtil::recvData(fd_, buffer, sizeof(buffer));
            if (n <= 0) {
                break;
            }
        }
        reads_.fetch_add(1);
        if (removeOnRead_ && reactor_ != nullptr) {
            reactor_->removeHandler(fd_);
        }
    }

    void handleWrite() override { writes_.fetch_add(1); }
    void handleError() override { errors_.fetch_add(1); }
    void handleClose() override { closes_.fetch_add(1); }

    int reads() const { return reads_.load(); }
    int closes() const { return closes_.load(); }
    void setThreadId(std::uint64_t id) { threadId_ = id; }
    std::uint64_t threadId() const { return threadId_.load(); }

private:
    rx::Handle fd_;
    rx::Reactor* reactor_;
    bool removeOnRead_;
    std::atomic<int> reads_{0};
    std::atomic<int> writes_{0};
    std::atomic<int> errors_{0};
    std::atomic<int> closes_{0};
    std::atomic<std::uint64_t> threadId_{0};
};

rx::ReactorConfig testConfig() {
    rx::ReactorConfig config;
    config.demux = rx::DemuxKind::kSelect;
    config.maxEvents = 64;
    config.timeoutMs = -1;
    return config;
}

}  // namespace

// ---------------------------------------------------------------------------
// 事件分离器
// ---------------------------------------------------------------------------
RX_TEST(select_demultiplexer_contract) {
    runDemultiplexerSuite<rx::SelectDemultiplexer>();
}

#if RX_HAVE_EPOLL
RX_TEST(epoll_demultiplexer_contract) {
    runDemultiplexerSuite<rx::EpollDemultiplexer>();
}
#endif

// ---------------------------------------------------------------------------
// Reactor
// ---------------------------------------------------------------------------
RX_TEST(reactor_dispatches_read_event) {
    rx::Handle client = rx::kInvalidHandle;
    rx::Handle server = rx::kInvalidHandle;
    RX_CHECK(rxtest::makeConnectedPair(&client, &server));
    rxtest::setRecvTimeout(client, 1000);

    std::shared_ptr<rx::Reactor> reactor =
        std::make_shared<rx::Reactor>(1, "ut-reactor");
    std::string error;
    RX_CHECK(reactor->init(testConfig(), &error));

    auto handler = std::make_shared<CountingHandler>(server, reactor.get(), false);
    RX_CHECK(reactor->registerHandler(server, handler, rx::kEventRead));
    RX_CHECK_EQ(reactor->handlerCount(), std::size_t(1));

    rx::platform::Thread loopThread;
    loopThread.start([reactor]() { reactor->eventLoop(); });

    RX_CHECK(rxtest::writeAll(client, "ping", 4));
    RX_CHECK(waitUntil([&handler]() { return handler->reads() >= 1; }, 2000));
    RX_CHECK_EQ(handler->reads(), 1);

    reactor->stop();
    loopThread.join();
    rx::SocketUtil::closeSocket(client);
    rx::SocketUtil::closeSocket(server);
}

RX_TEST(reactor_run_in_loop_executes_on_io_thread) {
    rx::Handle client = rx::kInvalidHandle;
    rx::Handle server = rx::kInvalidHandle;
    RX_CHECK(rxtest::makeConnectedPair(&client, &server));

    std::shared_ptr<rx::Reactor> reactor =
        std::make_shared<rx::Reactor>(2, "ut-reactor");
    std::string error;
    RX_CHECK(reactor->init(testConfig(), &error));

    auto handler = std::make_shared<CountingHandler>(server, reactor.get(), false);
    RX_CHECK(reactor->registerHandler(server, handler, rx::kEventRead));

    std::atomic<std::uint64_t> taskThreadId{0};
    std::atomic<int> taskRuns{0};
    const std::uint64_t mainThreadId = rx::platform::currentThreadId();

    rx::platform::Thread loopThread;
    loopThread.start([reactor]() { reactor->eventLoop(); });

    // 从测试线程投递任务，应当在 IO 线程执行
    RX_CHECK(reactor->runInLoop([&]() {
        taskThreadId.store(rx::platform::currentThreadId());
        taskRuns.fetch_add(1);
    }));
    RX_CHECK(waitUntil([&taskRuns]() { return taskRuns.load() >= 1; }, 2000));
    RX_CHECK(taskThreadId.load() != 0);
    RX_CHECK(taskThreadId.load() != mainThreadId);

    reactor->stop();
    loopThread.join();
    rx::SocketUtil::closeSocket(client);
    rx::SocketUtil::closeSocket(server);
}

RX_TEST(reactor_runs_tasks_posted_before_loop_starts) {
    std::shared_ptr<rx::Reactor> reactor =
        std::make_shared<rx::Reactor>(3, "ut-reactor");
    std::string error;
    RX_CHECK(reactor->init(testConfig(), &error));

    std::atomic<int> runs{0};
    RX_CHECK(reactor->runInLoop([&runs]() { runs.fetch_add(1); }));

    rx::platform::Thread loopThread;
    loopThread.start([reactor]() { reactor->eventLoop(); });

    RX_CHECK(waitUntil([&runs]() { return runs.load() >= 1; }, 2000));

    reactor->stop();
    loopThread.join();
}

RX_TEST(reactor_handler_can_remove_itself_during_dispatch) {
    rx::Handle client = rx::kInvalidHandle;
    rx::Handle server = rx::kInvalidHandle;
    RX_CHECK(rxtest::makeConnectedPair(&client, &server));
    rxtest::setRecvTimeout(client, 1000);

    std::shared_ptr<rx::Reactor> reactor =
        std::make_shared<rx::Reactor>(4, "ut-reactor");
    std::string error;
    RX_CHECK(reactor->init(testConfig(), &error));

    // removeOnRead = true：回调里把自己注销掉
    auto handler = std::make_shared<CountingHandler>(server, reactor.get(), true);
    RX_CHECK(reactor->registerHandler(server, handler, rx::kEventRead));

    rx::platform::Thread loopThread;
    loopThread.start([reactor]() { reactor->eventLoop(); });

    RX_CHECK(rxtest::writeAll(client, "first", 5));
    RX_CHECK(waitUntil([&handler]() { return handler->reads() >= 1; }, 2000));

    // 注销后 fd 已从分离器移除，再写数据不应再触发回调
    RX_CHECK(rxtest::writeAll(client, "second", 6));
    rx::platform::sleepMs(120);
    RX_CHECK_EQ(handler->reads(), 1);

    // Reactor 内部表里也不应再有该 fd
    std::atomic<std::size_t> count{1};
    reactor->runInLoop([&]() { count.store(reactor->handlerCount()); });
    RX_CHECK(waitUntil([&count]() { return count.load() == 0; }, 1000));

    reactor->stop();
    loopThread.join();
    rx::SocketUtil::closeSocket(client);
    rx::SocketUtil::closeSocket(server);
}

RX_TEST(reactor_rejects_registration_after_stop) {
    std::shared_ptr<rx::Reactor> reactor =
        std::make_shared<rx::Reactor>(5, "ut-reactor");
    std::string error;
    RX_CHECK(reactor->init(testConfig(), &error));

    rx::platform::Thread loopThread;
    loopThread.start([reactor]() { reactor->eventLoop(); });

    reactor->stop();
    loopThread.join();
    RX_CHECK(reactor->stopped());

    rx::Handle client = rx::kInvalidHandle;
    rx::Handle server = rx::kInvalidHandle;
    RX_CHECK(rxtest::makeConnectedPair(&client, &server));
    auto handler = std::make_shared<CountingHandler>(server, reactor.get(), false);
    RX_CHECK(!reactor->registerHandler(server, handler, rx::kEventRead));

    rx::SocketUtil::closeSocket(client);
    rx::SocketUtil::closeSocket(server);
}

RX_TEST(reactor_request_stop_from_signal_context) {
    // requestStop 只做 atomic + 写唤醒 fd，设计上可以在信号处理函数里调用，
    // 这里用"另一个线程"模拟同样的调用约束
    std::shared_ptr<rx::Reactor> reactor =
        std::make_shared<rx::Reactor>(6, "ut-reactor");
    std::string error;
    RX_CHECK(reactor->init(testConfig(), &error));

    std::atomic<bool> started{false};
    rx::platform::Thread loopThread;
    loopThread.start([reactor, &started]() {
        started.store(true);
        reactor->eventLoop();
    });

    RX_CHECK(waitUntil([&started]() { return started.load(); }, 1000));
    rx::platform::sleepMs(30);

    // 看门狗：万一 requestStop 没生效，3 秒后再补一刀，保证测试不会永久挂住；
    // 正常路径下主线程会立刻置位 done，看门狗几毫秒内就退出，不会拖慢用例。
    rx::platform::Mutex watchdogMutex;
    rx::platform::ConditionVariable watchdogCond;
    bool watchdogDone = false;
    rx::platform::Thread watchdog;
    watchdog.start([&]() {
        rx::platform::MutexLocker locker(watchdogMutex);
        for (int waited = 0; waited < 3000 && !watchdogDone; waited += 100) {
            watchdogCond.timedWait(watchdogMutex, 100);
        }
        if (!watchdogDone) {
            reactor->requestStop();
        }
    });

    reactor->requestStop();
    loopThread.join();
    {
        rx::platform::MutexLocker locker(watchdogMutex);
        watchdogDone = true;
    }
    watchdogCond.notifyAll();
    watchdog.join();
    RX_CHECK(reactor->stopped());
}

// ---------------------------------------------------------------------------
// 入口
// ---------------------------------------------------------------------------
int main() {
    rx::SocketUtil::startup();
    // 测试期间关掉日志，保持输出干净（需要时改成 kDebug 即可观察 Reactor 行为）
    rx::Logger::instance().setLevel(rx::LogLevel::kWarn);
    const int code = rxtest::runAll();
    rx::SocketUtil::cleanup();
    return code;
}
