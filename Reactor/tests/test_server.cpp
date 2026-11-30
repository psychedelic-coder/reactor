// =============================================================================
//  test_server.cpp  —  服务器组件单元/集成测试
//
//  分两层：
//    · 单元级：直接构造 ConnectionHandler，用回环 socket 喂数据，
//      验证拆包、粘包、超长行保护、线程池保序；
//    · 集成级：起一个 TcpServer（端口 0），走真实 connect/echo/stop 全流程。
// =============================================================================
#include "tests/TestFramework.h"
#include "tests/TestUtil.h"

#include "rx/core/Logger.h"
#include "rx/core/Platform.h"
#include "rx/reactor/Reactor.h"
#include "rx/server/ConnectionHandler.h"
#include "rx/server/ServerStats.h"
#include "rx/server/TcpServer.h"
#include "rx/server/ThreadPool.h"

#include <atomic>
#include <cstring>
#include <map>
#include <memory>
#include <string>
#include <vector>

namespace {

// 轮询等待条件成立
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

rx::InetAddress dummyPeer() {
    return rx::SocketUtil::makeAddress("127.0.0.1", 12345);
}

// 原样回显
std::string echoCallback(const std::string& request) { return request; }

// 读取直到凑够 count 行（或超时），返回已读到的行
std::vector<std::string> readLines(rx::Handle fd, int count, int timeoutMs) {
    std::vector<std::string> lines;
    std::string inbox;
    const int sliceTimeout = 200;
    int idle = 0;
    while (static_cast<int>(lines.size()) < count && idle * sliceTimeout < timeoutMs) {
        std::size_t pos = inbox.find('\n');
        if (pos != std::string::npos) {
            lines.push_back(inbox.substr(0, pos + 1));
            inbox.erase(0, pos + 1);
            idle = 0;
            continue;
        }
        char buffer[8192];
        const int n = rxtest::readWithTimeout(fd, buffer, sizeof(buffer), sliceTimeout);
        if (n > 0) {
            inbox.append(buffer, static_cast<std::size_t>(n));
            idle = 0;
            continue;
        }
        if (n < 0) {
            break;  // 对端关闭
        }
        ++idle;
    }
    return lines;
}

// 构造一个不依赖 Reactor 的连接处理器（reactor 传 nullptr 时内部会跳过事件注册）
std::shared_ptr<rx::ConnectionHandler> makeLoneHandler(
    rx::Handle serverFd, rx::ThreadPool* pool, rx::ServerStats* stats,
    rx::MessageCallback callback) {
    return std::make_shared<rx::ConnectionHandler>(
        std::shared_ptr<rx::Reactor>(), serverFd, dummyPeer(), pool,
        std::move(callback), stats, false, false);
}

}  // namespace

// ---------------------------------------------------------------------------
// 单元级：报文切分
// ---------------------------------------------------------------------------
RX_TEST(connection_echo_single_line) {
    rx::Handle client = rx::kInvalidHandle;
    rx::Handle server = rx::kInvalidHandle;
    RX_CHECK(rxtest::makeConnectedPair(&client, &server));

    rx::ServerStats stats;
    auto handler = makeLoneHandler(server, nullptr, &stats, echoCallback);
    RX_CHECK(!handler->closed());

    RX_CHECK(rxtest::writeAll(client, "hello\n", 6));
    handler->handleRead();

    std::string reply;
    char buffer[64];
    const int n = rxtest::readWithTimeout(client, buffer, sizeof(buffer), 1000);
    RX_CHECK_EQ(n, 6);
    if (n > 0) {
        reply.assign(buffer, static_cast<std::size_t>(n));
    }
    RX_CHECK_EQ(reply, std::string("hello\n"));
    RX_CHECK_EQ(stats.messagesIn.load(), std::uint64_t(1));
    RX_CHECK_EQ(stats.messagesOut.load(), std::uint64_t(1));

    rx::SocketUtil::closeSocket(client);
    rx::SocketUtil::closeSocket(server);
}

RX_TEST(connection_handles_split_packet) {
    rx::Handle client = rx::kInvalidHandle;
    rx::Handle server = rx::kInvalidHandle;
    RX_CHECK(rxtest::makeConnectedPair(&client, &server));

    rx::ServerStats stats;
    auto handler = makeLoneHandler(server, nullptr, &stats, echoCallback);

    // 先到半包，不应有任何回显
    RX_CHECK(rxtest::writeAll(client, "par", 3));
    handler->handleRead();
    char buffer[64];
    RX_CHECK_EQ(rxtest::readWithTimeout(client, buffer, sizeof(buffer), 120), 0);
    RX_CHECK_EQ(stats.messagesIn.load(), std::uint64_t(0));

    // 补齐剩余部分，应回显整行
    RX_CHECK(rxtest::writeAll(client, "tial\n", 5));
    handler->handleRead();
    const int n = rxtest::readWithTimeout(client, buffer, sizeof(buffer), 1000);
    RX_CHECK_EQ(n, 8);
    RX_CHECK_EQ(std::string(buffer, static_cast<std::size_t>(n > 0 ? n : 0)),
                std::string("partial\n"));

    rx::SocketUtil::closeSocket(client);
    rx::SocketUtil::closeSocket(server);
}

RX_TEST(connection_handles_sticky_packets) {
    rx::Handle client = rx::kInvalidHandle;
    rx::Handle server = rx::kInvalidHandle;
    RX_CHECK(rxtest::makeConnectedPair(&client, &server));

    rx::ServerStats stats;
    auto handler = makeLoneHandler(server, nullptr, &stats, echoCallback);

    // 一次写入三行（粘包），应拆成三条回显
    RX_CHECK(rxtest::writeAll(client, "a\nbb\nccc\n", 9));
    handler->handleRead();

    const std::vector<std::string> lines = readLines(client, 3, 2000);
    RX_CHECK_EQ(lines.size(), std::size_t(3));
    if (lines.size() == 3) {
        RX_CHECK_EQ(lines[0], std::string("a\n"));
        RX_CHECK_EQ(lines[1], std::string("bb\n"));
        RX_CHECK_EQ(lines[2], std::string("ccc\n"));
    }
    RX_CHECK_EQ(stats.messagesIn.load(), std::uint64_t(3));
    RX_CHECK_EQ(stats.messagesOut.load(), std::uint64_t(3));

    rx::SocketUtil::closeSocket(client);
    rx::SocketUtil::closeSocket(server);
}

RX_TEST(connection_closes_on_oversized_line) {
    rx::Handle client = rx::kInvalidHandle;
    rx::Handle server = rx::kInvalidHandle;
    RX_CHECK(rxtest::makeConnectedPair(&client, &server));

    rx::ServerStats stats;
    auto handler = makeLoneHandler(server, nullptr, &stats, echoCallback);

    // 分块灌入超过单行上限（1MB）且始终不带换行符
    const std::string chunk(64 * 1024, 'x');
    for (int i = 0; i < 40 && !handler->closed(); ++i) {
        if (!rxtest::writeAll(client, chunk.data(), chunk.size())) {
            break;
        }
        handler->handleRead();
    }

    RX_CHECK(handler->closed());
    RX_CHECK_EQ(stats.closed.load(), std::uint64_t(1));
    RX_CHECK_EQ(stats.active.load(), std::uint64_t(0));

    rx::SocketUtil::closeSocket(client);
    // server fd 已由 handler 关闭，这里不再重复关闭
}

// ---------------------------------------------------------------------------
// 单元级：线程池并行处理时，同一连接的应答必须保序
// ---------------------------------------------------------------------------
RX_TEST(connection_worker_pool_preserves_order) {
    rx::Handle client = rx::kInvalidHandle;
    rx::Handle server = rx::kInvalidHandle;
    RX_CHECK(rxtest::makeConnectedPair(&client, &server));
    rxtest::setRecvTimeout(client, 500);

    std::shared_ptr<rx::Reactor> reactor =
        std::make_shared<rx::Reactor>(1, "ut-conn");
    rx::ReactorConfig config;
    config.demux = rx::DemuxKind::kSelect;
    config.maxEvents = 64;
    std::string error;
    RX_CHECK(reactor->init(config, &error));

    rx::ThreadPool pool("ut-worker", 4);
    RX_CHECK(pool.start());

    rx::ServerStats stats;
    // 奇数编号故意多睡一会，逼出"后发先至"的完成顺序
    auto callback = [](const std::string& request) {
        if (request.size() > 1 && ((request[1] - '0') % 2) == 1) {
            rx::platform::sleepMs(3);
        }
        return request;
    };
    auto handler = std::make_shared<rx::ConnectionHandler>(
        reactor, server, dummyPeer(), &pool, callback, &stats, false, false);

    rx::platform::Thread loopThread;
    loopThread.start([reactor]() { reactor->eventLoop(); });

    // 注册动作交给 IO 线程执行
    std::atomic<bool> registered{false};
    RX_CHECK(reactor->runInLoop([&]() {
        registered.store(reactor->registerHandler(server, handler, rx::kEventRead));
    }));
    RX_CHECK(waitUntil([&registered]() { return registered.load(); }, 2000));

    // 流水线灌入 100 条
    std::string batch;
    for (int i = 0; i < 100; ++i) {
        batch += "m" + std::to_string(i % 10) + "-" + std::to_string(i) + "\n";
    }
    RX_CHECK(rxtest::writeAll(client, batch.data(), batch.size()));

    const std::vector<std::string> lines = readLines(client, 100, 5000);
    RX_CHECK_EQ(lines.size(), std::size_t(100));

    // 逐条校验顺序：应答顺序必须与请求顺序一致
    bool ordered = true;
    for (int i = 0; i < static_cast<int>(lines.size()); ++i) {
        const std::string expected =
            "m" + std::to_string(i % 10) + "-" + std::to_string(i) + "\n";
        if (lines[static_cast<std::size_t>(i)] != expected) {
            ordered = false;
            break;
        }
    }
    RX_CHECK(ordered);
    RX_CHECK_EQ(stats.messagesIn.load(), std::uint64_t(100));
    RX_CHECK_EQ(stats.messagesOut.load(), std::uint64_t(100));

    reactor->runInLoop([handler]() { handler->handleClose(); });
    reactor->stop();
    loopThread.join();
    pool.stop();
    rx::SocketUtil::closeSocket(client);
}

// ---------------------------------------------------------------------------
// 集成级：TcpServer 全链路（端口 0 由系统分配）
// ---------------------------------------------------------------------------
RX_TEST(tcp_server_end_to_end) {
    rx::ServerOptions options;
    options.bindIp = "127.0.0.1";
    options.port = 0;
    options.subReactorCount = 2;

    rx::TcpServer server(options);
    std::string error;
    RX_CHECK(server.start(&error));
    const std::uint16_t port = server.listenPort();
    RX_CHECK(port != 0);

    rx::platform::Thread serverThread;
    serverThread.start([&server]() { server.run(); });

    std::string connectError;
    const rx::Handle client =
        rx::SocketUtil::connectTo("127.0.0.1", port, &connectError);
    RX_CHECK(client != rx::kInvalidHandle);

    RX_CHECK(rxtest::writeAll(client, "ping\n", 5));
    const std::vector<std::string> lines = readLines(client, 1, 3000);
    RX_CHECK_EQ(lines.size(), std::size_t(1));
    if (!lines.empty()) {
        RX_CHECK_EQ(lines[0], std::string("ping\n"));
    }

    rx::SocketUtil::closeSocket(client);
    server.requestStop();
    serverThread.join();
    server.shutdown();

    RX_CHECK(server.stats().accepted.load() >= 1);
    RX_CHECK_EQ(server.stats().active.load(), std::uint64_t(0));
}

// ---------------------------------------------------------------------------
// 入口
// ---------------------------------------------------------------------------
int main() {
    rx::SocketUtil::startup();
    rx::Logger::instance().setLevel(rx::LogLevel::kWarn);
    const int code = rxtest::runAll();
    rx::SocketUtil::cleanup();
    return code;
}
