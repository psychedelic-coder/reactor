// =============================================================================
//  echo_client.cpp  —  回显测试客户端
//
//  特性：
//    · 支持多并发连接（每个连接一个线程）；
//    · 支持流水线发送（一次发 pipeline 条，再统一收），用于压吞吐；
//    · 逐条校验回显内容是否正确；
//    · 输出 QPS、平均 RTT、错误数。
// =============================================================================
#include "rx/core/Logger.h"
#include "rx/core/Platform.h"
#include "rx/net/SocketUtil.h"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

namespace {

struct ClientOptions {
    std::string host = "127.0.0.1";
    std::uint16_t port = 9527;
    int connections = 1;
    int messages = 100;      // 每个连接发送的消息数
    int pipeline = 1;        // 每次发送多少条再收
    int payload = 8;         // 每条消息的负载字节数
    bool expectUpper = false;
    int recvTimeoutMs = 10000;
};

std::atomic<std::uint64_t> g_okMessages(0);
std::atomic<std::uint64_t> g_failMessages(0);
std::atomic<std::uint64_t> g_bytesSent(0);
std::atomic<std::uint64_t> g_bytesReceived(0);
std::atomic<int> g_failedConnections(0);

bool setRecvTimeout(rx::Handle fd, int timeoutMs) {
#if defined(RX_PLATFORM_WINDOWS)
    DWORD value = static_cast<DWORD>(timeoutMs);
    return ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO,
                        reinterpret_cast<const char*>(&value),
                        sizeof(value)) == 0;
#else
    struct timeval tv;
    tv.tv_sec = timeoutMs / 1000;
    tv.tv_usec = (timeoutMs % 1000) * 1000;
    return ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)) == 0;
#endif
}

std::string makeMessage(int connectionId, int index, int payloadSize) {
    char header[64];
    std::snprintf(header, sizeof(header), "c%d-m%d-", connectionId, index);
    std::string message(header);
    message.append(static_cast<std::size_t>(payloadSize > 0 ? payloadSize : 0), 'x');
    message.push_back('\n');
    return message;
}

std::string toUpper(std::string text) {
    for (char& ch : text) {
        const unsigned char uch = static_cast<unsigned char>(ch);
        if (uch >= 'a' && uch <= 'z') {
            ch = static_cast<char>(uch - 'a' + 'A');
        }
    }
    return text;
}

bool sendAll(rx::Handle fd, const std::string& data) {
    std::size_t offset = 0;
    while (offset < data.size()) {
        const int n = rx::SocketUtil::sendData(
            fd, data.data() + offset,
            static_cast<int>(data.size() - offset));
        if (n > 0) {
            offset += static_cast<std::size_t>(n);
            continue;
        }
        const int error = rx::SocketUtil::lastError();
        if (rx::SocketUtil::interrupted(error)) {
            continue;
        }
        return false;
    }
    g_bytesSent.fetch_add(data.size(), std::memory_order_relaxed);
    return true;
}

void runConnection(int connectionId, const ClientOptions& options) {
    std::string error;
    const rx::Handle fd =
        rx::SocketUtil::connectTo(options.host, options.port, &error);
    if (fd == rx::kInvalidHandle) {
        std::fprintf(stderr, "[conn %d] 连接失败: %s\n", connectionId,
                     error.c_str());
        g_failedConnections.fetch_add(1);
        return;
    }
    rx::SocketUtil::setTcpNoDelay(fd, true);
    setRecvTimeout(fd, options.recvTimeoutMs);

    const int pipeline = options.pipeline > 0 ? options.pipeline : 1;
    std::string inbox;
    int sent = 0;
    int received = 0;
    bool failed = false;

    while (received < options.messages && !failed) {
        // ---- 发一批 ----
        std::string batch;
        int batchCount = 0;
        while (batchCount < pipeline && sent < options.messages) {
            batch += makeMessage(connectionId, sent, options.payload);
            ++sent;
            ++batchCount;
        }
        if (!sendAll(fd, batch)) {
            std::fprintf(stderr, "[conn %d] 发送失败\n", connectionId);
            failed = true;
            break;
        }

        // ---- 收满这一批的应答 ----
        int got = 0;
        while (got < batchCount && !failed) {
            const std::size_t pos = inbox.find('\n');
            if (pos != std::string::npos) {
                std::string line = inbox.substr(0, pos + 1);
                inbox.erase(0, pos + 1);
                std::string expected =
                    makeMessage(connectionId, received, options.payload);
                if (options.expectUpper) {
                    expected = toUpper(expected);
                }
                if (line == expected) {
                    g_okMessages.fetch_add(1, std::memory_order_relaxed);
                } else {
                    g_failMessages.fetch_add(1, std::memory_order_relaxed);
                    if (g_failMessages.load() <= 3) {
                        std::fprintf(stderr,
                                     "[conn %d] 应答不匹配\n  期望: %s  实际: %s\n",
                                     connectionId, expected.c_str(), line.c_str());
                    }
                }
                ++received;
                ++got;
                continue;
            }

            char buffer[16384];
            const int n = rx::SocketUtil::recvData(fd, buffer,
                                                   static_cast<int>(sizeof(buffer)));
            if (n > 0) {
                inbox.append(buffer, static_cast<std::size_t>(n));
                g_bytesReceived.fetch_add(static_cast<std::uint64_t>(n),
                                          std::memory_order_relaxed);
                continue;
            }
            if (n == 0) {
                std::fprintf(stderr, "[conn %d] 对端提前关闭\n", connectionId);
                failed = true;
                break;
            }
            const int err = rx::SocketUtil::lastError();
            if (rx::SocketUtil::interrupted(err)) {
                continue;
            }
            std::fprintf(stderr, "[conn %d] 接收失败: %s\n", connectionId,
                         rx::SocketUtil::errorString(err).c_str());
            failed = true;
            break;
        }
    }

    rx::SocketUtil::closeSocket(fd);
    if (failed) {
        g_failedConnections.fetch_add(1);
    }
}

void printUsage(const char* program) {
    std::printf(
        "用法: %s [选项]\n"
        "  --host <addr>      服务器地址，默认 127.0.0.1\n"
        "  --port <port>      服务器端口，默认 9527\n"
        "  --conns <n>        并发连接数，默认 1\n"
        "  --messages <n>     每个连接发送的消息数，默认 100\n"
        "  --pipeline <n>     每次连续发送多少条再收，默认 1\n"
        "  --payload <n>      每条消息负载字节数，默认 8\n"
        "  --upper            期望服务端把内容转成大写\n"
        "  --timeout <ms>     接收超时，默认 10000\n"
        "  --help             显示帮助\n",
        program);
}

bool parseInt(const char* text, int* out) {
    char* end = nullptr;
    const long value = std::strtol(text, &end, 10);
    if (end == text || *end != '\0') {
        return false;
    }
    *out = static_cast<int>(value);
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    ClientOptions options;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        auto next = [&](const char* name) -> const char* {
            if (i + 1 >= argc) {
                std::fprintf(stderr, "参数 %s 缺少取值\n", name);
                std::exit(2);
            }
            return argv[++i];
        };

        if (arg == "--help" || arg == "-h") {
            printUsage(argv[0]);
            return 0;
        } else if (arg == "--host") {
            options.host = next("--host");
        } else if (arg == "--port") {
            int value = 0;
            if (!parseInt(next("--port"), &value)) {
                std::fprintf(stderr, "--port 取值非法\n");
                return 2;
            }
            options.port = static_cast<std::uint16_t>(value);
        } else if (arg == "--conns") {
            int value = 0;
            if (!parseInt(next("--conns"), &value) || value <= 0) {
                std::fprintf(stderr, "--conns 必须为正整数\n");
                return 2;
            }
            options.connections = value;
        } else if (arg == "--messages") {
            int value = 0;
            if (!parseInt(next("--messages"), &value) || value <= 0) {
                std::fprintf(stderr, "--messages 必须为正整数\n");
                return 2;
            }
            options.messages = value;
        } else if (arg == "--pipeline") {
            int value = 0;
            if (!parseInt(next("--pipeline"), &value) || value <= 0) {
                std::fprintf(stderr, "--pipeline 必须为正整数\n");
                return 2;
            }
            options.pipeline = value;
        } else if (arg == "--payload") {
            int value = 0;
            if (!parseInt(next("--payload"), &value) || value < 0) {
                std::fprintf(stderr, "--payload 必须为非负整数\n");
                return 2;
            }
            options.payload = value;
        } else if (arg == "--upper") {
            options.expectUpper = true;
        } else if (arg == "--timeout") {
            int value = 0;
            if (!parseInt(next("--timeout"), &value) || value <= 0) {
                std::fprintf(stderr, "--timeout 必须为正整数\n");
                return 2;
            }
            options.recvTimeoutMs = value;
        } else {
            std::fprintf(stderr, "未知参数: %s\n", arg.c_str());
            printUsage(argv[0]);
            return 2;
        }
    }

    if (!rx::SocketUtil::startup()) {
        std::fprintf(stderr, "网络库初始化失败\n");
        return 1;
    }

    std::printf("开始压测: %s:%u, 连接=%d, 每连接消息=%d, 流水线=%d, 负载=%d 字节\n",
                options.host.c_str(), static_cast<unsigned>(options.port),
                options.connections, options.messages, options.pipeline,
                options.payload);

    const auto startTime = std::chrono::steady_clock::now();

    std::vector<std::unique_ptr<rx::platform::Thread>> threads;
    threads.reserve(static_cast<std::size_t>(options.connections));
    for (int i = 0; i < options.connections; ++i) {
        std::unique_ptr<rx::platform::Thread> thread(new rx::platform::Thread());
        thread->start([i, &options]() { runConnection(i, options); });
        threads.push_back(std::move(thread));
    }
    for (auto& thread : threads) {
        thread->join();
    }

    const auto endTime = std::chrono::steady_clock::now();
    const double seconds =
        std::chrono::duration<double>(endTime - startTime).count();

    const std::uint64_t ok = g_okMessages.load();
    const std::uint64_t fail = g_failMessages.load();
    const std::uint64_t bytesIn = g_bytesReceived.load();
    const std::uint64_t bytesOut = g_bytesSent.load();

    std::printf("---------------- 结果 ----------------\n");
    std::printf("耗时          : %.3f 秒\n", seconds);
    std::printf("成功消息      : %lu\n", static_cast<unsigned long>(ok));
    std::printf("失败消息      : %lu\n", static_cast<unsigned long>(fail));
    std::printf("失败连接      : %d\n", g_failedConnections.load());
    std::printf("吞吐          : %.0f msg/s\n", seconds > 0 ? ok / seconds : 0.0);
    std::printf("接收/发送字节 : %lu / %lu\n",
                static_cast<unsigned long>(bytesIn),
                static_cast<unsigned long>(bytesOut));
    if (options.pipeline == 1 && ok > 0) {
        std::printf("平均 RTT      : %.3f ms\n",
                    seconds * 1000.0 / static_cast<double>(ok));
    }
    std::printf("--------------------------------------\n");

    rx::SocketUtil::cleanup();

    const bool success = (fail == 0) && (g_failedConnections.load() == 0) &&
                         (ok == static_cast<std::uint64_t>(options.connections) *
                                   static_cast<std::uint64_t>(options.messages));
    if (!success) {
        std::fprintf(stderr, "测试未完全通过\n");
        return 1;
    }
    std::printf("测试通过 ✔\n");
    return 0;
}
