// =============================================================================
//  echo_server.cpp  —  主从 Reactor 回显服务器（示例入口）
//
//  用法示例：
//    ./echo_server --port 9527 --sub 4            # 4 个从 Reactor，IO 线程内联 echo
//    ./echo_server --port 9527 --sub 4 --workers 4 --upper   # 业务交给线程池
//
//  退出：Ctrl+C（SIGINT）或 SIGTERM，会优雅关闭并打印统计。
// =============================================================================
#include "rx/core/Logger.h"
#include "rx/net/SocketUtil.h"
#include "rx/server/TcpServer.h"

#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

namespace {

rx::TcpServer* g_server = nullptr;

void handleSignal(int signo) {
    // 只做"置标志 + 唤醒"，保证异步信号安全
    if (g_server != nullptr) {
        g_server->requestStop();
    }
    (void)signo;
}

void printUsage(const char* program) {
    std::printf(
        "用法: %s [选项]\n"
        "  --ip <addr>         监听地址，默认 0.0.0.0\n"
        "  --port <port>       监听端口，默认 9527（0 表示系统分配）\n"
        "  --sub <n>           从 Reactor 个数，默认 4\n"
        "  --workers <n>       业务线程池线程数，默认 0（IO 线程内联处理）\n"
        "  --backlog <n>       listen backlog，默认 1024\n"
        "  --max-events <n>    单轮取就绪事件上限，默认 1024\n"
        "  --demux <auto|epoll|select>  事件分离器类型，默认 auto\n"
        "  --upper             回显时把内容转成大写（演示业务处理）\n"
        "  --reuseport         开启 SO_REUSEPORT（Linux）\n"
        "  --keepalive         开启 SO_KEEPALIVE\n"
        "  --log <level>       trace|debug|info|warn|error，默认 info\n"
        "  --run-seconds <n>   运行 n 秒后自动退出（用于自动化测试）\n"
        "  --help              显示帮助\n",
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

rx::LogLevel parseLogLevel(const std::string& text) {
    if (text == "trace") return rx::LogLevel::kTrace;
    if (text == "debug") return rx::LogLevel::kDebug;
    if (text == "warn") return rx::LogLevel::kWarn;
    if (text == "error") return rx::LogLevel::kError;
    return rx::LogLevel::kInfo;
}

}  // namespace

int main(int argc, char** argv) {
    rx::ServerOptions options;
    int runSeconds = 0;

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
        } else if (arg == "--ip") {
            options.bindIp = next("--ip");
        } else if (arg == "--port") {
            int value = 0;
            if (!parseInt(next("--port"), &value)) {
                std::fprintf(stderr, "--port 取值非法\n");
                return 2;
            }
            options.port = static_cast<std::uint16_t>(value);
        } else if (arg == "--sub") {
            int value = 0;
            if (!parseInt(next("--sub"), &value) || value <= 0) {
                std::fprintf(stderr, "--sub 必须为正整数\n");
                return 2;
            }
            options.subReactorCount = value;
        } else if (arg == "--workers") {
            int value = 0;
            if (!parseInt(next("--workers"), &value) || value < 0) {
                std::fprintf(stderr, "--workers 必须为非负整数\n");
                return 2;
            }
            options.workerThreads = value;
        } else if (arg == "--backlog") {
            int value = 0;
            if (!parseInt(next("--backlog"), &value) || value <= 0) {
                std::fprintf(stderr, "--backlog 必须为正整数\n");
                return 2;
            }
            options.backlog = value;
        } else if (arg == "--max-events") {
            int value = 0;
            if (!parseInt(next("--max-events"), &value) || value <= 0) {
                std::fprintf(stderr, "--max-events 必须为正整数\n");
                return 2;
            }
            options.maxEvents = value;
        } else if (arg == "--demux") {
            const std::string value = next("--demux");
            if (value == "epoll") {
                options.demux = rx::DemuxKind::kEpoll;
            } else if (value == "select") {
                options.demux = rx::DemuxKind::kSelect;
            } else {
                options.demux = rx::DemuxKind::kAuto;
            }
        } else if (arg == "--upper") {
            options.upperCase = true;
        } else if (arg == "--reuseport") {
            options.reusePort = true;
        } else if (arg == "--keepalive") {
            options.keepAlive = true;
        } else if (arg == "--log") {
            rx::Logger::instance().setLevel(parseLogLevel(next("--log")));
        } else if (arg == "--run-seconds") {
            int value = 0;
            if (!parseInt(next("--run-seconds"), &value) || value < 0) {
                std::fprintf(stderr, "--run-seconds 必须为非负整数\n");
                return 2;
            }
            runSeconds = value;
        } else {
            std::fprintf(stderr, "未知参数: %s\n", arg.c_str());
            printUsage(argv[0]);
            return 2;
        }
    }

    rx::Logger::instance().setLevel(rx::Logger::instance().level());

    rx::TcpServer server(options);
    g_server = &server;

    std::string error;
    if (!server.start(&error)) {
        std::fprintf(stderr, "服务器启动失败: %s\n", error.c_str());
        std::fprintf(stderr, "提示：端口被占用时可换 --port，或使用 --port 0 让系统分配\n");
        return 1;
    }

    // Ctrl+C / kill 时优雅退出
    std::signal(SIGINT, handleSignal);
    std::signal(SIGTERM, handleSignal);

    // 自动化测试用：N 秒后自动停止
    rx::platform::Thread watcher;
    if (runSeconds > 0) {
        watcher.start([runSeconds]() {
            rx::platform::sleepMs(runSeconds * 1000);
            if (g_server != nullptr) {
                g_server->requestStop();
            }
        });
    }

    // 主线程：跑主 Reactor 的事件循环
    server.run();

    if (runSeconds > 0) {
        watcher.join();
    }

    server.shutdown();
    RX_INFO("服务器已退出。统计: %s", server.statsSummary().c_str());
    return 0;
}
