// =============================================================================
//  Logger.h  —  极简线程安全日志
//
//  只做比赛/作业够用的事：分级、带时间戳、互斥输出。
//  刻意不引入任何第三方日志库，保证 g++ *.cpp -lpthread 直接可编译。
// =============================================================================
#pragma once

#include "rx/core/Config.h"
#include "rx/core/Platform.h"

#include <cstdarg>
#include <cstdio>
#include <string>
#include <vector>

namespace rx {

enum class LogLevel : int {
    kTrace = 0,
    kDebug = 1,
    kInfo = 2,
    kWarn = 3,
    kError = 4,
    kFatal = 5,
    kOff = 6,
};

// 全局日志配置：进程内单例，跨线程安全
class Logger {
public:
    static Logger& instance();

    void setLevel(LogLevel level);
    LogLevel level() const;

    // 是否启用彩色输出（仅对终端有意义）
    void setColorEnabled(bool enabled);

    void log(LogLevel level, const char* file, int line, const char* fmt, ...);

    static const char* levelName(LogLevel level);

private:
    Logger();

    void vlog(LogLevel level, const char* file, int line, const char* fmt,
              std::va_list args);

    mutable platform::Mutex mutex_;
    LogLevel level_;
    bool color_;
};

}  // namespace rx

// 日志宏
// 说明：这里用 "... + __VA_ARGS__" 的标准写法，而不是 GCC 扩展的
//       "fmt, ##__VA_ARGS__"，这样在 -Wpedantic 下也不会有告警。
#define RX_LOG(level, ...)                                                   \
    ::rx::Logger::instance().log(level, __FILE__, __LINE__, __VA_ARGS__)

#define RX_TRACE(...) RX_LOG(::rx::LogLevel::kTrace, __VA_ARGS__)
#define RX_DEBUG(...) RX_LOG(::rx::LogLevel::kDebug, __VA_ARGS__)
#define RX_INFO(...) RX_LOG(::rx::LogLevel::kInfo, __VA_ARGS__)
#define RX_WARN(...) RX_LOG(::rx::LogLevel::kWarn, __VA_ARGS__)
#define RX_ERROR(...) RX_LOG(::rx::LogLevel::kError, __VA_ARGS__)
#define RX_FATAL(...) RX_LOG(::rx::LogLevel::kFatal, __VA_ARGS__)
