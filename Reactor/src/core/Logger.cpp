// =============================================================================
//  Logger.cpp
// =============================================================================
#include "rx/core/Logger.h"

#include <cctype>
#include <chrono>
#include <cstring>
#include <ctime>
#include <string>

namespace rx {

namespace {

// 当前毫秒级时间戳字符串，形如 "2024-05-01 12:00:00.123"
void formatTimestamp(char* buffer, std::size_t size) {
    using namespace std::chrono;
    const auto now = system_clock::now();
    const std::time_t seconds = system_clock::to_time_t(now);
    const long millis =
        static_cast<long>(duration_cast<milliseconds>(now.time_since_epoch())
                              .count() %
                          1000);

    std::tm tmBuf;
#if defined(RX_PLATFORM_WINDOWS)
    // 部分 MinGW 发行包没有 localtime_s，这里用 localtime + 拷贝，
    // 并用一把静态锁保证多线程下不会读到被并发修改的静态缓冲区
    static platform::Mutex timeMutex;
    {
        platform::MutexLocker locker(timeMutex);
        std::tm* tmp = std::localtime(&seconds);
        tmBuf = (tmp != nullptr) ? *tmp : std::tm();
    }
#else
    ::localtime_r(&seconds, &tmBuf);
#endif
    std::snprintf(buffer, size, "%04d-%02d-%02d %02d:%02d:%02d.%03ld",
                  tmBuf.tm_year + 1900, tmBuf.tm_mon + 1, tmBuf.tm_mday,
                  tmBuf.tm_hour, tmBuf.tm_min, tmBuf.tm_sec, millis);
}

// 只取源文件名，不带目录
const char* basenameOf(const char* path) {
    const char* slash = std::strrchr(path, '/');
    const char* backslash = std::strrchr(path, '\\');
    const char* last = slash > backslash ? slash : backslash;
    return last != nullptr ? last + 1 : path;
}

#if defined(RX_PLATFORM_WINDOWS)
// Windows 老版 msvcrt 的 printf 不认识 %zu / %llu / %lld，只认 %Iu / %I64u / %I64d。
// 这里对格式串做一次等价替换，让上层业务代码可以放心写标准 C 格式符。
std::string normalizeFormat(const char* fmt) {
    std::string out;
    out.reserve(std::strlen(fmt) + 16);
    for (std::size_t i = 0; fmt[i] != '\0'; ++i) {
        if (fmt[i] != '%') {
            out.push_back(fmt[i]);
            continue;
        }
        out.push_back('%');
        ++i;
        if (fmt[i] == '\0') {
            break;
        }
        if (fmt[i] == '%') {  // "%%" 原样保留
            out.push_back('%');
            continue;
        }
        // 拷贝 flags / 宽度 / 精度
        while (fmt[i] != '\0' &&
               (std::strchr("-+ #0", fmt[i]) != nullptr ||
                std::isdigit(static_cast<unsigned char>(fmt[i])) != 0 ||
                fmt[i] == '.' || fmt[i] == '*')) {
            out.push_back(fmt[i]);
            ++i;
        }
        if (fmt[i] == '\0') {
            break;
        }
        if (fmt[i] == 'z') {  // %zu / %zd -> %Iu / %Id
            out.push_back('I');
            ++i;
            if (fmt[i] != '\0') {
                out.push_back(fmt[i]);
            }
            continue;
        }
        if (fmt[i] == 'l' && fmt[i + 1] == 'l') {  // %llu -> %I64u
            out += "I64";
            i += 2;
            if (fmt[i] != '\0') {
                out.push_back(fmt[i]);
            }
            continue;
        }
        out.push_back(fmt[i]);
    }
    return out;
}
#endif  // RX_PLATFORM_WINDOWS

}  // namespace

Logger& Logger::instance() {
    // C++11 起局部静态变量初始化是线程安全的
    static Logger logger;
    return logger;
}

Logger::Logger() : level_(LogLevel::kInfo), color_(false) {}

void Logger::setLevel(LogLevel level) {
    platform::MutexLocker locker(mutex_);
    level_ = level;
}

LogLevel Logger::level() const {
    platform::MutexLocker locker(mutex_);
    return level_;
}

void Logger::setColorEnabled(bool enabled) {
    platform::MutexLocker locker(mutex_);
    color_ = enabled;
}

const char* Logger::levelName(LogLevel level) {
    switch (level) {
        case LogLevel::kTrace: return "TRACE";
        case LogLevel::kDebug: return "DEBUG";
        case LogLevel::kInfo:  return "INFO ";
        case LogLevel::kWarn:  return "WARN ";
        case LogLevel::kError: return "ERROR";
        case LogLevel::kFatal: return "FATAL";
        case LogLevel::kOff:   return "OFF  ";
    }
    return "?????";
}

void Logger::log(LogLevel level, const char* file, int line, const char* fmt,
                 ...) {
    std::va_list args;
    va_start(args, fmt);
    vlog(level, file, line, fmt, args);
    va_end(args);
}

void Logger::vlog(LogLevel level, const char* file, int line, const char* fmt,
                  std::va_list args) {
    {
        platform::MutexLocker locker(mutex_);
        if (level < level_ || level_ == LogLevel::kOff) {
            return;
        }
    }

    // 先在栈上格式化正文，再加前缀，避免多次加锁
    char body[2048];
#if defined(RX_PLATFORM_WINDOWS)
    const std::string fixedFormat = normalizeFormat(fmt);
    std::vsnprintf(body, sizeof(body), fixedFormat.c_str(), args);
#else
    std::vsnprintf(body, sizeof(body), fmt, args);
#endif

    char timestamp[32];
    formatTimestamp(timestamp, sizeof(timestamp));

    // 根据级别挑选颜色（ANSI 转义；Windows 控制台默认不支持，故默认关闭）
    const bool useColor = [this] {
        platform::MutexLocker locker(mutex_);
        return color_;
    }();

    const char* color = "";
    const char* reset = "";
    if (useColor) {
        switch (level) {
            case LogLevel::kTrace: color = "\033[90m"; break;
            case LogLevel::kDebug: color = "\033[36m"; break;
            case LogLevel::kInfo:  color = "\033[32m"; break;
            case LogLevel::kWarn:  color = "\033[33m"; break;
            case LogLevel::kError: color = "\033[31m"; break;
            case LogLevel::kFatal: color = "\033[1;31m"; break;
            default: break;
        }
        reset = "\033[0m";
    }

    // 用字符串拼接而不是 snprintf：各平台 printf 对 long long / size_t
    // 的格式符支持并不一致（例如 Windows 老版 msvcrt 只认 %I64u），
    // 拼接可以彻底绕开这个坑。
    std::string line1;
    line1.reserve(128);
    line1 += color;
    line1 += timestamp;
    line1 += " [";
    line1 += levelName(level);
    line1 += "] [tid:";
    line1 += std::to_string(platform::currentThreadId());
    line1 += "] ";
    line1 += basenameOf(file);
    line1 += ":";
    line1 += std::to_string(line);
    line1 += " | ";
    line1 += body;
    line1 += reset;
    line1 += "\n";

    platform::MutexLocker locker(mutex_);
    std::fwrite(line1.data(), 1, line1.size(), stdout);
    std::fflush(stdout);
}

}  // namespace rx
