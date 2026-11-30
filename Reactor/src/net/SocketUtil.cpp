// =============================================================================
//  SocketUtil.cpp
// =============================================================================
#include "rx/net/SocketUtil.h"

#include "rx/core/Logger.h"

#include <cerrno>
#include <cstring>

#if defined(RX_PLATFORM_WINDOWS)
// 注：不使用 <mstcpip.h>，避免部分精简版 MinGW 发行包缺少该头文件
#else
#  include <fcntl.h>
#  include <signal.h>
#endif

namespace rx {
namespace SocketUtil {

namespace {

#if defined(RX_PLATFORM_WINDOWS)
int toNativeError() { return ::WSAGetLastError(); }
#else
int toNativeError() { return errno; }
#endif

}  // namespace

bool startup() {
#if defined(RX_PLATFORM_WINDOWS)
    static bool started = false;
    if (started) {
        return true;
    }
    WSADATA wsaData;
    const int rc = ::WSAStartup(MAKEWORD(2, 2), &wsaData);
    if (rc != 0) {
        RX_FATAL("WSAStartup 失败, code=%d", rc);
        return false;
    }
    started = true;
    return true;
#else
    // 向已关闭的连接写数据会触发 SIGPIPE，默认行为是直接杀死进程。
    // Reactor 里必须屏蔽它，让 send() 返回 EPIPE 由业务处理。
    static bool started = false;
    if (!started) {
        ::signal(SIGPIPE, SIG_IGN);
        started = true;
    }
    return true;
#endif
}

void cleanup() {
#if defined(RX_PLATFORM_WINDOWS)
    ::WSACleanup();
#endif
}

Handle createTcpSocket() {
    Handle fd = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (fd == kInvalidHandle) {
        RX_ERROR("socket() 失败: %s", errorString(lastError()).c_str());
    }
    return fd;
}

bool setNonBlocking(Handle fd, bool enable) {
#if defined(RX_PLATFORM_WINDOWS)
    u_long mode = enable ? 1 : 0;
    if (::ioctlsocket(fd, FIONBIO, &mode) != 0) {
        RX_ERROR("ioctlsocket(FIONBIO) 失败: %s", errorString(lastError()).c_str());
        return false;
    }
    return true;
#else
    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return false;
    }
    if (enable) {
        flags |= O_NONBLOCK;
    } else {
        flags &= ~O_NONBLOCK;
    }
    return ::fcntl(fd, F_SETFL, flags) == 0;
#endif
}

bool setReuseAddr(Handle fd, bool enable) {
    int value = enable ? 1 : 0;
    const int rc = ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR,
                                reinterpret_cast<const char*>(&value),
                                static_cast<SockLen>(sizeof(value)));
    if (rc != 0) {
        RX_WARN("setsockopt(SO_REUSEADDR) 失败: %s",
                errorString(lastError()).c_str());
        return false;
    }
    return true;
}

bool setReusePort(Handle fd, bool enable) {
#if defined(SO_REUSEPORT)
    int value = enable ? 1 : 0;
    const int rc = ::setsockopt(fd, SOL_SOCKET, SO_REUSEPORT,
                                reinterpret_cast<const char*>(&value),
                                static_cast<SockLen>(sizeof(value)));
    return rc == 0;
#else
    (void)fd;
    (void)enable;
    return false;  // Windows 上不存在 SO_REUSEPORT，忽略即可
#endif
}

bool setTcpNoDelay(Handle fd, bool enable) {
    int value = enable ? 1 : 0;
    const int rc = ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY,
                                reinterpret_cast<const char*>(&value),
                                static_cast<SockLen>(sizeof(value)));
    return rc == 0;
}

bool setKeepAlive(Handle fd, bool enable) {
    int value = enable ? 1 : 0;
    const int rc = ::setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE,
                                reinterpret_cast<const char*>(&value),
                                static_cast<SockLen>(sizeof(value)));
    return rc == 0;
}

InetAddress makeAddress(const std::string& ip, std::uint16_t port) {
    InetAddress addr;
    std::memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    const std::string host = ip.empty() ? "0.0.0.0" : ip;
#if defined(RX_PLATFORM_WINDOWS)
    addr.sin_addr.s_addr = ::inet_addr(host.c_str());
    if (addr.sin_addr.s_addr == INADDR_NONE &&
        host != "255.255.255.255") {
        RX_ERROR("非法 IPv4 地址: %s", host.c_str());
    }
#else
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
        RX_ERROR("非法 IPv4 地址: %s", host.c_str());
    }
#endif
    return addr;
}

bool bindAndListen(Handle fd, const std::string& ip, std::uint16_t port,
                   int backlog) {
    const InetAddress addr = makeAddress(ip, port);
    if (::bind(fd, reinterpret_cast<const ::sockaddr*>(&addr),
               static_cast<SockLen>(sizeof(addr))) != 0) {
        RX_ERROR("bind(%s:%u) 失败: %s", ip.c_str(), port,
                 errorString(lastError()).c_str());
        return false;
    }
    if (::listen(fd, backlog) != 0) {
        RX_ERROR("listen 失败: %s", errorString(lastError()).c_str());
        return false;
    }
    return true;
}

Handle accept(Handle listenFd, InetAddress* peer) {
    InetAddress addr;
    SockLen len = static_cast<SockLen>(sizeof(addr));
    Handle fd = ::accept(listenFd, reinterpret_cast<::sockaddr*>(&addr), &len);
    if (fd != kInvalidHandle && peer != nullptr) {
        *peer = addr;
    }
    return fd;
}

Handle connectTo(const std::string& ip, std::uint16_t port,
                 std::string* error) {
    Handle fd = createTcpSocket();
    if (fd == kInvalidHandle) {
        if (error != nullptr) {
            *error = "socket() 失败";
        }
        return kInvalidHandle;
    }
    const InetAddress addr = makeAddress(ip, port);
    if (::connect(fd, reinterpret_cast<const ::sockaddr*>(&addr),
                  static_cast<SockLen>(sizeof(addr))) != 0) {
        if (error != nullptr) {
            *error = errorString(lastError());
        }
        closeSocket(fd);
        return kInvalidHandle;
    }
    return fd;
}

int recvData(Handle fd, void* buffer, int length) {
    return static_cast<int>(::recv(fd, static_cast<char*>(buffer), length, 0));
}

int sendData(Handle fd, const void* buffer, int length) {
    return static_cast<int>(
        ::send(fd, static_cast<const char*>(buffer), length, 0));
}

void closeSocket(Handle fd) {
    if (fd == kInvalidHandle) {
        return;
    }
#if defined(RX_PLATFORM_WINDOWS)
    ::closesocket(fd);
#else
    ::close(fd);
#endif
}

int lastError() {
    return toNativeError();
}

bool wouldBlock(int error) {
#if defined(RX_PLATFORM_WINDOWS)
    return error == WSAEWOULDBLOCK || error == WSAEINPROGRESS;
#else
    return error == EAGAIN || error == EWOULDBLOCK;
#endif
}

bool interrupted(int error) {
#if defined(RX_PLATFORM_WINDOWS)
    return error == WSAEINTR;
#else
    return error == EINTR;
#endif
}

bool inProgress(int error) {
#if defined(RX_PLATFORM_WINDOWS)
    return error == WSAEINPROGRESS || error == WSAEWOULDBLOCK;
#else
    return error == EINPROGRESS;
#endif
}

bool connectionReset(int error) {
#if defined(RX_PLATFORM_WINDOWS)
    return error == WSAECONNRESET || error == WSAECONNABORTED ||
           error == WSAENOTCONN || error == WSAESHUTDOWN;
#else
    return error == ECONNRESET || error == EPIPE || error == ENOTCONN;
#endif
}

std::string errorString(int error) {
    char buffer[256];
#if defined(RX_PLATFORM_WINDOWS)
    std::snprintf(buffer, sizeof(buffer), "winsock error %d", error);
#else
#  if defined(__GLIBC__) && (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 32))
    // GNU 版 strerror_r 返回 char*
    const char* text = ::strerror_r(error, buffer, sizeof(buffer));
    std::snprintf(buffer, sizeof(buffer), "%s", text);
#  else
    std::snprintf(buffer, sizeof(buffer), "%s", std::strerror(error));
#  endif
#endif
    return std::string(buffer);
}

std::string addressToString(const InetAddress& addr) {
    char ip[64] = {0};
#if defined(RX_PLATFORM_WINDOWS)
    std::snprintf(ip, sizeof(ip), "%u.%u.%u.%u",
                  static_cast<unsigned>(addr.sin_addr.s_addr & 0xFF),
                  static_cast<unsigned>((addr.sin_addr.s_addr >> 8) & 0xFF),
                  static_cast<unsigned>((addr.sin_addr.s_addr >> 16) & 0xFF),
                  static_cast<unsigned>((addr.sin_addr.s_addr >> 24) & 0xFF));
#else
    ::inet_ntop(AF_INET, &addr.sin_addr, ip, sizeof(ip));
#endif
    char result[96];
    std::snprintf(result, sizeof(result), "%s:%u", ip,
                  static_cast<unsigned>(ntohs(addr.sin_port)));
    return std::string(result);
}

}  // namespace SocketUtil
}  // namespace rx
