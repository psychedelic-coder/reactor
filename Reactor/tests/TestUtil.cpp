// =============================================================================
//  TestUtil.cpp
// =============================================================================
#include "tests/TestUtil.h"

#include <cstring>

#if defined(RX_PLATFORM_WINDOWS)
#  include <winsock2.h>
#else
#  include <sys/socket.h>
#  include <sys/time.h>
#endif

namespace rxtest {

bool makeConnectedPair(rx::Handle* clientFd, rx::Handle* serverFd) {
    if (clientFd == nullptr || serverFd == nullptr) {
        return false;
    }

    rx::Handle listener = rx::SocketUtil::createTcpSocket();
    if (listener == rx::kInvalidHandle) {
        return false;
    }
    rx::SocketUtil::setReuseAddr(listener, true);

    if (!rx::SocketUtil::bindAndListen(listener, "127.0.0.1", 0, 8)) {
        rx::SocketUtil::closeSocket(listener);
        return false;
    }

    // 取系统分配的端口
    rx::InetAddress bound;
    rx::SockLen len = static_cast<rx::SockLen>(sizeof(bound));
    if (::getsockname(listener, reinterpret_cast<::sockaddr*>(&bound), &len) != 0) {
        rx::SocketUtil::closeSocket(listener);
        return false;
    }

    const std::uint16_t port = ntohs(bound.sin_port);
    std::string error;
    rx::Handle client = rx::SocketUtil::connectTo("127.0.0.1", port, &error);
    if (client == rx::kInvalidHandle) {
        rx::SocketUtil::closeSocket(listener);
        return false;
    }

    rx::InetAddress peer;
    rx::Handle server = rx::SocketUtil::accept(listener, &peer);
    rx::SocketUtil::closeSocket(listener);
    if (server == rx::kInvalidHandle) {
        rx::SocketUtil::closeSocket(client);
        return false;
    }

    // 服务端必须非阻塞（ConnectionHandler 依赖"读到 EAGAIN"作为结束条件）
    rx::SocketUtil::setNonBlocking(server, true);
    rx::SocketUtil::setTcpNoDelay(server, true);
    rx::SocketUtil::setTcpNoDelay(client, true);

    *clientFd = client;
    *serverFd = server;
    return true;
}

bool setRecvTimeout(rx::Handle fd, int timeoutMs) {
#if defined(RX_PLATFORM_WINDOWS)
    DWORD value = static_cast<DWORD>(timeoutMs);
    return ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO,
                        reinterpret_cast<const char*>(&value),
                        static_cast<int>(sizeof(value))) == 0;
#else
    timeval tv;
    tv.tv_sec = timeoutMs / 1000;
    tv.tv_usec = (timeoutMs % 1000) * 1000;
    return ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)) == 0;
#endif
}

void setBlocking(rx::Handle fd) {
    rx::SocketUtil::setNonBlocking(fd, false);
}

int readWithTimeout(rx::Handle fd, char* buffer, int length, int timeoutMs) {
    const bool ok = setRecvTimeout(fd, timeoutMs);
    if (!ok) {
        return -2;
    }
    const int n = rx::SocketUtil::recvData(fd, buffer, length);
    if (n > 0) {
        return n;
    }
    if (n == 0) {
        return -1;  // 对端关闭
    }
    const int error = rx::SocketUtil::lastError();
    if (rx::SocketUtil::wouldBlock(error)) {
        return 0;  // 超时
    }
#if defined(RX_PLATFORM_WINDOWS)
    // Windows 上 SO_RCVTIMEO 到期返回的是 WSAETIMEDOUT，而不是 WSAEWOULDBLOCK
    if (error == WSAETIMEDOUT) {
        return 0;
    }
#endif
    return -1;
}

bool readExact(rx::Handle fd, char* buffer, int length, int timeoutMs) {
    int offset = 0;
    while (offset < length) {
        const int n = readWithTimeout(fd, buffer + offset, length - offset,
                                      timeoutMs);
        if (n <= 0) {
            return false;
        }
        offset += n;
    }
    return true;
}

bool writeAll(rx::Handle fd, const void* data, std::size_t length) {
    const char* bytes = static_cast<const char*>(data);
    std::size_t offset = 0;
    while (offset < length) {
        const int n = rx::SocketUtil::sendData(
            fd, bytes + offset, static_cast<int>(length - offset));
        if (n > 0) {
            offset += static_cast<std::size_t>(n);
            continue;
        }
        if (n < 0 && rx::SocketUtil::interrupted(rx::SocketUtil::lastError())) {
            continue;
        }
        return false;
    }
    return true;
}

}  // namespace rxtest
