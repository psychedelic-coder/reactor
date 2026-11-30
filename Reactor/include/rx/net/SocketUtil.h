// =============================================================================
//  SocketUtil.h  —  socket 相关的跨平台封装
//
//  Reactor 只关心"句柄 + 事件"，但不同平台的 socket 类型/错误码/关闭方式
//  都不一样，因此统一收口到这里：
//    Linux/macOS : int fd, errno, close()
//    Windows     : SOCKET, WSAGetLastError(), closesocket()
// =============================================================================
#pragma once

#include "rx/core/Config.h"

#include <cstdint>
#include <string>

#if defined(RX_PLATFORM_WINDOWS)
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  include <winsock2.h>
#  include <ws2tcpip.h>
#else
#  include <arpa/inet.h>
#  include <netinet/in.h>
#  include <netinet/tcp.h>
#  include <sys/socket.h>
#  include <sys/types.h>
#  include <unistd.h>
#endif

namespace rx {

// ---------------------------------------------------------------------------
// 句柄类型
//    Linux  -> int（即文件描述符）
//    Windows-> SOCKET（本质是内核对象句柄，强制转 int 会截断，故直接使用）
// ---------------------------------------------------------------------------
#if defined(RX_PLATFORM_WINDOWS)
using Handle = SOCKET;
constexpr Handle kInvalidHandle = INVALID_SOCKET;
using SockLen = int;
#else
using Handle = int;
constexpr Handle kInvalidHandle = -1;
using SockLen = socklen_t;
#endif

// 地址结构（统一用 IPv4，够用且简单）
using InetAddress = ::sockaddr_in;

namespace SocketUtil {

// 进程级初始化/清理：Windows 需要 WSAStartup，POSIX 下忽略 SIGPIPE
bool startup();
void cleanup();

// 创建 TCP socket
Handle createTcpSocket();

// 非阻塞 / 地址复用 / 端口复用 / Nagle / 保活
bool setNonBlocking(Handle fd, bool enable);
bool setReuseAddr(Handle fd, bool enable);
bool setReusePort(Handle fd, bool enable);
bool setTcpNoDelay(Handle fd, bool enable);
bool setKeepAlive(Handle fd, bool enable);

// bind + listen，成功返回 true
bool bindAndListen(Handle fd, const std::string& ip, std::uint16_t port,
                   int backlog);

// accept，返回新连接句柄；失败返回 kInvalidHandle
Handle accept(Handle listenFd, InetAddress* peer);

// connect（阻塞或非阻塞均可，这里只做阻塞连接，用于客户端/自连接唤醒管道）
Handle connectTo(const std::string& ip, std::uint16_t port, std::string* error);

// 收发：返回值语义与 POSIX 一致（>0 字节数，0 对端关闭，<0 出错）
int recvData(Handle fd, void* buffer, int length);
int sendData(Handle fd, const void* buffer, int length);

// 关闭句柄
void closeSocket(Handle fd);

// 最近一次错误码
int lastError();

// 错误码分类：这些在不同平台上的取值完全不同，必须统一判断
bool wouldBlock(int error);
bool interrupted(int error);
bool inProgress(int error);
bool connectionReset(int error);

// 错误码转字符串
std::string errorString(int error);

// 格式化地址，形如 "127.0.0.1:9527"
std::string addressToString(const InetAddress& addr);
InetAddress makeAddress(const std::string& ip, std::uint16_t port);

}  // namespace SocketUtil
}  // namespace rx
