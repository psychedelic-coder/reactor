// =============================================================================
//  WakeupPipe.cpp
// =============================================================================
#include "rx/net/WakeupPipe.h"

#include "rx/core/Logger.h"
#include "rx/net/SocketUtil.h"

#include <cerrno>
#include <cstring>

#if defined(__linux__)
#  include <sys/eventfd.h>
#  include <unistd.h>
#elif !defined(RX_PLATFORM_WINDOWS)
#  include <fcntl.h>
#  include <unistd.h>
#endif

namespace rx {

WakeupPipe::WakeupPipe()
    : readFd_(kInvalidHandle), writeFd_(kInvalidHandle)
#if defined(__linux__)
      , eventFd_(-1)
#endif
{
}

WakeupPipe::~WakeupPipe() {
    close();
}

// ===========================================================================
//  Linux：eventfd
// ===========================================================================
#if defined(__linux__)

bool WakeupPipe::init(std::string* error) {
    eventFd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (eventFd_ < 0) {
        if (error != nullptr) {
            *error = std::string("eventfd 失败: ") +
                     SocketUtil::errorString(errno);
        }
        return false;
    }
    readFd_ = eventFd_;
    writeFd_ = eventFd_;
    return true;
}

void WakeupPipe::close() {
    if (eventFd_ >= 0) {
        ::close(eventFd_);
        eventFd_ = -1;
    }
    readFd_ = kInvalidHandle;
    writeFd_ = kInvalidHandle;
}

void WakeupPipe::notify() {
    if (eventFd_ < 0) {
        return;
    }
    std::uint64_t one = 1;
    ssize_t n;
    do {
        n = ::write(eventFd_, &one, sizeof(one));
    } while (n < 0 && errno == EINTR);
    // EAGAIN 表示计数器已到上限（2^64-2），说明唤醒已积压，忽略即可
}

void WakeupPipe::drain() {
    if (eventFd_ < 0) {
        return;
    }
    std::uint64_t value = 0;
    // eventfd 读取一次即把计数器清零，读到 EAGAIN 说明已排空
    while (::read(eventFd_, &value, sizeof(value)) > 0) {
    }
}

// ===========================================================================
//  Windows：用回环 socket 对模拟 socketpair
// ===========================================================================
#elif defined(RX_PLATFORM_WINDOWS)

bool WakeupPipe::init(std::string* error) {
    Handle listener = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (listener == kInvalidHandle) {
        if (error != nullptr) {
            *error = "创建唤醒 listener 失败";
        }
        return false;
    }

    InetAddress addr = SocketUtil::makeAddress("127.0.0.1", 0);
    bool ok = ::bind(listener, reinterpret_cast<const ::sockaddr*>(&addr),
                     static_cast<SockLen>(sizeof(addr))) == 0;
    ok = ok && ::listen(listener, 1) == 0;

    InetAddress bound;
    SockLen len = static_cast<SockLen>(sizeof(bound));
    ok = ok && ::getsockname(listener, reinterpret_cast<::sockaddr*>(&bound),
                             &len) == 0;

    Handle writer = kInvalidHandle;
    if (ok) {
        writer = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
        ok = writer != kInvalidHandle &&
             ::connect(writer, reinterpret_cast<const ::sockaddr*>(&bound),
                       static_cast<SockLen>(sizeof(bound))) == 0;
    }

    Handle reader = kInvalidHandle;
    if (ok) {
        InetAddress peer;
        reader = SocketUtil::accept(listener, &peer);
        ok = reader != kInvalidHandle;
    }

    SocketUtil::closeSocket(listener);

    if (!ok) {
        if (writer != kInvalidHandle) {
            SocketUtil::closeSocket(writer);
        }
        if (reader != kInvalidHandle) {
            SocketUtil::closeSocket(reader);
        }
        if (error != nullptr) {
            *error = "创建唤醒 socket 对失败";
        }
        return false;
    }

    SocketUtil::setNonBlocking(reader, true);
    SocketUtil::setNonBlocking(writer, true);
    readFd_ = reader;
    writeFd_ = writer;
    return true;
}

void WakeupPipe::close() {
    if (readFd_ != kInvalidHandle) {
        SocketUtil::closeSocket(readFd_);
        readFd_ = kInvalidHandle;
    }
    if (writeFd_ != kInvalidHandle) {
        SocketUtil::closeSocket(writeFd_);
        writeFd_ = kInvalidHandle;
    }
}

void WakeupPipe::notify() {
    if (writeFd_ == kInvalidHandle) {
        return;
    }
    const char one = 'x';
    ::send(writeFd_, &one, 1, 0);  // 非阻塞，EAGAIN 说明已积压，忽略
}

void WakeupPipe::drain() {
    if (readFd_ == kInvalidHandle) {
        return;
    }
    char buf[256];
    for (;;) {
        const int n = ::recv(readFd_, buf, sizeof(buf), 0);
        if (n > 0) {
            continue;
        }
        if (n == 0) {
            break;  // 对端关闭
        }
        if (SocketUtil::wouldBlock(SocketUtil::lastError())) {
            break;
        }
        break;
    }
}

// ===========================================================================
//  其他 POSIX：pipe
// ===========================================================================
#else

bool WakeupPipe::init(std::string* error) {
    int fds[2] = {-1, -1};
#if defined(__linux__)
    if (::pipe(fds) != 0) {
#else
    if (::pipe(fds) != 0) {
#endif
        if (error != nullptr) {
            *error = std::string("pipe 失败: ") +
                     SocketUtil::errorString(errno);
        }
        return false;
    }
    readFd_ = fds[0];
    writeFd_ = fds[1];
    SocketUtil::setNonBlocking(readFd_, true);
    SocketUtil::setNonBlocking(writeFd_, true);
    return true;
}

void WakeupPipe::close() {
    if (readFd_ != kInvalidHandle) {
        ::close(readFd_);
        readFd_ = kInvalidHandle;
    }
    if (writeFd_ != kInvalidHandle) {
        ::close(writeFd_);
        writeFd_ = kInvalidHandle;
    }
}

void WakeupPipe::notify() {
    if (writeFd_ == kInvalidHandle) {
        return;
    }
    const char one = 'x';
    ssize_t n;
    do {
        n = ::write(writeFd_, &one, 1);
    } while (n < 0 && errno == EINTR);
}

void WakeupPipe::drain() {
    if (readFd_ == kInvalidHandle) {
        return;
    }
    char buf[256];
    for (;;) {
        const ssize_t n = ::read(readFd_, buf, sizeof(buf));
        if (n > 0) {
            continue;
        }
        break;
    }
}

#endif

}  // namespace rx
