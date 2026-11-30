// =============================================================================
//  EpollDemultiplexer.cpp  —  epoll 后端
//
//  关键点：
//    · 一个 Reactor 对应一个 epoll 实例（EPOLL_CLOEXEC）；
//    · epoll_ctl 的四种操作分别对应 add / modify / remove；
//    · data.fd 直接携带句柄，wait 返回后不需要额外的 map 查找；
//    · 就绪事件缓冲区在 init 时一次分配，循环内复用。
// =============================================================================
#include "rx/demux/EpollDemultiplexer.h"

#if RX_HAVE_EPOLL

#include "rx/core/Logger.h"
#include "rx/net/SocketUtil.h"

#include <unistd.h>

#include <cerrno>
#include <cstring>

namespace rx {

namespace {
// EPOLLRDHUP 需要 _GNU_SOURCE，某些环境可能没有定义，做一次兼容
#ifndef EPOLLRDHUP
constexpr std::uint32_t kRdhup = 0u;
#else
constexpr std::uint32_t kRdhup = EPOLLRDHUP;
#endif
}  // namespace

EpollDemultiplexer::EpollDemultiplexer() : epollFd_(-1) {}

EpollDemultiplexer::~EpollDemultiplexer() {
    if (epollFd_ >= 0) {
        ::close(epollFd_);
        epollFd_ = -1;
    }
}

bool EpollDemultiplexer::init(std::string* error) {
    // EPOLL_CLOEXEC：fork + exec 后自动关闭，避免句柄泄漏到子进程
    epollFd_ = ::epoll_create1(EPOLL_CLOEXEC);
    if (epollFd_ < 0) {
        if (error != nullptr) {
            *error = std::string("epoll_create1 失败: ") +
                     SocketUtil::errorString(errno);
        }
        return false;
    }
    epollEvents_.resize(static_cast<std::size_t>(kDefaultMaxEvents));
    return true;
}

std::uint32_t EpollDemultiplexer::toEpollEvents(EventMask events) {
    std::uint32_t epollEvents = 0;
    if ((events & kEventRead) != 0u) {
        epollEvents |= EPOLLIN;
    }
    if ((events & kEventWrite) != 0u) {
        epollEvents |= EPOLLOUT;
    }
    // EPOLLERR / EPOLLHUP 属于"总是会被上报"的事件，无需显式注册
    return epollEvents;
}

EventMask EpollDemultiplexer::fromEpollEvents(std::uint32_t events) {
    EventMask mask = kEventNone;
    if ((events & (EPOLLIN | kRdhup | EPOLLHUP | EPOLLPRI)) != 0u) {
        mask |= kEventRead;
    }
    if ((events & EPOLLOUT) != 0u) {
        mask |= kEventWrite;
    }
    if ((events & EPOLLERR) != 0u) {
        mask |= kEventError;
    }
    if ((events & (kRdhup | EPOLLHUP)) != 0u) {
        mask |= kEventHup;
    }
    return mask;
}

bool EpollDemultiplexer::addEvent(Handle fd, EventMask events) {
    struct epoll_event ev;
    std::memset(&ev, 0, sizeof(ev));
    ev.events = toEpollEvents(events);
    ev.data.fd = fd;  // 用 data.fd 回传句柄
    if (::epoll_ctl(epollFd_, EPOLL_CTL_ADD, fd, &ev) != 0) {
        RX_ERROR("epoll_ctl(ADD) 失败 fd=%d: %s", fd,
                 SocketUtil::errorString(errno).c_str());
        return false;
    }
    return true;
}

bool EpollDemultiplexer::modifyEvent(Handle fd, EventMask events) {
    struct epoll_event ev;
    std::memset(&ev, 0, sizeof(ev));
    ev.events = toEpollEvents(events);
    ev.data.fd = fd;
    if (::epoll_ctl(epollFd_, EPOLL_CTL_MOD, fd, &ev) != 0) {
        RX_ERROR("epoll_ctl(MOD) 失败 fd=%d: %s", fd,
                 SocketUtil::errorString(errno).c_str());
        return false;
    }
    return true;
}

bool EpollDemultiplexer::removeEvent(Handle fd) {
    // Linux 2.6.9 之后 EPOLL_CTL_DEL 的 event 参数允许为 nullptr
    if (::epoll_ctl(epollFd_, EPOLL_CTL_DEL, fd, nullptr) != 0) {
        RX_ERROR("epoll_ctl(DEL) 失败 fd=%d: %s", fd,
                 SocketUtil::errorString(errno).c_str());
        return false;
    }
    return true;
}

int EpollDemultiplexer::waitEvents(ReadyEvent* ready, int maxEvents,
                                   int timeoutMs) {
    if (ready == nullptr || maxEvents <= 0 || epollEvents_.empty()) {
        return 0;
    }

    // 复用成员缓冲区，事件循环中零分配
    int capacity = maxEvents;
    if (capacity > static_cast<int>(epollEvents_.size())) {
        capacity = static_cast<int>(epollEvents_.size());
    }

    int count;
    do {
        count = ::epoll_wait(epollFd_, epollEvents_.data(), capacity, timeoutMs);
    } while (count < 0 && errno == EINTR);

    if (count < 0) {
        return -1;
    }

    for (int i = 0; i < count; ++i) {
        ready[i].fd = epollEvents_[static_cast<std::size_t>(i)].data.fd;
        ready[i].events =
            fromEpollEvents(epollEvents_[static_cast<std::size_t>(i)].events);
    }
    return count;
}

}  // namespace rx

#endif  // RX_HAVE_EPOLL
