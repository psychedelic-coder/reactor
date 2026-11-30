// =============================================================================
//  SelectDemultiplexer.cpp  —  select 后端
//
//  实现要点：
//    · 维护 fd -> 事件掩码 的映射表（masks_）；
//    · 每次 wait 都按映射表重建三个 fd_set（select 会在返回时修改集合，
//      所以无法像 epoll 那样"注册一次、长期有效"）；
//    · 错误事件（exceptfds）总是被监控；
//    · 受 FD_SETSIZE 限制，注册数超过上限时直接报错，避免越界写。
// =============================================================================
#include "rx/demux/SelectDemultiplexer.h"

#include "rx/core/Logger.h"
#include "rx/net/SocketUtil.h"

#include <algorithm>
#include <cerrno>
#include <cstring>

#if !defined(RX_PLATFORM_WINDOWS)
#  include <sys/select.h>
#endif

namespace rx {

SelectDemultiplexer::SelectDemultiplexer() : maxFd_(kInvalidHandle) {}

SelectDemultiplexer::~SelectDemultiplexer() = default;

bool SelectDemultiplexer::init(std::string* error) {
    (void)error;
    masks_.clear();
    maxFd_ = kInvalidHandle;
    return true;
}

bool SelectDemultiplexer::addEvent(Handle fd, EventMask events) {
    if (masks_.find(fd) == masks_.end() &&
        masks_.size() >= static_cast<std::size_t>(FD_SETSIZE)) {
        RX_ERROR("select 后端注册的 fd 数量已达 FD_SETSIZE=%d 上限", FD_SETSIZE);
        return false;
    }
    masks_[fd] = events;
    if (maxFd_ == kInvalidHandle || fd > maxFd_) {
        maxFd_ = fd;
    }
    return true;
}

bool SelectDemultiplexer::modifyEvent(Handle fd, EventMask events) {
    auto it = masks_.find(fd);
    if (it == masks_.end()) {
        // 未注册时退化为注册，语义更宽容
        return addEvent(fd, events);
    }
    it->second = events;
    return true;
}

bool SelectDemultiplexer::removeEvent(Handle fd) {
    auto it = masks_.find(fd);
    if (it == masks_.end()) {
        return false;
    }
    masks_.erase(it);
    if (fd == maxFd_) {
        // 重新计算当前最大 fd（select 的第一个参数需要它）
        maxFd_ = kInvalidHandle;
        for (const auto& item : masks_) {
            if (maxFd_ == kInvalidHandle || item.first > maxFd_) {
                maxFd_ = item.first;
            }
        }
    }
    return true;
}

int SelectDemultiplexer::waitEvents(ReadyEvent* ready, int maxEvents,
                                    int timeoutMs) {
    if (ready == nullptr || maxEvents <= 0) {
        return 0;
    }
    if (masks_.empty()) {
        // 没有任何注册时 select 的行为不统一（Windows 会直接返回错误），
        // 这里退化为睡眠，保证调用方不会忙等占满 CPU
        if (timeoutMs != 0) {
            platform::sleepMs(timeoutMs < 0 ? 10 : timeoutMs);
        }
        return 0;
    }

    fd_set readSet;
    fd_set writeSet;
    fd_set errSet;
    FD_ZERO(&readSet);
    FD_ZERO(&writeSet);
    FD_ZERO(&errSet);

    for (const auto& item : masks_) {
        const Handle fd = item.first;
        const EventMask mask = item.second;
        if ((mask & kEventRead) != 0u) {
            FD_SET(fd, &readSet);
        }
        if ((mask & kEventWrite) != 0u) {
            FD_SET(fd, &writeSet);
        }
        FD_SET(fd, &errSet);  // 错误事件默认始终关注
    }

    struct timeval tv;
    struct timeval* tvPtr = nullptr;
    if (timeoutMs >= 0) {
        tv.tv_sec = timeoutMs / 1000;
        tv.tv_usec = static_cast<long>(timeoutMs % 1000) * 1000L;
        tvPtr = &tv;
    }

    const int nfds = static_cast<int>(maxFd_) + 1;
    int count;
    do {
        count = ::select(nfds, &readSet, &writeSet, &errSet, tvPtr);
    } while (count < 0 && SocketUtil::interrupted(SocketUtil::lastError()));

    if (count < 0) {
        return -1;
    }
    if (count == 0) {
        return 0;
    }

    // 注意：这里不能按 FD_ISSET 遍历"所有可能的 fd"，只能按注册表遍历
    int readyCount = 0;
    for (const auto& item : masks_) {
        const Handle fd = item.first;
        EventMask mask = kEventNone;
        if (FD_ISSET(fd, &readSet)) {
            mask |= kEventRead;
        }
        if (FD_ISSET(fd, &writeSet)) {
            mask |= kEventWrite;
        }
        if (FD_ISSET(fd, &errSet)) {
            mask |= kEventError;
        }
        if (mask == kEventNone) {
            continue;
        }
        ready[readyCount].fd = fd;
        ready[readyCount].events = mask;
        ++readyCount;
        if (readyCount >= maxEvents) {
            break;
        }
    }
    return readyCount;
}

}  // namespace rx
