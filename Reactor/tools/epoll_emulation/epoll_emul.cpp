// =============================================================================
//  epoll_emul.cpp  —  用 select 模拟 epoll 内核接口（仅用于本地验证，不交付）
//
//  目的：Windows 上没有 epoll，但可以模拟出与 Linux 一致的语义
//        （水平触发 + data.fd 回传），从而让真正的 EpollDemultiplexer
//        代码在这台机器上被完整地执行到，验证事件掩码转换、注册/修改/移除、
//        就绪事件回填等逻辑是否正确。
// =============================================================================
#include <sys/epoll.h>

#include <winsock2.h>

#include <cerrno>
#include <cstring>
#include <map>
#include <vector>

namespace {

struct EpollInstance {
    std::map<int, std::uint32_t> interests;  // fd -> epoll 事件位
};

std::map<int, EpollInstance*> g_instances;
int g_nextEpollFd = 5000;

}  // namespace

extern "C" {

int epoll_create1(int /*flags*/) {
    const int fd = g_nextEpollFd++;
    g_instances[fd] = new EpollInstance();
    return fd;
}

int epoll_ctl(int epfd, int op, int fd, struct epoll_event* event) {
    auto it = g_instances.find(epfd);
    if (it == g_instances.end()) {
        errno = EBADF;
        return -1;
    }
    EpollInstance* inst = it->second;

    if (op == EPOLL_CTL_ADD) {
        if (inst->interests.count(fd) != 0) {
            errno = EEXIST;
            return -1;
        }
        inst->interests[fd] = event != nullptr ? event->events : 0u;
        return 0;
    }
    if (op == EPOLL_CTL_MOD) {
        if (inst->interests.count(fd) == 0) {
            errno = ENOENT;
            return -1;
        }
        inst->interests[fd] = event != nullptr ? event->events : 0u;
        return 0;
    }
    if (op == EPOLL_CTL_DEL) {
        // 与 Linux 一致：event 参数允许为 nullptr
        if (inst->interests.erase(fd) == 0) {
            errno = ENOENT;
            return -1;
        }
        return 0;
    }
    errno = EINVAL;
    return -1;
}

int epoll_wait(int epfd, struct epoll_event* events, int maxevents,
               int timeout) {
    auto it = g_instances.find(epfd);
    if (it == g_instances.end()) {
        errno = EBADF;
        return -1;
    }
    EpollInstance* inst = it->second;

    if (inst->interests.empty() || maxevents <= 0) {
        if (timeout > 0) {
            Sleep(static_cast<DWORD>(timeout));
        }
        return 0;
    }

    fd_set readSet;
    fd_set writeSet;
    fd_set errSet;
    FD_ZERO(&readSet);
    FD_ZERO(&writeSet);
    FD_ZERO(&errSet);

    int maxFd = 0;
    for (const auto& item : inst->interests) {
        if ((item.second & EPOLLIN) != 0u) {
            FD_SET(item.first, &readSet);
        }
        if ((item.second & EPOLLOUT) != 0u) {
            FD_SET(item.first, &writeSet);
        }
        FD_SET(item.first, &errSet);
        if (item.first > maxFd) {
            maxFd = item.first;
        }
    }

    timeval tv;
    timeval* tvPtr = nullptr;
    if (timeout >= 0) {
        tv.tv_sec = timeout / 1000;
        tv.tv_usec = (timeout % 1000) * 1000;
        tvPtr = &tv;
    }

    const int ready = ::select(maxFd + 1, &readSet, &writeSet, &errSet, tvPtr);
    if (ready < 0) {
        return -1;
    }
    if (ready == 0) {
        return 0;
    }

    int count = 0;
    for (const auto& item : inst->interests) {
        const int fd = item.first;
        std::uint32_t revents = 0;
        if (FD_ISSET(fd, &readSet)) {
            revents |= EPOLLIN;
        }
        if (FD_ISSET(fd, &writeSet)) {
            revents |= EPOLLOUT;
        }
        if (FD_ISSET(fd, &errSet)) {
            revents |= EPOLLERR;
        }
        if (revents == 0) {
            continue;
        }
        events[count].events = revents;
        events[count].data.fd = fd;  // 与 Linux 的 data.fd 语义一致
        ++count;
        if (count >= maxevents) {
            break;
        }
    }
    return count;
}

}  // extern "C"
