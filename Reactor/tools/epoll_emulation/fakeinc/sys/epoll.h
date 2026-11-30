// 仅用于在 Windows 上做“语法/类型”检查的假 epoll 头文件。
// 不属于交付物，只放在 _tools 下，用来确认 EpollDemultiplexer.cpp 能在
// 真实 Linux 头文件下通过编译（常量与结构布局与 Linux 一致）。
#pragma once

#include <cstdint>

struct epoll_event {
    std::uint32_t events;
    union {
        void* ptr;
        int fd;
        std::uint32_t u32;
        std::uint64_t u64;
    } data;
};

// 与 Linux 完全一致的取值
#define EPOLLIN      0x001u
#define EPOLLPRI     0x002u
#define EPOLLOUT     0x004u
#define EPOLLERR     0x008u
#define EPOLLHUP     0x010u
#define EPOLLRDHUP   0x2000u
#define EPOLLET      (1u << 31)
#define EPOLLONESHOT (1u << 30)

#define EPOLL_CTL_ADD 1
#define EPOLL_CTL_DEL 2
#define EPOLL_CTL_MOD 3

#define EPOLL_CLOEXEC 02000000

typedef union epoll_data {
    void* ptr;
    int fd;
    std::uint32_t u32;
    std::uint64_t u64;
} epoll_data_t;

extern "C" {
int epoll_create1(int flags);
int epoll_ctl(int epfd, int op, int fd, struct epoll_event* event);
int epoll_wait(int epfd, struct epoll_event* events, int maxevents, int timeout);
}
