// =============================================================================
//  WakeupPipe.h  —  事件循环唤醒通道
//
//  为什么需要它？
//    从 Reactor 线程之外（主 Reactor / 线程池 / 信号处理函数）往某个子 Reactor
//    投递任务时，该 Reactor 可能正阻塞在 epoll_wait / select 上。必须有一个
//    "可读事件" 把它叫醒，否则任务要等到下一个网络事件才会被执行。
//
//  实现：
//    Linux   -> eventfd（最轻量，一个 fd 搞定，读写都是 8 字节计数）
//    Windows -> 用 loopback 回环 socket 对模拟 socketpair（Winsock 没有 pipe2）
//    其他    -> pipe + O_NONBLOCK
// =============================================================================
#pragma once

#include "rx/core/Config.h"
#include "rx/net/SocketUtil.h"

#include <string>

namespace rx {

class WakeupPipe {
public:
    WakeupPipe();
    ~WakeupPipe();

    bool init(std::string* error);
    void close();

    // 供事件分离器注册 "可读" 事件的句柄
    Handle readHandle() const { return readFd_; }

    // 唤醒事件循环（可在任意线程调用，内部只有一个 write，不会阻塞）
    void notify();

    // 清空唤醒计数（只能在事件循环所属线程调用）
    void drain();

    WakeupPipe(const WakeupPipe&) = delete;
    WakeupPipe& operator=(const WakeupPipe&) = delete;

private:
    Handle readFd_;
    Handle writeFd_;
#if defined(__linux__)
    int eventFd_;
#endif
};

}  // namespace rx
