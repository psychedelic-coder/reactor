// =============================================================================
//  SelectDemultiplexer.h  —  基于 select 的事件分离器（可移植后端）
//
//  作用：
//    1. 非 Linux 平台（如 Windows）的验证后端；
//    2. 与 epoll 版本共用同一套 Reactor 逻辑，方便对比学习。
//
//  性能说明（为什么生产环境用 epoll）：
//    select 每次调用都要把整个 fd 集合从用户态拷到内核态，返回后还要 O(n)
//    遍历所有 fd 才知道谁就绪，且受 FD_SETSIZE（通常 1024）限制；
//    而 epoll 只在注册时陷入内核一次，就绪事件由内核回填，复杂度只与
//    "就绪个数" 相关。因此 select 仅作为兼容后端。
// =============================================================================
#pragma once

#include "rx/core/Config.h"
#include "rx/demux/Demultiplexer.h"

#include <unordered_map>

namespace rx {

class SelectDemultiplexer : public Demultiplexer {
public:
    SelectDemultiplexer();
    ~SelectDemultiplexer() override;

    bool init(std::string* error) override;
    bool addEvent(Handle fd, EventMask events) override;
    bool modifyEvent(Handle fd, EventMask events) override;
    bool removeEvent(Handle fd) override;
    int waitEvents(ReadyEvent* ready, int maxEvents, int timeoutMs) override;
    const char* name() const override { return "select"; }

private:
    // fd -> 感兴趣的事件掩码；每次 wait 时据此重建 fd_set
    std::unordered_map<Handle, EventMask> masks_;
    Handle maxFd_;
};

}  // namespace rx
