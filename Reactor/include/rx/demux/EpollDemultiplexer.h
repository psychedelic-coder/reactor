// =============================================================================
//  EpollDemultiplexer.h  —  基于 Linux epoll 的事件分离器
// =============================================================================
#pragma once

#include "rx/core/Config.h"
#include "rx/demux/Demultiplexer.h"

#if RX_HAVE_EPOLL

#include <sys/epoll.h>

#include <vector>

namespace rx {

class EpollDemultiplexer : public Demultiplexer {
public:
    static constexpr int kDefaultMaxEvents = 1024;

    EpollDemultiplexer();
    ~EpollDemultiplexer() override;

    bool init(std::string* error) override;
    bool addEvent(Handle fd, EventMask events) override;
    bool modifyEvent(Handle fd, EventMask events) override;
    bool removeEvent(Handle fd) override;
    int waitEvents(ReadyEvent* ready, int maxEvents, int timeoutMs) override;
    const char* name() const override { return "epoll"; }

private:
    // EventMask  <->  epoll 事件位的转换
    static std::uint32_t toEpollEvents(EventMask events);
    static EventMask fromEpollEvents(std::uint32_t events);

    int epollFd_;
    // 就绪事件缓冲区：init 时一次性分配，事件循环中反复复用，不产生额外分配
    std::vector<struct epoll_event> epollEvents_;
};

}  // namespace rx

#endif  // RX_HAVE_EPOLL
