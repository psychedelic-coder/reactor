// =============================================================================
//  Demultiplexer.cpp  —  工厂实现
// =============================================================================
#include "rx/demux/Demultiplexer.h"

#include "rx/demux/EpollDemultiplexer.h"
#include "rx/demux/SelectDemultiplexer.h"

namespace rx {

bool isEpollAvailable() {
#if RX_HAVE_EPOLL
    return true;
#else
    return false;
#endif
}

std::unique_ptr<Demultiplexer> createDemultiplexer(DemuxKind kind,
                                                   std::string* error) {
    if (kind == DemuxKind::kEpoll && !isEpollAvailable()) {
        if (error != nullptr) {
            *error = "当前平台不支持 epoll";
        }
        return nullptr;
    }
    if (kind == DemuxKind::kSelect) {
        return std::unique_ptr<Demultiplexer>(new SelectDemultiplexer());
    }
#if RX_HAVE_EPOLL
    return std::unique_ptr<Demultiplexer>(new EpollDemultiplexer());
#else
    // 非 Linux 平台：kAuto / kEpoll 都退化为 select
    return std::unique_ptr<Demultiplexer>(new SelectDemultiplexer());
#endif
}

}  // namespace rx
