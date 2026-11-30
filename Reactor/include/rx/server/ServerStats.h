// =============================================================================
//  ServerStats.h  —  服务端运行统计（无锁，全部用原子变量）
//  仅在演示/压测时使用，不影响 Reactor 主流程。
// =============================================================================
#pragma once

#include "rx/core/Config.h"

#include <atomic>
#include <cstdint>

namespace rx {

struct ServerStats {
    std::atomic<std::uint64_t> accepted{0};    // 累计接受的连接数
    std::atomic<std::uint64_t> closed{0};      // 累计关闭的连接数
    std::atomic<std::uint64_t> active{0};      // 当前活跃连接数
    std::atomic<std::uint64_t> messagesIn{0};  // 收到的完整消息数
    std::atomic<std::uint64_t> messagesOut{0}; // 发出的完整消息数
    std::atomic<std::uint64_t> bytesIn{0};     // 收到字节数
    std::atomic<std::uint64_t> bytesOut{0};    // 发出字节数
    std::atomic<std::uint64_t> rejected{0};    // 因过载被拒绝的连接数
};

}  // namespace rx
