// =============================================================================
//  Demultiplexer.h  —  事件分离器（Event Demultiplexer）抽象接口
//
//  对应 Reactor 模型中的 "事件分离器" 角色：
//    负责向操作系统注册/修改/移除感兴趣的 I/O 事件，
//    并在事件就绪时把 (fd, 事件掩码) 列表一次性返回给 Reactor。
//
//  抽象出这层接口的好处：
//    · Linux  -> EpollDemultiplexer（O(1) 取就绪事件，无 1024 限制）
//    · 其他    -> SelectDemultiplexer（可移植，便于 Windows 上编译验证）
//    · 上层 Reactor 完全不关心底层是 epoll 还是 select
// =============================================================================
#pragma once

#include "rx/core/Config.h"
#include "rx/net/SocketUtil.h"

#include <cstdint>
#include <memory>
#include <string>

namespace rx {

// 事件掩码：用位表示"对哪些事件感兴趣"
using EventMask = std::uint32_t;

constexpr EventMask kEventNone  = 0u;
constexpr EventMask kEventRead  = 1u << 0;  // 可读（含 listener 可 accept）
constexpr EventMask kEventWrite = 1u << 1;  // 可写
constexpr EventMask kEventError = 1u << 2;  // 出错
constexpr EventMask kEventHup   = 1u << 3;  // 对端挂断

// 一次 wait 返回的就绪事件
struct ReadyEvent {
    Handle fd = kInvalidHandle;
    EventMask events = kEventNone;
};

// ---------------------------------------------------------------------------
// 抽象基类
// ---------------------------------------------------------------------------
class Demultiplexer {
public:
    virtual ~Demultiplexer() = default;

    // 创建底层句柄（epoll_create / 空实现）
    virtual bool init(std::string* error) = 0;

    // 注册新 fd 及其感兴趣的事件
    virtual bool addEvent(Handle fd, EventMask events) = 0;

    // 修改已注册 fd 的事件集合
    virtual bool modifyEvent(Handle fd, EventMask events) = 0;

    // 移除 fd
    virtual bool removeEvent(Handle fd) = 0;

    // 等待事件就绪
    //   ready      : 调用方提供的缓冲区（复用，避免每轮 new）
    //   maxEvents  : 缓冲区容量
    //   timeoutMs  : <0 表示永久阻塞；0 表示立即返回
    //   返回        : 就绪事件个数；0 表示超时；-1 表示出错（errno 见 SocketUtil）
    virtual int waitEvents(ReadyEvent* ready, int maxEvents, int timeoutMs) = 0;

    // 底层实现名称，用于日志
    virtual const char* name() const = 0;
};

// ---------------------------------------------------------------------------
// 工厂
// ---------------------------------------------------------------------------
enum class DemuxKind {
    kAuto,    // Linux 优先 epoll，其余用 select
    kEpoll,   // 强制 epoll（非 Linux 平台会失败）
    kSelect,  // 强制 select
};

bool isEpollAvailable();

// 创建事件分离器；失败时返回 nullptr 并填充 error
std::unique_ptr<Demultiplexer> createDemultiplexer(DemuxKind kind,
                                                    std::string* error);

}  // namespace rx
