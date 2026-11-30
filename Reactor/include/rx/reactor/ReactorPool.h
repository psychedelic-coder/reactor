// =============================================================================
//  ReactorPool.h  —  从 Reactor 池（SubReactor 集合）
//
//  主从 Reactor 架构的核心构件之一：
//    创建 N 个 Reactor，每个跑在独立线程上，各自持有一个独立的事件分离器
//    （epoll 实例），互相之间没有任何共享状态；主 Reactor 通过 next()
//    以轮询方式为新连接挑选一个从 Reactor。
//
//  这样做的收益：
//    · accept 与读写解耦：主 Reactor 不会因为业务处理而延迟 accept；
//    · 连接按 Reactor 分片，天然把多核 CPU 用满；
//    · 同一连接的读写永远落在同一个线程，连接内部无需加锁。
// =============================================================================
#pragma once

#include "rx/core/Config.h"
#include "rx/core/Platform.h"
#include "rx/reactor/Reactor.h"

#include <atomic>
#include <cstddef>
#include <memory>
#include <string>
#include <vector>

namespace rx {

class ReactorPool {
public:
    ReactorPool(std::string prefix, int count, const ReactorConfig& config);
    ~ReactorPool();

    // 创建 count 个 Reactor 并初始化
    bool init(std::string* error);

    // 为每个 Reactor 启动一个 IO 线程
    bool start();

    // 请求所有 Reactor 退出并 join
    void stop();

    // 只发停止信号，不 join（可在信号处理函数中调用）
    void requestStopAll();

    // 轮询取下一个 Reactor（线程安全）
    std::shared_ptr<Reactor> next();

    std::shared_ptr<Reactor> at(std::size_t index) const;
    std::size_t size() const { return reactors_.size(); }
    bool started() const { return started_; }

    ReactorPool(const ReactorPool&) = delete;
    ReactorPool& operator=(const ReactorPool&) = delete;

private:
    std::string prefix_;
    int count_;
    ReactorConfig config_;

    std::vector<std::shared_ptr<Reactor>> reactors_;
    std::vector<std::unique_ptr<platform::Thread>> threads_;
    std::atomic<std::size_t> nextIndex_;
    bool started_;
};

}  // namespace rx
