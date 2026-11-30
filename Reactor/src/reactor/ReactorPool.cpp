// =============================================================================
//  ReactorPool.cpp
// =============================================================================
#include "rx/reactor/ReactorPool.h"

#include "rx/core/Logger.h"

#include <utility>

namespace rx {

ReactorPool::ReactorPool(std::string prefix, int count,
                         const ReactorConfig& config)
    : prefix_(std::move(prefix)),
      count_(count > 0 ? count : 1),
      config_(config),
      nextIndex_(0),
      started_(false) {}

ReactorPool::~ReactorPool() {
    stop();
}

bool ReactorPool::init(std::string* error) {
    if (!reactors_.empty()) {
        return true;
    }
    reactors_.reserve(static_cast<std::size_t>(count_));
    for (int i = 0; i < count_; ++i) {
        std::string name = prefix_ + "-" + std::to_string(i);
        std::shared_ptr<Reactor> reactor(new Reactor(i + 1, name));
        if (!reactor->init(config_, error)) {
            RX_ERROR("从 Reactor [%s] 初始化失败", name.c_str());
            reactors_.clear();
            return false;
        }
        reactors_.push_back(std::move(reactor));
    }
    RX_INFO("从 Reactor 池初始化完成，共 %d 个（demux=%s）", count_,
            reactors_.front()->demuxName());
    return true;
}

bool ReactorPool::start() {
    if (started_) {
        return true;
    }
    if (reactors_.empty()) {
        return false;
    }
    threads_.reserve(static_cast<unsigned long>(reactors_.size()));
    for (auto& reactor : reactors_) {
        // 按值捕获 shared_ptr，保证线程运行期间 Reactor 一定存活
        std::shared_ptr<Reactor> target = reactor;
        std::unique_ptr<platform::Thread> thread(new platform::Thread());
        thread->start([target]() { target->eventLoop(); });
        threads_.push_back(std::move(thread));
    }
    started_ = true;
    RX_INFO("从 Reactor 线程已全部启动（%lu 个）", static_cast<unsigned long>(reactors_.size()));
    return true;
}

void ReactorPool::requestStopAll() {
    for (auto& reactor : reactors_) {
        reactor->requestStop();
    }
}

void ReactorPool::stop() {
    if (!started_ && threads_.empty()) {
        return;
    }
    requestStopAll();
    for (auto& thread : threads_) {
        thread->join();
    }
    threads_.clear();
    started_ = false;
    RX_INFO("从 Reactor 线程已全部退出");
}

std::shared_ptr<Reactor> ReactorPool::next() {
    if (reactors_.empty()) {
        return nullptr;
    }
    // 轮询：保证连接在各从 Reactor 之间尽量均匀分布
    const std::size_t index =
        nextIndex_.fetch_add(1, std::memory_order_relaxed) % reactors_.size();
    return reactors_[index];
}

std::shared_ptr<Reactor> ReactorPool::at(std::size_t index) const {
    if (index >= reactors_.size()) {
        return nullptr;
    }
    return reactors_[index];
}

}  // namespace rx
