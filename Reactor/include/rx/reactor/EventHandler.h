// =============================================================================
//  EventHandler.h  —  事件处理器抽象基类
//
//  对应 Reactor 模型中的 "Handler" 角色：
//    每个 Handler 绑定一个 fd，由 Reactor 在事件就绪时回调下面四个方法。
//    四个方法都是纯虚函数，子类必须实现（Acceptor / ConnectionHandler）。
//
//  线程模型约定（非常重要）：
//    handleRead / handleWrite / handleError / handleClose 只会在
//    该 Handler 所属 Reactor 的 IO 线程中被调用，因此子类内部无需加锁。
// =============================================================================
#pragma once

#include "rx/net/SocketUtil.h"

namespace rx {

class EventHandler {
public:
    virtual ~EventHandler() = default;

    // 返回关联的句柄（socket fd）
    virtual Handle getHandle() const = 0;

    // 可读：accept 新连接 / 读取数据
    virtual void handleRead() = 0;

    // 可写：续发缓冲区中的剩余数据
    virtual void handleWrite() = 0;

    // 出错：打印错误、准备清理
    virtual void handleError() = 0;

    // 关闭：注销事件、关闭 fd、释放资源
    virtual void handleClose() = 0;

    // 仅用于日志
    virtual const char* typeName() const { return "EventHandler"; }
};

}  // namespace rx
