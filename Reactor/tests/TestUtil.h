// =============================================================================
//  TestUtil.h  —  测试辅助：本机连通套接字对、带超时的读写
//
//  Reactor 这类代码的"单元"边界其实是 fd：
//  只要给一对已连通的 socket，就能在没有真实网络的情况下驱动完整的读写路径。
// =============================================================================
#pragma once

#include "rx/core/Config.h"
#include "rx/net/SocketUtil.h"

#include <cstddef>

namespace rxtest {

// 建立一条 127.0.0.1 上的回环 TCP 连接
//   clientFd : 测试侧使用（阻塞 + 接收超时），用于模拟"客户端"
//   serverFd : 交给被测代码使用（非阻塞），用于模拟"服务端连接"
bool makeConnectedPair(rx::Handle* clientFd, rx::Handle* serverFd);

// 给 fd 设置接收超时，避免测试用例永久阻塞
bool setRecvTimeout(rx::Handle fd, int timeoutMs);

// 尽可能多地读，直到超时或读满 len
//   返回 >0 读到的字节数；0 表示超时无数据；<0 表示对端关闭/出错
int readWithTimeout(rx::Handle fd, char* buffer, int length, int timeoutMs);

// 一次读完 length 字节（超时返回 false）
bool readExact(rx::Handle fd, char* buffer, int length, int timeoutMs);

// 循环写，直到全部写完
bool writeAll(rx::Handle fd, const void* data, std::size_t length);

// 把 fd 设为阻塞模式（测试侧读数据时更简单）
void setBlocking(rx::Handle fd);

}  // namespace rxtest
