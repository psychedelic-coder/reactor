// =============================================================================
//  Buffer.h  —  应用层缓冲区
//
//  为什么需要应用层缓冲区？
//    非阻塞 socket 的 recv/send 都是"可能只完成一部分"的：
//      · 读：一次 recv 可能拿到半个请求，需要攒够完整报文再处理；
//      · 写：内核发送缓冲区满时 send 返回 EAGAIN，剩余数据必须暂存，
//             等 socket 可写（EPOLLOUT）再续发。
//  设计上参考 muduo 的 Buffer：
//      | 已读区域 | 可读数据 | 可写空闲 | 可扩充 |
//                 ^         ^
//              readIndex_  writeIndex_
// =============================================================================
#pragma once

#include "rx/core/Config.h"

#include <cstddef>
#include <cstring>
#include <string>
#include <vector>

namespace rx {

class Buffer {
public:
    static constexpr std::size_t kInitialSize = 1024;

    explicit Buffer(std::size_t initialSize = kInitialSize)
        : data_(initialSize) {}

    // --- 状态查询 ---
    std::size_t readableBytes() const { return writeIndex_ - readIndex_; }
    std::size_t writableBytes() const { return data_.size() - writeIndex_; }
    std::size_t prependableBytes() const { return readIndex_; }
    bool empty() const { return readableBytes() == 0; }

    // --- 读取 ---
    const char* peek() const { return data_.data() + readIndex_; }

    // 查找某个字符，返回其下标；找不到返回 npos
    static constexpr std::size_t npos = static_cast<std::size_t>(-1);
    std::size_t find(char ch) const {
        for (std::size_t i = readIndex_; i < writeIndex_; ++i) {
            if (data_[i] == ch) {
                return i - readIndex_;
            }
        }
        return npos;
    }

    // 取出 len 字节（从可读区头部移除），返回拷贝出的字符串
    std::string retrieveAsString(std::size_t len) {
        if (len > readableBytes()) {
            len = readableBytes();
        }
        std::string result(peek(), len);
        retrieve(len);
        return result;
    }

    std::string retrieveAllAsString() { return retrieveAsString(readableBytes()); }

    void retrieve(std::size_t len) {
        if (len >= readableBytes()) {
            retrieveAll();
            return;
        }
        readIndex_ += len;
    }

    void retrieveAll() {
        readIndex_ = 0;
        writeIndex_ = 0;
    }

    // --- 写入 ---
    void append(const void* data, std::size_t len) {
        if (len == 0) {
            return;
        }
        ensureWritable(len);
        std::memcpy(data_.data() + writeIndex_, data, len);
        writeIndex_ += len;
    }

    void append(const std::string& str) { append(str.data(), str.size()); }

    void append(const char* str) { append(str, std::strlen(str)); }

    // 保证至少 len 字节可写空间；必要时搬移或扩容
    void ensureWritable(std::size_t len) {
        if (writableBytes() >= len) {
            return;
        }
        // 把已读数据挤掉，腾出空间
        const std::size_t readable = readableBytes();
        if (prependableBytes() + writableBytes() >= len) {
            if (readable > 0) {
                std::memmove(data_.data(), data_.data() + readIndex_, readable);
            }
            readIndex_ = 0;
            writeIndex_ = readable;
            return;
        }
        // 空间仍不够，扩容到 2 倍以上，避免反复分配
        std::size_t newSize = data_.size() * 2;
        while (newSize < readable + len) {
            newSize *= 2;
        }
        std::vector<char> bigger(newSize);
        if (readable > 0) {
            std::memcpy(bigger.data(), data_.data() + readIndex_, readable);
        }
        data_.swap(bigger);
        readIndex_ = 0;
        writeIndex_ = readable;
    }

    void swap(Buffer& other) {
        data_.swap(other.data_);
        std::swap(readIndex_, other.readIndex_);
        std::swap(writeIndex_, other.writeIndex_);
    }

private:
    std::vector<char> data_;
    std::size_t readIndex_ = 0;
    std::size_t writeIndex_ = 0;
};

}  // namespace rx
