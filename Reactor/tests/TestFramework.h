// =============================================================================
//  TestFramework.h  —  极简单元测试框架（不引入 gtest/catch）
//
//  设计目标：零依赖、单文件、失败不中断（一条用例里的多个断言都会执行），
//  只要能编译这个工程就能跑测试。
//
//  用法：
//      RX_TEST(test_buffer_append) {
//          rx::Buffer buffer;
//          buffer.append("abc", 3);
//          RX_CHECK_EQ(buffer.readableBytes(), 3u);
//      }
//  所有 RX_TEST 会自动注册，main 里调用 rxtest::runAll() 即可。
// =============================================================================
#pragma once

#include <cstdio>
#include <string>
#include <type_traits>
#include <vector>

namespace rxtest {

using TestFn = void (*)();

struct TestCase {
    const char* name;
    TestFn fn;
};

// 用例注册表：RX_TEST 在静态初始化阶段把自己塞进来
class Registry {
public:
    static Registry& instance() {
        static Registry registry;
        return registry;
    }

    void add(const char* name, TestFn fn) { cases_.push_back(TestCase{name, fn}); }

    const std::vector<TestCase>& cases() const { return cases_; }

private:
    std::vector<TestCase> cases_;
};

// 每个用例的失败计数
inline int& currentFailures() {
    static int failures = 0;
    return failures;
}

// 把常见类型转成可打印文本（避免为了断言引入 <ostream>）
template <typename T>
std::string toText(const T& value) {
    if constexpr (std::is_integral<T>::value) {
        return std::to_string(static_cast<long long>(value));
    } else if constexpr (std::is_floating_point<T>::value) {
        char buffer[64];
        std::snprintf(buffer, sizeof(buffer), "%g", static_cast<double>(value));
        return std::string(buffer);
    } else if constexpr (std::is_same<T, std::string>::value ||
                         std::is_same<T, const char*>::value) {
        return std::string(value);
    } else {
        return std::string("<不可打印类型>");
    }
}

inline void reportFailure(const char* file, int line, const std::string& text) {
    ++currentFailures();
    std::printf("      ✘ %s:%d  %s\n", file, line, text.c_str());
}

inline void checkTrue(bool condition, const char* file, int line,
                      const char* expression) {
    if (!condition) {
        reportFailure(file, line, std::string("CHECK(") + expression + ") 为假");
    }
}

template <typename A, typename B>
void checkEqual(const A& lhs, const B& rhs, const char* file, int line,
                const char* lhsText, const char* rhsText) {
    if (!(lhs == rhs)) {
        reportFailure(file, line,
                      std::string("CHECK_EQ(") + lhsText + ", " + rhsText +
                          ") 失败: " + toText(lhs) + " != " + toText(rhs));
    }
}

// 运行全部用例，返回进程退出码（0 表示全部通过）
inline int runAll() {
    int failedCases = 0;
    std::size_t total = 0;

    for (const TestCase& test : Registry::instance().cases()) {
        ++total;
        currentFailures() = 0;
        std::printf("[ RUN      ] %s\n", test.name);
        if (test.fn != nullptr) {
            test.fn();
        }
        if (currentFailures() == 0) {
            std::printf("[       OK ] %s\n", test.name);
        } else {
            ++failedCases;
            std::printf("[  FAILED  ] %s (%d 处断言失败)\n", test.name,
                        currentFailures());
        }
    }

    std::printf("\n===== 共 %lu 个用例：%d 个通过，%d 个失败 =====\n",
                static_cast<unsigned long>(total),
                static_cast<int>(total) - failedCases, failedCases);
    return failedCases == 0 ? 0 : 1;
}

}  // namespace rxtest

// 让两个宏展开成唯一标识符
#define RXTEST_CONCAT_INNER(a, b) a##b
#define RXTEST_CONCAT(a, b) RXTEST_CONCAT_INNER(a, b)

// 定义一个用例并自动注册
#define RX_TEST(name)                                                     \
    static void name();                                                   \
    static const int RXTEST_CONCAT(rxtest_reg_, name) =                   \
        (::rxtest::Registry::instance().add(#name, &name), 0);            \
    static void name()

#define RX_CHECK(condition) \
    ::rxtest::checkTrue((condition), __FILE__, __LINE__, #condition)

#define RX_CHECK_EQ(lhs, rhs) \
    ::rxtest::checkEqual((lhs), (rhs), __FILE__, __LINE__, #lhs, #rhs)
