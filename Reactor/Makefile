# =============================================================================
#  Makefile  —  Linux 快速构建（作业要求的 g++ 方式）
#
#    make            # 构建 build/echo_server 与 build/echo_client
#    make run        # 启动服务器（4 个从 Reactor）
#    make test       # 跑一遍功能测试
#    make clean
#
#  注意：本文件依赖 POSIX shell（mkdir -p 等），仅用于 Linux/macOS。
#        Windows 请使用 CMake 或 scripts\smoke_test.ps1。
# =============================================================================
CXX      ?= g++
CXXFLAGS ?= -std=c++17 -O2 -g -Wall -Wextra -Wpedantic -Iinclude
LDFLAGS  ?=
LDLIBS   ?= -pthread

ifeq ($(OS), Windows_NT)
  LDLIBS += -lws2_32
  EXE    := .exe
else
  EXE    :=
endif

# 源文件按组件分目录：src/core、src/net、src/demux、src/reactor、src/server
SRCS := $(wildcard src/*.cpp src/*/*.cpp)
OBJS := $(patsubst src/%.cpp,build/obj/%.o,$(SRCS))
LIB  := build/librx.a

.PHONY: all clean run test test-unit

TEST_CASES := foundation events server

all: build/echo_server$(EXE) build/echo_client$(EXE)

build:
	@mkdir -p build

# $@ 形如 build/obj/core/Logger.o，先建出对应目录再编译
build/obj/%.o: src/%.cpp
	@mkdir -p $(dir $@)
	$(CXX) $(CXXFLAGS) -c $< -o $@

$(LIB): $(OBJS)
	@mkdir -p $(dir $@)
	@rm -f $@
	ar rcs $@ $(OBJS)

build/echo_server$(EXE): examples/echo_server.cpp $(LIB) | build
	$(CXX) $(CXXFLAGS) $< -o $@ $(LIB) $(LDFLAGS) $(LDLIBS)

build/echo_client$(EXE): examples/echo_client.cpp $(LIB) | build
	$(CXX) $(CXXFLAGS) $< -o $@ $(LIB) $(LDFLAGS) $(LDLIBS)

# 单元测试：每个用例集一个可执行文件，任一失败即中断
test-unit: $(LIB) | build
	@for case in $(TEST_CASES); do \
	    echo "==> 构建并运行 rx_test_$$case"; \
	    $(CXX) $(CXXFLAGS) -I. tests/test_$$case.cpp tests/TestUtil.cpp \
	        -o build/rx_test_$$case$(EXE) $(LIB) $(LDFLAGS) $(LDLIBS) || exit 1; \
	    ./build/rx_test_$$case$(EXE) || exit 1; \
	done

run: build/echo_server$(EXE)
	./build/echo_server$(EXE) --port 9527 --sub 4

test: test-unit
	@echo "== 单连接回显 =="
	./build/echo_server$(EXE) --port 19527 --sub 2 --run-seconds 6 & \
	sleep 1; \
	./build/echo_client$(EXE) --port 19527 --conns 1 --messages 50; \
	wait

clean:
	rm -rf build
