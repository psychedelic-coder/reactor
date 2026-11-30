// =============================================================================
//  Config.h  —  全局编译期配置
//
//  说明：本文件必须被其他头文件最先包含，因为它负责在引入 <winsock2.h> 之前
//        定义 _WIN32_WINNT 等宏，避免 Windows SDK 的版本相关类型缺失。
// =============================================================================
#pragma once

// 目标平台：Windows 7 及以上（CONDITION_VARIABLE / SRWLOCK 均可用）
#ifndef _WIN32_WINNT
#  define _WIN32_WINNT 0x0601
#endif

#if defined(_MSC_VER)
#  pragma comment(lib, "ws2_32.lib")
#endif

// 是否启用 Windows 平台分支
#if defined(_WIN32)
#  define RX_PLATFORM_WINDOWS 1
// Winsock 默认 FD_SETSIZE 只有 64，select 后端能同时管理的 fd 太少。
// 必须在包含 <winsock2.h> 之前放大它（所有头文件都先包含本文件）。
#  ifndef FD_SETSIZE
#    define FD_SETSIZE 1024
#  endif
#else
#  define RX_PLATFORM_POSIX 1
#endif

// Linux 上默认使用 epoll；其他平台回退到 select。
// 允许通过 -DRX_HAVE_EPOLL=0/1 显式覆盖，便于在无 epoll 的环境里做编译检查。
#ifndef RX_HAVE_EPOLL
#  if defined(__linux__)
#    define RX_HAVE_EPOLL 1
#  else
#    define RX_HAVE_EPOLL 0
#  endif
#endif

#define RX_VERSION_MAJOR 1
#define RX_VERSION_MINOR 0
#define RX_VERSION_STRING "1.0.0"
