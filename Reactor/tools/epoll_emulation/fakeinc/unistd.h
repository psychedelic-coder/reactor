// 仅用于 Windows 上做语法检查的最简 unistd.h 替身（不属于交付物）
#pragma once

#include <io.h>
#include <process.h>

extern "C" {
int close(int fd);
}
