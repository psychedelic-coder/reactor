# epoll 内核接口模拟（仅用于 Windows 本地验证）

Windows 没有 epoll，`DemuxKind::kAuto` 会自动使用 select 后端，这会导致
`EpollDemultiplexer.cpp` 在 Windows 上永远不被编译和执行。

为了在没有 Linux 机器时也能验证 **真实的 epoll 后端代码**，这里用 select
模拟了 epoll 需要用到的三个系统调用（语义与 Linux 一致：水平触发、
`data.fd` 回传、`EPOLL_CTL_DEL` 允许 `event == nullptr`）：

* `fakeinc/sys/epoll.h` —— 与 Linux 取值一致的常量与 `struct epoll_event`
* `fakeinc/unistd.h` —— 最简替身，只为让 `::close` 可用
* `epoll_emul.cpp` —— `epoll_create1` / `epoll_ctl` / `epoll_wait` 的 select 实现

**这些文件不参与正常构建，也不要放进交付代码。**

## 用法（Windows / MinGW）

```powershell
$src = (Get-ChildItem -Recurse -Filter *.cpp src).FullName
g++ -std=c++17 -O2 -Iinclude -Itools\epoll_emulation\fakeinc -DRX_HAVE_EPOLL=1 `
    -o build\echo_server_epoll.exe `
    $src tools\epoll_emulation\epoll_emul.cpp examples\echo_server.cpp -lws2_32

.\build\echo_server_epoll.exe --port 19540 --sub 4 --workers 2 --upper
# 启动日志会显示：事件分离器 : epoll
.\build\echo_client.exe --port 19540 --conns 16 --messages 200 --pipeline 8 --upper
```

这样 `EpollDemultiplexer` 的注册/修改/移除、事件掩码转换、就绪事件回填、
`EPOLLOUT` 续发等逻辑都会被真实执行到，可作为上 Linux 之前的预验证。
