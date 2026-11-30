#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
stress_test.py — 主从 Reactor 服务器的鲁棒性 / 压力测试

覆盖场景：
  churn    大量短连接：连接→发一条→立即关闭，验证连接建立/销毁路径
  rst      异常断开：SO_LINGER=0 触发 RST，验证服务端错误处理不崩溃
  partial  半包攻击：只发不完整报文就断开，验证缓冲区清理
  bench    吞吐测试：多连接流水线发送，统计 QPS

用法：
  python tools/stress_test.py --port 9527 --mode all
  python tools/stress_test.py --port 9527 --mode bench --conns 200 --messages 500
"""

import argparse
import socket
import struct
import sys
import threading
import time


# 保证在 GBK/UTF-8 控制台下都能正常输出中文
try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except (AttributeError, ValueError):
    pass


EXPECT_UPPER = False


def expect(payload):
    """服务端开启 --upper 时，期望回显为大写"""
    return payload.upper() if EXPECT_UPPER else payload


def connect(host, port, timeout=5.0):
    sock = socket.create_connection((host, port), timeout=timeout)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return sock


def read_lines(sock, count, buffer_limit=1 << 20):
    """读取 count 行（以 \n 结尾），返回字节串列表"""
    data = b""
    lines = []
    while len(lines) < count:
        chunk = sock.recv(65536)
        if not chunk:
            break
        data += chunk
        if len(data) > buffer_limit:
            raise RuntimeError("响应数据超出预期")
        while b"\n" in data and len(lines) < count:
            line, data = data.split(b"\n", 1)
            lines.append(line + b"\n")
    return lines


def test_churn(host, port, total=300):
    """大量短连接：每条连接只发一条消息就关闭"""
    ok = 0
    failed = 0
    for i in range(total):
        try:
            sock = connect(host, port)
            payload = ("churn-%d\n" % i).encode()
            sock.sendall(payload)
            got = read_lines(sock, 1)
            if got and got[0] == expect(payload):
                ok += 1
            else:
                failed += 1
            sock.close()
        except OSError:
            failed += 1
    print("[churn] 成功 %d / 失败 %d (共 %d 次短连接)" % (ok, failed, total))
    return failed == 0


def test_rst(host, port, total=50):
    """异常断开：设置 SO_LINGER=0，close 时发送 RST"""
    sent = 0
    for _ in range(total):
        try:
            sock = connect(host, port)
            sock.sendall(b"rst-test\n")
            sock.setsockopt(
                socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            sock.close()
            sent += 1
        except OSError:
            pass
    print("[rst] 已触发 %d 次 RST 断开" % sent)
    return True


def test_partial(host, port, total=50):
    """半包：只发送不带换行的半截数据就断开"""
    for _ in range(total):
        try:
            sock = connect(host, port)
            sock.sendall(b"incomplete-without-newline")
            sock.close()
        except OSError:
            pass
    print("[partial] 已完成 %d 次半包断开" % total)
    return True


def test_bench(host, port, conns=50, messages=200, pipeline=8, payload=8):
    """吞吐测试：每个连接一个线程，流水线发送"""
    errors = []
    sent_total = [0]
    lock = threading.Lock()

    def worker(cid):
        local_ok = 0
        try:
            sock = connect(host, port, timeout=30)
            index = 0
            inbox = b""
            while index < messages:
                batch = []
                for _ in range(min(pipeline, messages - index)):
                    batch.append(("c%d-m%d-%s\n" % (
                        cid, index, "x" * payload)).encode())
                    index += 1
                sock.sendall(b"".join(batch))
                need = len(batch)
                got = 0
                while got < need:
                    if b"\n" not in inbox:
                        chunk = sock.recv(65536)
                        if not chunk:
                            raise RuntimeError("连接被提前关闭")
                        inbox += chunk
                        continue
                    line, inbox = inbox.split(b"\n", 1)
                    expected = expect(batch[got][:-1])
                    if line != expected:
                        raise RuntimeError("应答不匹配: %r != %r" % (line, expected))
                    got += 1
                local_ok += got
            sock.close()
        except Exception as exc:  # noqa: BLE001
            with lock:
                errors.append("conn %d: %s" % (cid, exc))
        with lock:
            sent_total[0] += local_ok

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(conns)]
    start = time.time()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    elapsed = time.time() - start

    total = sent_total[0]
    print("[bench] 连接=%d 消息=%d 耗时=%.3fs QPS=%.0f" %
          (conns, total, elapsed, total / elapsed if elapsed > 0 else 0))
    if errors:
        print("[bench] 错误 %d 例，前三条：" % len(errors))
        for item in errors[:3]:
            print("   ", item)
    return not errors and total == conns * messages


def main():
    parser = argparse.ArgumentParser(description="Reactor 服务器压力测试")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9527)
    parser.add_argument("--mode", default="all",
                        choices=["all", "churn", "rst", "partial", "bench"])
    parser.add_argument("--conns", type=int, default=50)
    parser.add_argument("--messages", type=int, default=200)
    parser.add_argument("--pipeline", type=int, default=8)
    parser.add_argument("--upper", action="store_true",
                        help="服务端以 --upper 启动时，期望回显为大写")
    args = parser.parse_args()

    global EXPECT_UPPER
    EXPECT_UPPER = args.upper

    results = {}
    if args.mode in ("all", "churn"):
        results["churn"] = test_churn(args.host, args.port)
    if args.mode in ("all", "rst"):
        results["rst"] = test_rst(args.host, args.port)
    if args.mode in ("all", "partial"):
        results["partial"] = test_partial(args.host, args.port)
    if args.mode in ("all", "bench"):
        results["bench"] = test_bench(args.host, args.port, args.conns,
                                      args.messages, args.pipeline)

    # 所有异常场景之后，再验证服务仍然正常
    try:
        sock = connect(args.host, args.port)
        sock.sendall(b"final-check\n")
        reply = read_lines(sock, 1)
        sock.close()
        healthy = bool(reply and reply[0] == expect(b"final-check\n"))
    except OSError as exc:
        print("[final] 服务端已不可用: %s" % exc)
        healthy = False

    print("[final] 服务健康检查: %s" % ("通过" if healthy else "失败"))
    for name, passed in results.items():
        print("  %-8s : %s" % (name, "PASS" if passed else "FAIL"))

    if healthy and all(results.values()):
        print("全部测试通过 [OK]")
        return 0
    print("存在失败项 [FAIL]")
    return 1


if __name__ == "__main__":
    sys.exit(main())
