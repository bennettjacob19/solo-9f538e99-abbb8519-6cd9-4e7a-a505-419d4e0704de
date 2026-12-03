#!/usr/bin/env python3
"""独立 PTPv2 演练客户端(仅标准库 + app.ptp 编解码)。

以 GM 身份经真实 UDP 向透明时钟入站口发送 Sync / Follow_Up, 支持:
  * --order sync-first   正常顺序(默认)
  * --order follow-first 调换入包顺序(Follow_Up 先到)
  * --mode sync-only / follow-only  配对超时场景
  * --count N            连发 N 对, 序号递增

示例:
  python scripts/ptp_drill.py --host 127.0.0.1 --port 3190 --order follow-first --gap-ms 80
  python scripts/ptp_drill.py --mode sync-only --seq 4242
"""

from __future__ import annotations

import argparse
import socket
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.ptp import build_follow_up, build_sync, clock_id_from_hex  # noqa: E402


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="PTPv2 双步 TC 演练 UDP 客户端")
    p.add_argument("--host", default="127.0.0.1", help="TC 入站地址(默认 127.0.0.1)")
    p.add_argument("--port", type=int, default=3190, help="TC 入站 UDP 端口(默认 3190)")
    p.add_argument("--mode", choices=["burst", "sync-only", "follow-only"], default="burst")
    p.add_argument("--order", choices=["sync-first", "follow-first"], default="sync-first")
    p.add_argument("--gap-ms", type=float, default=30.0, help="同对两帧间隔 ms")
    p.add_argument("--count", type=int, default=1, help="burst 模式发送对数")
    p.add_argument("--seq", type=int, default=None, help="起始序号(缺省按时间戳取 1000+)")
    p.add_argument("--domain", type=int, default=0)
    p.add_argument("--clock-id", default="020000fffe000001", help="GM ClockIdentity 16 hex")
    p.add_argument("--source-port", type=int, default=1)
    p.add_argument("--correction-ns", type=float, default=0.0, help="Follow_Up 原始修正值 ns")
    p.add_argument("--burst-gap-ms", type=float, default=200.0)
    return p.parse_args()


def send(sock: socket.socket, frame: bytes, host: str, port: int, label: str, seq: int) -> None:
    sock.sendto(frame, (host, port))
    print(f"[send] {label:10s} seq={seq:5d} len={len(frame)} -> {host}:{port}")


def main() -> int:
    args = parse_args()
    clock = clock_id_from_hex(args.clock_id)
    base_seq = args.seq if args.seq is not None else (1000 + int(time.time()) % 9000)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        for i in range(max(1, args.count)):
            seq = (base_seq + i) & 0xFFFF
            sync = build_sync(domain=args.domain, sequence_id=seq, clock_id=clock,
                             source_port=args.source_port)
            follow = build_follow_up(domain=args.domain, sequence_id=seq, clock_id=clock,
                                     source_port=args.source_port, correction_ns=args.correction_ns)
            if args.mode == "sync-only":
                send(sock, sync, args.host, args.port, "Sync", seq)
            elif args.mode == "follow-only":
                send(sock, follow, args.host, args.port, "Follow_Up", seq)
            elif args.order == "follow-first":
                send(sock, follow, args.host, args.port, "Follow_Up", seq)
                time.sleep(args.gap_ms / 1000.0)
                send(sock, sync, args.host, args.port, "Sync", seq)
            else:
                send(sock, sync, args.host, args.port, "Sync", seq)
                time.sleep(args.gap_ms / 1000.0)
                send(sock, follow, args.host, args.port, "Follow_Up", seq)
            if i + 1 < args.count:
                time.sleep(args.burst_gap_ms / 1000.0)
        print("[done] 发送完成")
        return 0
    finally:
        sock.close()


if __name__ == "__main__":
    raise SystemExit(main())
