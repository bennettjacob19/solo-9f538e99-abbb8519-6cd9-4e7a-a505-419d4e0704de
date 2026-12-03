#!/usr/bin/env python3
"""独立 PTP 下游采集器(可选): 监听某一路出口观测口, 解析并打印实收 Sync/Follow_Up。

用法:
  python scripts/collector.py --port 3301 --name A路
  python scripts/collector.py --port 3302 --name B路
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.ptp import PtpError, parse_message  # noqa: E402


def main() -> int:
    p = argparse.ArgumentParser(description="PTP 下游 UDP 采集器")
    p.add_argument("--host", default="0.0.0.0")
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--name", default="collector")
    args = p.parse_args()

    import socket

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((args.host, args.port))
    print(f"[{args.name}] listening on udp {args.host}:{args.port}")
    while True:
        data, addr = sock.recvfrom(2048)
        try:
            msg = parse_message(data)
            print(
                f"[{args.name}] {msg.message_type:9s} from {addr[0]}:{addr[1]} "
                f"d={msg.domain} clk={msg.clock_id} p={msg.source_port} seq={msg.sequence_id} "
                f"corr={msg.correction_ns:.3f} ns"
            )
        except PtpError as exc:
            print(f"[{args.name}] non-PTP frame ({len(data)}B): {exc}")


if __name__ == "__main__":
    raise SystemExit(main())
