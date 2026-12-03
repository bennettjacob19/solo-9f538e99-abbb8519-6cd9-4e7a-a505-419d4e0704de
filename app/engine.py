"""PTPv2 双步透明时钟演练引擎。

数据流(每条出口路径独立):

    外部 GM / /api/drill 注入
        -> UDP ingress:3190 (Sync / Follow_Up)
        -> PairManager: 按 (domain, sourceClockId, sourcePort, sequenceId) 配对
           Follow_Up 可先到(缓存等待 Sync); 超时记 missing
        -> 每路 PathWorker 独立 FIFO 队列:
             Sync   到达即排队, 真正 sendto 前打时间戳 => 驻留 = 出口发送时刻 - 入站时刻
             Follow 排在同路 Sync 之后, 发送前把本路驻留(ns*65536)加到 correctionField
        -> UDP 出口 -> 本进程内置下游观测口 :3301(A) / :3302(B) 实收留档

一路 hold 时只有该路 worker 停在闸门上, 另一路队列照常 drain。
"""

from __future__ import annotations

import asyncio
import socket
from dataclasses import dataclass, field
from typing import Any, Optional

from .config import Settings, PathConfig
from .ptp import (
    CORRECTION_SCALE,
    MSG_FOLLOW_UP,
    MSG_SYNC,
    PtpError,
    build_follow_up,
    build_sync,
    clock_id_from_hex,
    parse_message,
    patch_correction,
)
from .store import PairRecord, Store, perf_now, wall_now

DEFAULT_CLOCK_ID = b"\x02\x00\x00\xff\xfe\x00\x00\x01"


@dataclass
class OutItem:
    kind: str  # "sync" | "follow"
    key_str: str
    frame: bytes
    base_correction_raw: Optional[int] = None
    note: Optional[str] = None


@dataclass
class PathRuntime:
    cfg: PathConfig
    queue: asyncio.Queue[OutItem] = field(default_factory=asyncio.Queue)
    gate: asyncio.Event = field(default_factory=asyncio.Event)
    held: bool = False
    delay_ms: float = 0.0
    sync_sent: int = 0
    follow_sent: int = 0
    errors: int = 0
    last_residence_ns: Optional[int] = None
    last_sync_wall: Optional[str] = None
    sink_transport: Optional[asyncio.DatagramTransport] = None
    egress_transport: Optional[asyncio.DatagramTransport] = None
    sink_actual_port: Optional[int] = None
    target_addr: Optional[tuple[str, int]] = None
    worker_task: Optional[asyncio.Task] = None

    def __post_init__(self) -> None:
        self.gate.set()  # 默认放行

    def status_dict(self) -> dict[str, Any]:
        return {
            "path_id": self.cfg.path_id,
            "label": self.cfg.label,
            "target_host": self.cfg.target_host,
            "target_port": self.cfg.target_port,
            "sink_port": self.sink_actual_port or self.cfg.sink_bind_port,
            "held": self.held,
            "delay_ms": self.delay_ms,
            "queue_depth": self.queue.qsize(),
            "sync_sent": self.sync_sent,
            "follow_sent": self.follow_sent,
            "egress_errors": self.errors,
            "last_residence_ns": self.last_residence_ns,
            "last_residence_ms": (
                round(self.last_residence_ns / 1e6, 6) if self.last_residence_ns is not None else None
            ),
            "last_sync_wall": self.last_sync_wall,
        }


class _IngressProtocol(asyncio.DatagramProtocol):
    def __init__(self, engine: "TransparentClock"):
        self.engine = engine

    def datagram_received(self, data: bytes, addr: tuple) -> None:
        self.engine.on_ingress_datagram(data, addr)

    def error_received(self, exc: Exception) -> None:
        self.engine.store.add_event("udp-error", f"入站 UDP 错误: {exc}")


class _SinkProtocol(asyncio.DatagramProtocol):
    def __init__(self, engine: "TransparentClock", path_id: str):
        self.engine = engine
        self.path_id = path_id

    def datagram_received(self, data: bytes, addr: tuple) -> None:
        self.engine.on_sink_datagram(self.path_id, data, addr)

    def error_received(self, exc: Exception) -> None:
        self.engine.store.add_event("udp-error", f"{self.path_id} 观测口 UDP 错误: {exc}")


class _EgressProtocol(asyncio.DatagramProtocol):
    def __init__(self, engine: "TransparentClock", rt: Optional[PathRuntime] = None):
        self.engine = engine
        self.rt = rt

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        if self.rt is not None:
            self.rt.egress_transport = transport  # type: ignore[assignment]

    def datagram_received(self, data: bytes, addr: tuple) -> None:
        # 出口是单向发送, 正常不应收到回包; 收到只记录, 不影响转发
        self.engine.store.add_event(
            "egress-return",
            f"{self.rt.cfg.path_id if self.rt else 'inject'} 出口收到意外回包 {len(data)} 字节",
            peer=str(addr),
        )

    def error_received(self, exc: Exception) -> None:
        if self.rt is not None:
            self.rt.errors += 1
            self.engine.store.stats["egress_errors"] += 1
            self.engine.store.add_event(
                "egress-error", f"{self.rt.cfg.path_id} 出口 UDP 错误: {exc}"
            )


class TransparentClock:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.store = Store(settings)
        self.paths: dict[str, PathRuntime] = {pc.path_id: PathRuntime(pc) for pc in settings.paths}
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._ingress_transport: Optional[asyncio.DatagramTransport] = None
        self._inject_transport: Optional[asyncio.DatagramTransport] = None
        self._ingress_addr: Optional[tuple[str, int]] = None
        self._stop_event: Optional[asyncio.Event] = None

    # ------------------------------------------------------------------ life
    async def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._stop_event = asyncio.Event()

        # 1) 入站 UDP
        self._ingress_transport, _ = await self._loop.create_datagram_endpoint(
            lambda: _IngressProtocol(self),
            local_addr=(self.settings.ingress_bind, self.settings.ingress_port),
        )
        ingress_sock = self._ingress_transport.get_extra_info("socket")
        ingress_actual = ingress_sock.getsockname()[1] if ingress_sock else self.settings.ingress_port
        self._ingress_addr = (self.settings.ingress_target_host, ingress_actual)

        # 2) 每路内置下游观测 sink + 出口 transport
        for rt in self.paths.values():
            # sink_bind_port=0 时由内核分配临时端口(单元测试使用); 生产默认 3301/3302
            sink_transport, _ = await self._loop.create_datagram_endpoint(
                lambda rt=rt: _SinkProtocol(self, rt.cfg.path_id),
                local_addr=("0.0.0.0", rt.cfg.sink_bind_port),
            )
            rt.sink_transport = sink_transport
            sock = sink_transport.get_extra_info("socket")
            rt.sink_actual_port = sock.getsockname()[1] if sock else rt.cfg.sink_bind_port

            target_port = rt.cfg.target_port or rt.sink_actual_port or 0
            resolved = await self._resolve(rt.cfg.target_host, target_port)
            rt.target_addr = resolved
            egress_transport, _ = await self._loop.create_datagram_endpoint(
                lambda rt=rt: _EgressProtocol(self, rt), family=socket.AF_INET
            )
            rt.egress_transport = egress_transport

        # 3) 演练注入用客户端 socket(向入站口发包, 走真实 UDP 回环)
        self._inject_transport, _ = await self._loop.create_datagram_endpoint(
            lambda: _EgressProtocol(self, None), family=socket.AF_INET
        )

        # 4) 每路一个 FIFO worker
        for rt in self.paths.values():
            rt.worker_task = self._loop.create_task(self._path_worker(rt), name=f"worker-{rt.cfg.path_id}")

        self.store.add_event(
            "engine-started",
            "PTPv2 双步透明时钟引擎已启动",
            ingress=f"{self.settings.ingress_bind}:{ingress_actual}/udp",
            paths={pid: rt.status_dict() for pid, rt in self.paths.items()},
            pair_timeout_s=self.settings.pair_timeout_s,
            timeout_action=self.settings.timeout_action,
        )

    async def stop(self) -> None:
        for rt in self.paths.values():
            if rt.worker_task is not None:
                rt.worker_task.cancel()
        for rt in self.paths.values():
            if rt.worker_task is not None:
                try:
                    await rt.worker_task
                except (asyncio.CancelledError, Exception):
                    pass
            if rt.egress_transport is not None:
                rt.egress_transport.close()
            if rt.sink_transport is not None:
                rt.sink_transport.close()
        if self._ingress_transport is not None:
            self._ingress_transport.close()
        if self._inject_transport is not None:
            self._inject_transport.close()
        self.store.audit.close()

    async def _resolve(self, host: str, port: int) -> tuple[str, int]:
        assert self._loop is not None
        try:
            infos = await self._loop.getaddrinfo(host, port, type=socket.SOCK_DGRAM)
            for family, _type, _proto, _canon, sockaddr in infos:
                if family == socket.AF_INET:
                    return (sockaddr[0], port)
            return (infos[0][4][0], port)
        except Exception:
            return (host, port)

    # ------------------------------------------------------------- controls
    def set_held(self, path_id: str, held: bool) -> PathRuntime:
        rt = self._require_path(path_id)
        rt.held = held
        if held:
            rt.gate.clear()
        else:
            rt.gate.set()
        self.store.add_event(
            "path-hold" if held else "path-resume",
            f"{rt.cfg.label}({'%s' % path_id}) 出口已{'暂缓(队列积压)' if held else '恢复转发'}",
            path_id=path_id,
            queue_depth=rt.queue.qsize(),
        )
        return rt

    def set_delay_ms(self, path_id: str, delay_ms: float) -> PathRuntime:
        rt = self._require_path(path_id)
        rt.delay_ms = max(0.0, float(delay_ms))
        self.store.add_event(
            "path-delay",
            f"{rt.cfg.label}({path_id}) 单口转发延迟设为 {rt.delay_ms:.3f} ms(计入驻留)",
            path_id=path_id,
            delay_ms=rt.delay_ms,
        )
        return rt

    def update_pair_timeout(self, timeout_s: float) -> float:
        self.settings.pair_timeout_s = max(0.1, float(timeout_s))  # type: ignore[misc]
        self.store.settings = self.settings
        self.store.add_event("config", f"配对超时改为 {self.settings.pair_timeout_s:.2f}s(对新配对生效)")
        return self.settings.pair_timeout_s

    def reset_runtime(self) -> None:
        for rt in self.paths.values():
            while True:
                try:
                    rt.queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
            rt.sync_sent = 0
            rt.follow_sent = 0
            rt.errors = 0
            rt.last_residence_ns = None
            rt.last_sync_wall = None
            # 注意: held/delay 属于演练控制, 不在 reset 中清除
        self.store.reset()

    def _require_path(self, path_id: str) -> PathRuntime:
        rt = self.paths.get(path_id)
        if rt is None:
            raise KeyError(f"unknown path: {path_id}")
        return rt

    # ------------------------------------------------------------ ingress
    def on_ingress_datagram(self, data: bytes, addr: tuple) -> None:
        recv_ns = perf_now()
        try:
            msg = parse_message(data)
        except PtpError as exc:
            self.store.stats["parse_errors"] += 1
            self.store.add_event("parse-error", f"入站 PTP 解析失败: {exc}", peer=f"{addr[0]}:{addr[1]}", length=len(data))
            return
        self._handle_message(msg, recv_ns)

    def on_sink_datagram(self, path_id: str, data: bytes, addr: tuple) -> None:
        try:
            msg = parse_message(data)
        except PtpError as exc:
            self.store.add_event(
                "sink-parse-error", f"{path_id} 观测口收到非 PTP 帧: {exc}", peer=f"{addr[0]}:{addr[1]}", length=len(data)
            )
            return
        cap = self.store.add_capture(path_id, msg)
        self.store.add_event(
            "sink-received",
            f"{path_id} 下游实收 {msg.message_type} seq={msg.sequence_id} "
            f"correction={msg.correction_ns:.3f}ns",
            path_id=path_id,
            sequence_id=msg.sequence_id,
            correction_ns=round(msg.correction_ns, 6),
            capture_seq=cap.seq_no,
        )

    def _arm_watchdog(self, rec: PairRecord) -> None:
        if rec.watchdog_task is not None:
            rec.watchdog_task.cancel()
        assert self._loop is not None
        rec.timeout_s = self.settings.pair_timeout_s
        rec.watchdog_task = self._loop.create_task(self._pair_watchdog(str(rec.key), rec.timeout_s))

    async def _pair_watchdog(self, key_str: str, timeout_s: float) -> None:
        try:
            await asyncio.sleep(timeout_s)
        except asyncio.CancelledError:
            return
        rec = self.store.pairs.get(key_str)
        if rec is None or rec.status == "paired":
            return
        if rec.sync_ingress_perf_ns is not None and rec.follow_ingress_perf_ns is None:
            rec.status = "timeout"
            rec.missing = "follow"
            message = f"配对超时({timeout_s:.2f}s): {key_str} 只收到 Sync, 缺失 Follow_Up"
            for pr in rec.paths.values():
                if pr.follow_forwarded is False and pr.follow_egress_perf_ns is None:
                    pr.note = "配对超时: Follow_Up 缺失, 本路无 Follow_Up 发出"
        elif rec.follow_ingress_perf_ns is not None and rec.sync_ingress_perf_ns is None:
            rec.status = "timeout"
            rec.missing = "sync"
            message = f"配对超时({timeout_s:.2f}s): {key_str} 只收到 Follow_Up(可能先到), 缺失 Sync"
            if self.settings.timeout_action == "forward-raw" and rec.follow_msg is not None:
                for rt in self.paths.values():
                    self._enqueue(
                        rt,
                        OutItem(
                            "follow", key_str, rec.follow_msg.raw,
                            base_correction_raw=rec.follow_msg.correction_raw,
                            note="timeout-forward-raw",
                        ),
                    )
                for pr in rec.paths.values():
                    pr.note = "配对超时: 按配置原样转发 Follow_Up(未加驻留)"
            else:
                for pr in rec.paths.values():
                    pr.note = "配对超时: 缺失 Sync, Follow_Up 缓存丢弃(无法计算驻留修正)"
        else:
            rec.status = "timeout"
            rec.missing = "unknown"
            message = f"配对超时({timeout_s:.2f}s): {key_str} 状态异常"
        self.store.stats["timeout"] += 1
        self.store.add_event("pair-timeout", message, key=key_str, missing=rec.missing,
                             action=self.settings.timeout_action)

    def _handle_message(self, msg, recv_ns: int) -> None:  # msg: PtpMessage
        key = msg.key
        key_str = str(key)
        rec = self.store.get_or_create_pair(key)

        if msg.message_type == MSG_SYNC:
            self.store.stats["ingress_sync"] += 1
            rec.sync_ingress_perf_ns = recv_ns
            rec.sync_ingress_wall = wall_now()
            rec.sync_summary = msg.summary()

            follow_first_pair = rec.follow_ingress_perf_ns is not None and rec.status != "paired"
            if follow_first_pair:
                # Follow_Up 先到并已缓存; Sync 到达 -> 立即配对(乱序但不超时)
                rec.order = "follow-first"
                rec.status = "paired"
                rec.paired_wall = wall_now()
                if rec.watchdog_task is not None:
                    rec.watchdog_task.cancel()
                self.store.stats["paired"] += 1
                self.store.add_event("paired", f"{key_str} 配对成功(Follow_Up 先到, 乱序)", order="follow-first",
                                     key=key_str)
                for rt in self.paths.values():
                    pr = rec.paths[rt.cfg.path_id]
                    if rec.follow_msg is not None:
                        pr.correction_before_raw = rec.follow_msg.correction_raw
                        pr.correction_before_ns = rec.follow_msg.correction_ns
                    self._enqueue(rt, OutItem("sync", key_str, msg.raw))
                    if rec.follow_msg is not None:
                        self._enqueue(
                            rt,
                            OutItem("follow", key_str, rec.follow_msg.raw,
                                    base_correction_raw=rec.follow_msg.correction_raw),
                        )
            else:
                rec.status = "awaiting-follow"
                self._arm_watchdog(rec)
                self.store.add_event(
                    "sync-ingress", f"入站 Sync seq={msg.sequence_id} domain={msg.domain} -> 两路排队发出",
                    key=key_str,
                )
                for rt in self.paths.values():
                    self._enqueue(rt, OutItem("sync", key_str, msg.raw))

        elif msg.message_type == MSG_FOLLOW_UP:
            self.store.stats["ingress_follow_up"] += 1
            rec.follow_ingress_perf_ns = recv_ns
            rec.follow_ingress_wall = wall_now()
            rec.follow_summary = msg.summary()
            rec.follow_msg = msg

            if rec.sync_ingress_perf_ns is not None and rec.status != "paired":
                rec.order = "sync-first"
                rec.status = "paired"
                rec.paired_wall = wall_now()
                if rec.watchdog_task is not None:
                    rec.watchdog_task.cancel()
                self.store.stats["paired"] += 1
                self.store.add_event("paired", f"{key_str} 配对成功(Sync 先到)", order="sync-first", key=key_str)
                for rt in self.paths.values():
                    pr = rec.paths[rt.cfg.path_id]
                    pr.correction_before_raw = msg.correction_raw
                    pr.correction_before_ns = msg.correction_ns
                    self._enqueue(
                        rt,
                        OutItem("follow", key_str, msg.raw, base_correction_raw=msg.correction_raw),
                    )
            else:
                rec.status = "awaiting-sync"
                self._arm_watchdog(rec)
                self.store.add_event(
                    "follow-buffered",
                    f"入站 Follow_Up seq={msg.sequence_id}: Sync 未到, 先缓存等待(允许 Follow_Up 先到)",
                    key=key_str, correction_ns=round(msg.correction_ns, 6),
                )

    def _enqueue(self, rt: PathRuntime, item: OutItem) -> None:
        rt.queue.put_nowait(item)

    # ------------------------------------------------------------- workers
    async def _path_worker(self, rt: PathRuntime) -> None:
        while True:
            # 先取任务再过闸门: 保证 hold 期间到达的报文已出队但停在闸前,
            # 不会出现"worker 已通过 gate 检查、阻塞在 queue.get 上时被 hold"的竞态。
            item = await rt.queue.get()
            try:
                await rt.gate.wait()
                await self._process_item(rt, item)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # 单路异常不影响另一路
                rt.errors += 1
                self.store.stats["egress_errors"] += 1
                self.store.add_event("egress-error", f"{rt.cfg.path_id} 处理 {item.kind} 失败: {exc}",
                                     key=item.key_str)
            finally:
                rt.queue.task_done()

    async def _process_item(self, rt: PathRuntime, item: OutItem) -> None:
        if rt.delay_ms > 0:
            # 单口人为延迟: 发生在 Sync 实际发送之前, 会被驻留测量如实捕获
            await asyncio.sleep(rt.delay_ms / 1000.0)

        rec = self.store.pairs.get(item.key_str)
        pr = rec.paths.get(rt.cfg.path_id) if rec else None

        if item.kind == "sync":
            send_ns = perf_now()
            assert rt.egress_transport is not None and rt.target_addr is not None
            rt.egress_transport.sendto(item.frame, rt.target_addr)
            rt.sync_sent += 1
            self.store.stats["egress_sync"] += 1
            rt.last_sync_wall = wall_now()
            if pr is not None:
                pr.sync_egress_perf_ns = send_ns
                pr.sync_egress_wall = rt.last_sync_wall
                if rec is not None and rec.sync_ingress_perf_ns is not None:
                    residence = send_ns - rec.sync_ingress_perf_ns
                    pr.residence_ns = residence
                    rt.last_residence_ns = residence
            self.store.add_event(
                "egress-sync",
                f"{rt.cfg.path_id} 发出 Sync seq={self._seq_of(item.frame)}",
                key=item.key_str,
                residence_ns=(pr.residence_ns if pr else None),
                residence_ms=(round(pr.residence_ns / 1e6, 6) if pr and pr.residence_ns is not None else None),
            )
            return

        # follow
        frame_to_send = item.frame
        if pr is not None:
            pr.correction_before_raw = item.base_correction_raw if item.base_correction_raw is not None else pr.correction_before_raw
            if pr.residence_ns is not None and item.base_correction_raw is not None:
                new_raw = item.base_correction_raw + pr.residence_ns * CORRECTION_SCALE
                frame_to_send = patch_correction(item.frame, new_raw)
                pr.residence_added_ns = pr.residence_ns
                pr.correction_after_raw = new_raw
                pr.correction_after_ns = new_raw / CORRECTION_SCALE
            else:
                pr.correction_after_raw = pr.correction_before_raw
                pr.correction_after_ns = pr.correction_before_ns
                if item.note:
                    pr.note = item.note
        send_ns = perf_now()
        assert rt.egress_transport is not None and rt.target_addr is not None
        rt.egress_transport.sendto(frame_to_send, rt.target_addr)
        rt.follow_sent += 1
        self.store.stats["egress_follow_up"] += 1
        if pr is not None:
            pr.follow_egress_perf_ns = send_ns
            pr.follow_egress_wall = wall_now()
            pr.follow_forwarded = True
        self.store.add_event(
            "egress-follow",
            f"{rt.cfg.path_id} 发出 Follow_Up seq={self._seq_of(item.frame)} "
            f"修正值 {('%.3f' % pr.correction_before_ns) if pr and pr.correction_before_ns is not None else '?'}ns + "
            f"驻留 {('%.3fms' % (pr.residence_ns / 1e6)) if pr and pr.residence_ns is not None else '?'} "
            f"-> {('%.3f' % pr.correction_after_ns) if pr and pr.correction_after_ns is not None else '?'}ns",
            key=item.key_str,
            residence_ns=(pr.residence_ns if pr else None),
            correction_after_ns=(round(pr.correction_after_ns, 6) if pr and pr.correction_after_ns is not None else None),
        )

    @staticmethod
    def _seq_of(frame: bytes) -> int:
        return int.from_bytes(frame[30:32], "big") if len(frame) >= 32 else -1

    # ------------------------------------------------------------ injection
    async def _send_inject(self, frame: bytes) -> None:
        assert self._inject_transport is not None and self._ingress_addr is not None
        self._inject_transport.sendto(frame, self._ingress_addr)
        # 让出一次事件循环, 保证同序帧按 send 顺序进入接收回调队列
        await asyncio.sleep(0)

    async def inject_burst(
        self,
        *,
        order: str = "sync-first",
        gap_ms: float = 30.0,
        count: int = 1,
        sequence_id: Optional[int] = None,
        domain: int = 0,
        source_clock_id: str = "020000fffe000001",
        source_port: int = 1,
        correction_ns: float = 0.0,
        origin_seconds: Optional[int] = None,
        origin_nanos: int = 0,
        burst_gap_ms: float = 150.0,
    ) -> list[dict[str, Any]]:
        """以 GM 身份经真实 UDP 向入站口发送一对(或多对) Sync/Follow_Up。"""
        if order not in ("sync-first", "follow-first"):
            raise ValueError("order must be 'sync-first' or 'follow-first'")
        clock = clock_id_from_hex(source_clock_id)
        results: list[dict[str, Any]] = []
        for i in range(max(1, count)):
            if sequence_id is None:
                self.store.auto_seq += 1
                seq = self.store.auto_seq
            else:
                seq = sequence_id + i
            sync_frame = build_sync(
                domain=domain, sequence_id=seq, clock_id=clock, source_port=source_port,
                origin_seconds=origin_seconds, origin_nanos=origin_nanos, correction_ns=0,
            )
            follow_frame = build_follow_up(
                domain=domain, sequence_id=seq, clock_id=clock, source_port=source_port,
                precise_seconds=origin_seconds, precise_nanos=origin_nanos, correction_ns=correction_ns,
            )
            if order == "follow-first":
                await self._send_inject(follow_frame)
                await asyncio.sleep(max(0.0, gap_ms) / 1000.0)
                await self._send_inject(sync_frame)
                sent_order = "follow-first"
            else:
                await self._send_inject(sync_frame)
                await asyncio.sleep(max(0.0, gap_ms) / 1000.0)
                await self._send_inject(follow_frame)
                sent_order = "sync-first"
            key = f"d{domain}/{clock.hex()}/p{source_port}/seq{seq}"
            results.append({
                "key": key,
                "domain": domain,
                "source_clock_id": clock.hex(),
                "source_port": source_port,
                "sequence_id": seq,
                "sent_order": sent_order,
                "gap_ms": gap_ms,
                "follow_original_correction_ns": correction_ns,
            })
            self.store.add_event("drill-burst", f"演练注入 {sent_order} 报文对 {key}", **results[-1])
            if i + 1 < count:
                await asyncio.sleep(max(0.0, burst_gap_ms) / 1000.0)
        return results

    async def inject_single(
        self,
        kind: str,
        *,
        sequence_id: Optional[int] = None,
        domain: int = 0,
        source_clock_id: str = "020000fffe000001",
        source_port: int = 1,
        correction_ns: float = 0.0,
    ) -> dict[str, Any]:
        clock = clock_id_from_hex(source_clock_id)
        if sequence_id is None:
            self.store.auto_seq += 1
            seq = self.store.auto_seq
        else:
            seq = sequence_id
        if kind == "sync":
            frame = build_sync(domain=domain, sequence_id=seq, clock_id=clock, source_port=source_port)
        elif kind == "follow":
            frame = build_follow_up(
                domain=domain, sequence_id=seq, clock_id=clock, source_port=source_port,
                correction_ns=correction_ns,
            )
        else:
            raise ValueError("kind must be 'sync' or 'follow'")
        await self._send_inject(frame)
        key = f"d{domain}/{clock.hex()}/p{source_port}/seq{seq}"
        self.store.add_event("drill-inject", f"演练注入单帧 {kind} {key}", frame_kind=kind, key=key)
        return {"key": key, "kind": kind, "sequence_id": seq, "domain": domain,
                "source_clock_id": clock.hex(), "source_port": source_port}

    async def send_hex_frames(self, frames_hex: list[str], gap_ms: float = 20.0) -> list[dict[str, Any]]:
        sent = []
        for idx, hex_text in enumerate(frames_hex):
            data = bytes.fromhex(hex_text.strip().replace(" ", ""))
            await self._send_inject(data)
            sent.append({"index": idx, "length": len(data), "hex": data.hex()})
            if idx + 1 < len(frames_hex):
                await asyncio.sleep(max(0.0, gap_ms) / 1000.0)
        self.store.add_event("drill-hex", f"按给定顺序注入 {len(frames_hex)} 帧原始 HEX")
        return sent
