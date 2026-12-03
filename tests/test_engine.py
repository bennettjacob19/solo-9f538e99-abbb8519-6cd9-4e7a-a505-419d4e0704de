"""引擎级测试: 真实 asyncio UDP 环回 + 两路队列/配对/暂缓/延迟/超时。

所有端口由内核分配(端口 0), 不依赖 Docker 或外部服务。
"""

from __future__ import annotations

import asyncio
import socket
import time
import unittest

from app.config import PathConfig, Settings
from app.engine import TransparentClock
from app.ptp import PairKey, build_follow_up, build_sync


def make_settings(pair_timeout_s: float = 0.5) -> Settings:
    return Settings(
        http_host="127.0.0.1",
        http_port=0,
        ingress_bind="127.0.0.1",
        ingress_port=0,
        ingress_target_host="127.0.0.1",
        pair_timeout_s=pair_timeout_s,
        timeout_action="drop",
        event_log_path="",
        captured_per_path=300,
        pairs_keep=500,
        paths=(
            PathConfig("path-a", "A路", "127.0.0.1", 0, 0),
            PathConfig("path-b", "B路", "127.0.0.1", 0, 0),
        ),
    )


async def wait_until(pred, timeout: float = 6.0, interval: float = 0.02) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return True
        await asyncio.sleep(interval)
    return pred()


class EngineTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.settings = make_settings()
        self.engine = TransparentClock(self.settings)
        await self.engine.start()
        self.clock = "020000fffe000001"
        self.key = lambda seq: PairKey(0, self.clock, 1, seq)  # noqa: E731

    async def asyncTearDown(self) -> None:
        await self.engine.stop()

    def _rec(self, seq: int):
        return self.engine.store.get_pair(self.key(seq))

    async def _wait_status(self, seq: int, status: str, timeout: float = 6.0):
        def pred() -> bool:
            rec = self._rec(seq)
            return rec is not None and rec.status == status
        ok = await wait_until(pred, timeout=timeout)
        rec = self._rec(seq)
        self.assertTrue(ok, f"seq={seq} 等待状态 {status} 超时, 当前={rec.status if rec else None}")
        return rec

    async def _wait_paired(self, seq: int, timeout: float = 6.0):
        return await self._wait_status(seq, "paired", timeout=timeout)

    async def _wait_caps(self, path_id: str, seq: int, types: list[str], timeout: float = 6.0):
        def pred() -> bool:
            caps = list(reversed(self.engine.store.list_captured(path_id, sequence_id=seq)))
            return [c.message_type for c in caps] == types
        self.assertTrue(await wait_until(pred, timeout),
                        f"{path_id} seq={seq} 实收未达 {types}: "
                        f"{[c.message_type for c in self.engine.store.list_captured(path_id, sequence_id=seq)]}")
        return list(reversed(self.engine.store.list_captured(path_id, sequence_id=seq)))

    # ------------------------------------------------------------------ tests
    async def test_01_sync_first_correction_chain(self) -> None:
        seq = 1001
        await self.engine.inject_burst(sequence_id=seq, gap_ms=10, correction_ns=2500.0)
        rec = await self._wait_paired(seq)
        self.assertEqual(rec.order, "sync-first")
        for pid in ("path-a", "path-b"):
            caps = await self._wait_caps(pid, seq, ["Sync", "Follow_Up"])
            pr = rec.paths[pid]
            self.assertIsNotNone(pr.residence_ns)
            self.assertLess(pr.residence_ns, 100_000_000)  # 无人工延迟 < 100ms
            # 新修正 = 原修正 + 驻留(定点 raw 精确关系)
            self.assertEqual(pr.correction_after_raw,
                             pr.correction_before_raw + pr.residence_ns * 65536)
            # 下游实测 Follow 修正值与引擎核算一致
            follow_cap = [c for c in caps if c.message_type == "Follow_Up"][0]
            self.assertAlmostEqual(follow_cap.correction_ns, pr.correction_after_ns, places=3)
            self.assertAlmostEqual(follow_cap.correction_ns, 2500.0 + pr.residence_ns, places=3)

    async def test_02_follow_first_reorder(self) -> None:
        seq = 1002
        await self.engine.inject_burst(order="follow-first", gap_ms=25, sequence_id=seq)
        rec = await self._wait_paired(seq)
        self.assertEqual(rec.order, "follow-first")
        kinds = {e.kind for e in self.engine.store.events}
        self.assertIn("follow-buffered", kinds)
        for pid in ("path-a", "path-b"):
            caps = await self._wait_caps(pid, seq, ["Sync", "Follow_Up"])
            self.assertEqual([c.message_type for c in caps], ["Sync", "Follow_Up"])
            pr = rec.paths[pid]
            self.assertTrue(pr.follow_forwarded)
            self.assertGreater(pr.correction_after_ns, 0.0)  # 驻留已补入

    async def test_03_sync_only_timeout_records_missing_follow(self) -> None:
        seq = 1003
        await self.engine.inject_single("sync", sequence_id=seq)
        rec = await self._wait_status(seq, "timeout", timeout=4.0)
        self.assertEqual(rec.missing, "follow")
        for pid in ("path-a", "path-b"):
            caps = await self._wait_caps(pid, seq, ["Sync"], timeout=3.0)
            self.assertEqual(len(caps), 1)

    async def test_04_follow_only_timeout_drops_orphan(self) -> None:
        seq = 1004
        await self.engine.inject_single("follow", sequence_id=seq, correction_ns=777.0)
        rec = await self._wait_status(seq, "timeout", timeout=4.0)
        self.assertEqual(rec.missing, "sync")
        await asyncio.sleep(0.2)
        for pid in ("path-a", "path-b"):
            self.assertEqual(self.engine.store.list_captured(pid, sequence_id=seq), [])
            self.assertFalse(rec.paths[pid].follow_forwarded)

    async def test_05_hold_one_path_other_keeps_forwarding(self) -> None:
        seq = 1005
        self.engine.set_held("path-b", True)
        await asyncio.sleep(0.1)
        await self.engine.inject_burst(sequence_id=seq, gap_ms=10)
        rec = await self._wait_paired(seq)
        # A 路照常收齐
        caps_a = await self._wait_caps("path-a", seq, ["Sync", "Follow_Up"])
        self.assertEqual(len(caps_a), 2)
        # B 路持续暂缓约 0.35s: 零实收且 Sync 未出口
        await asyncio.sleep(0.35)
        self.assertEqual(self.engine.store.list_captured("path-b", sequence_id=seq), [])
        self.assertIsNone(rec.paths["path-b"].sync_egress_perf_ns)
        self.assertIsNotNone(rec.paths["path-a"].residence_ns)
        self.assertLess(rec.paths["path-a"].residence_ns, 100_000_000)
        # 恢复后 B 补出, 驻留包含暂缓时长
        self.engine.set_held("path-b", False)
        caps_b = await self._wait_caps("path-b", seq, ["Sync", "Follow_Up"], timeout=6.0)
        self.assertEqual([c.message_type for c in caps_b], ["Sync", "Follow_Up"])
        self.assertGreaterEqual(rec.paths["path-b"].residence_ns, 250_000_000)
        self.engine.set_held("path-b", False)

    async def test_06_single_port_delay_is_counted_in_residence(self) -> None:
        seq = 1006
        self.engine.set_delay_ms("path-a", 80)
        try:
            await self.engine.inject_burst(sequence_id=seq, gap_ms=10)
            rec = await self._wait_paired(seq)
            await self._wait_caps("path-a", seq, ["Sync", "Follow_Up"])
            await self._wait_caps("path-b", seq, ["Sync", "Follow_Up"])
            pa = rec.paths["path-a"]
            pb = rec.paths["path-b"]
            self.assertGreaterEqual(pa.residence_ns, 70_000_000)
            self.assertLess(pa.residence_ns, 500_000_000)
            self.assertLess(pb.residence_ns, 150_000_000)
            self.assertGreater(pa.residence_ns - pb.residence_ns, 50_000_000)
        finally:
            self.engine.set_delay_ms("path-a", 0)

    async def test_07_external_udp_socket_ingress(self) -> None:
        """用测试侧独立 UDP socket 直接打引擎入站口(跨 socket 真实 UDP)。"""
        seq = 1007
        addr = self.engine._ingress_addr
        self.assertIsNotNone(addr)
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.sendto(build_sync(sequence_id=seq), addr)
            await asyncio.sleep(0.05)
            sock.sendto(build_follow_up(sequence_id=seq, correction_ns=12.0), addr)
        finally:
            sock.close()
        rec = await self._wait_paired(seq)
        self.assertEqual(rec.order, "sync-first")
        for pid in ("path-a", "path-b"):
            await self._wait_caps(pid, seq, ["Sync", "Follow_Up"])

    async def test_08_reset_clears_runtime(self) -> None:
        seq = 1008
        await self.engine.inject_burst(sequence_id=seq)
        await self._wait_paired(seq)
        self.engine.reset_runtime()
        self.assertEqual(len(self.engine.store.pairs), 0)
        for pid in ("path-a", "path-b"):
            self.assertEqual(len(self.engine.store.captured[pid]), 0)
        self.assertEqual(self.engine.store.stats["paired"], 0)
        # reset 后仍可继续服务
        seq2 = 1009
        await self.engine.inject_burst(sequence_id=seq2)
        await self._wait_paired(seq2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
