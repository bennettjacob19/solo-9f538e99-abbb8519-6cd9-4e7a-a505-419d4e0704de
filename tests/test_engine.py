"""引擎级测试: 真实 asyncio UDP 环回 + 两路队列/配对/暂缓/延迟/超时/单步出口。

所有端口由内核分配(端口 0), 不依赖 Docker 或外部服务。
"""

from __future__ import annotations

import asyncio
import socket
import time
import unittest

from app.config import PathConfig, Settings
from app.engine import TransparentClock
from app.ptp import FLAG_TWO_STEP, PairKey, build_follow_up, build_sync, parse_message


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


def make_mixed_settings(pair_timeout_s: float = 0.5) -> Settings:
    """A=单步口(只认单步 Sync 的接收器), B=双步口(照常转发)。"""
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
            PathConfig("path-a", "A路·单步", "127.0.0.1", 0, 0, mode="one-step"),
            PathConfig("path-b", "B路·双步", "127.0.0.1", 0, 0, mode="two-step"),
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


class OneStepEngineTests(unittest.IsolatedAsyncioTestCase):
    """A=单步口 / B=双步口 混合模式下的单步语义。"""

    async def asyncSetUp(self) -> None:
        self.settings = make_mixed_settings()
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

    async def _wait_caps(self, path_id: str, seq: int, types: list[str], timeout: float = 6.0):
        def pred() -> bool:
            caps = list(reversed(self.engine.store.list_captured(path_id, sequence_id=seq)))
            return [c.message_type for c in caps] == types
        self.assertTrue(await wait_until(pred, timeout),
                        f"{path_id} seq={seq} 实收未达 {types}: "
                        f"{[c.message_type for c in self.engine.store.list_captured(path_id, sequence_id=seq)]}")
        return list(reversed(self.engine.store.list_captured(path_id, sequence_id=seq)))

    async def test_09_one_step_emits_single_sync_with_follow_origin_and_summed_correction(self) -> None:
        seq = 2001
        sec, nano = 1_700_000_000, 555
        await self.engine.inject_burst(
            sequence_id=seq, gap_ms=10, correction_ns=2500.0, sync_correction_ns=100.0,
            origin_seconds=sec, origin_nanos=nano,
        )
        rec = await self._wait_status(seq, "paired")
        # 单步口: 只有一帧 Sync, 没有 Follow_Up
        caps_a = await self._wait_caps("path-a", seq, ["Sync"])
        # 双步口: 照常 Sync + Follow_Up
        caps_b = await self._wait_caps("path-b", seq, ["Sync", "Follow_Up"])
        cap = caps_a[0]
        frame = bytes.fromhex(cap.hex_frame)
        m = parse_message(frame)
        self.assertEqual(m.flags & FLAG_TWO_STEP, 0)  # 双步标志已清
        self.assertEqual(m.origin_timestamp_ns, sec * 1_000_000_000 + nano)  # 取自 Follow_Up
        # 域/源端口标识/序号保留
        self.assertEqual((m.domain, m.clock_id, m.source_port, m.sequence_id),
                         (0, self.clock, 1, seq))
        pr_a = rec.paths["path-a"]
        self.assertTrue(pr_a.one_step_sent)
        self.assertFalse(pr_a.follow_forwarded)
        # 定点精确: 新修正 raw = 两帧原修正 raw 之和 + 驻留 raw
        sync_raw = parse_message(build_sync(sequence_id=seq, correction_ns=100.0)).correction_raw
        follow_raw = parse_message(
            build_follow_up(sequence_id=seq, correction_ns=2500.0)).correction_raw
        self.assertEqual(pr_a.correction_after_raw,
                         sync_raw + follow_raw + pr_a.residence_ns * 65536)
        self.assertAlmostEqual(cap.correction_ns, 2600.0 + pr_a.residence_ns, places=3)
        # 双步口仍按老规则: Follow 修正 = Follow 原值 + 本路驻留
        pr_b = rec.paths["path-b"]
        follow_cap = [c for c in caps_b if c.message_type == "Follow_Up"][0]
        self.assertAlmostEqual(follow_cap.correction_ns, 2500.0 + pr_b.residence_ns, places=3)
        self.assertEqual(self.engine.paths["path-a"].one_step_sent, 1)

    async def test_10_follow_first_pair_still_synthesizes_on_one_step_port(self) -> None:
        seq = 2002
        sec = 1_700_001_000
        await self.engine.inject_burst(
            order="follow-first", gap_ms=20, sequence_id=seq,
            origin_seconds=sec, origin_nanos=0,
        )
        rec = await self._wait_status(seq, "paired")
        self.assertEqual(rec.order, "follow-first")
        caps_a = await self._wait_caps("path-a", seq, ["Sync"])
        self.assertEqual(caps_a[0].origin_timestamp_ns, sec * 1_000_000_000)
        await self._wait_caps("path-b", seq, ["Sync", "Follow_Up"])

    async def test_11_timeout_missing_follow_one_step_skips_two_step_forwards_sync(self) -> None:
        seq = 2003
        await self.engine.inject_single("sync", sequence_id=seq)
        rec = await self._wait_status(seq, "timeout", timeout=4.0)
        self.assertEqual(rec.missing, "follow")
        await asyncio.sleep(0.2)
        # 单步口: 跳过, 零实收, 记明原因
        self.assertEqual(self.engine.store.list_captured("path-a", sequence_id=seq), [])
        pr_a = rec.paths["path-a"]
        self.assertTrue(pr_a.skipped)
        self.assertEqual(pr_a.skip_reason, "timeout-missing")
        self.assertFalse(pr_a.one_step_sent)
        # 双步口: Sync 照常先发出
        caps_b = await self._wait_caps("path-b", seq, ["Sync"], timeout=3.0)
        self.assertEqual(len(caps_b), 1)
        self.assertEqual(self.engine.paths["path-a"].skipped_timeout, 1)

    async def test_12_timeout_missing_sync_one_step_skips_drops_orphan(self) -> None:
        seq = 2004
        await self.engine.inject_single("follow", sequence_id=seq, correction_ns=777.0)
        rec = await self._wait_status(seq, "timeout", timeout=4.0)
        self.assertEqual(rec.missing, "sync")
        await asyncio.sleep(0.2)
        pr_a = rec.paths["path-a"]
        self.assertTrue(pr_a.skipped)
        self.assertEqual(pr_a.skip_reason, "timeout-missing")
        self.assertEqual(self.engine.store.list_captured("path-a", sequence_id=seq), [])
        self.assertEqual(self.engine.store.list_captured("path-b", sequence_id=seq), [])

    async def test_13_origin_regression_skipped_but_later_advancing_pair_sends(self) -> None:
        # 第一对: 发起时间 T1
        await self.engine.inject_burst(sequence_id=2005, origin_seconds=1_700_002_000)
        await self._wait_caps("path-a", 2005, ["Sync"])
        # 第二对: 发起时间倒退 -> 单步口跳过, 双步口照常
        await self.engine.inject_burst(sequence_id=2006, origin_seconds=1_700_001_999)
        await self._wait_status(2006, "paired")
        await asyncio.sleep(0.3)
        rec_bad = self._rec(2006)
        pr_bad = rec_bad.paths["path-a"]
        self.assertTrue(pr_bad.skipped)
        self.assertEqual(pr_bad.skip_reason, "origin-regression")
        self.assertEqual(self.engine.store.list_captured("path-a", sequence_id=2006), [])
        await self._wait_caps("path-b", 2006, ["Sync", "Follow_Up"])
        # 第三对: 发起时间前进(超过 T1) -> 正常发出
        await self.engine.inject_burst(sequence_id=2007, origin_seconds=1_700_002_001)
        caps = await self._wait_caps("path-a", 2007, ["Sync"])
        self.assertEqual(caps[0].origin_timestamp_ns, 1_700_002_001 * 1_000_000_000)
        self.assertEqual(self.engine.paths["path-a"].skipped_origin, 1)

    async def test_14_later_completed_pair_can_be_sent_first_without_regression(self) -> None:
        """后到而先配齐的报文对可以先发: 同发起时间不视为倒退, 按实发顺序出帧。"""
        # 先发 seq=2010 的 Sync(Follow 暂缓不发 -> 配对挂起)
        addr = self.engine._ingress_addr
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.sendto(build_sync(sequence_id=2010, origin_seconds=1_700_003_000), addr)
            await asyncio.sleep(0.1)
            # seq=2011 完整一对先配齐, 发起时间相同 -> 可以先发
            await self.engine.inject_burst(sequence_id=2011, origin_seconds=1_700_003_000)
            caps_2011 = await self._wait_caps("path-a", 2011, ["Sync"])
            # 此时 2010 在单步口仍无任何实收
            self.assertEqual(self.engine.store.list_captured("path-a", sequence_id=2010), [])
            # 再补齐 2010 的 Follow_Up
            sock.sendto(build_follow_up(sequence_id=2010, precise_seconds=1_700_003_000), addr)
            caps_2010 = await self._wait_caps("path-a", 2010, ["Sync"])
        finally:
            sock.close()
        # 单步口实发顺序: 2011 先于 2010(后完成的先发), 两者都未被判倒退
        self.assertLess(caps_2011[0].recv_perf_ns, caps_2010[0].recv_perf_ns)
        rec_2010 = await self._wait_status(2010, "paired")
        self.assertTrue(rec_2010.paths["path-a"].one_step_sent)
        self.assertFalse(rec_2010.paths["path-a"].skipped)

    async def test_15_one_step_residence_includes_hold_and_delay(self) -> None:
        seq = 2012
        self.engine.set_delay_ms("path-a", 60)
        try:
            await self.engine.inject_burst(sequence_id=seq, origin_seconds=1_700_004_000)
            caps = await self._wait_caps("path-a", seq, ["Sync"], timeout=6.0)
            rec = self._rec(seq)
            pr_a = rec.paths["path-a"]
            self.assertGreaterEqual(pr_a.residence_ns, 50_000_000)  # 60ms 延迟计入驻留
            self.assertAlmostEqual(caps[0].correction_ns, pr_a.residence_ns, places=3)
        finally:
            self.engine.set_delay_ms("path-a", 0)

    async def test_16_reset_clears_one_step_state(self) -> None:
        await self.engine.inject_burst(sequence_id=2013, origin_seconds=1_700_005_000)
        await self._wait_caps("path-a", 2013, ["Sync"])
        self.engine.reset_runtime()
        self.assertEqual(self.engine.paths["path-a"].last_origin_ns, {})
        self.assertEqual(self.engine.paths["path-a"].one_step_sent, 0)
        # reset 后单调性基线重新开始: 用更小的发起时间也不会被判倒退
        await self.engine.inject_burst(sequence_id=2014, origin_seconds=1_699_999_000)
        caps = await self._wait_caps("path-a", 2014, ["Sync"])
        self.assertEqual(len(caps), 1)

    async def test_17_late_frame_after_timeout_is_ignored(self) -> None:
        """看门狗超时后迟到的另一半帧不得重新配对: 单步口维持跳过, 无双步口乱序。"""
        seq = 2015
        addr = self.engine._ingress_addr
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            # Follow 先到 -> 缺 Sync 超时
            sock.sendto(build_follow_up(sequence_id=seq, precise_seconds=1_700_006_000), addr)
            rec = await self._wait_status(seq, "timeout", timeout=4.0)
            self.assertEqual(rec.missing, "sync")
            pr_a = rec.paths["path-a"]
            self.assertTrue(pr_a.skipped and pr_a.skip_reason == "timeout-missing")
            # 迟到 Sync
            sock.sendto(build_sync(sequence_id=seq, origin_seconds=1_700_006_000), addr)
            await asyncio.sleep(0.4)
            rec = self._rec(seq)
            self.assertEqual(rec.status, "timeout")  # 不重新配对
            pr_a = rec.paths["path-a"]
            self.assertFalse(pr_a.one_step_sent)
            self.assertTrue(pr_a.skipped)
            self.assertEqual(self.engine.store.list_captured("path-a", sequence_id=seq), [])
            self.assertEqual(self.engine.store.list_captured("path-b", sequence_id=seq), [])
            self.assertIn("late-frame-ignored", {e.kind for e in self.engine.store.events})
        finally:
            sock.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
