#!/usr/bin/env python3
"""端到端场景核验: 对正在运行的 FastAPI 演练台执行必测场景并核对结果。

部署形态: A 口=单步(one-step, 给只认单步 Sync 的接收器), B 口=双步(two-step, 照常转发)。

场景:
  S1 单口延迟   : A 路加 120ms 人为延迟, 核对 A/B 各自驻留与 correction 增量
  S2 乱序       : /api/drill/reorder 让 Follow_Up 先到, 核对配对与出口顺序
  S3 暂缓一路   : hold B 路, 核对 A 照常收发、B 积压; resume 后 B 补出且驻留含暂缓时长
  S4 配对超时   : 只发 Sync / 只发 Follow_Up, 核对 timeout + missing、单步口跳过与双步口实收
  S5 外部 UDP   : 用 scripts/ptp_drill.py 经真实 UDP 入站口再打一对(可选)
  S6 单步口语义 : 单帧 Sync/清双步标志/发起时间取自 Follow_Up/两帧修正合计/
                  发起时间倒退跳过/后配齐的报文对可先发/新旧报文交错

只用标准库; 输出人类可读表格 + JSON 报告; 任一断言失败退出码 1。

用法:
  python scripts/run_scenarios.py --base-url http://127.0.0.1:8000 \
      --udp-host 127.0.0.1 --udp-port 3190 --report data/verify-report.json
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Optional

REPO_ROOT = Path(__file__).resolve().parent.parent

import sys as _sys
_sys.path.insert(0, str(REPO_ROOT))
from app.ptp import (  # noqa: E402
    FLAG_TWO_STEP,
    build_follow_up as _bf,
    build_sync as _bs,
    parse_message as _parse,
)


class CheckRunner:
    def __init__(self, base_url: str, report_path: Path):
        self.base_url = base_url.rstrip("/")
        self.report_path = report_path
        self.checks: list[dict[str, Any]] = []
        self.scenarios: dict[str, Any] = {}
        self.metrics: list[dict[str, Any]] = []

    # ------------------------------------------------------------ http
    def request(self, method: str, path: str, body: Optional[dict] = None, timeout: float = 15) -> Any:
        url = self.base_url + path
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")
            raise RuntimeError(f"HTTP {exc.code} {method} {path}: {detail[:500]}") from exc

    def get(self, path: str) -> Any:
        return self.request("GET", path)

    def post(self, path: str, body: Optional[dict] = None) -> Any:
        return self.request("POST", path, body if body is not None else {})

    def put(self, path: str, body: dict) -> Any:
        return self.request("PUT", path, body)

    # ------------------------------------------------------------ helpers
    def check(self, name: str, ok: bool, detail: str = "", **metrics: Any) -> bool:
        rec = {"name": name, "ok": bool(ok), "detail": detail, "metrics": metrics}
        self.checks.append(rec)
        flag = "PASS" if ok else "FAIL"
        print(f"  [{flag}] {name}" + (f" -- {detail}" if detail else ""))
        if metrics:
            self.metrics.append({"check": name, **metrics})
        return bool(ok)

    def wait_until(self, pred: Callable[[], bool], timeout: float = 8.0, interval: float = 0.15) -> bool:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            try:
                if pred():
                    return True
            except Exception:
                pass
            time.sleep(interval)
        try:
            return pred()
        except Exception:
            return False

    def wait_health(self, timeout: float = 30.0) -> bool:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            try:
                h = self.get("/healthz")
                if h.get("status") == "ok":
                    return True
            except Exception:
                time.sleep(0.5)
        return False

    def pair(self, seq: int, domain: int = 0, clock: str = "020000fffe000001", port: int = 1) -> Optional[dict]:
        try:
            return self.get(
                f"/api/pair?domain={domain}&source_clock_id={clock}&source_port={port}&sequence_id={seq}"
            )
        except RuntimeError:
            return None

    def wait_pair(self, seq: int, status: Optional[str] = None, timeout: float = 10.0) -> dict:
        def pred() -> bool:
            rec = self.pair(seq)
            return rec is not None and (status is None or rec.get("status") == status)
        ok = self.wait_until(pred, timeout=timeout)
        rec = self.pair(seq)
        if rec is None:
            raise RuntimeError(f"配对记录 seq={seq} 不存在")
        if status and rec.get("status") != status:
            raise RuntimeError(f"seq={seq} 状态 {rec.get('status')} != {status}")
        if not ok:
            raise RuntimeError(f"等待 seq={seq} 状态 {status} 超时, 当前 {rec.get('status')}")
        return rec

    def wait_settled(self, seq: int, timeout: float = 15.0) -> dict:
        """等待配对记录在所有路径上处理完成(双步 Follow 已发 / 单步已发或跳过, 或配对超时), 返回最新快照。"""
        def pred() -> bool:
            rec = self.pair(seq)
            if rec is None:
                return False
            if rec.get("status") == "timeout":
                return True
            if not rec.get("paths"):
                return False
            for p in rec["paths"]:
                if p.get("mode") == "one-step":
                    if not (p.get("one_step_sent") or p.get("skipped")):
                        return False
                elif not p.get("follow_forwarded"):
                    return False
            return True
        self.wait_until(pred, timeout=timeout, interval=0.1)
        rec = self.pair(seq)
        if rec is None:
            raise RuntimeError(f"配对记录 seq={seq} 不存在")
        return rec

    def path_modes(self) -> dict[str, str]:
        paths = self.get("/api/paths")["paths"]
        return {p["path_id"]: p.get("mode", "two-step") for p in paths}

    def captured(self, path_id: str, seq: int) -> list[dict]:
        r = self.get(f"/api/paths/{path_id}/captured?limit=200&sequence_id={seq}")
        return list(reversed(r["packets"]))  # 时间正序

    def wait_captured_types(self, path_id: str, seq: int, types: list[str], timeout: float = 8.0) -> list[dict]:
        def pred() -> bool:
            caps = self.captured(path_id, seq)
            return [c["message_type"] for c in caps] == types
        if not self.wait_until(pred, timeout=timeout):
            caps = self.captured(path_id, seq)
            raise RuntimeError(f"{path_id} seq={seq} 实收类型 {[c['message_type'] for c in caps]} != {types}")
        return self.captured(path_id, seq)

    @staticmethod
    def path_result(pair_rec: dict, path_id: str) -> dict:
        for p in pair_rec["paths"]:
            if p["path_id"] == path_id:
                return p
        raise KeyError(path_id)

    def check_correction_chain(self, tag: str, seq: int, pair_rec: dict) -> None:
        """按路模式核对修正链, 且与下游 UDP 实收报文一致。

        * two-step 路: 新修正(Follow_Up) = Follow 原修正 + 本路驻留;
        * one-step 路: 新修正(单步 Sync) = Sync 原修正 + Follow 原修正 + 本路驻留。
        """
        for pid in ("path-a", "path-b"):
            pr = self.path_result(pair_rec, pid)
            caps = self.captured(pid, seq)
            mode = pr.get("mode", "two-step")
            if mode == "one-step":
                if pr.get("skipped"):
                    self.check(
                        f"{tag} {pid}(单步) 跳过且零实收, 原因已记录",
                        caps == [] and pr.get("skip_reason"),
                        detail=f"skip_reason={pr.get('skip_reason')}, note={pr.get('note')}",
                    )
                    continue
                cap_sync = next((c for c in caps if c["message_type"] == "Sync"), None)
                chain_complete = (
                    pr.get("residence_ns") is not None
                    and pr.get("correction_before_ns") is not None
                    and pr.get("correction_after_ns") is not None
                )
                # 单步口只应有一帧 Sync, 绝不能出现 Follow_Up
                ok_shape = cap_sync is not None and all(c["message_type"] == "Sync" for c in caps) and len(caps) == 1
                ok_chain = chain_complete and abs(
                    (pr["correction_after_ns"] - pr["correction_before_ns"]) - pr["residence_ns"]
                ) < 0.01
                ok_cap = cap_sync is not None and chain_complete and abs(
                    cap_sync["correction_ns"] - pr["correction_after_ns"]
                ) < 0.01
                self.check(
                    f"{tag} {pid}(单步) 仅一帧 Sync 且修正=两帧原修正之和+驻留, 与实收一致",
                    ok_shape and ok_chain and ok_cap,
                    detail=(
                        f"实收类型={[c['message_type'] for c in caps]}, 两帧原修正之和="
                        f"{pr.get('correction_before_ns')}ns, 驻留={pr.get('residence_ms')}ms, "
                        f"新={pr.get('correction_after_ns')}ns, 实收={cap_sync['correction_ns'] if cap_sync else '缺失'}ns"
                    ),
                    residence_ms=pr.get("residence_ms"),
                    correction_before_ns=pr.get("correction_before_ns"),
                    correction_after_ns=pr.get("correction_after_ns"),
                )
            else:
                follows = [c for c in caps if c["message_type"] == "Follow_Up"]
                cap_follow = follows[-1] if follows else None
                chain_complete = (
                    pr.get("residence_ns") is not None
                    and pr.get("correction_before_ns") is not None
                    and pr.get("correction_after_ns") is not None
                )
                ok_chain = chain_complete and abs(
                    (pr["correction_after_ns"] - pr["correction_before_ns"]) - pr["residence_ns"]
                ) < 0.01
                ok_cap = cap_follow is not None and chain_complete and abs(
                    cap_follow["correction_ns"] - pr["correction_after_ns"]
                ) < 0.01
                self.check(
                    f"{tag} {pid}(双步) 修正链(原修正+驻留=新修正)且与下游实收一致",
                    ok_chain and ok_cap,
                    detail=(
                        f"驻留={pr.get('residence_ms')}ms, 原={pr.get('correction_before_ns')}ns, "
                        f"新={pr.get('correction_after_ns')}ns, 下游Follow correction="
                        f"{cap_follow['correction_ns'] if cap_follow else '缺失'}ns"
                    ),
                    residence_ms=pr.get("residence_ms"),
                    correction_before_ns=pr.get("correction_before_ns"),
                    correction_after_ns=pr.get("correction_after_ns"),
                    captured_follow_correction_ns=cap_follow["correction_ns"] if cap_follow else None,
                )

    # ------------------------------------------------------------ scenarios
    def run(self, udp_host: Optional[str], udp_port: int, skip_udp: bool) -> int:
        print(f"== 目标服务: {self.base_url} ==")
        if not self.wait_health():
            print("服务健康检查失败, 请先启动: docker compose up --build 或 /tmp/ptpvenv/bin/python -m uvicorn ...")
            return 2
        h = self.get("/healthz")
        print(f"   healthz ok, stats={h.get('stats')}")

        # 干净起点 + 复位控制面
        self.post("/api/reset")
        self.put("/api/config", {"pair_timeout_s": 2.0, "timeout_action": "drop"})
        self.post("/api/paths/path-a/control", {"held": False, "delay_ms": 0})
        self.post("/api/paths/path-b/control", {"held": False, "delay_ms": 0})
        time.sleep(0.2)
        modes = self.path_modes()
        print(f"   出口模式: {modes}")
        self.check("部署形态: path-a=单步(one-step), path-b=双步(two-step)",
                   modes.get("path-a") == "one-step" and modes.get("path-b") == "two-step",
                   detail=str(modes))
        one_step_pid = next((pid for pid, m in modes.items() if m == "one-step"), "path-a")
        two_step_pid = next((pid for pid, m in modes.items() if m == "two-step"), "path-b")
        self.scenarios["path_modes"] = modes

        self.scenarios["S1_single_port_delay"] = self.s1_delay(one_step_pid, two_step_pid)
        self.scenarios["S2_reorder"] = self.s2_reorder(one_step_pid, two_step_pid)
        self.scenarios["S3_hold_one_path"] = self.s3_hold(one_step_pid, two_step_pid)
        self.scenarios["S4_pair_timeout"] = self.s4_timeout(one_step_pid, two_step_pid)
        if not skip_udp and udp_host:
            self.scenarios["S5_external_udp_client"] = self.s5_external_udp(
                udp_host, udp_port, one_step_pid, two_step_pid)
        else:
            print("== S5 外部 UDP 客户端: 跳过 ==")
        self.scenarios["S6_one_step_semantics"] = self.s6_one_step(one_step_pid, two_step_pid)

        self.write_report()
        failed = [c for c in self.checks if not c["ok"]]
        print(f"\n== 汇总: {len(self.checks) - len(failed)}/{len(self.checks)} 项断言通过 ==")
        if failed:
            for c in failed:
                print(f"  FAIL: {c['name']} -- {c['detail']}")
            return 1
        print("全部场景核验通过。报告: " + str(self.report_path))
        return 0

    def s1_delay(self, one_pid: str, two_pid: str) -> dict:
        print("\n== S1 单口延迟: 单步口注入 120ms 人为延迟, 双步口无延迟 ==")
        seq = 2101
        self.post(f"/api/paths/{one_pid}/delay", {"delay_ms": 120})
        self.post(f"/api/paths/{two_pid}/delay", {"delay_ms": 0})
        self.post("/api/drill/burst", {
            "order": "sync-first", "sequence_id": seq, "gap_ms": 20,
            "correction_ns": 2500.0, "sync_correction_ns": 100.0,
        })
        rec = self.wait_pair(seq, status="paired", timeout=10)
        # 单步口等齐后只有一帧 Sync; 双步口 Sync+Follow_Up
        self.wait_captured_types(one_pid, seq, ["Sync"], timeout=10)
        self.wait_captured_types(two_pid, seq, ["Sync", "Follow_Up"], timeout=10)
        rec = self.wait_settled(seq, timeout=15)  # 单步口有 120ms 延迟, 等两路处理完
        po = self.path_result(rec, one_pid)
        pt = self.path_result(rec, two_pid)
        o_ms, t_ms = po["residence_ms"] or -1, pt["residence_ms"] or -1
        self.check("S1 配对顺序 sync-first", rec["order"] == "sync-first", f"order={rec['order']}")
        self.check(f"S1 单步口 {one_pid} 驻留覆盖120ms人为延迟(>=100ms)", o_ms >= 100.0,
                   f"residence={o_ms} ms")
        self.check("S1 单步口驻留上限合理(<500ms)", o_ms < 500.0, f"residence={o_ms} ms")
        self.check(f"S1 双步口 {two_pid} 无额外延迟(<150ms)", t_ms < 150.0, f"residence={t_ms} ms")
        self.check("S1 两路驻留差体现单口延迟(>=80ms)", o_ms - t_ms >= 80.0,
                   f"{o_ms} - {t_ms} = {round(o_ms - t_ms, 3)} ms")
        self.check("S1 单步口原修正为两帧之和(100+2500=2600ns)",
                   abs(po["correction_before_ns"] - 2600.0) < 0.01,
                   f"before={po['correction_before_ns']} ns")
        self.check("S1 双步口原修正保留 Follow 值(2500ns)",
                   abs(pt["correction_before_ns"] - 2500.0) < 0.01,
                   f"before={pt['correction_before_ns']} ns")
        self.check_correction_chain("S1", seq, rec)
        self.post(f"/api/paths/{one_pid}/delay", {"delay_ms": 0})
        return {"seq": seq, "one_step_residence_ms": o_ms, "two_step_residence_ms": t_ms}

    def s2_reorder(self, one_pid: str, two_pid: str) -> dict:
        print("\n== S2 乱序: /api/drill/reorder 先发 Follow_Up 再发 Sync ==")
        seq = 2202
        self.post("/api/drill/reorder", {"sequence_id": seq, "gap_ms": 60, "correction_ns": 0.0})
        rec = self.wait_pair(seq, status="paired", timeout=10)
        self.check("S2 引擎识别为 follow-first 乱序并配对成功", rec["order"] == "follow-first",
                   f"order={rec['order']}, status={rec['status']}")
        events = self.get("/api/events?limit=200")["events"]
        saw_buffer = any(e["kind"] == "follow-buffered" and str(seq) in e["message"] for e in events)
        self.check("S2 事件流记录了 Follow_Up 先到缓存", saw_buffer)
        # 单步口: 一帧 Sync; 双步口: 严格先 Sync 后 Follow_Up
        caps_one = self.wait_captured_types(one_pid, seq, ["Sync"], timeout=10)
        caps_two = self.wait_captured_types(two_pid, seq, ["Sync", "Follow_Up"], timeout=10)
        self.check(f"S2 单步口 {one_pid} 只实收一帧 Sync(无 Follow_Up)",
                   [c["message_type"] for c in caps_one] == ["Sync"])
        self.check(f"S2 双步口 {two_pid} 出口仍严格先 Sync 后 Follow_Up",
                   [c["message_type"] for c in caps_two] == ["Sync", "Follow_Up"],
                   f"实收顺序={[c['message_type'] for c in caps_two]}")
        rec = self.wait_settled(seq, timeout=10)
        self.check_correction_chain("S2", seq, rec)
        return {"seq": seq, "order": rec["order"]}

    def s3_hold(self, one_pid: str, two_pid: str) -> dict:
        print("\n== S3 暂缓一路出口: hold 双步口, 单步口照常; 观察积压后恢复 ==")
        seq = 2303
        self.post(f"/api/paths/{two_pid}/hold", {"held": True})
        time.sleep(0.15)
        self.post("/api/drill/burst", {"order": "sync-first", "sequence_id": seq, "gap_ms": 20})
        self.wait_pair(seq, status="paired", timeout=10)
        # 单步口应很快收到那一帧 Sync(另一路暂缓不影响它)
        caps_one = self.wait_captured_types(one_pid, seq, ["Sync"], timeout=8)
        self.check("S3 暂缓双步口期间 单步口照常收到单帧 Sync", len(caps_one) == 1,
                   f"实收={[c['message_type'] for c in caps_one]}")
        # 再保持暂缓 ~0.8s, 双步口不应有任何实收
        time.sleep(0.8)
        caps_held = self.captured(two_pid, seq)
        rec_held = self.pair(seq)
        p_held = self.path_result(rec_held, two_pid)
        p_one = self.path_result(rec_held, one_pid)
        self.check("S3 双步口暂缓期间下游零实收(报文积压)", caps_held == [],
                   f"实收帧数={len(caps_held)}")
        self.check("S3 配对记录显示双步口的 Sync 尚未出口", p_held["sync_egress_wall"] is None,
                   f"sync_egress_wall={p_held['sync_egress_wall']}")
        self.check("S3 单步口在暂缓期间已完成驻留测量(<150ms)",
                   (p_one["residence_ms"] or 999) < 150.0, f"residence={p_one['residence_ms']} ms")
        hold_span_start = time.monotonic()
        self.post(f"/api/paths/{two_pid}/resume")
        caps_two = self.wait_captured_types(two_pid, seq, ["Sync", "Follow_Up"], timeout=10)
        flush_wait = time.monotonic() - hold_span_start
        rec_after = self.wait_settled(seq, timeout=8)
        p_two = self.path_result(rec_after, two_pid)
        p_one2 = self.path_result(rec_after, one_pid)
        two_ms = p_two["residence_ms"] or -1
        one_ms = p_one2["residence_ms"] or -1
        self.check("S3 恢复后双步口按先Sync后Follow补出",
                   [c["message_type"] for c in caps_two] == ["Sync", "Follow_Up"],
                   f"实收顺序={[c['message_type'] for c in caps_two]}, 恢复后等待={flush_wait:.2f}s")
        self.check("S3 双步口驻留如实包含暂缓时长(>=700ms)", two_ms >= 700.0,
                   f"residence={two_ms} ms")
        self.check("S3 单步口驻留不受另一路暂缓影响(<150ms)", one_ms < 150.0,
                   f"residence={one_ms} ms")
        self.check_correction_chain("S3", seq, rec_after)
        self.post(f"/api/paths/{two_pid}/hold", {"held": False})
        return {"seq": seq, "one_step_residence_ms": one_ms, "two_step_residence_ms": two_ms,
                "resume_flush_wait_s": round(flush_wait, 3)}

    def s4_timeout(self, one_pid: str, two_pid: str) -> dict:
        print("\n== S4 配对超时: 短超时 0.6s, 分别只发 Sync / 只发 Follow_Up ==")
        self.put("/api/config", {"pair_timeout_s": 0.6, "timeout_action": "drop"})
        self.post("/api/reset")
        # S4a: Sync only
        seq_s = 2404
        self.post("/api/drill/sync-only", {"sequence_id": seq_s})
        rec_s = self.wait_pair(seq_s, status="timeout", timeout=6)
        self.check("S4a 只发Sync -> 配对超时且 missing=follow",
                   rec_s["status"] == "timeout" and rec_s["missing"] == "follow",
                   f"status={rec_s['status']}, missing={rec_s['missing']}")
        time.sleep(0.2)
        # 单步口: 跳过、零实收、原因 timeout-missing
        pr_one = self.path_result(rec_s, one_pid)
        caps_one = self.captured(one_pid, seq_s)
        self.check(f"S4a 单步口 {one_pid} 跳过该对且零实收, 原因 timeout-missing",
                   caps_one == [] and pr_one["skipped"] and pr_one["skip_reason"] == "timeout-missing",
                   f"实收帧数={len(caps_one)}, skip_reason={pr_one.get('skip_reason')}")
        # 双步口: Sync 已照常出口(1帧)且无 Follow
        caps_two = self.captured(two_pid, seq_s)
        self.check(f"S4a 双步口 {two_pid} 的 Sync 已照常出口(1帧)且无 Follow",
                   [c["message_type"] for c in caps_two] == ["Sync"],
                   f"实收={[c['message_type'] for c in caps_two]}")
        # S4b: Follow only (Follow 先到, 无 Sync)
        seq_f = 2405
        self.post("/api/drill/follow-only", {"sequence_id": seq_f, "correction_ns": 777.0})
        rec_f = self.wait_pair(seq_f, status="timeout", timeout=6)
        self.check("S4b 只发Follow_Up -> 配对超时且 missing=sync",
                   rec_f["status"] == "timeout" and rec_f["missing"] == "sync",
                   f"status={rec_f['status']}, missing={rec_f['missing']}")
        time.sleep(0.2)
        for pid, label in ((one_pid, "单步口"), (two_pid, "双步口")):
            caps = self.captured(pid, seq_f)
            pr = self.path_result(rec_f, pid)
            if pid == one_pid:
                ok = caps == [] and pr["skipped"] and pr["skip_reason"] == "timeout-missing"
                self.check(f"S4b {label} {pid} 缺 Sync 跳过并记 timeout-missing", ok,
                           f"实收帧数={len(caps)}, skip_reason={pr.get('skip_reason')}")
            else:
                self.check(f"S4b {label} {pid} 孤儿Follow按drop策略不出口",
                           caps == [] and pr["follow_forwarded"] is False,
                           f"实收帧数={len(caps)}, follow_forwarded={pr['follow_forwarded']}, note={pr.get('note')}")
        events = self.get("/api/events?limit=300")["events"]
        skip_events = [e for e in events if e["kind"] == "one-step-skip"]
        self.check("S4 事件流含单步口跳过记录(one-step-skip)", len(skip_events) >= 2,
                   detail=f"共 {len(skip_events)} 条: {[e['data'].get('reason') for e in skip_events]}")
        self.put("/api/config", {"pair_timeout_s": 2.0, "timeout_action": "drop"})
        return {"sync_only_seq": seq_s, "follow_only_seq": seq_f,
                "sync_status": rec_s["status"], "follow_status": rec_f["status"]}

    def s5_external_udp(self, host: str, port: int, one_pid: str, two_pid: str) -> dict:
        print(f"\n== S5 外部 UDP 客户端: scripts/ptp_drill.py -> {host}:{port} ==")
        seq = 2506
        script = REPO_ROOT / "scripts" / "ptp_drill.py"
        cmd = [sys.executable, str(script), "--host", host, "--port", str(port),
               "--order", "sync-first", "--seq", str(seq), "--gap-ms", "20"]
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
        print("   client stdout:\n     " + proc.stdout.strip().replace("\n", "\n     "))
        if proc.returncode != 0:
            print("   client stderr: " + proc.stderr.strip())
        self.check("S5 外部 ptp_drill.py 退出码 0", proc.returncode == 0, proc.stderr[-300:])
        rec = self.wait_pair(seq, status="paired", timeout=10)
        self.check("S5 外部 UDP 报文进入引擎并配对", rec is not None and rec["status"] == "paired",
                   f"status={rec['status'] if rec else 'None'}")
        self.wait_captured_types(one_pid, seq, ["Sync"], timeout=8)
        self.wait_captured_types(two_pid, seq, ["Sync", "Follow_Up"], timeout=8)
        rec = self.wait_settled(seq, timeout=10)
        self.check_correction_chain("S5", seq, rec)
        return {"seq": seq, "client_returncode": proc.returncode}

    def s6_one_step(self, one_pid: str, two_pid: str) -> dict:
        print("\n== S6 单步口语义: 单帧/清标志/发起时间/修正合计/倒退跳过/后配齐先发/新旧交错 ==")
        result: dict[str, Any] = {}
        # S6-1 正常基线: 核对单步实收帧的线格式字段
        # 注意 S4 做过 /api/reset(单调性基线清空), 这里取明显大于当前墙钟的秒值,
        # 保证后续 S6-2 的"倒退"与 S6-3 的"等值/前进"都在受控的时间轴上。
        seq = 2601
        sec = int(time.time()) + 86_400  # 明天此刻, 必然大于此前所有注入帧的发起时间
        self.post("/api/drill/burst", {
            "order": "sync-first", "sequence_id": seq, "gap_ms": 15,
            "correction_ns": 2500.0, "sync_correction_ns": 100.0,
            "origin_seconds": sec, "origin_nanos": 333,
        })
        rec = self.wait_pair(seq, status="paired", timeout=10)
        caps = self.wait_captured_types(one_pid, seq, ["Sync"], timeout=10)
        rec = self.wait_settled(seq, timeout=10)
        cap = caps[0]
        pr = self.path_result(rec, one_pid)
        self.check("S6-1 单步口 UDP 实收恰一帧 Sync(无 Follow_Up)",
                   [c["message_type"] for c in caps] == ["Sync"] and len(caps) == 1)
        # 直接解析实收 HEX 的 flagField(偏移 6, 2 字节), bit1 必须为 0
        sent_msg = _parse(bytes.fromhex(cap["hex"]))
        self.check("S6-1 实收帧 twoStepFlag 已清除(其余按 Sync 线格式)",
                   (sent_msg.flags & FLAG_TWO_STEP) == 0,
                   f"flags=0x{sent_msg.flags:04x}")
        self.check("S6-1 实收帧长度 44 字节且类型为 Sync(0x0)",
                   cap["length"] == 44 and cap["message_type_code"] == 0)
        self.check("S6-1 发起时间取自 Follow_Up preciseOriginTimestamp",
                   cap["origin_timestamp_ns"] == sec * 1_000_000_000 + 333,
                   f"origin={cap['origin_timestamp_ns']}")
        self.check("S6-1 域/源端口标识/序号保留",
                   cap["domain"] == rec["key"]["domain"]
                   and cap["source_clock_id"] == rec["key"]["source_clock_id"]
                   and cap["source_port"] == rec["key"]["source_port"]
                   and cap["sequence_id"] == seq)
        self.check("S6-1 修正 = Sync原100 + Follow原2500 + 驻留",
                   abs(cap["correction_ns"] - (2600.0 + pr["residence_ns"])) < 0.01,
                   f"实收 correction={cap['correction_ns']}ns")
        # 双步口同对仍是两帧
        self.wait_captured_types(two_pid, seq, ["Sync", "Follow_Up"], timeout=8)
        result["s61_baseline_seq"] = seq

        # S6-2 倒退跳过: 发起时间比上一帧小
        seq_back = 2602
        self.post("/api/drill/burst", {
            "sequence_id": seq_back, "origin_seconds": sec - 10, "origin_nanos": 0,
        })
        rec_back = self.wait_pair(seq_back, status="paired", timeout=10)
        self.wait_settled(seq_back, timeout=10)
        pr_back = self.path_result(rec_back, one_pid)
        caps_back = self.captured(one_pid, seq_back)
        self.check("S6-2 发起时间倒退: 单步口跳过、零实收、原因 origin-regression",
                   pr_back["skipped"] and pr_back["skip_reason"] == "origin-regression" and caps_back == [],
                   f"skip_reason={pr_back.get('skip_reason')}, 实收={len(caps_back)}帧")
        self.check("S6-2 同对双步口不受影响, 照常 Sync+Follow_Up",
                   [c["message_type"] for c in self.captured(two_pid, seq_back)] == ["Sync", "Follow_Up"])
        result["s62_regression_seq"] = seq_back

        # S6-3 新旧报文交错 + 后配齐可先发: 用 send-hex 手工控制入站顺序
        #   seq=2610 先发 Sync(Follow 暂缺, 挂起); seq=2611 完整一对先配齐 -> 单步口先发 2611;
        #   再补 2610 的 Follow -> 2610 后发; 两者发起时间相同, 不判倒退。
        t = sec + 100
        frame_2610_sync = _bs(sequence_id=2610, origin_seconds=t, origin_nanos=0).hex()
        frame_2611_sync = _bs(sequence_id=2611, origin_seconds=t, origin_nanos=0).hex()
        frame_2611_follow = _bf(sequence_id=2611, precise_seconds=t, precise_nanos=0).hex()
        frame_2610_follow = _bf(sequence_id=2610, precise_seconds=t, precise_nanos=0).hex()
        self.post("/api/drill/send-hex", {"frames_hex": [frame_2610_sync], "gap_ms": 5})
        time.sleep(0.2)
        self.post("/api/drill/send-hex",
                  {"frames_hex": [frame_2611_sync, frame_2611_follow], "gap_ms": 10})
        caps_2611 = self.wait_captured_types(one_pid, 2611, ["Sync"], timeout=8)
        self.check("S6-3 后配齐的 seq=2611 在单步口先发(挂起的 2610 仍零实收)",
                   self.captured(one_pid, 2610) == [] and len(caps_2611) == 1)
        self.post("/api/drill/send-hex", {"frames_hex": [frame_2610_follow], "gap_ms": 5})
        caps_2610 = self.wait_captured_types(one_pid, 2610, ["Sync"], timeout=8)
        rec_2610 = self.wait_settled(2610, timeout=8)
        self.check("S6-3 补齐后 seq=2610 按实发顺序后发, 且未被误判倒退",
                   caps_2610[0]["recv_perf_ns"] > caps_2611[0]["recv_perf_ns"]
                   and self.path_result(rec_2610, one_pid)["one_step_sent"] is True
                   and self.path_result(rec_2610, one_pid)["skipped"] is False,
                   f"2611收于{caps_2611[0]['recv_perf_ns']}, 2610收于{caps_2610[0]['recv_perf_ns']}")
        # 双步口顺序不受单步编排影响: 各自两帧齐全
        self.wait_captured_types(two_pid, 2610, ["Sync", "Follow_Up"], timeout=8)
        self.wait_captured_types(two_pid, 2611, ["Sync", "Follow_Up"], timeout=8)
        result["s63_interleave_seqs"] = [2610, 2611]
        return result

    def write_report(self) -> None:
        self.report_path.parent.mkdir(parents=True, exist_ok=True)
        report = {
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "base_url": self.base_url,
            "total_checks": len(self.checks),
            "passed": sum(1 for c in self.checks if c["ok"]),
            "failed": sum(1 for c in self.checks if not c["ok"]),
            "checks": self.checks,
            "scenarios": self.scenarios,
            "residence_snapshot": self.get("/api/residence?limit=50"),
            "paths": self.get("/api/paths"),
        }
        self.report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\n报告已写入 {self.report_path}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default=os.getenv("BASE_URL", "http://127.0.0.1:8000"))
    ap.add_argument("--udp-host", default=os.getenv("UDP_HOST", "127.0.0.1"),
                    help="外部 ptp_drill.py 使用的入站主机; 传空字符串可跳过 S5")
    ap.add_argument("--udp-port", type=int, default=int(os.getenv("UDP_PORT", "3190")))
    ap.add_argument("--report", default=os.getenv("REPORT_PATH", str(REPO_ROOT / "data" / "verify-report.json")))
    ap.add_argument("--skip-udp", action="store_true")
    args = ap.parse_args()

    udp_host = None if args.skip_udp or not args.udp_host else args.udp_host
    runner = CheckRunner(args.base_url, Path(args.report))
    try:
        return runner.run(udp_host, args.udp_port, skip_udp=args.skip_udp)
    except Exception as exc:
        print(f"\n核验脚本异常: {type(exc).__name__}: {exc}")
        try:
            runner.write_report()
        except Exception:
            pass
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
