"""环境变量配置。所有端口/超时都可在 docker-compose 或本地运行时覆盖。"""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except ValueError:
        return default


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except ValueError:
        return default


def _env_str(name: str, default: str) -> str:
    return os.getenv(name, default) or default


@dataclass(frozen=True)
class PathConfig:
    path_id: str
    label: str
    target_host: str
    target_port: int
    sink_bind_port: int  # 本进程内下游观测 UDP 收包口; 0 = 内核分配临时端口(测试用)
    mode: str = "two-step"  # two-step: 照常双步转发; one-step: 配对后只发一帧单步 Sync


def _env_mode(name: str, default: str) -> str:
    mode = _env_str(name, default).lower().replace("_", "-")
    if mode in ("onestep", "one-step", "single-step"):
        return "one-step"
    if mode in ("twostep", "two-step"):
        return "two-step"
    return default


@dataclass
class Settings:
    http_host: str
    http_port: int
    ingress_bind: str
    ingress_port: int
    ingress_target_host: str  # 本机 API 注入报文时发往的地址(容器内即 127.0.0.1)
    pair_timeout_s: float
    timeout_action: str  # drop | forward-raw
    event_log_path: str
    captured_per_path: int
    pairs_keep: int
    paths: tuple[PathConfig, PathConfig]

    @classmethod
    def load(cls) -> "Settings":
        path_a = PathConfig(
            path_id="path-a",
            label=_env_str("PATH_A_LABEL", "A路(端口1)"),
            target_host=_env_str("PATH_A_TARGET_HOST", "127.0.0.1"),
            target_port=_env_int("PATH_A_TARGET_PORT", 3301),
            sink_bind_port=_env_int("SINK_A_PORT", 3301),
            mode=_env_mode("PATH_A_MODE", "one-step"),  # A 口给只认单步 Sync 的接收器
        )
        path_b = PathConfig(
            path_id="path-b",
            label=_env_str("PATH_B_LABEL", "B路(端口2)"),
            target_host=_env_str("PATH_B_TARGET_HOST", "127.0.0.1"),
            target_port=_env_int("PATH_B_TARGET_PORT", 3302),
            sink_bind_port=_env_int("SINK_B_PORT", 3302),
            mode=_env_mode("PATH_B_MODE", "two-step"),  # B 口照常双步转发
        )
        action = _env_str("PAIR_TIMEOUT_ACTION", "drop").lower()
        if action not in ("drop", "forward-raw"):
            action = "drop"
        return cls(
            http_host=_env_str("HTTP_HOST", "0.0.0.0"),
            http_port=_env_int("HTTP_PORT", 8000),
            ingress_bind=_env_str("INGRESS_BIND", "0.0.0.0"),
            ingress_port=_env_int("INGRESS_PORT", 3190),
            ingress_target_host=_env_str("INGRESS_TARGET_HOST", "127.0.0.1"),
            pair_timeout_s=_env_float("PAIR_TIMEOUT_S", 2.0),
            timeout_action=action,
            event_log_path=_env_str("EVENT_LOG_PATH", ""),
            captured_per_path=_env_int("CAPTURED_PER_PATH", 1000),
            pairs_keep=_env_int("PAIRS_KEEP", 2000),
            paths=(path_a, path_b),
        )
