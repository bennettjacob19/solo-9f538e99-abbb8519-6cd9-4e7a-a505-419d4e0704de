"""PTPv2 (IEEE 1588-2008) 报文编解码与配对键。

本演练只实现双步透明时钟(TC)需要的两种报文:
  * Sync        messageType = 0x0
  * Follow_Up   messageType = 0x8

报文布局(头 34 字节 + 时间戳体 10 字节 = 44 字节)严格按 PTPv2 固定偏移解析,
correctionField 为 64 位有符号定点数, 低 16 位为小数, 单位纳秒:
    correction_ns = correction_raw / 65536
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from typing import Optional

PTP_VERSION_2 = 2
HEADER_LEN = 34
TIMESTAMP_BODY_LEN = 10
SYNC_LEN = HEADER_LEN + TIMESTAMP_BODY_LEN  # 44
FOLLOW_UP_LEN = SYNC_LEN

MSG_SYNC = 0x0
MSG_FOLLOW_UP = 0x8
MSG_NAMES = {MSG_SYNC: "Sync", MSG_FOLLOW_UP: "Follow_Up"}

# controlField (IEEE 1588-2008 Table)
CONTROL_SYNC = 0x00
CONTROL_FOLLOW_UP = 0x03

# flagField 第一字节 bit1 = twoStepFlag
FLAG_TWO_STEP = 0x0002

CORRECTION_SCALE = 1 << 16  # 1 ns = 65536 raw units


class PtpError(ValueError):
    """PTP 报文无法解析。"""


@dataclass(frozen=True)
class PairKey:
    """按时钟域 + 源端口标识(时钟身份+端口号) + 序号配对。"""

    domain: int
    clock_id: str  # 8 字节 ClockIdentity 的十六进制
    source_port: int
    sequence_id: int

    def __str__(self) -> str:
        return f"d{self.domain}/{self.clock_id}/p{self.source_port}/seq{self.sequence_id}"

    def to_dict(self) -> dict:
        return {
            "domain": self.domain,
            "source_clock_id": self.clock_id,
            "source_port": self.source_port,
            "sequence_id": self.sequence_id,
            "key": str(self),
        }


@dataclass
class PtpMessage:
    raw: bytes
    message_type: int
    message_type_name: str
    version: int
    message_length: int
    domain: int
    flags: int
    correction_raw: int
    correction_ns: float
    clock_id: str
    source_port: int
    sequence_id: int
    control_field: int
    log_message_interval: int
    origin_seconds: Optional[int]
    origin_nanos: Optional[int]

    @property
    def origin_timestamp_ns(self) -> Optional[int]:
        if self.origin_seconds is not None and self.origin_nanos is not None:
            return self.origin_seconds * 1_000_000_000 + self.origin_nanos
        return None

    @property
    def key(self) -> PairKey:
        return PairKey(self.domain, self.clock_id, self.source_port, self.sequence_id)

    def summary(self) -> dict:
        return {
            "message_type": self.message_type_name,
            "message_type_code": self.message_type,
            "version": self.version,
            "message_length": self.message_length,
            "domain": self.domain,
            "flags": f"0x{self.flags:04x}",
            "correction_raw": self.correction_raw,
            "correction_ns": round(self.correction_ns, 6),
            "source_clock_id": self.clock_id,
            "source_port": self.source_port,
            "sequence_id": self.sequence_id,
            "control_field": self.control_field,
            "log_message_interval": self.log_message_interval,
            "origin_seconds": self.origin_seconds,
            "origin_nanos": self.origin_nanos,
            "origin_timestamp_ns": (
                self.origin_seconds * 1_000_000_000 + self.origin_nanos
                if self.origin_seconds is not None and self.origin_nanos is not None
                else None
            ),
            "hex": self.raw.hex(),
        }


def encode_correction_ns(correction_ns: float | int) -> int:
    """把纳秒值编码为 correctionField 原始有符号 64 位整数。"""
    return int(round(float(correction_ns) * CORRECTION_SCALE))


def decode_correction_raw(raw: int) -> float:
    """correctionField 原始值 -> 纳秒(浮点, 保留定点小数)。"""
    return raw / CORRECTION_SCALE


def _pack_timestamp(seconds: int, nanos: int) -> bytes:
    if not (0 <= nanos < 1_000_000_000):
        raise PtpError(f"nanoseconds out of range: {nanos}")
    if seconds < 0 or seconds >= 1 << 48:
        raise PtpError(f"seconds out of 48-bit range: {seconds}")
    return seconds.to_bytes(6, "big") + struct.pack("!I", nanos)


def build_header(
    message_type: int,
    *,
    domain: int,
    sequence_id: int,
    clock_id: bytes,
    source_port: int,
    correction_raw: int = 0,
    flags: int = FLAG_TWO_STEP,
    control_field: int | None = None,
    log_message_interval: int = 0,
    message_length: int = SYNC_LEN,
) -> bytes:
    if message_type not in (MSG_SYNC, MSG_FOLLOW_UP):
        raise PtpError(f"unsupported message type in drill: 0x{message_type:02x}")
    if len(clock_id) != 8:
        raise PtpError("ClockIdentity must be 8 bytes")
    if not (0 <= domain <= 255 and 0 <= source_port <= 0xFFFF and 0 <= sequence_id <= 0xFFFF):
        raise PtpError("domain/source_port/sequence_id out of range")
    if control_field is None:
        control_field = CONTROL_SYNC if message_type == MSG_SYNC else CONTROL_FOLLOW_UP

    # correctionField 是有符号 64 位
    correction_raw = int(correction_raw)
    if not -(1 << 63) <= correction_raw < (1 << 63):
        raise PtpError("correction raw out of signed 64-bit range")

    return struct.pack(
        "!BBHBBHqI8sH H B b".replace(" ", ""),
        message_type & 0x0F,  # 高 4 位 transportSpecific = 0
        PTP_VERSION_2,
        message_length,
        domain,
        0,  # reserved
        flags & 0xFFFF,
        correction_raw,
        0,  # reserved 4 bytes
        clock_id,
        source_port & 0xFFFF,
        sequence_id & 0xFFFF,
        control_field & 0xFF,
        log_message_interval if -128 <= log_message_interval <= 127 else 0,
    )


def build_sync(
    *,
    domain: int = 0,
    sequence_id: int = 0,
    clock_id: bytes = b"\x02\x00\x00\xff\xfe\x00\x00\x01",
    source_port: int = 1,
    origin_seconds: int | None = None,
    origin_nanos: int = 0,
    correction_ns: float | int = 0,
) -> bytes:
    """构造一帧 PTPv2 Sync(44 字节)。originTimestamp 缺省取当前 UTC。"""
    if origin_seconds is None:
        import time

        origin_seconds = int(time.time())
    header = build_header(
        MSG_SYNC,
        domain=domain,
        sequence_id=sequence_id,
        clock_id=clock_id,
        source_port=source_port,
        correction_raw=encode_correction_ns(correction_ns),
        control_field=CONTROL_SYNC,
    )
    return header + _pack_timestamp(origin_seconds, origin_nanos)


def build_follow_up(
    *,
    domain: int = 0,
    sequence_id: int = 0,
    clock_id: bytes = b"\x02\x00\x00\xff\xfe\x00\x00\x01",
    source_port: int = 1,
    precise_seconds: int | None = None,
    precise_nanos: int = 0,
    correction_ns: float | int = 0,
) -> bytes:
    """构造一帧 PTPv2 Follow_Up(44 字节), 携带 Sync 的精确发起时间。"""
    if precise_seconds is None:
        import time

        precise_seconds = int(time.time())
    header = build_header(
        MSG_FOLLOW_UP,
        domain=domain,
        sequence_id=sequence_id,
        clock_id=clock_id,
        source_port=source_port,
        correction_raw=encode_correction_ns(correction_ns),
        control_field=CONTROL_FOLLOW_UP,
    )
    return header + _pack_timestamp(precise_seconds, precise_nanos)


def parse_message(data: bytes) -> PtpMessage:
    """解析一帧 Sync/Follow_Up; 长度或版本不对时抛 PtpError。"""
    if not isinstance(data, (bytes, bytearray)):
        raise PtpError("datagram must be bytes")
    data = bytes(data)
    if len(data) < HEADER_LEN:
        raise PtpError(f"frame too short: {len(data)} < {HEADER_LEN}")

    first = data[0]
    message_type = first & 0x0F
    version = data[1]
    if version != PTP_VERSION_2:
        raise PtpError(f"unsupported PTP version: {version}")
    if message_type not in (MSG_SYNC, MSG_FOLLOW_UP):
        raise PtpError(f"only Sync/Follow_Up drill frames supported, got type 0x{message_type:02x}")

    (message_length,) = struct.unpack_from("!H", data, 2)
    domain = data[4]
    (flags,) = struct.unpack_from("!H", data, 6)
    (correction_raw,) = struct.unpack_from("!q", data, 8)  # signed
    clock_id_bytes = data[20:28]
    (source_port,) = struct.unpack_from("!H", data, 28)
    (sequence_id,) = struct.unpack_from("!H", data, 30)
    control_field = data[32]
    log_message_interval = struct.unpack_from("!b", data, 33)[0]

    origin_seconds: Optional[int] = None
    origin_nanos: Optional[int] = None
    if len(data) >= SYNC_LEN:
        origin_seconds = int.from_bytes(data[34:40], "big")
        (origin_nanos,) = struct.unpack_from("!I", data, 40)

    return PtpMessage(
        raw=data,
        message_type=message_type,
        message_type_name=MSG_NAMES[message_type],
        version=version,
        message_length=message_length or len(data),
        domain=domain,
        flags=flags,
        correction_raw=correction_raw,
        correction_ns=decode_correction_raw(correction_raw),
        clock_id=clock_id_bytes.hex(),
        source_port=source_port,
        sequence_id=sequence_id,
        control_field=control_field,
        log_message_interval=log_message_interval,
        origin_seconds=origin_seconds,
        origin_nanos=origin_nanos,
    )


def patch_correction(raw_frame: bytes, correction_raw: int) -> bytes:
    """返回把 correctionField(偏移 8, 8 字节有符号大端)改写后的新帧。"""
    frame = bytearray(raw_frame)
    if len(frame) < 16:
        raise PtpError("frame too short to patch correctionField")
    struct.pack_into("!q", frame, 8, int(correction_raw))
    return bytes(frame)


def patch_flags(raw_frame: bytes, flags: int) -> bytes:
    """返回把 flagField(偏移 6, 2 字节大端)改写后的新帧(其余字节不动)。"""
    frame = bytearray(raw_frame)
    if len(frame) < 8:
        raise PtpError("frame too short to patch flagField")
    struct.pack_into("!H", frame, 6, int(flags) & 0xFFFF)
    return bytes(frame)


def patch_origin_timestamp(raw_frame: bytes, seconds: int, nanos: int) -> bytes:
    """返回把 originTimestamp(偏移 34, 6 字节秒 + 4 字节纳秒)改写后的新帧。"""
    frame = bytearray(raw_frame)
    if len(frame) < SYNC_LEN:
        raise PtpError("frame too short to patch originTimestamp")
    if not (0 <= nanos < 1_000_000_000):
        raise PtpError(f"nanoseconds out of range: {nanos}")
    if seconds < 0 or seconds >= 1 << 48:
        raise PtpError(f"seconds out of 48-bit range: {seconds}")
    frame[34:44] = _pack_timestamp(seconds, nanos)
    return bytes(frame)


def build_one_step_sync(
    sync_frame: bytes,
    follow_msg: "PtpMessage",
    correction_raw: int,
) -> bytes:
    """以入站 Sync 帧为底稿合成一帧单步 Sync(44 字节, 线格式就地改写)。

    * 清除入站 Sync flagField 中的 twoStepFlag(bit1), 其余标志位保留;
    * originTimestamp 取自配对 Follow_Up 的 preciseOriginTimestamp;
    * correctionField 改写为给定定点修正值(已含两帧原修正之和与本口驻留);
    * 域 / ClockIdentity / sourcePort / sequenceId / controlField 等其余字节原样保留。
    """
    if follow_msg.origin_seconds is None or follow_msg.origin_nanos is None:
        raise PtpError("Follow_Up 缺少 preciseOriginTimestamp, 无法合成单步 Sync")
    sync_msg = parse_message(sync_frame)
    frame = patch_flags(sync_frame, sync_msg.flags & ~FLAG_TWO_STEP)
    frame = patch_origin_timestamp(frame, follow_msg.origin_seconds, follow_msg.origin_nanos)
    return patch_correction(frame, correction_raw)


def clock_id_from_hex(text: str) -> bytes:
    text = text.strip().replace(":", "").replace("-", "")
    if len(text) != 16:
        raise ValueError("clock id must be 8 bytes / 16 hex chars")
    return bytes.fromhex(text)
