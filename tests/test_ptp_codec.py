"""PTPv2 编解码与配对键单元测试。"""

import unittest

from app.ptp import (
    CORRECTION_SCALE,
    FLAG_TWO_STEP,
    MSG_FOLLOW_UP,
    MSG_SYNC,
    PairKey,
    PtpError,
    build_follow_up,
    build_one_step_sync,
    build_sync,
    clock_id_from_hex,
    decode_correction_raw,
    encode_correction_ns,
    parse_message,
    patch_correction,
    patch_flags,
    patch_origin_timestamp,
)


class CodecTests(unittest.TestCase):
    def test_sync_frame_layout(self) -> None:
        frame = build_sync(domain=3, sequence_id=1234, origin_seconds=1_700_000_000, origin_nanos=123456789)
        self.assertEqual(len(frame), 44)
        self.assertEqual(frame[0] & 0x0F, MSG_SYNC)
        self.assertEqual(frame[1], 2)  # versionPTP
        self.assertEqual(int.from_bytes(frame[2:4], "big"), 44)  # messageLength
        self.assertEqual(frame[4], 3)  # domain
        self.assertEqual(int.from_bytes(frame[20:28], "big").to_bytes(8, "big").hex(),
                         "020000fffe000001")
        self.assertEqual(int.from_bytes(frame[28:30], "big"), 1)  # sourcePort
        self.assertEqual(int.from_bytes(frame[30:32], "big"), 1234)  # sequenceId
        self.assertEqual(frame[32], 0x00)  # controlField Sync
        self.assertEqual(frame[6:8], b"\x00\x02")  # twoStepFlag

    def test_follow_up_control_and_type(self) -> None:
        frame = build_follow_up(sequence_id=42, correction_ns=1000.0)
        self.assertEqual(frame[0] & 0x0F, MSG_FOLLOW_UP)
        self.assertEqual(frame[32], 0x03)  # controlField Follow_Up
        msg = parse_message(frame)
        self.assertEqual(msg.message_type_name, "Follow_Up")
        self.assertEqual(msg.sequence_id, 42)
        self.assertAlmostEqual(msg.correction_ns, 1000.0, places=6)

    def test_roundtrip_origin_timestamp(self) -> None:
        sec, nano = 1_699_999_999, 999_999_999
        frame = build_sync(sequence_id=7, origin_seconds=sec, origin_nanos=nano)
        msg = parse_message(frame)
        self.assertEqual(msg.origin_seconds, sec)
        self.assertEqual(msg.origin_nanos, nano)
        self.assertEqual(msg.origin_timestamp_ns, sec * 1_000_000_000 + nano)

    def test_correction_fixed_point(self) -> None:
        raw = encode_correction_ns(1234.5)
        self.assertEqual(raw, int(round(1234.5 * CORRECTION_SCALE)))
        self.assertAlmostEqual(decode_correction_raw(raw), 1234.5, places=5)
        # 负修正(级联上游可能出现)
        neg = build_follow_up(correction_ns=-50.25)
        msg = parse_message(neg)
        self.assertAlmostEqual(msg.correction_ns, -50.25, places=4)
        self.assertTrue(msg.correction_raw < 0)

    def test_patch_correction_adds_residence(self) -> None:
        frame = build_follow_up(sequence_id=9, correction_ns=2500.0)
        msg = parse_message(frame)
        residence_ns = 12_345_678  # 12.345678 ms
        new_raw = msg.correction_raw + residence_ns * CORRECTION_SCALE
        patched = patch_correction(frame, new_raw)
        new_msg = parse_message(patched)
        self.assertAlmostEqual(new_msg.correction_ns, 2500.0 + residence_ns, places=3)
        # 除 correctionField 外其余字节不变
        self.assertEqual(frame[0:8], patched[0:8])
        self.assertEqual(frame[16:], patched[16:])

    def test_pair_key_identity(self) -> None:
        k1 = PairKey(0, "aabbccddeeff0011", 1, 10)
        k2 = PairKey(0, "aa:bb:cc:dd:ee:ff:00:11".replace(":", ""), 1, 10)
        self.assertEqual(str(k1), str(k2))
        self.assertEqual(k1, k2)
        self.assertNotEqual(k1, PairKey(0, "aabbccddeeff0011", 2, 10))
        self.assertNotEqual(k1, PairKey(1, "aabbccddeeff0011", 1, 10))

    def test_clock_id_hex(self) -> None:
        self.assertEqual(clock_id_from_hex("02:00:00:ff:fe:00:00:01"),
                         bytes.fromhex("020000fffe000001"))
        with self.assertRaises(ValueError):
            clock_id_from_hex("zz")

    def test_parse_rejects_garbage(self) -> None:
        with self.assertRaises(PtpError):
            parse_message(b"short")
        with self.assertRaises(PtpError):
            parse_message(b"\x00\x01" + b"\x00" * 42)  # version 1

    def test_patch_flags_clears_two_step_only(self) -> None:
        frame = build_sync(sequence_id=11)
        self.assertTrue(parse_message(frame).flags & FLAG_TWO_STEP)
        cleared = patch_flags(frame, parse_message(frame).flags & ~FLAG_TWO_STEP)
        self.assertEqual(parse_message(cleared).flags & FLAG_TWO_STEP, 0)
        # 除 flagField 外字节不变
        self.assertEqual(frame[:6], cleared[:6])
        self.assertEqual(frame[8:], cleared[8:])

    def test_patch_origin_timestamp_roundtrip(self) -> None:
        frame = build_sync(sequence_id=12, origin_seconds=1_700_000_000, origin_nanos=1)
        moved = patch_origin_timestamp(frame, 1_700_000_999, 777_777)
        msg = parse_message(moved)
        self.assertEqual(msg.origin_seconds, 1_700_000_999)
        self.assertEqual(msg.origin_nanos, 777_777)
        # 头部其余字段(序号/类型/域)不动
        self.assertEqual(msg.sequence_id, 12)
        self.assertEqual(msg.message_type, MSG_SYNC)
        with self.assertRaises(PtpError):
            patch_origin_timestamp(frame, 1_700_000_000, 1_000_000_000)

    def test_build_one_step_sync_contract(self) -> None:
        """单步 Sync: 清双步标志, 发起时间取自 Follow_Up, 修正值按入参改写, 其余标识保留。"""
        sync = build_sync(domain=7, sequence_id=909, source_port=3,
                          origin_seconds=1_700_000_000, origin_nanos=111, correction_ns=100.0)
        follow = build_follow_up(domain=7, sequence_id=909, source_port=3,
                                 precise_seconds=1_700_000_005, precise_nanos=222, correction_ns=2500.0)
        follow_msg = parse_message(follow)
        merged_raw = (parse_message(sync).correction_raw + follow_msg.correction_raw
                      + 12_345 * CORRECTION_SCALE)
        one = build_one_step_sync(sync, follow_msg, merged_raw)
        m = parse_message(one)
        self.assertEqual(len(one), 44)
        self.assertEqual(m.message_type, MSG_SYNC)
        self.assertEqual(m.flags & FLAG_TWO_STEP, 0)  # 双步标志已清
        self.assertEqual(m.origin_seconds, 1_700_000_005)  # 发起时间取自 Follow_Up
        self.assertEqual(m.origin_nanos, 222)
        # 域 / 源端口标识 / 序号保留
        self.assertEqual(m.domain, 7)
        self.assertEqual(m.clock_id, parse_message(sync).clock_id)
        self.assertEqual(m.source_port, 3)
        self.assertEqual(m.sequence_id, 909)
        # 修正 = 100 + 2500 + 12345(ns)
        self.assertAlmostEqual(m.correction_ns, 100.0 + 2500.0 + 12_345.0, places=3)


if __name__ == "__main__":
    unittest.main(verbosity=2)
