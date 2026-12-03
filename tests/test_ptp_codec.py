"""PTPv2 编解码与配对键单元测试。"""

import unittest

from app.ptp import (
    CORRECTION_SCALE,
    MSG_FOLLOW_UP,
    MSG_SYNC,
    PairKey,
    PtpError,
    build_follow_up,
    build_sync,
    clock_id_from_hex,
    decode_correction_raw,
    encode_correction_ns,
    parse_message,
    patch_correction,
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


if __name__ == "__main__":
    unittest.main(verbosity=2)
