"""PTPv2 Announce 编解码与序号防护的单元测试（python -m unittest）。"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.ptp import (  # noqa: E402
    ANNOUNCE_WIRE_LENGTH,
    PTPParseError,
    build_announce,
    format_clock_identity,
    parse_announce,
    parse_clock_identity,
    sequence_is_newer,
)


class PTPWireTests(unittest.TestCase):
    def test_build_has_standard_layout(self):
        pkt = build_announce(sequence_id=0x1234, domain_number=7,
                             grandmaster_identity="00:11:22:33:44:55:66:01",
                             source_clock_identity="aa:bb:cc:dd:ee:ff:00:02",
                             origin_seconds=1700000000, origin_nanoseconds=123456789)
        self.assertEqual(len(pkt), 64)
        self.assertEqual(pkt[0], 0x0B)          # Announce, transportSpecific=0
        self.assertEqual(pkt[1] & 0x0F, 2)    # PTPv2
        self.assertEqual(pkt[2:4], b"\x00\x40")  # messageLength=64 大端
        self.assertEqual(pkt[4], 7)            # domainNumber
        self.assertEqual(pkt[30:32], b"\x12\x34")  # sequenceId 大端
        self.assertEqual(pkt[53:61], bytes.fromhex("0011223344556601"))  # GM
        self.assertEqual(pkt[20:28], bytes.fromhex("aabbccddeeff0002"))  # source clock
        self.assertEqual(pkt[61:63], b"\x00\x00")  # stepsRemoved
        self.assertEqual(pkt[63], 0xA0)        # timeSource

    def test_roundtrip_fields(self):
        gm = "de:ad:be:ef:00:11:22:33"
        pkt = build_announce(
            sequence_id=42, domain_number=3, grandmaster_identity=gm,
            grandmaster_priority1=100, grandmaster_priority2=110,
            clock_class=6, clock_accuracy=0x20,
            offset_scaled_log_variance=0x1234, steps_removed=2, time_source=0x10,
            utc_offset_s=37, log_message_interval=-1,
        )
        ann = parse_announce(pkt)
        self.assertEqual(ann.sequence_id, 42)
        self.assertEqual(ann.domain_number, 3)
        self.assertEqual(ann.grandmaster_identity, gm)
        self.assertEqual(ann.grandmaster_priority1, 100)
        self.assertEqual(ann.grandmaster_priority2, 110)
        self.assertEqual(ann.clock_class, 6)
        self.assertEqual(ann.clock_accuracy, 0x20)
        self.assertEqual(ann.offset_scaled_log_variance, 0x1234)
        self.assertEqual(ann.steps_removed, 2)
        self.assertEqual(ann.time_source, 0x10)
        self.assertEqual(ann.utc_offset_s, 37)
        self.assertEqual(ann.log_message_interval, -1)
        self.assertEqual(ann.message_length, 64)
        self.assertEqual(ann.control_field, 6)

    def test_known_identity_formats(self):
        self.assertEqual(format_clock_identity(bytes.fromhex("001122ffe3344566")),
                         "00:11:22:ff:e3:34:45:66")
        self.assertEqual(parse_clock_identity("00-11-22-33-44-55-66-77"),
                         bytes.fromhex("0011223344556677"))
        self.assertEqual(parse_clock_identity("0011223344556677"),
                         bytes.fromhex("0011223344556677"))
        with self.assertRaises(ValueError):
            parse_clock_identity("zz")

    def test_reject_bad_packets(self):
        with self.assertRaises(PTPParseError) as cm:
            parse_announce(b"\x0b\x02" + b"\x00" * 10)
        self.assertEqual(cm.exception.reason, "too_short")

        bad_type = bytearray(build_announce(sequence_id=1))
        bad_type[0] = 0x00  # Sync
        with self.assertRaises(PTPParseError) as cm:
            parse_announce(bytes(bad_type))
        self.assertEqual(cm.exception.reason, "not_announce")

        bad_ver = bytearray(build_announce(sequence_id=1))
        bad_ver[1] = 0x01
        with self.assertRaises(PTPParseError) as cm:
            parse_announce(bytes(bad_ver))
        self.assertEqual(cm.exception.reason, "bad_version")

    def test_sequence_newer_rules(self):
        self.assertTrue(sequence_is_newer(None, 1))
        self.assertTrue(sequence_is_newer(5, 6))
        self.assertTrue(sequence_is_newer(65535, 0))   # uint16 回绕
        self.assertFalse(sequence_is_newer(5, 5))      # 同源重发
        self.assertFalse(sequence_is_newer(5, 1))     # 旧报文晚到
        self.assertFalse(sequence_is_newer(10, 9))     # 小幅回退也算旧
        self.assertTrue(sequence_is_newer(100, 200))


if __name__ == "__main__":
    unittest.main(verbosity=2)
