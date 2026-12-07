"""PathTracker 对真实构造的 UDP 字节流的防护行为测试。"""

import os
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.ptp import build_announce  # noqa: E402
from app.store import PathTracker  # noqa: E402


class TrackerGuardTests(unittest.TestCase):
    def setUp(self):
        self.t = PathTracker("A", "127.0.0.1", 32001)
        self.t0 = time.monotonic()

    def _feed(self, seq, mono_offset, gm="00:11:22:33:44:55:66:01",
              src=("127.0.0.1", 32101), domain=0):
        pkt = build_announce(sequence_id=seq, grandmaster_identity=gm, domain_number=domain)
        self.t.handle_datagram(pkt, src, now_mono=self.t0 + mono_offset,
                               now_wall=f"2026-01-01T00:00:{int(mono_offset):02d}.000+00:00")

    def test_fresh_updates_duplicate_and_old_do_not(self):
        self._feed(1, 0.0)
        self._feed(2, 0.5)
        self._feed(3, 1.0)
        last_fresh = self.t.last_fresh_mono
        self.assertIsNotNone(last_fresh)
        self.assertEqual(self.t.last_record.announce.sequence_id, 3)

        # 同源重发 seq=3
        self._feed(3, 1.2)
        # 旧序号晚到 seq=1 / seq=2
        self._feed(1, 1.4)
        self._feed(2, 1.6)

        self.assertEqual(self.t.last_record.announce.sequence_id, 3,
                         "旧报文/重发不得覆盖 latest 通告")
        self.assertEqual(self.t.last_fresh_mono, last_fresh,
                         "旧报文/重发不得刷新有效期")
        c = self.t.counters
        self.assertEqual(c["fresh_accepted"], 3)
        self.assertEqual(c["duplicate_sequence"], 1)
        self.assertEqual(c["old_sequence"], 2)
        ignored = [i.reason for i in self.t.recent_ignored(10)]
        self.assertIn("duplicate_sequence", ignored)
        self.assertEqual(ignored.count("old_sequence"), 2)
        src = list(self.t._sources.values())[0]  # noqa: SLF001
        self.assertEqual(src.last_seq, 3)
        self.assertEqual(src.stale_count, 3)

        # 之后真正的新序号照常接受
        self._feed(4, 2.0)
        self.assertEqual(self.t.last_record.announce.sequence_id, 4)
        self.assertGreater(self.t.last_fresh_mono, last_fresh)

    def test_stale_packets_do_not_keep_validity_alive(self):
        # 有效期 1s；最后一条新序号在 t=0
        self._feed(1, 0.0)
        self.assertTrue(self.t.is_valid(self.t0 + 0.9, 1.0))
        # 暂停周期发报，只不断注入旧序号（模拟旧报文风暴）
        for i, off in enumerate([1.1, 1.3, 1.5, 1.7, 1.9]):
            self._feed(1, off)
        self.assertFalse(self.t.is_valid(self.t0 + 2.0, 1.0),
                         "旧序号报文不能刷新有效期，状态必须过期")
        self.t.mark_expiry_if_due(self.t0 + 2.0, 1.0)
        kinds = {t.kind for t in self.t.recent_transitions(20)}
        self.assertIn("validity_expired", kinds)

    def test_gm_and_domain_transitions_recorded(self):
        self._feed(1, 0.0, gm="00:11:22:33:44:55:66:01", domain=0)
        self._feed(2, 0.5, gm="00:11:22:33:44:55:66:09", domain=0)
        self._feed(3, 1.0, gm="00:11:22:33:44:55:66:09", domain=2)
        kinds = [(t.kind, t.old, t.new) for t in self.t.recent_transitions(20)]
        self.assertIn(("grandmaster_changed",
                       "00:11:22:33:44:55:66:01",
                       "00:11:22:33:44:55:66:09"), kinds)
        self.assertIn(("domain_changed", 0, 2), kinds)

    def test_parse_error_counted(self):
        self.t.handle_datagram(b"garbage", ("127.0.0.1", 32101),
                                now_mono=self.t0, now_wall="x")
        self.assertEqual(self.t.counters["parse_error"], 1)
        self.assertEqual(self.t.counters["too_short"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
