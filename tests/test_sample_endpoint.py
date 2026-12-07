"""
样例端真实 UDP 行为测试：周期 Announce + 延迟旧报文从同一源端口晚到，
端到端经过 UDPReceiver -> PathTracker 的序号防护。
"""

import os
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.receiver import UDPReceiver  # noqa: E402
from app.store import PathTracker  # noqa: E402
from sample.endpoint import EndpointConfig, PTPAnnounceEndpoint  # noqa: E402


class DelayedOldPacketTests(unittest.TestCase):
    def test_delayed_old_replay_arrives_late_from_same_source_port_and_is_rejected(self):
        tracker = PathTracker("A", "127.0.0.1", 0)
        receiver = UDPReceiver("A", "127.0.0.1", 0, tracker)
        receiver.start()
        recv_port = receiver.bound_port
        ep = None
        try:
            cfg = EndpointConfig(
                link_id="A",
                target_host="127.0.0.1",
                target_port=recv_port,
                bind_host="127.0.0.1",
                source_port=0,            # 临时源端口，启动后读取实际值
                interval_s=0.15,
                grandmaster_identity="00:11:22:33:44:55:66:01",
            )
            ep = PTPAnnounceEndpoint(cfg)
            ep.start()
            src_port = ep.bound_port

            time.sleep(0.6)  # 至少 3~4 条周期新序号
            self.assertGreaterEqual(tracker.counters["fresh_accepted"], 3)
            current_seq = ep._seq  # noqa: SLF001
            self.assertGreater(current_seq, 1)

            call_mono = time.monotonic()
            ep.replay_old(sequence=1, delay_s=0.4)  # 旧序号，0.4s 后才发出（晚到）
            time.sleep(1.4)

            # 延迟旧报文被识别为 old_sequence，且来自与周期报文相同的 UDP 源端口
            old_packets = [i for i in tracker.recent_ignored(50) if i.reason == "old_sequence"]
            self.assertTrue(old_packets, "延迟注入的 seq=1 应被记为 old_sequence")
            late = [i for i in old_packets if i.sequence_id == 1]
            self.assertTrue(late, f"应存在 seq=1 的旧报文记录，实际 {[(i.sequence_id, i.reason) for i in old_packets]}")
            pkt = late[-1]
            self.assertEqual(pkt.src_port, src_port, "旧报文必须来自同一源端口")
            delay_observed = pkt.recv_mono - call_mono
            self.assertGreaterEqual(delay_observed, 0.30, f"延迟应约 0.4s，实测 {delay_observed:.2f}s")
            self.assertLess(delay_observed, 1.2)

            # latest 仍是周期新序号，未被延迟旧报文覆盖
            self.assertGreaterEqual(tracker.last_record.announce.sequence_id, current_seq)
            self.assertEqual(tracker.counters["duplicate_sequence"] + tracker.counters["old_sequence"],
                             tracker.counters["old_sequence"])  # 本条用例只注入旧序
            self.assertGreaterEqual(tracker.counters["old_sequence"], 1)
        finally:
            if ep is not None:
                ep.stop()
            receiver.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
