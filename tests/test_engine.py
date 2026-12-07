"""验收窗口引擎的闸门判定测试。"""

import os
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.engine import evaluate_window  # noqa: E402
from app.store import Hub, PathTracker  # noqa: E402
from app.ptp import build_announce  # noqa: E402


GM1 = "00:11:22:33:44:55:66:01"
GM2 = "00:11:22:33:44:55:66:09"


def make_hub(streams):
    """streams: {path: [(mono_offset, seq, gm, domain), ...]}，基准 t0=1000。"""
    t0 = 1000.0
    hub = Hub({})
    for pid, rows in streams.items():
        tr = PathTracker(pid, "127.0.0.1", 32000 + ord(pid))
        for off, seq, gm, domain in rows:
            pkt = build_announce(sequence_id=seq, grandmaster_identity=gm, domain_number=domain)
            tr.handle_datagram(pkt, ("127.0.0.1", 32100 + ord(pid)),
                               now_mono=t0 + off, now_wall=f"w{off}")
        hub.trackers[pid] = tr
    return hub, t0


class WindowEngineTests(unittest.TestCase):
    def test_clean_shared_window_passes(self):
        rows = [(i * 0.5, i + 1, GM1, 0) for i in range(12)]  # 0..5.5s
        hub, t0 = make_hub({"A": rows, "B": rows})
        # 窗口 [t0+3, t0+8] 长度 5；最后证据在 5.5，TTL=1s 时覆盖到 6.5 < 8 -> 尾断档
        out = evaluate_window(hub, t0 + 3.0, t0 + 8.0, 5.0, validity_s=1.0)
        self.assertFalse(out.ok, "TTL 覆盖不到窗口末端应失败")

        # 窗口取在证据覆盖范围内：[t0+1, t0+5]，D=4，TTL=3，间隔0.5 无缝
        out = evaluate_window(hub, t0 + 1.0, t0 + 5.0, 4.0, validity_s=3.0)
        self.assertTrue(out.ok, out.to_dict())
        self.assertTrue(out.shared)
        self.assertEqual(out.domain_a, 0)
        self.assertEqual(out.gm_a, GM1)

    def test_gm_change_inside_window_fails(self):
        rows_a = [(i * 0.5, i + 1, GM1 if i < 6 else GM2, 0) for i in range(14)]
        rows_b = [(i * 0.5, i + 1, GM1, 0) for i in range(14)]
        hub, t0 = make_hub({"A": rows_a, "B": rows_b})
        # 窗 [2, 6] 跨 t=3.0 的换主点（i=6 -> off=3.0 起 GM2）
        out = evaluate_window(hub, t0 + 2.0, t0 + 6.0, 4.0, validity_s=3.0)
        self.assertFalse(out.ok)
        codes = [r["code"] for r in out.path_evals["A"].reasons]
        self.assertIn("grandmaster_changed_in_window", codes)
        self.assertIsNone(out.shared)  # 闸门不过，不做共用判定

    def test_cross_domain_mismatch_fails(self):
        rows_a = [(i * 0.5, i + 1, GM1, 0) for i in range(12)]
        rows_b = [(i * 0.5, i + 1, GM1, 1) for i in range(12)]
        hub, t0 = make_hub({"A": rows_a, "B": rows_b})
        out = evaluate_window(hub, t0 + 1.0, t0 + 5.0, 4.0, validity_s=3.0)
        self.assertFalse(out.ok)
        self.assertIn("cross_domain_mismatch", [c["code"] for c in out.cross_reasons])

    def test_validity_gap_after_pause_fails(self):
        # A 在 0..2s 正常（0.5 间隔），然后暂停：下一条在 6s（间隔 4s > TTL 2s）
        rows_a = [(i * 0.5, i + 1, GM1, 0) for i in range(5)] + \
                 [(6.0, 10, GM1, 0), (6.5, 11, GM1, 0)]
        rows_b = [(i * 0.5, i + 1, GM1, 0) for i in range(14)]
        hub, t0 = make_hub({"A": rows_a, "B": rows_b})
        # 窗 [1, 6.5] 跨过断档
        out = evaluate_window(hub, t0 + 1.0, t0 + 6.5, 5.5, validity_s=2.0)
        self.assertFalse(out.ok)
        codes = [r["code"] for r in out.path_evals["A"].reasons]
        self.assertTrue(any(c.startswith("validity") for c in codes), codes)

    def test_post_change_stable_window_passes_as_different(self):
        # A 在 off=0.5 换主；窗 [3,7] 全部是新 GM 且 B 仍是 GM1
        rows_a = [(i * 0.5, i + 1, GM1 if i == 0 else GM2, 0) for i in range(16)]
        rows_b = [(i * 0.5, i + 1, GM1, 0) for i in range(16)]
        hub, t0 = make_hub({"A": rows_a, "B": rows_b})
        out = evaluate_window(hub, t0 + 3.0, t0 + 7.0, 4.0, validity_s=3.0)
        self.assertTrue(out.ok, out.to_dict())
        self.assertFalse(out.shared)
        self.assertEqual(out.gm_a, GM2)
        self.assertEqual(out.gm_b, GM1)

    def test_no_evidence_fails(self):
        hub, t0 = make_hub({"A": [], "B": []})
        out = evaluate_window(hub, t0, t0 + 5, 5.0, validity_s=3.0)
        self.assertFalse(out.ok)
        self.assertIn("no_announce_evidence",
                      [r["code"] for r in out.path_evals["A"].reasons])


if __name__ == "__main__":
    unittest.main(verbosity=2)
