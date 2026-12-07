"""
fresh 纪元内“合格窗口回溯搜索”的单元测试。

覆盖 2026-12-07 时序修复的核心语义：
  - 受理前证据被纪元过滤排除（不能当锚点）；
  - 轮询之间成立、之后断流的历史完整窗能被回溯找到（旧尾窗评估会漏）；
  - deadline 硬封顶：截止后才完整的窗在 upper=deadline 时不得命中；
  - 判定窗之后的换主/断流不推翻已成立窗口；
  - W<D 时不存在可放置窗口；
  - 随机时间线下，临界候选搜索与密网格暴力扫描的“是否存在合格窗”一致。
"""

import os
import random
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.engine import (  # noqa: E402
    era_evidence_summary,
    evaluate_window,
    search_qualifying_window,
)
from app.ptp import build_announce  # noqa: E402
from app.store import Hub, PathTracker  # noqa: E402

GM1 = "00:11:22:33:44:55:66:01"
GM2 = "00:11:22:33:44:55:66:09"
T0 = 1000.0


def build_hub(streams):
    """streams: {path: [(offset, seq, gm, domain), ...]}，基准单调钟 T0。"""
    hub = Hub({})
    for pid, rows in streams.items():
        tr = PathTracker(pid, "127.0.0.1", 32000 + ord(pid))
        for off, seq, gm, domain in rows:
            pkt = build_announce(sequence_id=seq, grandmaster_identity=gm, domain_number=domain)
            tr.handle_datagram(
                pkt, ("127.0.0.1", 32100 + ord(pid)),
                now_mono=T0 + off, now_wall=f"w{off:.3f}",
            )
        hub.trackers[pid] = tr
    return hub


def clean_rows(offsets, gm=GM1, domain=0, seq_start=1):
    return [(off, seq_start + i, gm, domain) for i, off in enumerate(offsets)]


class EraFilterTests(unittest.TestCase):
    def test_pre_acceptance_evidence_cannot_anchor_fresh_window(self):
        # 受理前 0.2~2.0s 有一路干净历史（V=3 时其有效期甚至能“覆盖”受理时刻）
        pre = clean_rows([-2.0 + i * 0.25 for i in range(8)])  # -2.0 .. -0.25
        hub = build_hub({"A": pre, "B": pre})

        # 旧语义的无纪元尾窗 [T0, T0+1] 会拿受理前最后一条当锚点 -> 误判合格
        old_style = evaluate_window(hub, T0, T0 + 1.0, 1.0, validity_s=3.0)
        self.assertTrue(old_style.ok, "旧逻辑下受理前锚点会让窗口通过（污染来源）")

        # 新纪元搜索：upper=T0+1（≈W=1 的截止），纪元内零事件 -> 找不到
        res = search_qualifying_window(
            hub, t0=T0, upper=T0 + 1.0, stable_duration_s=1.0, validity_s=3.0,
        )
        self.assertFalse(res.found)
        self.assertIsNotNone(res.best_outcome)
        codes = [r["code"] for r in res.best_outcome.path_evals["A"].reasons]
        self.assertIn("no_announce_evidence", codes)
        era = era_evidence_summary(hub, T0, T0 + 1.0)
        self.assertEqual(era["A"]["accepted_new_sequence_count"], 0)

    def test_finds_window_completed_between_polls_after_stop(self):
        # 与 scripts/timing_scenarios.py T2 同款时间线（合成精确时刻）
        offsets = [0.10, 0.35, 0.60, 0.85, 1.10, 1.35]
        rows = clean_rows(offsets)
        hub = build_hub({"A": rows, "B": rows})

        # 旧轮询在 t≈2s 的尾窗 [1,2]：末端覆盖（末条 1.35+V0.5=1.85）到不了 2
        trailing = evaluate_window(hub, T0 + 1.0, T0 + 2.0, 1.0, validity_s=0.5)
        self.assertFalse(trailing.ok, "尾窗评估应因末端覆盖耗尽失败（旧漏判场景）")
        tail_codes = [r["code"] for r in trailing.path_evals["A"].reasons]
        self.assertIn("validity_tail_expired", tail_codes)

        # 第 2 个轮询周期 upper=T0+2 做纪元回溯搜索 -> 命中 [0.10, 1.10]
        res = search_qualifying_window(
            hub, t0=T0, upper=T0 + 2.0, stable_duration_s=1.0, validity_s=0.5,
        )
        self.assertTrue(res.found, blocker_codes_if_any(res))
        self.assertIsNotNone(res.outcome)
        self.assertTrue(res.outcome.ok)
        self.assertTrue(res.outcome.shared)
        self.assertAlmostEqual(res.w0_mono, T0 + 0.10, delta=0.01)
        self.assertAlmostEqual(res.w1_mono, T0 + 1.10, delta=0.01)
        self.assertLessEqual(res.w1_mono, T0 + 2.0)
        # 命中窗本身不含断流后的问题，且是最早的合格候选
        self.assertEqual(res.outcome.gm_a, GM1)
        self.assertEqual(res.outcome.gm_b, GM1)

        # 更早一个轮询点 upper=T0+1：事件锚点窗尚不可完整观测 -> 不命中
        early = search_qualifying_window(
            hub, t0=T0, upper=T0 + 1.0, stable_duration_s=1.0, validity_s=0.5,
        )
        self.assertFalse(early.found)

    def test_deadline_cap_blocks_window_completing_after_deadline(self):
        offsets = [1.20 + i * 0.25 for i in range(15)]  # 1.20 .. 4.70
        rows = clean_rows(offsets)
        hub = build_hub({"A": rows, "B": rows})

        # W=2 -> upper=deadline=T0+2：最早锚点窗 [1.2,2.2] 在截止后才完整
        res = search_qualifying_window(
            hub, t0=T0, upper=T0 + 2.0, stable_duration_s=1.0, validity_s=1.0,
            grid_fallback=True,
        )
        self.assertFalse(res.found, blocker_codes_if_any(res))
        self.assertLessEqual(res.best_w1_mono or 0, T0 + 2.0 + 0.11)

        # 时限放到 3s（或截止后再检查）：同一时间线立即找到 [1.2,2.2]
        later = search_qualifying_window(
            hub, t0=T0, upper=T0 + 3.0, stable_duration_s=1.0, validity_s=1.0,
        )
        self.assertTrue(later.found, blocker_codes_if_any(later))
        self.assertAlmostEqual(later.w0_mono, T0 + 1.20, delta=0.01)

    def test_gm_change_after_judged_window_keeps_verdict(self):
        early = clean_rows([0.10, 0.35, 0.60, 0.85, 1.10, 1.35])  # 全 GM1
        a_rows = early + clean_rows([2.0, 2.25, 2.5], gm=GM2, seq_start=7)
        b_rows = early + clean_rows([2.0, 2.25, 2.5], gm=GM1, seq_start=7)
        hub = build_hub({"A": a_rows, "B": b_rows})

        res = search_qualifying_window(
            hub, t0=T0, upper=T0 + 3.0, stable_duration_s=1.0, validity_s=1.0,
        )
        self.assertTrue(res.found, blocker_codes_if_any(res))
        # 最早合格窗 [0.10,1.10] 内两路都是 GM1 -> SHARED；A 在窗后才换 GM2
        self.assertTrue(res.outcome.shared)
        self.assertEqual(res.outcome.gm_a, GM1)
        self.assertEqual(res.outcome.gm_b, GM1)
        era = era_evidence_summary(hub, T0, T0 + 3.0)
        self.assertEqual(era["A"]["grandmasters"], [GM1, GM2])
        self.assertTrue(any(t["grandmaster_identity"] == GM2 for t in era["A"]["grandmaster_trail"]))

    def test_wait_shorter_than_duration_has_no_placeable_window(self):
        rows = clean_rows([0.1 + i * 0.25 for i in range(16)])
        hub = build_hub({"A": rows, "B": rows})
        res = search_qualifying_window(
            hub, t0=T0, upper=T0 + 1.0, stable_duration_s=2.0, validity_s=1.0,
            grid_fallback=True,
        )
        self.assertFalse(res.found)
        self.assertIsNotNone(res.best_outcome)


class CandidateCompletenessPropertyTests(unittest.TestCase):
    """随机时间线：临界候选搜索必须找到密网格暴力扫描能找到的任何合格窗。"""

    def test_candidate_search_matches_dense_bruteforce(self):
        for seed in range(40):
            rng = random.Random(seed)
            d = rng.choice([0.5, 1.0])
            v = rng.choice([0.3, 0.5, 1.0, 2.0])
            upper_rel = rng.uniform(max(d + 0.6, 2.5), 6.0)

            streams = {}
            for pid in ("A", "B"):
                n = rng.randint(6, 16)
                off = rng.uniform(0.0, 0.4)
                change_at = rng.randint(1, n - 1) if rng.random() < 0.4 else None
                domain_switch = rng.random() < 0.2
                rows = []
                for i in range(n):
                    if i > 0:
                        off += rng.uniform(0.15, 0.6)
                    gm = GM2 if (change_at is not None and i >= change_at) else GM1
                    domain = 1 if (domain_switch and i >= n // 2) else 0
                    rows.append((off, i + 1, gm, domain))
                streams[pid] = rows
            hub = build_hub(streams)

            res = search_qualifying_window(
                hub, t0=T0, upper=T0 + upper_rel,
                stable_duration_s=d, validity_s=v, grid_fallback=False,
            )

            brute_ok = False
            w = 0.0
            while w <= upper_rel - d + 1e-9:
                out = evaluate_window(
                    hub, T0 + w, T0 + w + d, d, v,
                    since_mono=T0, until_mono=T0 + upper_rel,
                )
                if out.ok:
                    brute_ok = True
                    break
                w += 0.02

            if brute_ok:
                self.assertTrue(
                    res.found,
                    f"seed={seed} d={d} v={v} upper={upper_rel:.2f} 暴力找到合格窗但候选搜索漏判: "
                    + str(res.best_candidate_dict(T0)),
                )
                self.assertTrue(res.outcome is not None and res.outcome.ok)
                self.assertGreaterEqual(res.w0_mono, T0 - 1e-6)
                self.assertLessEqual(res.w1_mono, T0 + upper_rel + 1e-6)
            else:
                # 暴力在 0.02 网格上找不到；候选搜索若命中则其窗口由同一引擎判 ok，
                # 说明合格区间窄于网格步长（允许），不视为错误。
                if res.found:
                    self.assertTrue(res.outcome.ok)


def blocker_codes_if_any(res) -> str:
    if res.outcome is not None:
        return str([(p, [r["code"] for r in pe.reasons]) for p, pe in res.outcome.path_evals.items()])
    return str(res.best_candidate_dict(T0))


if __name__ == "__main__":
    unittest.main(verbosity=2)
