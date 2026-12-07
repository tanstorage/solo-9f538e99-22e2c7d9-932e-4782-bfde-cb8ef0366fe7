"""
验收判定引擎（纯评估，不碰 HTTP）。

判定一个长度为 D 的观察窗 [w0, w1]（w1 一般为评估时刻 now，w0=w1-D）：

对每一路：
  G1 证据存在：窗内（含紧贴 w0 之前的一个锚点通告）有被接受的新序号 Announce；
  G2 同域稳定：窗内相关通告的 domainNumber 只有一个取值；
  G3 主钟不变：窗内相关通告的 grandmasterIdentity 只有一个取值；
  G4 持续有效：每条新序号通告把有效期覆盖到 t+validity_s，
     覆盖区间的并集必须无缝覆盖整个 [w0, w1]
     （相邻“新序号”到达间隔不得超过 validity_s；重发/旧序号本就不进入事件流）。

两路都通过 G1-G4，且两路口令域相同（可选等于 expected_domain）后，
才比较两路 grandmasterIdentity 给出 SHARED / DIFFERENT 结论。
"""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

from .store import Hub, PathTracker, iso_wall

EPS = 1e-6


def _wall(mono: Optional[float]) -> Optional[str]:
    return iso_wall(mono) if mono is not None else None


@dataclass
class PathWindowEval:
    path: str
    ok: bool = False
    reasons: list[dict[str, Any]] = field(default_factory=list)
    event_count_in_window: int = 0
    relevant_count: int = 0
    domains: list[int] = field(default_factory=list)
    grandmasters: list[str] = field(default_factory=list)
    gm_sequence: list[dict[str, Any]] = field(default_factory=list)
    max_gap_s: Optional[float] = None
    coverage_gaps: list[dict[str, Any]] = field(default_factory=list)
    first_recv_wall: Optional[str] = None
    last_recv_wall: Optional[str] = None
    anchor_sequence: Optional[int] = None
    latest_sequence: Optional[int] = None
    latest_gm: Optional[str] = None
    latest_domain: Optional[int] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "window_ok": self.ok,
            "reasons": self.reasons,
            "event_count_in_window": self.event_count_in_window,
            "relevant_count": self.relevant_count,
            "domains": self.domains,
            "grandmasters": self.grandmasters,
            "grandmaster_sequence": self.gm_sequence,
            "max_fresh_gap_s": round(self.max_gap_s, 3) if self.max_gap_s is not None else None,
            "coverage_gaps": [
                {**g, "start_wall": _wall(g["start_mono"]), "end_wall": _wall(g["end_mono"])}
                for g in self.coverage_gaps
            ],
            "first_recv_wall": self.first_recv_wall,
            "last_recv_wall": self.last_recv_wall,
            "anchor_sequence_id": self.anchor_sequence,
            "latest_sequence_id": self.latest_sequence,
            "latest_grandmaster_identity": self.latest_gm,
            "latest_domain_number": self.latest_domain,
        }


def evaluate_path_window(
    tracker: PathTracker,
    w0: float,
    w1: float,
    validity_s: float,
) -> PathWindowEval:
    ev = PathWindowEval(path=tracker.path_id)
    events = tracker.all_events()
    upto = [r for r in events if r.recv_mono <= w1 + EPS]

    anchor = None
    window_events: list = []
    for r in upto:
        if r.recv_mono <= w0 + EPS:
            anchor = r  # 取 w0 之前（含）最新一条
        else:
            window_events.append(r)

    ev.event_count_in_window = len(window_events)
    if window_events:
        ev.first_recv_wall = window_events[0].recv_wall
        ev.last_recv_wall = window_events[-1].recv_wall
        ev.latest_sequence = window_events[-1].announce.sequence_id
        ev.latest_gm = window_events[-1].announce.grandmaster_identity
        ev.latest_domain = window_events[-1].announce.domain_number
    elif anchor is not None:
        ev.latest_sequence = anchor.announce.sequence_id
        ev.latest_gm = anchor.announce.grandmaster_identity
        ev.latest_domain = anchor.announce.domain_number

    relevant = ([anchor] if anchor is not None else []) + window_events
    ev.relevant_count = len(relevant)
    if anchor is not None:
        ev.anchor_sequence = anchor.announce.sequence_id

    if not relevant:
        ev.reasons.append(
            {
                "code": "no_announce_evidence",
                "path": tracker.path_id,
                "message": f"观察窗 [{_wall(w0)} ~ {_wall(w1)}] 内没有任何被接受的新序号 Announce",
            }
        )
        return ev

    # G2 域恒定
    domains = sorted({r.announce.domain_number for r in relevant})
    ev.domains = domains
    if len(domains) > 1:
        seq_trail = [
            {"recv_wall": r.recv_wall, "sequence_id": r.announce.sequence_id,
             "domain_number": r.announce.domain_number}
            for r in relevant
        ]
        ev.reasons.append(
            {
                "code": "domain_changed_in_window",
                "path": tracker.path_id,
                "message": f"链路 {tracker.path_id} 观察期内 domainNumber 不恒定：{domains}",
                "domain_trail": seq_trail,
            }
        )

    # G3 主钟恒定（按接受顺序给出 GM 轨迹，便于定位换主时刻）
    gm_trail: list[dict[str, Any]] = []
    last_gm = None
    for r in relevant:
        gm = r.announce.grandmaster_identity
        if gm != last_gm:
            gm_trail.append(
                {
                    "recv_wall": r.recv_wall,
                    "recv_mono": round(r.recv_mono, 6),
                    "sequence_id": r.announce.sequence_id,
                    "grandmaster_identity": gm,
                }
            )
            last_gm = gm
    ev.gm_sequence = gm_trail
    gms = sorted({r.announce.grandmaster_identity for r in relevant})
    ev.grandmasters = gms
    if len(gms) > 1:
        changes = [
            {"at_wall": t["recv_wall"], "sequence_id": t["sequence_id"], "grandmaster_identity": t["grandmaster_identity"]}
            for t in gm_trail
        ]
        ev.reasons.append(
            {
                "code": "grandmaster_changed_in_window",
                "path": tracker.path_id,
                "message": f"链路 {tracker.path_id} 观察期内 grandmasterIdentity 发生变化：{gms}",
                "changes": changes,
            }
        )

    # 相邻新序号到达间隔（仅信息项 + 连续性判定）
    times = [r.recv_mono for r in relevant]
    if len(times) >= 2:
        ev.max_gap_s = max(b - a for a, b in zip(times, times[1:]))

    # G4 有效期覆盖并集
    gaps: list[dict[str, Any]] = []
    if anchor is None:
        first_t = window_events[0].recv_mono
        gaps.append(
            {
                "code": "no_anchor_at_window_start",
                "start_mono": w0,
                "end_mono": first_t,
                "duration_s": round(first_t - w0, 3),
                "message": "观察窗起点尚无已收到的通告，起点到首条通告之间无有效证据",
            }
        )
        covered_until = first_t + validity_s
    else:
        covered_until = anchor.recv_mono + validity_s
        if covered_until < w0 - EPS:
            gaps.append(
                {
                    "code": "validity_expired_before_window",
                    "start_mono": covered_until,
                    "end_mono": w0,
                    "duration_s": round(w0 - covered_until, 3),
                    "message": "锚点通告在观察窗起点前已超过有效期",
                }
            )

    prev_t = anchor.recv_mono if anchor is not None else None
    for r in window_events:
        if prev_t is not None:
            gap = r.recv_mono - prev_t
            if gap > ev.max_gap_s or ev.max_gap_s is None:
                pass
        if r.recv_mono > covered_until + EPS:
            gaps.append(
                {
                    "code": "validity_gap",
                    "start_mono": covered_until,
                    "end_mono": r.recv_mono,
                    "duration_s": round(r.recv_mono - covered_until, 3),
                    "message": (
                        f"距上一条新序号通告的有效期覆盖结束（{validity_s:.2f}s TTL）后 "
                        f"{r.recv_mono - covered_until:.3f}s 才收到下一条新序号通告"
                    ),
                }
            )
        covered_until = max(covered_until, r.recv_mono + validity_s)
        prev_t = r.recv_mono

    if covered_until < w1 - EPS:
        gaps.append(
            {
                "code": "validity_tail_expired",
                "start_mono": covered_until,
                "end_mono": w1,
                "duration_s": round(w1 - covered_until, 3),
                "message": "观察窗末端通告有效期已耗尽，当前链路不处于持续有效状态",
            }
        )

    ev.coverage_gaps = gaps
    for g in gaps:
        ev.reasons.append(
            {
                "code": g["code"],
                "path": tracker.path_id,
                "message": f"链路 {tracker.path_id} 连续性中断：{g['message']}（{g['duration_s']}s）",
                "gap": {k: v for k, v in g.items()},
            }
        )

    ev.ok = not ev.reasons
    return ev


@dataclass
class WindowOutcome:
    w0_mono: float
    w1_mono: float
    w0_wall: str
    w1_wall: str
    duration_s: float
    path_evals: dict[str, PathWindowEval]
    cross_reasons: list[dict[str, Any]] = field(default_factory=list)
    ok: bool = False
    domain_a: Optional[int] = None
    domain_b: Optional[int] = None
    gm_a: Optional[str] = None
    gm_b: Optional[str] = None
    shared: Optional[bool] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "window_start_wall": self.w0_wall,
            "window_end_wall": self.w1_wall,
            "window_duration_s": round(self.duration_s, 3),
            "ok": self.ok,
            "cross_reasons": self.cross_reasons,
            "domains": {"A": self.domain_a, "B": self.domain_b},
            "grandmasters": {"A": self.gm_a, "B": self.gm_b},
            "shared_grandmaster": self.shared,
            "paths": {pid: pe.to_dict() for pid, pe in self.path_evals.items()},
        }


def evaluate_window(
    hub: Hub,
    w0: float,
    w1: float,
    stable_duration_s: float,
    validity_s: float,
    expected_domain: Optional[int] = None,
) -> WindowOutcome:
    evals = {pid: evaluate_path_window(hub.get(pid), w0, w1, validity_s) for pid in ("A", "B")}
    out = WindowOutcome(
        w0_mono=w0, w1_mono=w1,
        w0_wall=iso_wall(w0), w1_wall=iso_wall(w1),
        duration_s=stable_duration_s,
        path_evals=evals,
    )

    cross: list[dict[str, Any]] = []
    a, b = evals["A"], evals["B"]
    out.domain_a = a.latest_domain
    out.domain_b = b.latest_domain
    out.gm_a = a.latest_gm
    out.gm_b = b.latest_gm

    # 同域：每路内部已恒定；这里比较两路域值
    if a.ok and b.ok:
        da = a.domains[0] if a.domains else None
        db = b.domains[0] if b.domains else None
        out.domain_a, out.domain_b = da, db
        if da is not None and db is not None and da != db:
            cross.append(
                {
                    "code": "cross_domain_mismatch",
                    "message": f"两路不在同一 PTP 域：A domainNumber={da}，B domainNumber={db}",
                    "domain_A": da,
                    "domain_B": db,
                }
            )
        if expected_domain is not None:
            for pid, d in (("A", da), ("B", db)):
                if d is not None and d != expected_domain:
                    cross.append(
                        {
                            "code": "expected_domain_mismatch",
                            "path": pid,
                            "message": f"链路 {pid} domainNumber={d}，与要求的 {expected_domain} 不符",
                            "expected": expected_domain,
                            "actual": d,
                        }
                    )
        if out.gm_a is not None and out.gm_b is not None:
            out.shared = out.gm_a == out.gm_b

    out.cross_reasons = cross
    out.ok = all(p.ok for p in evals.values()) and not cross
    return out


def new_session_id() -> str:
    return uuid.uuid4().hex[:12]


def now_wall() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")
