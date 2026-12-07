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

from .store import Hub, PathTracker, Record, wall_for_mono

EPS = 1e-6


def _wall(mono: Optional[float]) -> Optional[str]:
    return wall_for_mono(mono) if mono is not None else None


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
    *,
    since_mono: Optional[float] = None,
    until_mono: Optional[float] = None,
) -> PathWindowEval:
    """评估单路在窗 [w0, w1] 上的 G1-G4 闸门。

    since_mono/until_mono 给出“观察纪元”上下界（fresh 观察即请求受理时刻 t0
    与等待时限 deadline=t0+W）：传入后，早于 since 或晚于 until 的事件一律不参与
    评估——fresh 判定只凭请求受理后、时限内收到的新序号 Announce，受理前证据
    不能当锚点，轮询拖过截止也不会把截止后的证据带入。
    """
    ev = PathWindowEval(path=tracker.path_id)
    events = tracker.all_events()
    if since_mono is not None:
        events = [r for r in events if r.recv_mono >= since_mono - EPS]
    if until_mono is not None:
        events = [r for r in events if r.recv_mono <= until_mono + EPS]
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
            "window_start_mono": round(self.w0_mono, 6),
            "window_end_mono": round(self.w1_mono, 6),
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
    *,
    since_mono: Optional[float] = None,
    until_mono: Optional[float] = None,
) -> WindowOutcome:
    evals = {
        pid: evaluate_path_window(
            hub.get(pid), w0, w1, validity_s,
            since_mono=since_mono, until_mono=until_mono,
        )
        for pid in ("A", "B")
    }
    out = WindowOutcome(
        w0_mono=w0, w1_mono=w1,
        w0_wall=wall_for_mono(w0), w1_wall=wall_for_mono(w1),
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


# ---------------------------------------------------------------------------
# fresh 纪元内的“合格窗口回溯搜索”
#
# 旧轮询只在每个检查时刻评估唯一的尾窗 [now-D, now]：若一个完整 D 窗在两次
# 轮询之间成立、随后断流（或换主），下一轮尾窗可能已因覆盖耗尽/锚点过期而
# 失败，于是把“曾经合格”的验收误报成超时。这里改为在观察纪元 [t0, upper]
# （轮询时 upper=now；截止终检 upper=deadline=t0+W，轮询拖过截止也不延长）
# 内枚举所有长度恰为 D 的候选窗，只要存在一个两路 G1-G4 + 跨域全过的窗口，
# 就按该窗口裁决——窗口可以早于回报时刻。
#
# 候选起点 w0 由事件临界时刻导出（窗口评估的相关事件集合只在下列时刻变化）：
#   e            ：w0 跨过事件 e（e 成为窗首锚点）
#   e - D        ：w1=w0+D 跨过事件 e（e 进入/离开窗内事件集）
#   e + V        ：窗首覆盖边界 w0 <= anchor+V
#   e + V - D    ：窗尾覆盖边界 w0+D <= e+V
# 再加上纪元边界 t0 与最新尾窗起点 upper-D。任意合格窗所在的连续区间，其边界
# 必是上述临界值之一，因此候选集对闸门语义是完备的（tests/test_window_search.py
# 用随机时间线与密网格暴力扫描对拍验证）。
# ---------------------------------------------------------------------------


@dataclass
class WindowSearchResult:
    t0_mono: float
    upper_mono: float
    duration_s: float
    found: bool = False
    outcome: Optional[WindowOutcome] = None
    w0_mono: Optional[float] = None
    w1_mono: Optional[float] = None
    candidates_tried: int = 0
    candidate_index: Optional[int] = None
    grid_fallback_used: bool = False      # 命中窗口是否来自密网格兜底候选
    grid_sweep_executed: bool = False     # 截止终检是否执行了密网格扫描
    best_outcome: Optional[WindowOutcome] = None
    best_w0_mono: Optional[float] = None
    best_w1_mono: Optional[float] = None
    best_score: Optional[tuple] = None

    def best_candidate_dict(self, t0_mono: float) -> Optional[dict[str, Any]]:
        if self.best_outcome is None or self.best_w0_mono is None:
            return None
        codes = blocker_codes(self.best_outcome)
        return {
            "window_start_elapsed_s": round(self.best_w0_mono - t0_mono, 3),
            "window_end_elapsed_s": round(self.best_w1_mono - t0_mono, 3),
            "ok": self.best_outcome.ok,
            "blocker_codes": codes,
            "blocker_messages": [r.get("message", "") for r in _all_reason_dicts(self.best_outcome)],
        }


def _all_reason_dicts(outcome: WindowOutcome) -> list[dict[str, Any]]:
    reasons: list[dict[str, Any]] = list(outcome.cross_reasons)
    for pe in outcome.path_evals.values():
        reasons.extend(pe.reasons)
    return reasons


def blocker_codes(outcome: WindowOutcome) -> list[str]:
    return [r.get("code", "?") for r in _all_reason_dicts(outcome)]


def _candidate_w0_values(
    era_events: dict[str, list[Record]],
    t0: float,
    upper: float,
    duration: float,
    validity_s: float,
) -> list[float]:
    values: set[float] = {t0, upper - duration}
    for evs in era_events.values():
        for r in evs:
            e = r.recv_mono
            values.add(e)
            values.add(e - duration)
            values.add(e + validity_s)
            values.add(e + validity_s - duration)
    lo = t0 - EPS
    hi = upper - duration + EPS
    # 只保留“整窗可在 upper 之前观测完、且起点不早于受理时刻”的候选。
    return sorted({round(v, 6) for v in values if lo <= v <= hi})


def _candidate_score(outcome: WindowOutcome) -> tuple[int, int, float]:
    """最接近合格的候选排序键：阻断原因越少越好；相关证据越多越好；越晚（越贴近
    截止时刻）越好，便于超时报告展示最有代表性的缺口窗口。"""
    n_reasons = len(_all_reason_dicts(outcome))
    relevant = sum(pe.relevant_count for pe in outcome.path_evals.values())
    w0 = outcome.w0_mono
    return (n_reasons, -relevant, -w0)


def search_qualifying_window(
    hub: Hub,
    *,
    t0: float,
    upper: float,
    stable_duration_s: float,
    validity_s: float,
    expected_domain: Optional[int] = None,
    grid_fallback: bool = False,
    grid_step_s: float = 0.1,
) -> WindowSearchResult:
    """在纪元 [t0, upper] 内搜索第一个合格的 D 秒窗口。

    命中时 result.outcome 即判定窗口（其 w0/w1 为选定窗，证据已按纪元过滤）；
    未命中时 result.best_outcome 为最接近合格的候选窗，供超时缺口说明。
    """
    result = WindowSearchResult(t0_mono=t0, upper_mono=upper, duration_s=stable_duration_s)

    era_events: dict[str, list[Record]] = {}
    for pid in ("A", "B"):
        evs = [
            r for r in hub.get(pid).all_events()
            if t0 - EPS <= r.recv_mono <= upper + EPS
        ]
        era_events[pid] = sorted(evs, key=lambda r: r.recv_mono)

    candidates = _candidate_w0_values(
        era_events, t0, upper, stable_duration_s, validity_s
    )

    def _consider(w0: float, idx: Optional[int], *, is_grid: bool = False) -> bool:
        w1 = w0 + stable_duration_s
        outcome = evaluate_window(
            hub, w0, w1, stable_duration_s, validity_s, expected_domain,
            since_mono=t0, until_mono=upper,
        )
        result.candidates_tried += 1
        if outcome.ok:
            result.found = True
            result.outcome = outcome
            result.w0_mono = w0
            result.w1_mono = w1
            result.candidate_index = idx
            result.grid_fallback_used = is_grid
            return True
        score = _candidate_score(outcome)
        if result.best_score is None or score < result.best_score:
            result.best_score = score
            result.best_outcome = outcome
            result.best_w0_mono = w0
            result.best_w1_mono = w1
        return False

    for idx, w0 in enumerate(candidates):
        if _consider(w0, idx):
            return result

    if grid_fallback and upper - t0 >= stable_duration_s - EPS:
        # 截止终检的密网格兜底：步长 0.1s 扫过整个可放置区间，防止临界候选
        # 导出在极端不规则时间线下遗漏（正常时间线由临界候选完备覆盖）。
        result.grid_sweep_executed = True
        w0 = t0
        idx = -1
        while w0 <= upper - stable_duration_s + EPS:
            if _consider(round(w0, 6), idx, is_grid=True):
                return result
            idx -= 1
            w0 += grid_step_s

    # 连一个可放置候选都没有（例如 W<D）时，用截止时刻尾窗做诊断兜底。
    if result.best_outcome is None and upper - t0 < stable_duration_s - EPS:
        w0 = upper - stable_duration_s
        outcome = evaluate_window(
            hub, w0, upper, stable_duration_s, validity_s, expected_domain,
            since_mono=t0, until_mono=upper,
        )
        result.candidates_tried += 1
        result.best_outcome = outcome
        result.best_w0_mono = w0
        result.best_w1_mono = upper

    return result


def era_evidence_summary(hub: Hub, t0: float, upper: float) -> dict[str, Any]:
    """纪元内两路新序号证据的人读/机读摘要，供超时报告说明缺口。"""
    summary: dict[str, Any] = {}
    for pid in ("A", "B"):
        evs = [
            r for r in hub.get(pid).all_events()
            if t0 - EPS <= r.recv_mono <= upper + EPS
        ]
        evs.sort(key=lambda r: r.recv_mono)
        gm_trail: list[dict[str, Any]] = []
        last_gm = None
        for r in evs:
            gm = r.announce.grandmaster_identity
            if gm != last_gm:
                gm_trail.append({
                    "elapsed_since_accept_s": round(r.recv_mono - t0, 3),
                    "sequence_id": r.announce.sequence_id,
                    "grandmaster_identity": gm,
                    "recv_wall": r.recv_wall,
                })
                last_gm = gm
        gaps: list[dict[str, Any]] = []
        for a, b in zip(evs, evs[1:]):
            gap = b.recv_mono - a.recv_mono
            gaps.append({
                "after_sequence_id": a.announce.sequence_id,
                "before_sequence_id": b.announce.sequence_id,
                "gap_s": round(gap, 3),
                "at_elapsed_s": round(a.recv_mono - t0, 3),
            })
        summary[pid] = {
            "accepted_new_sequence_count": len(evs),
            "first_announce_elapsed_s": round(evs[0].recv_mono - t0, 3) if evs else None,
            "last_announce_elapsed_s": round(evs[-1].recv_mono - t0, 3) if evs else None,
            "domains": sorted({r.announce.domain_number for r in evs}),
            "grandmasters": sorted({r.announce.grandmaster_identity for r in evs}),
            "grandmaster_trail": gm_trail,
            "max_inter_announce_gap_s": round(max((g["gap_s"] for g in gaps), default=0.0), 3),
            "inter_announce_gaps": gaps,
        }
    return summary


def new_session_id() -> str:
    return uuid.uuid4().hex[:12]


def now_wall() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")
