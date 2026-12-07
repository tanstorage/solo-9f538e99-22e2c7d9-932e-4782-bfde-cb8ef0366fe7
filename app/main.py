"""
FastAPI 冗余验收 API。

启动：uvicorn app.main:app --host 0.0.0.0 --port 8000
文档：http://localhost:8000/docs

路由概览：
  GET  /                         跳转 /docs
  GET  /health                   健康检查 + 两路 UDP 接收状态
  GET  /api/settings             当前通告有效期等配置
  PUT  /api/settings             运行时修改通告有效期
  GET  /api/links                两路实时证据快照
  GET  /api/links/{path}         单路快照（latest/计数/最近事件/跃迁/被忽略报文）
  GET  /api/links/{path}/evidence  单路完整证据流
  POST /api/acceptance           冗余验收（核心）
  GET  /api/acceptance/last      最近一次验收报告
  GET/POST /api/demo/{link}/...  样例端控制代理（暂停/暂扣/换主/旧报文重放），
                                 使整套演示可只在本服务的 /docs 完成
"""

from __future__ import annotations

import asyncio
import json
import time
import urllib.error
import urllib.request
from contextlib import asynccontextmanager
from typing import Any, Optional

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse, RedirectResponse

from . import __version__
from .engine import (
    WindowSearchResult,
    era_evidence_summary,
    evaluate_window,
    new_session_id,
    now_wall,
    search_qualifying_window,
)
from .receiver import UDPReceiver
from .schemas import (
    AcceptanceRequest,
    DemoGrandmasterRequest,
    DemoModeRequest,
    DemoPauseRequest,
    DemoReplayRequest,
    SettingsUpdate,
)
from .settings import RuntimeConfig, Settings
from .store import Hub, PathTracker


def _transitions_since(hub: Hub, since_mono: float) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for pid in ("A", "B"):
        for t in hub.get(pid).recent_transitions(limit=100):
            if t.recv_mono >= since_mono - 0.05:
                d = t.to_dict()
                d["elapsed_since_session_s"] = round(t.recv_mono - since_mono, 3)
                out.append(d)
    out.sort(key=lambda d: d["recv_wall"])
    return out


def _reason_strings(outcome_dict: dict[str, Any]) -> list[str]:
    reasons: list[str] = []
    for cr in outcome_dict.get("cross_reasons", []):
        reasons.append(cr["message"])
    for pid, pe in outcome_dict.get("paths", {}).items():
        for r in pe.get("reasons", []):
            reasons.append(f"[{pid}] {r['message']}")
    return reasons


def _diagnostics(outcome_dict: Optional[dict[str, Any]]) -> list[dict[str, Any]]:
    if not outcome_dict:
        return []
    diag: list[dict[str, Any]] = []
    for pid, pe in outcome_dict.get("paths", {}).items():
        for r in pe.get("reasons", []):
            diag.append(r)
    diag.extend(outcome_dict.get("cross_reasons", []))
    return diag


def _judgment_window_payload(
    outcome,
    *,
    evidence_source: str,
    t0_mono: float,
    deadline_mono: Optional[float] = None,
    search: Optional[WindowSearchResult] = None,
    poll_interval_s: Optional[float] = None,
) -> dict[str, Any]:
    """构造报告顶层的“判定窗口”摘要（窗口时刻 + 相对受理时刻的偏移）。"""
    payload: dict[str, Any] = {
        "window_start_wall": outcome.w0_wall,
        "window_end_wall": outcome.w1_wall,
        "window_duration_s": round(outcome.duration_s, 3),
        "window_start_elapsed_since_accept_s": round(outcome.w0_mono - t0_mono, 3),
        "window_end_elapsed_since_accept_s": round(outcome.w1_mono - t0_mono, 3),
        "evidence_source": evidence_source,
        "selection_rule": (
            "在请求受理时刻 t0 至等待时限 deadline=t0+wait_timeout_s 的纪元内，"
            "仅用该区间收到的新序号 Announce，枚举长度等于 stable_duration_s 的"
            "全部候选窗口（事件临界时刻导出），取第一个两路同域/持续有效/各自主钟"
            "不变且跨路同域的窗口；该窗口可以早于回报时刻，回报前断流或换主不推翻结论。"
        ),
    }
    if deadline_mono is not None:
        payload["deadline_elapsed_since_accept_s"] = round(deadline_mono - t0_mono, 3)
    if poll_interval_s is not None:
        payload["poll_interval_s"] = poll_interval_s
    if search is not None:
        payload.update({
            "candidates_evaluated": search.candidates_tried,
            "candidate_index": search.candidate_index,
            "scan_upper_elapsed_since_accept_s": round(search.upper_mono - t0_mono, 3),
            "grid_sweep_executed": search.grid_sweep_executed,
            "grid_hit": search.grid_fallback_used,
        })
    return payload


def _build_success(
    *,
    session_id: str,
    req: AcceptanceRequest,
    validity_s: float,
    evidence_source: str,
    elapsed_s: float,
    outcome,
    hub: Hub,
    t0_mono: float,
    deadline_mono: Optional[float] = None,
    search: Optional[WindowSearchResult] = None,
) -> dict[str, Any]:
    shared = outcome.shared
    status = "PASS_SHARED_MASTER" if shared else "PASS_DIFFERENT_MASTERS"
    gm_a = outcome.gm_a
    gm_b = outcome.gm_b
    if shared:
        conclusion = (
            f"两路在 {req.stable_duration_s:g}s 判定窗内同域(domain={outcome.domain_a})、"
            f"通告持续有效且各自主钟未变，grandmasterIdentity 均为 {gm_a}，"
            f"判定两路链路共用同一台主钟。"
            f"判定窗为受理后纪元内回溯命中的完整稳定窗（窗末相对受理 "
            f"{outcome.w1_mono - t0_mono:.2f}s），即使回报前已断流或再次换主，结论仍以该窗为准。"
            if evidence_source == "fresh" else
            f"两路在 {req.stable_duration_s:g}s 观察窗内同域(domain={outcome.domain_a})、"
            f"通告持续有效且各自主钟未变，grandmasterIdentity 均为 {gm_a}，"
            f"判定两路链路共用同一台主钟。"
        )
    else:
        conclusion = (
            f"两路观察期证据均合格且同域(domain={outcome.domain_a})、主钟各自未变，"
            f"但 grandmasterIdentity 不同：A={gm_a}，B={gm_b}，"
            f"判定两路当前接的是不同主钟（不构成同一主钟冗余）。"
        )
    now_mono = time.monotonic()
    return {
        "session_id": session_id,
        "status": status,
        "accepted": True,
        "shared_grandmaster": shared,
        "conclusion": conclusion,
        "evidence_source": evidence_source,
        "generated_at": now_wall(),
        "elapsed_s": round(elapsed_s, 3),
        "request": req.model_dump(),
        "validity_s_used": validity_s,
        "judgment_window": _judgment_window_payload(
            outcome, evidence_source=evidence_source, t0_mono=t0_mono,
            deadline_mono=deadline_mono, search=search,
            poll_interval_s=req.poll_interval_s if evidence_source == "fresh" else None,
        ),
        "observation": outcome.to_dict(),
        "session_transitions": _transitions_since(hub, t0_mono),
        "links": {
            pid: hub.get(pid).snapshot(now_mono, validity_s)
            for pid in ("A", "B")
        },
        "evidence_note": (
            "judgment_window 为本次裁决实际采用的窗口（含相对受理时刻的起止偏移与候选数）；"
            "observation 为该判定窗的逐路 G1-G4 评估与 GM 轨迹；"
            "links.*.recent_evidence 为被接受的新序号 Announce 证据；"
            "recent_ignored 记录被拒绝的同源重发/旧序号。"
        ),
    }


def _build_insufficient(
    *,
    session_id: str,
    req: AcceptanceRequest,
    validity_s: float,
    elapsed_s: float,
    hub: Hub,
    t0_mono: float,
    deadline_mono: float,
    final_outcome: Optional[Any],
    collected_outcome: Optional[Any],
    wait_was_too_short: bool,
    search: Optional[WindowSearchResult] = None,
) -> dict[str, Any]:
    now_mono = time.monotonic()
    final_dict = final_outcome.to_dict() if final_outcome is not None else None
    reasons = _reason_strings(final_dict) if final_dict else []

    if wait_was_too_short:
        reasons.insert(
            0,
            f"等待时限 {req.wait_timeout_s:g}s 小于稳定观察时长 {req.stable_duration_s:g}s，"
            "fresh 观察窗在时限内不可能完整覆盖请求之后的证据",
        )

    # 纪元扫描结论：在 [受理, deadline] 内枚举了多少候选窗、最接近的窗口被什么挡住
    window_search: dict[str, Any] = {
        "observation_era": {
            "acceptance_elapsed_s": 0.0,
            "deadline_elapsed_s": round(deadline_mono - t0_mono, 3),
            "wait_timeout_s": req.wait_timeout_s,
            "stable_duration_s": req.stable_duration_s,
            "poll_interval_s": req.poll_interval_s,
            "rule": (
                "仅采用请求受理后、等待时限内收到的新序号 Announce；"
                "轮询/回报时刻拖过截止也以 deadline=t0+W 为硬上界，不使用截止后证据"
            ),
        },
        "qualifying_window_found": False,
        "candidates_evaluated": search.candidates_tried if search is not None else 0,
        "grid_sweep_executed": bool(search and search.grid_sweep_executed),
        "grid_hit": bool(search and search.grid_fallback_used),
        "best_candidate": search.best_candidate_dict(t0_mono) if search is not None else None,
        "era_evidence": era_evidence_summary(hub, t0_mono, deadline_mono),
    }
    if search is not None and search.candidates_tried > 0:
        best = window_search["best_candidate"] or {}
        reasons.insert(
            0 if not wait_was_too_short else 1,
            (
                f"时限 W={req.wait_timeout_s:g}s（硬截止于受理后 {req.wait_timeout_s:g}s）内，"
                f"共回溯检查 {search.candidates_tried} 个长度 D={req.stable_duration_s:g}s 的候选窗口，"
                "没有任何一个窗口同时通过两路同域、持续有效、各自主钟不变的闸门；"
                f"最接近的候选窗位于受理后 "
                f"{best.get('window_start_elapsed_s')}s~{best.get('window_end_elapsed_s')}s，"
                f"阻断原因：{('、'.join(best.get('blocker_codes', [])) or '见下')}"
            ),
        )
    if not reasons:
        reasons.append("等待时限内未凑出满足全部闸门的稳定观察窗（两路证据不足）")

    hints: list[str] = []
    for pid in ("A", "B"):
        snap = hub.get(pid).snapshot(now_mono, validity_s)
        era = window_search["era_evidence"].get(pid, {})
        if snap["counters"]["fresh_accepted"] == 0:
            hints.append(f"链路 {pid}：从未收到可解析的 PTPv2 Announce，检查 UDP 端口/样例端是否在发")
        elif search is not None and era.get("accepted_new_sequence_count", 0) == 0:
            hints.append(
                f"链路 {pid}：受理后、时限内没有任何新序号 Announce"
                f"（服务端虽有受理前历史 {snap['counters']['fresh_accepted']} 条，但 fresh 规则不计入），"
                "检查请求发出后样例端是否在发、UDP 是否可达"
            )
        elif not snap["valid_now"]:
            hints.append(
                f"链路 {pid}：最近 {snap['age_since_fresh_announce']}s 没有新序号通告"
                f"（本次有效期 {validity_s:g}s），样例端可能处于 paused/holding/dropping 或网络断流；"
                f"纪元内首条通告在受理后 {era.get('first_announce_elapsed_s')}s、"
                f"末条在 {era.get('last_announce_elapsed_s')}s、"
                f"最大相邻间隔 {era.get('max_inter_announce_gap_s')}s"
            )
        if snap["counters"]["old_sequence"] or snap["counters"]["duplicate_sequence"]:
            hints.append(
                f"链路 {pid}：收到 {snap['counters']['old_sequence']} 条旧序号、"
                f"{snap['counters']['duplicate_sequence']} 条同源重发，均已被拒绝且未刷新有效期"
            )
        for tr in snap["recent_transitions"]:
            if tr["kind"] == "grandmaster_changed":
                hints.append(
                    f"链路 {pid}：观察期内发生过换主 {tr['old']} -> {tr['new']}，"
                    f"换主后需要重新积累 {req.stable_duration_s:g}s 不变的稳定窗口，可加大 wait_timeout_s 重试"
                )
                break

    return {
        "session_id": session_id,
        "status": "TIMEOUT_INSUFFICIENT_EVIDENCE",
        "accepted": False,
        "shared_grandmaster": None,
        "conclusion": (
            "在等待时限内，两路未能同时满足“同域 + 整个观察窗持续有效 + 各自主钟未变”，"
            "因此不能按 grandmasterIdentity 判定是否共用主钟；下列窗口扫描结论、原因与两路证据说明缺口所在。"
        ),
        "generated_at": now_wall(),
        "elapsed_s": round(elapsed_s, 3),
        "request": req.model_dump(),
        "validity_s_used": validity_s,
        "reasons": reasons,
        "diagnostics": _diagnostics(final_dict),
        "last_window": final_dict,
        "window_search": window_search,
        "collected_check": collected_outcome.to_dict() if collected_outcome is not None else None,
        "session_transitions": _transitions_since(hub, t0_mono),
        "links": {
            pid: hub.get(pid).snapshot(now_mono, validity_s)
            for pid in ("A", "B")
        },
        "suggestions": hints,
    }


def create_app(settings: Optional[Settings] = None) -> FastAPI:
    settings = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        trackers = {
            "A": PathTracker("A", settings.ptp_a_bind[0], settings.ptp_a_bind[1],
                             settings.event_ring, settings.ignored_ring, settings.transition_ring),
            "B": PathTracker("B", settings.ptp_b_bind[0], settings.ptp_b_bind[1],
                             settings.event_ring, settings.ignored_ring, settings.transition_ring),
        }
        receivers = {
            "A": UDPReceiver("A", settings.ptp_a_bind[0], settings.ptp_a_bind[1], trackers["A"]),
            "B": UDPReceiver("B", settings.ptp_b_bind[0], settings.ptp_b_bind[1], trackers["B"]),
        }
        for r in receivers.values():
            r.start()
        app.state.settings = settings
        app.state.runtime = RuntimeConfig(settings.announce_validity_s)
        app.state.hub = Hub(trackers)
        app.state.receivers = receivers
        app.state.last_report = None
        try:
            yield
        finally:
            for r in receivers.values():
                r.stop()

    app = FastAPI(
        title="PTP 双链路冗余验收 API",
        version=__version__,
        description=(
            "两路 PTPv2 Announce 经本地 UDP 实收；验收仅在两路于整个稳定观察窗内"
            "**同域、持续有效、各自主钟 grandmasterIdentity 不变**时，才比对 "
            "grandmasterIdentity 判定是否共用同一台主钟。同源端口重发与旧序号不覆盖新通告、"
            "不刷新有效期。配套样例端可暂停/暂扣/换主/重放旧报文，控制面通过 "
            "`/api/demo/{link}/*` 代理，可直接在本页完成演示。"
        ),
        lifespan=lifespan,
    )

    # ------------------------------------------------------------------ 基础
    @app.get("/", include_in_schema=False)
    async def root():
        return RedirectResponse(url="/docs")

    @app.get("/health", tags=["系统"], summary="健康检查与 UDP 接收状态")
    async def health(request: Request):
        receivers = getattr(request.app.state, "receivers", {})
        runtime: RuntimeConfig = request.app.state.runtime
        return {
            "status": "ok",
            "service": "ptp-redundancy-acceptance",
            "version": __version__,
            "generated_at": now_wall(),
            "announce_validity_s": runtime.announce_validity_s,
            "udp_receivers": {pid: r.status() for pid, r in receivers.items()},
        }

    @app.get("/api/settings", tags=["配置"], summary="读取通告有效期配置")
    async def get_settings(request: Request):
        s: Settings = request.app.state.settings
        rt: RuntimeConfig = request.app.state.runtime
        return {
            "announce_validity_s": rt.announce_validity_s,
            "env_default_validity_s": s.announce_validity_s,
            "ptp_bind": {
                "A": f"{s.ptp_a_bind[0]}:{s.ptp_a_bind[1]}",
                "B": f"{s.ptp_b_bind[0]}:{s.ptp_b_bind[1]}",
            },
            "demo_control_base": {
                "A": s.demo_control_a_base or None,
                "B": s.demo_control_b_base or None,
            },
        }

    @app.put("/api/settings", tags=["配置"], summary="运行时修改通告有效期（秒）")
    async def put_settings(body: SettingsUpdate, request: Request):
        rt: RuntimeConfig = request.app.state.runtime
        try:
            value = rt.set_validity(body.announce_validity_s)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return {"announce_validity_s": value, "message": "已生效；仅影响之后的有效期判定"}

    # ------------------------------------------------------------------ 证据
    @app.get("/api/links", tags=["证据"], summary="两路实时证据快照")
    async def list_links(request: Request):
        hub: Hub = request.app.state.hub
        validity = request.app.state.runtime.announce_validity_s
        now_mono = time.monotonic()
        return {
            "generated_at": now_wall(),
            "announce_validity_s": validity,
            "links": {pid: hub.get(pid).snapshot(now_mono, validity) for pid in ("A", "B")},
        }

    @app.get("/api/links/{path}", tags=["证据"], summary="单路证据快照")
    async def get_link(
        path: str,
        request: Request,
        evidence_limit: int = Query(20, ge=0, le=500),
    ):
        if path not in ("A", "B"):
            raise HTTPException(404, "path 仅支持 A 或 B")
        hub: Hub = request.app.state.hub
        validity = request.app.state.runtime.announce_validity_s
        return hub.get(path).snapshot(time.monotonic(), validity, evidence_limit=evidence_limit)

    @app.get("/api/links/{path}/evidence", tags=["证据"], summary="单路完整证据流")
    async def get_evidence(
        path: str,
        request: Request,
        event_limit: int = Query(100, ge=0, le=500),
        ignored_limit: int = Query(50, ge=0, le=200),
        transition_limit: int = Query(50, ge=0, le=100),
    ):
        if path not in ("A", "B"):
            raise HTTPException(404, "path 仅支持 A 或 B")
        t: PathTracker = request.app.state.hub.get(path)
        return {
            "path": path,
            "generated_at": now_wall(),
            "counters": dict(t.counters),
            "sources": [s.to_dict() for s in t._sources.values()],  # noqa: SLF001
            "events": [r.to_dict() for r in list(t.all_events())[-event_limit:]],
            "ignored_packets": [i.to_dict() for i in t.recent_ignored(ignored_limit)],
            "transitions": [x.to_dict() for x in t.recent_transitions(transition_limit)],
        }

    # ------------------------------------------------------------------ 验收
    @app.post(
        "/api/acceptance",
        tags=["冗余验收"],
        response_model=None,
        summary="执行双链路冗余验收（核心接口）",
    )
    async def acceptance(body: AcceptanceRequest, request: Request):
        hub: Hub = request.app.state.hub
        validity = body.validity_s or request.app.state.runtime.announce_validity_s
        session_id = new_session_id()
        t0 = time.monotonic()

        # ---- 历史快检（auto/collected）：语义不变，评估服务启动以来最近 D 秒尾窗 ----
        collected_outcome = None
        if body.mode in ("auto", "collected"):
            check_now = time.monotonic()
            collected_outcome = evaluate_window(
                hub, check_now - body.stable_duration_s, check_now,
                body.stable_duration_s, validity, body.expected_domain,
            )
            if collected_outcome.ok:
                report = _build_success(
                    session_id=session_id, req=body, validity_s=validity,
                    evidence_source="collected",
                    elapsed_s=time.monotonic() - t0,
                    outcome=collected_outcome, hub=hub, t0_mono=t0,
                )
                request.app.state.last_report = report
                return report
            if body.mode == "collected":
                report = _build_insufficient(
                    session_id=session_id, req=body, validity_s=validity,
                    elapsed_s=time.monotonic() - t0, hub=hub, t0_mono=t0,
                    deadline_mono=t0 + body.wait_timeout_s,
                    final_outcome=collected_outcome,
                    collected_outcome=collected_outcome,
                    wait_was_too_short=False,
                )
                report["mode_note"] = (
                    "mode=collected：仅评估服务已采集且延续至今的最近 D 秒窗口，未做本次请求后的等待观察"
                )
                request.app.state.last_report = report
                return report

        # ---- auto 历史快检未通过 / mode=fresh：以受理时刻 t0 为纪元的回溯观察 ----
        deadline = t0 + body.wait_timeout_s
        wait_too_short = body.wait_timeout_s < body.stable_duration_s - 1e-9

        def _scan(upper_mono: float, *, grid: bool) -> WindowSearchResult:
            return search_qualifying_window(
                hub, t0=t0, upper=upper_mono,
                stable_duration_s=body.stable_duration_s,
                validity_s=validity,
                expected_domain=body.expected_domain,
                grid_fallback=grid,
            )

        # 轮询循环：每个检查轮次都在 [t0, min(now, deadline)] 内回溯搜索全部候选窗；
        # 只要存在一个合格完整窗就按该窗返回（达标后当轮即可返回；poll_interval_s
        # 仍决定检查节奏，也可能在下一轮才命中）。upper 永远不超过 deadline，
        # 因此即使 asyncio 睡眠/调度拖过截止，也按原时限 W 判定。
        while True:
            now = time.monotonic()
            # 轮询时顺手记录有效期到期跃迁（时间戳接近真实到期时刻）
            for pid in ("A", "B"):
                hub.get(pid).mark_expiry_if_due(now, validity)
            upper = min(now, deadline)
            if upper + 1e-6 >= t0 + body.stable_duration_s:
                scan = _scan(upper, grid=False)
                if scan.found and scan.outcome is not None:
                    report = _build_success(
                        session_id=session_id, req=body, validity_s=validity,
                        evidence_source="fresh",
                        elapsed_s=time.monotonic() - t0,
                        outcome=scan.outcome, hub=hub, t0_mono=t0,
                        deadline_mono=deadline, search=scan,
                    )
                    request.app.state.last_report = report
                    return report
            if time.monotonic() >= deadline:
                break
            sleep_for = min(body.poll_interval_s, max(0.0, deadline - time.monotonic()))
            if sleep_for > 0:
                await asyncio.sleep(sleep_for)

        # 截止终检：搜索上界硬钉在 deadline（临界候选 + 密网格兜底）。
        # 此处若命中，说明合格窗在时限内已成立（只是最后一轮未及返回）；否则出超时报告。
        final_scan = _scan(deadline, grid=True)
        elapsed = time.monotonic() - t0
        if final_scan.found and final_scan.outcome is not None:
            report = _build_success(
                session_id=session_id, req=body, validity_s=validity,
                evidence_source="fresh", elapsed_s=elapsed,
                outcome=final_scan.outcome, hub=hub, t0_mono=t0,
                deadline_mono=deadline, search=final_scan,
            )
            request.app.state.last_report = report
            return report

        report = _build_insufficient(
            session_id=session_id, req=body, validity_s=validity,
            elapsed_s=elapsed, hub=hub, t0_mono=t0, deadline_mono=deadline,
            final_outcome=final_scan.best_outcome,
            collected_outcome=collected_outcome,
            wait_was_too_short=wait_too_short,
            search=final_scan,
        )
        request.app.state.last_report = report
        return report

    @app.get("/api/acceptance/last", tags=["冗余验收"], summary="最近一次验收报告")
    async def last_acceptance(request: Request):
        report = getattr(request.app.state, "last_report", None)
        if report is None:
            raise HTTPException(404, "尚未执行过验收：请先 POST /api/acceptance")
        return report

    # ------------------------------------------------------- 样例端控制代理
    def _demo_base(settings: Settings, link: str) -> str:
        base = settings.demo_control_a_base if link == "A" else settings.demo_control_b_base
        if not base:
            raise HTTPException(
                status_code=503,
                detail=(
                    f"未配置链路 {link} 样例端控制地址"
                    f"（环境变量 DEMO_CONTROL_{link}_BASE）；"
                    "Docker Compose 已自动配置，本地直跑可用 scripts/run_local.sh"
                ),
            )
        return base

    def _proxy_demo(settings: Settings, link: str, action: str, payload: Optional[dict]) -> JSONResponse:
        base = _demo_base(settings, link)
        url = f"{base}/control/{link}/{action}"
        data = json.dumps(payload or {}).encode("utf-8")
        req = urllib.request.Request(
            url, data=data, method="POST",
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=6.0) as resp:
                raw = resp.read().decode("utf-8")
                body = json.loads(raw) if raw else {}
                return JSONResponse(content=body, status_code=resp.status)
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            try:
                body = json.loads(raw)
            except json.JSONDecodeError:
                body = {"detail": raw}
            return JSONResponse(content=body, status_code=exc.code)
        except urllib.error.URLError as exc:
            raise HTTPException(status_code=502, detail=f"无法连接样例端控制面 {url}: {exc}") from exc

    @app.get("/api/demo/{link}/state", tags=["样例端控制"],
             summary="查看样例端状态（代理）")
    def demo_state(link: str, request: Request):
        if link not in ("A", "B"):
            raise HTTPException(404, "link 仅支持 A 或 B")
        settings: Settings = request.app.state.settings
        base = _demo_base(settings, link)
        try:
            with urllib.request.urlopen(f"{base}/control/{link}/state", timeout=6.0) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.URLError as exc:
            raise HTTPException(502, f"无法连接样例端控制面 {base}: {exc}") from exc

    @app.post("/api/demo/{link}/mode", tags=["样例端控制"],
              summary="设置发报模式 running/paused/holding/dropping")
    def demo_mode(link: str, body: DemoModeRequest, request: Request):
        if link not in ("A", "B"):
            raise HTTPException(404, "link 仅支持 A 或 B")
        return _proxy_demo(request.app.state.settings, link, "mode", body.model_dump())

    @app.post("/api/demo/{link}/pause", tags=["样例端控制"],
              summary="暂停/恢复周期发报")
    def demo_pause(link: str, body: DemoPauseRequest, request: Request):
        if link not in ("A", "B"):
            raise HTTPException(404, "link 仅支持 A 或 B")
        return _proxy_demo(request.app.state.settings, link, "pause", body.model_dump())

    @app.post("/api/demo/{link}/flush", tags=["样例端控制"],
              summary="释放暂扣队列中的全部报文")
    def demo_flush(link: str, request: Request):
        if link not in ("A", "B"):
            raise HTTPException(404, "link 仅支持 A 或 B")
        return _proxy_demo(request.app.state.settings, link, "flush", {})

    @app.post("/api/demo/{link}/grandmaster", tags=["样例端控制"],
              summary="更换主钟 grandmasterIdentity（下一条通告生效并立即触发）")
    def demo_gm(link: str, body: DemoGrandmasterRequest, request: Request):
        if link not in ("A", "B"):
            raise HTTPException(404, "link 仅支持 A 或 B")
        return _proxy_demo(request.app.state.settings, link, "grandmaster",
                           body.model_dump(exclude_none=True))

    @app.post("/api/demo/{link}/replay-old", tags=["样例端控制"],
              summary="从同一源端口注入旧序号/重发报文（验证序号防护）")
    def demo_replay_old(link: str, body: DemoReplayRequest, request: Request):
        if link not in ("A", "B"):
            raise HTTPException(404, "link 仅支持 A 或 B")
        return _proxy_demo(request.app.state.settings, link, "replay-old",
                           body.model_dump(exclude_none=True))

    return app


app = create_app()
