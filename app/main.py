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
    evaluate_window,
    new_session_id,
    now_wall,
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
) -> dict[str, Any]:
    shared = outcome.shared
    status = "PASS_SHARED_MASTER" if shared else "PASS_DIFFERENT_MASTERS"
    gm_a = outcome.gm_a
    gm_b = outcome.gm_b
    if shared:
        conclusion = (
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
        "observation": outcome.to_dict(),
        "session_transitions": _transitions_since(hub, t0_mono),
        "links": {
            pid: hub.get(pid).snapshot(now_mono, validity_s)
            for pid in ("A", "B")
        },
        "evidence_note": (
            "links.*.recent_evidence 为被接受的新序号 Announce 证据；"
            "recent_ignored 记录被拒绝的同源重发/旧序号；"
            "observation.paths.*.grandmaster_sequence 给出窗内主钟轨迹。"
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
    final_outcome: Optional[Any],
    collected_outcome: Optional[Any],
    wait_was_too_short: bool,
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
    if not reasons:
        reasons.append("等待时限内未凑出满足全部闸门的稳定观察窗（两路证据不足）")

    hints: list[str] = []
    for pid in ("A", "B"):
        snap = hub.get(pid).snapshot(now_mono, validity_s)
        if snap["counters"]["fresh_accepted"] == 0:
            hints.append(f"链路 {pid}：从未收到可解析的 PTPv2 Announce，检查 UDP 端口/样例端是否在发")
        elif not snap["valid_now"]:
            hints.append(
                f"链路 {pid}：最近 {snap['age_since_fresh_announce']}s 没有新序号通告"
                f"（有效期 {validity_s:g}s），样例端可能处于 paused/holding/dropping 或网络断流"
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
            "因此不能按 grandmasterIdentity 判定是否共用主钟；下列原因与证据说明不足所在。"
        ),
        "generated_at": now_wall(),
        "elapsed_s": round(elapsed_s, 3),
        "request": req.model_dump(),
        "validity_s_used": validity_s,
        "reasons": reasons,
        "diagnostics": _diagnostics(final_dict),
        "last_window": final_dict,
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

        def sliding(now_mono: float):
            w1 = now_mono
            w0 = w1 - body.stable_duration_s
            outcome = evaluate_window(
                hub, w0, w1, body.stable_duration_s, validity, body.expected_domain
            )
            era_ready = w0 >= t0 - 1e-6
            return outcome, era_ready, w0

        collected_outcome = None
        if body.mode in ("auto", "collected"):
            collected_outcome, _, _ = sliding(time.monotonic())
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
                    final_outcome=collected_outcome,
                    collected_outcome=collected_outcome,
                    wait_was_too_short=False,
                )
                report["mode_note"] = (
                    "mode=collected：仅评估服务已采集且延续至今的最近 D 秒窗口，未做本次请求后的等待观察"
                )
                request.app.state.last_report = report
                return report

        # auto 未命中历史证据 -> 从本次请求起 fresh 观察；mode=fresh 直接进入
        deadline = t0 + body.wait_timeout_s
        last_outcome = None
        wait_too_short = body.wait_timeout_s < body.stable_duration_s - 1e-9

        while True:
            now = time.monotonic()
            # 轮询时顺手记录有效期到期跃迁（时间戳接近真实到期时刻）
            for pid in ("A", "B"):
                hub.get(pid).mark_expiry_if_due(now, validity)
            if now - t0 >= body.stable_duration_s - 1e-6:
                outcome, era_ready, _ = sliding(now)
                last_outcome = outcome
                if era_ready and outcome.ok:
                    report = _build_success(
                        session_id=session_id, req=body, validity_s=validity,
                        evidence_source="fresh",
                        elapsed_s=time.monotonic() - t0,
                        outcome=outcome, hub=hub, t0_mono=t0,
                    )
                    request.app.state.last_report = report
                    return report
            if time.monotonic() >= deadline:
                break
            sleep_for = min(body.poll_interval_s, max(0.0, deadline - time.monotonic()))
            if sleep_for > 0:
                await asyncio.sleep(sleep_for)

        final_outcome, _, _ = sliding(time.monotonic())
        elapsed = time.monotonic() - t0
        report = _build_insufficient(
            session_id=session_id, req=body, validity_s=validity,
            elapsed_s=elapsed, hub=hub, t0_mono=t0,
            final_outcome=final_outcome,
            collected_outcome=collected_outcome,
            wait_was_too_short=wait_too_short,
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
