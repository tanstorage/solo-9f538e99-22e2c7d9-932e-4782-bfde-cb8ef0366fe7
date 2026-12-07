"""
样例端控制面（FastAPI）+ 进程入口。

两种运行方式：
  1) Compose 每个链路一个容器：
       python -m sample.simulator --link A \
         --target-host api --target-port 32001 --source-port 32101 \
         --control-host 0.0.0.0 --control-port 8081 --gm 00:11:22:33:44:55:66:01
  2) 本地自测一个进程管两路：
       python -m sample.simulator --both --control-port 18081 \
         --target-a 127.0.0.1:13201 --target-b 127.0.0.1:13202 \
         --source-port-a 13101 --source-port-b 13102 --interval 0.5

控制面自带 /docs（http://localhost:8081/docs），验收 API 也会代理这些路由。
"""

from __future__ import annotations

import argparse
from contextlib import asynccontextmanager
from typing import Any

import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse

from app.schemas import DemoGrandmasterRequest, DemoModeRequest, DemoPauseRequest, DemoReplayRequest
from sample.endpoint import EndpointConfig, PTPAnnounceEndpoint


def create_control_app(endpoints: dict[str, PTPAnnounceEndpoint]) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        for ep in endpoints.values():
            ep.start()
        try:
            yield
        finally:
            for ep in endpoints.values():
                ep.stop()

    app = FastAPI(
        title="PTP 样例端控制面",
        version="1.0.0",
        description=(
            "控制两路（或单路）PTPv2 Announce 样例发送端：暂停发报、暂扣/放行、"
            "丢弃、更换 grandmasterIdentity、从同一源端口注入旧序号/重发报文。"
        ),
        lifespan=lifespan,
    )

    def _ep(link: str) -> PTPAnnounceEndpoint:
        if link not in endpoints:
            raise HTTPException(404, f"样例端链路 {link} 不存在，可用：{sorted(endpoints)}")
        return endpoints[link]

    @app.get("/", include_in_schema=False)
    async def root():
        return RedirectResponse(url="/docs")

    @app.get("/health", tags=["系统"], summary="控制面健康检查")
    async def health():
        return {
            "status": "ok",
            "service": "ptp-sample-control",
            "links": {
                lid: {"mode": ep.mode, "udp_source_port": ep.bound_port,
                      "grandmaster_identity": ep._gm}  # noqa: SLF001
                for lid, ep in endpoints.items()
            },
        }

    @app.get("/state", tags=["状态"], summary="全部样例端状态")
    def state_all():
        return {"links": {lid: ep.snapshot() for lid, ep in endpoints.items()}}

    @app.get("/control/{link}/state", tags=["控制"], summary="单路状态")
    def state_one(link: str):
        return _ep(link).snapshot()

    @app.post("/control/{link}/mode", tags=["控制"], summary="设置模式 running/paused/holding/dropping")
    def set_mode(link: str, body: DemoModeRequest):
        try:
            return {"ok": True, "state": _ep(link).set_mode(body.mode)}
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc

    @app.post("/control/{link}/pause", tags=["控制"], summary="暂停/恢复周期发报")
    def set_pause(link: str, body: DemoPauseRequest):
        return {"ok": True, "state": _ep(link).set_paused(body.paused)}

    @app.post("/control/{link}/flush", tags=["控制"], summary="放行暂扣队列")
    def flush(link: str):
        return {"ok": True, **_ep(link).flush_held()}

    @app.post("/control/{link}/grandmaster", tags=["控制"], summary="更换主钟")
    def change_gm(link: str, body: DemoGrandmasterRequest):
        data = body.model_dump(exclude_none=True)
        identity = data.pop("identity", None)
        try:
            state = _ep(link).change_grandmaster(identity=identity, **data)
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc
        return {"ok": True, "state": state}

    @app.post("/control/{link}/replay-old", tags=["控制"], summary="注入旧序号/重发报文")
    def replay_old(link: str, body: DemoReplayRequest):
        result = _ep(link).replay_old(
            sequence=body.sequence,
            delay_s=body.delay_s,
            grandmaster_identity=body.grandmaster_identity,
        )
        return {"ok": True, **result}

    return app


def _add_common(p: argparse.ArgumentParser) -> None:
    p.add_argument("--control-host", default="0.0.0.0")
    p.add_argument("--control-port", type=int, default=8081)
    p.add_argument("--bind-host", default="0.0.0.0", help="样例 UDP socket 绑定地址")
    p.add_argument("--interval", type=float, default=1.0, help="Announce 周期秒数")
    p.add_argument("--domain", type=int, default=0)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="PTP Announce 样例端")
    group = p.add_mutually_exclusive_group(required=True)
    group.add_argument("--link", choices=["A", "B"], help="单链路模式（Compose 每容器一个）")
    group.add_argument("--both", action="store_true", help="单进程托管 A/B 两路（本地自测）")

    _add_common(p)

    p.add_argument("--target-host", default="api")
    p.add_argument("--target-port", type=int, default=32001)
    p.add_argument("--source-port", type=int, default=32101)
    p.add_argument("--gm", default="00:11:22:33:44:55:66:01")

    p.add_argument("--target-a", default="127.0.0.1")
    p.add_argument("--target-b", default="127.0.0.1")
    p.add_argument("--target-port-a", type=int, default=13201)
    p.add_argument("--target-port-b", type=int, default=13202)
    p.add_argument("--source-port-a", type=int, default=13101)
    p.add_argument("--source-port-b", type=int, default=13102)
    p.add_argument("--gm-a", default="00:11:22:33:44:55:66:01")
    p.add_argument("--gm-b", default="00:11:22:33:44:55:66:01")
    return p


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    endpoints: dict[str, PTPAnnounceEndpoint] = {}

    if args.link:
        link = args.link
        cfg = EndpointConfig(
            link_id=link,
            target_host=args.target_host,
            target_port=args.target_port,
            bind_host=args.bind_host,
            source_port=args.source_port,
            interval_s=args.interval,
            domain_number=args.domain,
            grandmaster_identity=args.gm,
        )
        endpoints[link] = PTPAnnounceEndpoint(cfg)
    else:
        endpoints["A"] = PTPAnnounceEndpoint(EndpointConfig(
            link_id="A", target_host=args.target_a, target_port=args.target_port_a,
            bind_host=args.bind_host, source_port=args.source_port_a,
            interval_s=args.interval, domain_number=args.domain,
            grandmaster_identity=args.gm_a,
        ))
        endpoints["B"] = PTPAnnounceEndpoint(EndpointConfig(
            link_id="B", target_host=args.target_b, target_port=args.target_port_b,
            bind_host=args.bind_host, source_port=args.source_port_b,
            interval_s=args.interval, domain_number=args.domain,
            grandmaster_identity=args.gm_b,
        ))

    app = create_control_app(endpoints)
    uvicorn.run(app, host=args.control_host, port=args.control_port,
                log_level="warning", access_log=False)


if __name__ == "__main__":
    main()
