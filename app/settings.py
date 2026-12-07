"""运行配置：全部可由环境变量覆盖，容器与本地自测共用同一份代码。"""

from __future__ import annotations

import os
from dataclasses import dataclass


def _parse_bind(value: str, default_host: str, default_port: int) -> tuple[str, int]:
    value = (value or "").strip()
    if not value:
        return default_host, default_port
    if ":" in value:
        host, port_s = value.rsplit(":", 1)
        return host or "0.0.0.0", int(port_s)
    return value, default_port


@dataclass
class Settings:
    api_host: str = "0.0.0.0"
    api_port: int = 8000

    ptp_a_bind: tuple[str, int] = ("0.0.0.0", 32001)
    ptp_b_bind: tuple[str, int] = ("0.0.0.0", 32002)

    # 通告有效期（秒）：超过该时长没有“新序号”Announce，即判定该路通告失效。
    announce_validity_s: float = 3.0

    # 证据环形缓冲长度
    event_ring: int = 500
    ignored_ring: int = 200
    transition_ring: int = 100

    # 样例端控制面（FastAPI 代理转发用）；留空则对应演示代理路由返回 503
    demo_control_a_base: str = ""
    demo_control_b_base: str = ""

    @classmethod
    def from_env(cls) -> "Settings":
        a_host, a_port = _parse_bind(os.environ.get("PTP_A_BIND"), "0.0.0.0", 32001)
        b_host, b_port = _parse_bind(os.environ.get("PTP_B_BIND"), "0.0.0.0", 32002)
        return cls(
            api_host=os.environ.get("API_HOST", "0.0.0.0"),
            api_port=int(os.environ.get("API_PORT", "8000")),
            ptp_a_bind=(a_host, a_port),
            ptp_b_bind=(b_host, b_port),
            announce_validity_s=float(os.environ.get("ANNOUNCE_VALIDITY_S", "3.0")),
            event_ring=int(os.environ.get("EVIDENCE_EVENT_RING", "500")),
            ignored_ring=int(os.environ.get("EVIDENCE_IGNORED_RING", "200")),
            transition_ring=int(os.environ.get("EVIDENCE_TRANSITION_RING", "100")),
            demo_control_a_base=os.environ.get("DEMO_CONTROL_A_BASE", "").rstrip("/"),
            demo_control_b_base=os.environ.get("DEMO_CONTROL_B_BASE", "").rstrip("/"),
        )


class RuntimeConfig:
    """运行时可改的配置（PUT /api/settings），线程安全。"""

    def __init__(self, validity_s: float):
        self._validity_s = float(validity_s)

    @property
    def announce_validity_s(self) -> float:
        return self._validity_s

    def set_validity(self, value: float) -> float:
        if not (0.2 <= value <= 120.0):
            raise ValueError("announce_validity_s 必须在 0.2 ~ 120 秒之间")
        self._validity_s = float(value)
        return self._validity_s
