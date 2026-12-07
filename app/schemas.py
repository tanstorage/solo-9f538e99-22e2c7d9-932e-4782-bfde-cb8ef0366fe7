"""FastAPI 请求/响应模型（响应主体多为证据字典，这里只约束入参与关键枚举）。"""

from __future__ import annotations

from typing import Literal, Optional

from pydantic import BaseModel, Field, model_validator

EvidenceMode = Literal["auto", "collected", "fresh"]


class AcceptanceRequest(BaseModel):
    """冗余验收请求。

    - stable_duration_s：稳定观察时长 D——两路必须在连续 D 秒窗口内同域、持续有效、
      各自 grandmasterIdentity 不变；
    - wait_timeout_s：等待时限 W——从本次请求（或自动模式转 fresh 的时刻）起，
      最多等待多久凑出合格窗口；
    - mode：
        auto（默认）先用服务启动以来“已采集且延续至今”的证据即时判定；
        不满足再从本次请求起观察；
        collected：只评估当前最近 D 秒的已采集窗口，立即返回；
        fresh：只使用请求受理后、等待时限 deadline=t0+W 之前到达的新序号证据，
        在 W 内按 poll_interval_s 轮询并回溯搜索任意一个合格的完整 D 窗；
        判定窗可早于回报时刻，回报前断流或换主不推翻该窗结论；轮询拖过截止
        也以原时限 W 为硬上界，不使用截止后证据。
    """

    stable_duration_s: float = Field(
        5.0, gt=0.0, le=120.0,
        description="稳定观察时长 D（秒）：观察窗长度，要求窗内全程同域/有效/主钟不变",
        examples=[5.0],
    )
    wait_timeout_s: float = Field(
        20.0, gt=0.0, le=300.0,
        description="等待时限 W（秒）：从请求受理时刻起的硬截止；轮询拖过截止也按 W 封顶，不采用截止后证据",
        examples=[20.0],
    )
    mode: EvidenceMode = Field(
        "auto",
        description="证据来源：auto=优先历史已采集证据，否则本次起观察；collected=仅历史；fresh=仅本次起",
    )
    validity_s: Optional[float] = Field(
        None, gt=0.1, le=120.0,
        description="本次验收临时使用的通告有效期（秒）；留空用服务配置 ANNOUNCE_VALIDITY_S / PUT /api/settings",
        examples=[3.0],
    )
    expected_domain: Optional[int] = Field(
        None, ge=0, le=255,
        description="可选：要求两路共同处于的 PTP domainNumber；不填只要求两路彼此同域",
        examples=[0],
    )
    poll_interval_s: float = Field(
        0.2, gt=0.05, le=2.0,
        description="等待期间的轮询间隔（秒）；每轮在纪元内回溯搜索全部候选窗，达标当轮即可返回，也可在下一轮命中",
    )

    @model_validator(mode="after")
    def _check_duration_fits_timeout(self) -> "AcceptanceRequest":
        if self.mode == "fresh" and self.stable_duration_s > self.wait_timeout_s + 1e-9:
            raise ValueError(
                "fresh 模式下等待时限 wait_timeout_s 必须不小于稳定观察时长 stable_duration_s"
            )
        return self


class SettingsUpdate(BaseModel):
    announce_validity_s: float = Field(
        ..., gt=0.2, le=120.0,
        description="通告有效期（秒）：超过该时长没有更新序号 Announce 即判失效",
        examples=[3.0],
    )


class DemoModeRequest(BaseModel):
    mode: Literal["running", "paused", "holding", "dropping"] = Field(
        ..., description="running=正常周期发报；paused=暂停发报；holding=暂扣(排队不发,可flush)；dropping=丢弃"
    )


class DemoPauseRequest(BaseModel):
    paused: bool = Field(..., description="true=暂停发报；false=恢复")


class DemoGrandmasterRequest(BaseModel):
    identity: Optional[str] = Field(
        None,
        description="新的 grandmasterIdentity，如 00:11:22:33:44:55:66:09；留空则只改质量字段",
        examples=["00:11:22:33:44:55:66:09"],
    )
    priority1: Optional[int] = Field(None, ge=0, le=255)
    priority2: Optional[int] = Field(None, ge=0, le=255)
    clock_class: Optional[int] = Field(None, ge=0, le=255)
    clock_accuracy: Optional[int] = Field(None, ge=0, le=255)
    time_source: Optional[int] = Field(None, ge=0, le=255)


class DemoReplayRequest(BaseModel):
    sequence: Optional[int] = Field(
        None, ge=0, le=65535,
        description="要注入的 sequenceId；默认 1（必然旧于当前序号）。传当前最新序号=同源重发",
        examples=[1],
    )
    delay_s: float = Field(
        0.0, ge=0.0, le=30.0,
        description="延迟多少秒后从同一源端口发出（模拟旧报文晚到）",
    )
    grandmaster_identity: Optional[str] = Field(
        None, description="可选：重放报文携带的 GM（默认沿用当前 GM，以单独验证序号防护）"
    )
