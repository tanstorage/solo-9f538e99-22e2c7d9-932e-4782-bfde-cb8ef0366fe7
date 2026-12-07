# PTPv2 Announce 线格式（IEEE 1588-2008）编解码
#
# 参考实现 linuxptp（msg.c / msg.h，richardcochran/linuxptp）：
#   - 多字节字段一律 network byte order（大端），收发使用 htons/ntohs、net2host64；
#   - Announce 定长部分 64 字节，grandmasterIdentity 位于偏移 53（8 字节 ClockIdentity）。
#
# 本模块只处理 Announce（messageType=0x0B）。两路链路在实验室里走本地单播 UDP，
# 但载荷是标准 PTPv2 Announce；UDP 端口可配置（默认 32001/32002，而非标准 320，
# 因为同一台验收机上要同时收两路）。

from __future__ import annotations

import struct
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from typing import Any, Optional

PTP_MSG_ANNOUNCE = 0x0B
PTP_VERSION_PTPV2 = 2
ANNOUNCE_WIRE_LENGTH = 64

# 头部 / Announce 字段偏移（字节）
OFF_TSMT = 0
OFF_VER = 1
OFF_MESSAGE_LENGTH = 2
OFF_DOMAIN = 4
OFF_FLAG_FIELD = 6
OFF_CORRECTION = 8
OFF_RESERVED2 = 16
OFF_SOURCE_CLOCK = 20          # ClockIdentity, 8 字节
OFF_SOURCE_PORT = 28            # UInteger16 (BE)
OFF_SEQUENCE_ID = 30            # UInteger16 (BE)
OFF_CONTROL = 32
OFF_LOG_INTERVAL = 33
OFF_ORIGIN_SECONDS48 = 34       # UInteger48 (BE, 6 字节)
OFF_ORIGIN_NANO = 40            # UInteger32 (BE)
OFF_UTC_OFFSET = 44             # Integer16 (BE)
OFF_GM_PRIORITY1 = 47
OFF_CLOCK_CLASS = 48
OFF_CLOCK_ACCURACY = 49
OFF_VARIANCE = 50               # UInteger16 (BE)
OFF_GM_PRIORITY2 = 52
OFF_GRANDMASTER_IDENTITY = 53   # ClockIdentity, 8 字节
OFF_STEPS_REMOVED = 61          # UInteger16 (BE)
OFF_TIME_SOURCE = 63

CLOCK_IDENTITY_LEN = 8


class PTPParseError(ValueError):
    """Announce 报文不合法时抛出；reason 用于证据里的分类计数。"""

    def __init__(self, reason: str, message: str):
        super().__init__(message)
        self.reason = reason


def format_clock_identity(raw: bytes) -> str:
    """8 字节 ClockIdentity -> 小写冒号形式，如 00:11:22:ff:fe:33:44:55。"""
    if len(raw) != CLOCK_IDENTITY_LEN:
        raise ValueError(f"ClockIdentity must be {CLOCK_IDENTITY_LEN} bytes, got {len(raw)}")
    return ":".join(f"{b:02x}" for b in raw)


def parse_clock_identity(text: str) -> bytes:
    """把 `00:11:22:33:44:55:66:77` / `00-11-...` / 16 位 hex 解析成 8 字节。"""
    if text is None:
        raise ValueError("grandmasterIdentity is required")
    s = text.strip().replace("-", ":").replace(".", ":")
    parts = [p for p in s.split(":") if p != ""]
    if len(parts) == CLOCK_IDENTITY_LEN:
        try:
            out = bytes(int(p, 16) for p in parts)
        except ValueError as exc:
            raise ValueError(f"bad ClockIdentity octet: {text!r}") from exc
    else:
        compact = s.replace(":", "")
        if len(compact) == 16:
            try:
                out = bytes.fromhex(compact)
            except ValueError as exc:
                raise ValueError(f"bad ClockIdentity hex: {text!r}") from exc
        else:
            raise ValueError(
                f"ClockIdentity must be 8 octets (e.g. 00:11:22:33:44:55:66:77), got {text!r}"
            )
    return out


def sequence_is_newer(last_seq: Optional[int], seq: int) -> bool:
    """
    带 uint16 回绕感知的序号新旧判定。

    - last_seq is None：第一个序号总是接受；
    - delta == 0：同源端口的重发（完全相同的 sequenceId）→ 旧；
    - 前向距离 < 32768：更新的序号（含 65535 -> 0 回绕）→ 新；
    - 其余（包括 seq=1 而 last=5 的晚到旧报文）→ 旧。
    """
    if last_seq is None:
        return True
    delta = (seq - last_seq) & 0xFFFF
    if delta == 0:
        return False
    return delta < 0x8000


@dataclass(frozen=True)
class Announce:
    """解析后的 PTPv2 Announce（只保留验收需要的字段 + 审计字段）。"""

    message_type: int
    version: int
    message_length: int
    domain_number: int
    flag_field: int
    correction_raw: int          # int64，单位 2^-16 ns
    source_clock_identity: str
    source_port_number: int      # PTP sourcePortIdentity.portNumber（不是 UDP 源端口）
    sequence_id: int
    control_field: int
    log_message_interval: int
    origin_seconds: int          # UInteger48
    origin_nanoseconds: int      # UInteger32
    utc_offset_s: int
    grandmaster_priority1: int
    clock_class: int
    clock_accuracy: int
    offset_scaled_log_variance: int
    grandmaster_priority2: int
    grandmaster_identity: str
    steps_removed: int
    time_source: int
    packet_hex: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def parse_announce(data: bytes) -> Announce:
    """解析 UDP 实收字节。任何结构问题都抛 PTPParseError（带机器可读 reason）。"""
    if not isinstance(data, (bytes, bytearray)):
        raise PTPParseError("bad_datagram", "datagram is not bytes")
    if len(data) < ANNOUNCE_WIRE_LENGTH:
        raise PTPParseError(
            "too_short",
            f"Announce needs at least {ANNOUNCE_WIRE_LENGTH} bytes, got {len(data)}",
        )

    tsmt = data[OFF_TSMT]
    message_type = tsmt & 0x0F
    if message_type != PTP_MSG_ANNOUNCE:
        raise PTPParseError(
            "not_announce",
            f"messageType=0x{message_type:x} is not Announce(0x{PTP_MSG_ANNOUNCE:x})",
        )

    version_byte = data[OFF_VER]
    version = version_byte & 0x0F
    if version != PTP_VERSION_PTPV2:
        raise PTPParseError("bad_version", f"versionPTP={version}，仅支持 PTPv2(2)")

    message_length = struct.unpack_from(">H", data, OFF_MESSAGE_LENGTH)[0]
    if message_length < ANNOUNCE_WIRE_LENGTH:
        raise PTPParseError(
            "bad_length", f"header messageLength={message_length} < 64"
        )

    try:
        correction_raw = struct.unpack_from(">q", data, OFF_CORRECTION)[0]
        source_clock_raw = bytes(data[OFF_SOURCE_CLOCK:OFF_SOURCE_CLOCK + 8])
        source_port_number = struct.unpack_from(">H", data, OFF_SOURCE_PORT)[0]
        sequence_id = struct.unpack_from(">H", data, OFF_SEQUENCE_ID)[0]
        origin_seconds = int.from_bytes(
            data[OFF_ORIGIN_SECONDS48:OFF_ORIGIN_SECONDS48 + 6], "big", signed=False
        )
        origin_nanoseconds = struct.unpack_from(">I", data, OFF_ORIGIN_NANO)[0]
        utc_offset = struct.unpack_from(">h", data, OFF_UTC_OFFSET)[0]
        variance = struct.unpack_from(">H", data, OFF_VARIANCE)[0]
        gm_raw = bytes(data[OFF_GRANDMASTER_IDENTITY:OFF_GRANDMASTER_IDENTITY + 8])
        steps_removed = struct.unpack_from(">H", data, OFF_STEPS_REMOVED)[0]
    except struct.error as exc:  # pragma: no cover - 长度已先校验
        raise PTPParseError("parse_error", f"struct decode failed: {exc}") from exc

    return Announce(
        message_type=message_type,
        version=version,
        message_length=message_length,
        domain_number=data[OFF_DOMAIN],
        flag_field=struct.unpack_from(">H", data, OFF_FLAG_FIELD)[0],
        correction_raw=correction_raw,
        source_clock_identity=format_clock_identity(source_clock_raw),
        source_port_number=source_port_number,
        sequence_id=sequence_id,
        control_field=data[OFF_CONTROL],
        log_message_interval=struct.unpack_from(">b", data, OFF_LOG_INTERVAL)[0],
        origin_seconds=origin_seconds,
        origin_nanoseconds=origin_nanoseconds,
        utc_offset_s=utc_offset,
        grandmaster_priority1=data[OFF_GM_PRIORITY1],
        clock_class=data[OFF_CLOCK_CLASS],
        clock_accuracy=data[OFF_CLOCK_ACCURACY],
        offset_scaled_log_variance=variance,
        grandmaster_priority2=data[OFF_GM_PRIORITY2],
        grandmaster_identity=format_clock_identity(gm_raw),
        steps_removed=steps_removed,
        time_source=data[OFF_TIME_SOURCE],
        packet_hex=data[:ANNOUNCE_WIRE_LENGTH].hex(),
    )


def build_announce(
    *,
    sequence_id: int,
    domain_number: int = 0,
    grandmaster_identity: str = "00:11:22:33:44:55:66:01",
    source_clock_identity: Optional[str] = None,
    source_port_number: int = 1,
    grandmaster_priority1: int = 128,
    grandmaster_priority2: int = 128,
    clock_class: int = 248,
    clock_accuracy: int = 0xFE,
    offset_scaled_log_variance: int = 0xFFFF,
    steps_removed: int = 0,
    time_source: int = 0xA0,
    log_message_interval: int = 0,
    flag_field: int = 0x0008,  # PTP_TIMESCALE? 0x0008 = PTP timescale bit (flag byte0 bit3)
    correction_raw: int = 0,
    utc_offset_s: int = 0,
    origin_seconds: Optional[int] = None,
    origin_nanoseconds: int = 0,
    transport_specific: int = 0,
) -> bytes:
    """构造一条标准 64 字节 PTPv2 Announce（大端）。样例端与测试共用。"""
    if not 0 <= sequence_id <= 0xFFFF:
        raise ValueError("sequence_id must be uint16")
    gm_raw = parse_clock_identity(grandmaster_identity)
    src_raw = parse_clock_identity(
        source_clock_identity or grandmaster_identity
    )
    if origin_seconds is None:
        origin_seconds = int(datetime.now(timezone.utc).timestamp())

    buf = bytearray(ANNOUNCE_WIRE_LENGTH)
    buf[OFF_TSMT] = ((transport_specific & 0x0F) << 4) | PTP_MSG_ANNOUNCE
    buf[OFF_VER] = (0 << 4) | PTP_VERSION_PTPV2  # minorVersionPTP=0 (1588-2008)
    struct.pack_into(">H", buf, OFF_MESSAGE_LENGTH, ANNOUNCE_WIRE_LENGTH)
    buf[OFF_DOMAIN] = domain_number & 0xFF
    # OFF_RESERVED = 5 already zero
    struct.pack_into(">H", buf, OFF_FLAG_FIELD, flag_field & 0xFFFF)
    struct.pack_into(">q", buf, OFF_CORRECTION, correction_raw)
    # OFF_RESERVED2 = 16..19 zero
    buf[OFF_SOURCE_CLOCK:OFF_SOURCE_CLOCK + 8] = src_raw
    struct.pack_into(">H", buf, OFF_SOURCE_PORT, source_port_number & 0xFFFF)
    struct.pack_into(">H", buf, OFF_SEQUENCE_ID, sequence_id & 0xFFFF)
    buf[OFF_CONTROL] = 6  # ANNOUNCE controlField
    struct.pack_into(">b", buf, OFF_LOG_INTERVAL, log_message_interval)
    buf[OFF_ORIGIN_SECONDS48:OFF_ORIGIN_SECONDS48 + 6] = (
        int(origin_seconds) & 0xFFFFFFFFFFFF
    ).to_bytes(6, "big")
    struct.pack_into(">I", buf, OFF_ORIGIN_NANO, origin_nanoseconds & 0xFFFFFFFF)
    struct.pack_into(">h", buf, OFF_UTC_OFFSET, utc_offset_s)
    # OFF 46 reserved zero
    buf[OFF_GM_PRIORITY1] = grandmaster_priority1 & 0xFF
    buf[OFF_CLOCK_CLASS] = clock_class & 0xFF
    buf[OFF_CLOCK_ACCURACY] = clock_accuracy & 0xFF
    struct.pack_into(">H", buf, OFF_VARIANCE, offset_scaled_log_variance & 0xFFFF)
    buf[OFF_GM_PRIORITY2] = grandmaster_priority2 & 0xFF
    buf[OFF_GRANDMASTER_IDENTITY:OFF_GRANDMASTER_IDENTITY + 8] = gm_raw
    struct.pack_into(">H", buf, OFF_STEPS_REMOVED, steps_removed & 0xFFFF)
    buf[OFF_TIME_SOURCE] = time_source & 0xFF
    return bytes(buf)
