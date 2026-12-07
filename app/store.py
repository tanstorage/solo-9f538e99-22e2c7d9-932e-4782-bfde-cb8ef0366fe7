"""
单路 PTP 链路的证据库与状态机。

关键规则（对应验收要求）：
1. 接收线程把每个 UDP 数据报交给 PathTracker.handle_datagram；
2. 序号新旧判定按 **UDP 源端点 (ip, port)** 分别维护（题目所说“同一源端口”）；
   - 相同 sequenceId = 重发 -> ignored(reason=duplicate_sequence)；
   - 更旧的 sequenceId（含晚到的旧报文）-> ignored(reason=old_sequence)；
3. 只有“更新的序号”才会：覆盖 latest 通告、追加证据、刷新 last_fresh_mono（有效期）；
   重发/旧序号/解析失败一律不触碰有效期；
4. 对被接受的通告持续比对 domainNumber / grandmasterIdentity，变化即落 transition；
5. 有效期到期 / 恢复也落 transition，供超时解释。
"""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Deque, Optional

from .ptp import Announce, PTPParseError, parse_announce, sequence_is_newer


def iso_wall(ts: Optional[float] = None) -> str:
    if ts is None:
        return datetime.now(timezone.utc).isoformat(timespec="milliseconds")
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat(timespec="milliseconds")


# 进程启动时建立的 CLOCK_MONOTONIC -> CLOCK_REALTIME 锚点。
# 引擎的观察窗端点是单调钟时刻（time.monotonic()），不能直接喂给 iso_wall
# （那会把 ~270000 秒的单调值当成 1970 年的 Unix 时间戳）；用该锚点换算成真实墙钟。
_MONO_ANCHOR = time.monotonic()
_WALL_ANCHOR = time.time()


def wall_for_mono(mono: float) -> str:
    """把同一个 CLOCK_MONOTONIC 时钟下的时刻换算为 UTC ISO 墙钟字符串（毫秒）。"""
    wall_ts = _WALL_ANCHOR + (mono - _MONO_ANCHOR)
    return datetime.fromtimestamp(wall_ts, tz=timezone.utc).isoformat(timespec="milliseconds")


@dataclass
class SourceState:
    src_ip: str
    src_port: int
    last_seq: Optional[int] = None          # 该源端点已接受的最高（逻辑最新）序号
    accepted_count: int = 0
    stale_count: int = 0
    first_seen_mono: float = 0.0
    last_accepted_mono: float = 0.0

    def key(self) -> tuple[str, int]:
        return (self.src_ip, self.src_port)

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_ip": self.src_ip,
            "source_port": self.src_port,
            "last_sequence_id": self.last_seq,
            "accepted_count": self.accepted_count,
            "stale_count": self.stale_count,
            "first_seen_wall": iso_wall(self.first_seen_mono) if self.first_seen_mono else None,
            "last_accepted_wall": iso_wall(self.last_accepted_mono) if self.last_accepted_mono else None,
        }


@dataclass
class Record:
    """一条被接受的新序号 Announce 的证据记录。"""

    recv_mono: float
    recv_wall: str
    src_ip: str
    src_port: int
    announce: Announce

    def to_dict(self) -> dict[str, Any]:
        d = self.announce.to_dict()
        d.update(
            {
                "recv_mono": round(self.recv_mono, 6),
                "recv_wall": self.recv_wall,
                "src_ip": self.src_ip,
                "src_port": self.src_port,
            }
        )
        return d


@dataclass
class IgnoredPacket:
    recv_mono: float
    recv_wall: str
    src_ip: str
    src_port: int
    reason: str
    detail: str
    sequence_id: Optional[int] = None
    packet_hex_prefix: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "recv_wall": self.recv_wall,
            "src_ip": self.src_ip,
            "src_port": self.src_port,
            "reason": self.reason,
            "detail": self.detail,
            "sequence_id": self.sequence_id,
            "packet_hex_prefix": self.packet_hex_prefix,
        }


@dataclass
class Transition:
    recv_mono: float
    recv_wall: str
    kind: str                 # domain_changed | grandmaster_changed | source_changed | validity_expired | validity_recovered
    path: str
    old: Any
    new: Any
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "recv_wall": self.recv_wall,
            "kind": self.kind,
            "path": self.path,
            "old": self.old,
            "new": self.new,
            "detail": self.detail,
            "elapsed_since_start_s": None,  # 由报告层按需填充
        }


class PathTracker:
    def __init__(
        self,
        path_id: str,
        listen_host: str,
        listen_port: int,
        event_ring: int = 500,
        ignored_ring: int = 200,
        transition_ring: int = 100,
    ):
        self.path_id = path_id
        self.listen_host = listen_host
        self.listen_port = listen_port

        self._lock = threading.RLock()
        self._events: Deque[Record] = deque(maxlen=event_ring)
        self._ignored: Deque[IgnoredPacket] = deque(maxlen=ignored_ring)
        self._transitions: Deque[Transition] = deque(maxlen=transition_ring)
        self._sources: dict[tuple[str, int], SourceState] = {}

        self.started_mono = time.monotonic()
        self.started_wall = iso_wall()
        self.last_fresh_mono: Optional[float] = None
        self.last_record: Optional[Record] = None
        self.validity_expired_flag = False

        self.counters = {
            "datagrams_total": 0,
            "announce_parsed": 0,
            "fresh_accepted": 0,
            "duplicate_sequence": 0,
            "old_sequence": 0,
            "parse_error": 0,
            "not_announce": 0,
            "bad_version": 0,
            "too_short": 0,
            "bad_length": 0,
            "other_parse_error": 0,
        }

    # ------------------------------------------------------------------ 输入
    def handle_datagram(
        self,
        data: bytes,
        addr: tuple[str, int],
        now_mono: Optional[float] = None,
        now_wall: Optional[str] = None,
    ) -> None:
        now_mono = time.monotonic() if now_mono is None else now_mono
        now_wall = iso_wall() if now_wall is None else now_wall
        src_ip, src_port = addr[0], int(addr[1])

        with self._lock:
            self.counters["datagrams_total"] += 1
            try:
                ann = parse_announce(data)
            except PTPParseError as exc:
                self.counters[exc.reason if exc.reason in self.counters else "other_parse_error"] += 1
                self.counters["parse_error"] += 1
                self._ignored.append(
                    IgnoredPacket(
                        recv_mono=now_mono,
                        recv_wall=now_wall,
                        src_ip=src_ip,
                        src_port=src_port,
                        reason=exc.reason,
                        detail=str(exc),
                        packet_hex_prefix=data[:32].hex(),
                    )
                )
                return

            self.counters["announce_parsed"] += 1
            key = (src_ip, src_port)
            src = self._sources.get(key)
            if src is None:
                src = SourceState(
                    src_ip=src_ip,
                    src_port=src_port,
                    first_seen_mono=now_mono,
                )
                self._sources[key] = src

            if not sequence_is_newer(src.last_seq, ann.sequence_id):
                if src.last_seq == ann.sequence_id:
                    reason = "duplicate_sequence"
                    detail = (
                        f"源 {src_ip}:{src_port} 的 sequenceId={ann.sequence_id} "
                        f" 与已接受序号相同，判定为重发，不覆盖通告、不刷新有效期"
                    )
                else:
                    reason = "old_sequence"
                    detail = (
                        f"源 {src_ip}:{src_port} 晚到旧序号 sequenceId={ann.sequence_id} "
                        f"< 已接受最高序号 {src.last_seq}，不覆盖通告、不刷新有效期"
                    )
                src.stale_count += 1
                self.counters[reason] += 1
                self._ignored.append(
                    IgnoredPacket(
                        recv_mono=now_mono,
                        recv_wall=now_wall,
                        src_ip=src_ip,
                        src_port=src_port,
                        reason=reason,
                        detail=detail,
                        sequence_id=ann.sequence_id,
                        packet_hex_prefix=data[:32].hex(),
                    )
                )
                return

            # ---- 全新序号：接受并刷新一切 ----
            src.last_seq = ann.sequence_id
            src.accepted_count += 1
            src.last_accepted_mono = now_mono

            record = Record(
                recv_mono=now_mono,
                recv_wall=now_wall,
                src_ip=src_ip,
                src_port=src_port,
                announce=ann,
            )
            self._events.append(record)
            self.counters["fresh_accepted"] += 1
            self.last_fresh_mono = now_mono

            prev = self.last_record
            self.last_record = record

            if prev is not None:
                if prev.src_port != src_port or prev.src_ip != src_ip:
                    self._add_transition(
                        now_mono, now_wall, "source_changed",
                        f"{prev.src_ip}:{prev.src_port}", f"{src_ip}:{src_port}",
                        f"链路 {self.path_id} 的通告源端点发生变化",
                    )
                if prev.announce.domain_number != ann.domain_number:
                    self._add_transition(
                        now_mono, now_wall, "domain_changed",
                        prev.announce.domain_number, ann.domain_number,
                        f"链路 {self.path_id} domainNumber 由 "
                        f"{prev.announce.domain_number} 变为 {ann.domain_number}",
                    )
                if prev.announce.grandmaster_identity != ann.grandmaster_identity:
                    self._add_transition(
                        now_mono, now_wall, "grandmaster_changed",
                        prev.announce.grandmaster_identity,
                        ann.grandmaster_identity,
                        f"链路 {self.path_id} grandmasterIdentity 由 "
                        f"{prev.announce.grandmaster_identity} 变为 "
                        f"{ann.grandmaster_identity}",
                    )

            if self.validity_expired_flag:
                self.validity_expired_flag = False
                self._add_transition(
                    now_mono, now_wall, "validity_recovered",
                    None, ann.grandmaster_identity,
                    f"链路 {self.path_id} 重新收到新序号 Announce，有效期恢复",
                )

    def _add_transition(self, mono: float, wall: str, kind: str, old: Any, new: Any, detail: str) -> None:
        self._transitions.append(
            Transition(
                recv_mono=mono, recv_wall=wall, kind=kind,
                path=self.path_id, old=old, new=new, detail=detail,
            )
        )

    # ------------------------------------------------------------------ 查询
    def mark_expiry_if_due(self, now_mono: float, validity_s: float) -> Optional[Transition]:
        """由 API 轮询/快照调用：若超过有效期没有新序号，记一次 expired 跃迁（只记一次）。"""
        with self._lock:
            if self.last_fresh_mono is None or self.validity_expired_flag:
                return None
            if now_mono - self.last_fresh_mono > validity_s:
                self.validity_expired_flag = True
                t = Transition(
                    recv_mono=now_mono,
                    recv_wall=iso_wall(),
                    kind="validity_expired",
                    path=self.path_id,
                    old=self.last_record.announce.grandmaster_identity if self.last_record else None,
                    new=None,
                    detail=(
                        f"链路 {self.path_id} 在 {validity_s:.2f}s 有效期内未收到更新序号的 Announce，"
                        f"最新通告 sequenceId="
                        f"{self.last_record.announce.sequence_id if self.last_record else '—'} 已失效"
                    ),
                )
                self._transitions.append(t)
                return t
            return None

    def is_valid(self, now_mono: float, validity_s: float) -> bool:
        with self._lock:
            if self.last_fresh_mono is None:
                return False
            return now_mono - self.last_fresh_mono <= validity_s

    def events_since(self, since_mono: float, until_mono: Optional[float] = None) -> list[Record]:
        with self._lock:
            return [
                r for r in self._events
                if r.recv_mono >= since_mono and (until_mono is None or r.recv_mono <= until_mono)
            ]

    def all_events(self) -> list[Record]:
        with self._lock:
            return list(self._events)

    def recent_transitions(self, limit: int = 20) -> list[Transition]:
        with self._lock:
            return list(self._transitions)[-limit:]

    def recent_ignored(self, limit: int = 20) -> list[IgnoredPacket]:
        with self._lock:
            return list(self._ignored)[-limit:]

    def snapshot(self, now_mono: float, validity_s: float, *, evidence_limit: int = 20) -> dict[str, Any]:
        self.mark_expiry_if_due(now_mono, validity_s)
        with self._lock:
            latest = self.last_record.to_dict() if self.last_record else None
            age = (now_mono - self.last_fresh_mono) if self.last_fresh_mono is not None else None
            valid = age is not None and age <= validity_s
            return {
                "path": self.path_id,
                "listen": {"host": self.listen_host, "port": self.listen_port},
                "started_wall": self.started_wall,
                "uptime_s": round(now_mono - self.started_mono, 3),
                "configured_validity_s": validity_s,
                "valid_now": valid,
                "age_since_fresh_announce": round(age, 3) if age is not None else None,
                "validity_remaining_s": round(max(0.0, validity_s - age), 3) if age is not None else None,
                "latest": latest,
                "sources": [s.to_dict() for s in sorted(self._sources.values(), key=lambda s: s.first_seen_mono)],
                "counters": dict(self.counters),
                "recent_transitions": [t.to_dict() for t in list(self._transitions)[-10:]],
                "recent_ignored": [i.to_dict() for i in list(self._ignored)[-10:]],
                "recent_evidence": [r.to_dict() for r in list(self._events)[-evidence_limit:]],
            }


class Hub:
    """两条链路的集合 + 全局运行时配置引用。"""

    def __init__(self, trackers: dict[str, PathTracker]):
        self.trackers = trackers

    def get(self, path_id: str) -> PathTracker:
        if path_id not in self.trackers:
            raise KeyError(path_id)
        return self.trackers[path_id]
