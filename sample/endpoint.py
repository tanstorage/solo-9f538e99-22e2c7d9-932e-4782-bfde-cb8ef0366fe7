"""
单条链路的样例 PTPv2 Announce 发送端。

- 真实 UDP socket，周期构造并发送标准 64 字节 PTPv2 Announce（app.ptp.build_announce）；
- 绑定固定 UDP 源端口（默认 32101/32102，可配），因此“同一源端口的重发/旧序号”
  与验收侧的序号防护逻辑严格对应；
- 运行模式：
    running  周期发报，报文立即发出；
    paused   停止产生新通告（模拟样例端停机/链路静默）；
    holding  新报文进入暂扣队列不发出，flush 时按序号顺序放行（模拟报文暂扣/延迟）；
    dropping 新报文直接丢弃（模拟丢包）；
- change_grandmaster：运行中更换 grandmasterIdentity，下一条（并立即触发一条）生效；
- replay_old：从同一个已绑定 socket（同一源 IP:port）注入指定 sequenceId 的报文，
  用于“旧报文晚到 / 同源重发”自测。
"""

from __future__ import annotations

import socket
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Deque, Optional

from app.ptp import build_announce, parse_clock_identity

MODES = ("running", "paused", "holding", "dropping")


@dataclass
class EndpointConfig:
    link_id: str
    target_host: str
    target_port: int
    bind_host: str = "0.0.0.0"
    source_port: int = 0          # 0 = 临时端口；演示默认传固定端口
    interval_s: float = 1.0
    domain_number: int = 0
    grandmaster_identity: str = "00:11:22:33:44:55:66:01"
    source_clock_identity: Optional[str] = None
    priority1: int = 128
    priority2: int = 128
    clock_class: int = 248
    clock_accuracy: int = 0xFE
    time_source: int = 0xA0
    log_message_interval: int = 0


class PTPAnnounceEndpoint:
    def __init__(self, cfg: EndpointConfig):
        self.cfg = cfg
        # 启动前先校验 GM 格式，快速失败
        parse_clock_identity(cfg.grandmaster_identity)
        self.source_clock_identity = cfg.source_clock_identity or cfg.grandmaster_identity

        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((cfg.bind_host, cfg.source_port))
        self.bound_host, self.bound_port = self._sock.getsockname()

        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._kick = threading.Event()
        self._thread: Optional[threading.Thread] = None

        self.mode: str = "running"
        self._seq = 0                 # 已分配的最新周期序号
        self._last_sent_seq: Optional[int] = None
        self._last_sent_mono: Optional[float] = None
        self._gm = cfg.grandmaster_identity
        self._quality = {
            "grandmaster_priority1": cfg.priority1,
            "grandmaster_priority2": cfg.priority2,
            "clock_class": cfg.clock_class,
            "clock_accuracy": cfg.clock_accuracy,
            "time_source": cfg.time_source,
        }

        self._held: Deque[bytes] = deque()
        self._control_log: Deque[dict[str, Any]] = deque(maxlen=50)
        self._replay_log: Deque[dict[str, Any]] = deque(maxlen=50)
        self._timers: list[threading.Timer] = []

        self.counters = {
            "periodic_generated": 0,
            "sent": 0,
            "held_queued": 0,
            "dropped": 0,
            "flushed": 0,
            "replayed": 0,
            "replay_delayed": 0,
        }
        self.started_mono = time.monotonic()

    # ---------------------------------------------------------------- 生命周期
    def start(self) -> None:
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run_loop, name=f"sample-ptp-{self.cfg.link_id}", daemon=True
        )
        self._thread.start()
        self._log("start", f"链路 {self.cfg.link_id} 样例端启动，源端口 {self.bound_port} -> "
                           f"{self.cfg.target_host}:{self.cfg.target_port}，GM={self._gm}")

    def stop(self) -> None:
        self._stop.set()
        self._kick.set()
        for t in self._timers:
            t.cancel()
        if self._thread is not None:
            self._thread.join(timeout=1.5)
        try:
            self._sock.close()
        except OSError:
            pass

    # ---------------------------------------------------------------- 发送原语
    def _build(self, seq: int, gm: Optional[str] = None) -> bytes:
        return build_announce(
            sequence_id=seq,
            domain_number=self.cfg.domain_number,
            grandmaster_identity=gm or self._gm,
            source_clock_identity=self.source_clock_identity,
            grandmaster_priority1=self._quality["grandmaster_priority1"],
            grandmaster_priority2=self._quality["grandmaster_priority2"],
            clock_class=self._quality["clock_class"],
            clock_accuracy=self._quality["clock_accuracy"],
            time_source=self._quality["time_source"],
            log_message_interval=self.cfg.log_message_interval,
        )

    def _send_now(self, packet: bytes) -> None:
        self._sock.sendto(packet, (self.cfg.target_host, self.cfg.target_port))
        self.counters["sent"] += 1
        self._last_sent_mono = time.monotonic()

    def _log(self, kind: str, detail: str, **extra: Any) -> None:
        entry = {"at_wall": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) +
                 f".{int((time.time() % 1) * 1000):03d}Z",
                 "kind": kind, "detail": detail, **extra}
        self._control_log.append(entry)

    # ---------------------------------------------------------------- 周期循环
    def _run_loop(self) -> None:
        while not self._stop.is_set():
            # 等待一个周期；kick 可让换主/恢复后立即发一条
            if self._kick.wait(timeout=self.cfg.interval_s):
                self._kick.clear()
            if self._stop.is_set():
                break
            with self._lock:
                mode = self.mode
                if mode == "paused":
                    continue
                self._seq = (self._seq + 1) & 0xFFFF
                seq = self._seq
                packet = self._build(seq)
                self.counters["periodic_generated"] += 1
                if mode == "running":
                    try:
                        self._send_now(packet)
                        self._last_sent_seq = seq
                    except OSError as exc:
                        self._log("send_error", str(exc))
                elif mode == "holding":
                    self._held.append(packet)
                    self.counters["held_queued"] += 1
                elif mode == "dropping":
                    self.counters["dropped"] += 1

    # ---------------------------------------------------------------- 控制动作
    def set_mode(self, mode: str) -> dict[str, Any]:
        if mode not in MODES:
            raise ValueError(f"mode 必须是 {MODES} 之一")
        with self._lock:
            old = self.mode
            self.mode = mode
        self._log("mode_change", f"模式 {old} -> {mode}", old_mode=old, new_mode=mode,
                  held_queue_depth=len(self._held))
        if mode == "running":
            self._kick.set()  # 恢复后立即发一条，不必等满周期
        return self.snapshot()

    def set_paused(self, paused: bool) -> dict[str, Any]:
        return self.set_mode("paused" if paused else "running")

    def flush_held(self) -> dict[str, Any]:
        with self._lock:
            packets = list(self._held)
            self._held.clear()
        sent = 0
        errors: list[str] = []
        for p in packets:
            try:
                self._send_now(p)
                sent += 1
            except OSError as exc:
                errors.append(str(exc))
        self.counters["flushed"] += sent
        if packets:
            self._last_sent_seq = struct_seq_of(packets[-1])
        self._log("flush", f"放行暂扣报文 {sent}/{len(packets)} 条", flushed=sent, errors=errors)
        return {"flushed": sent, "queued_before": len(packets), "errors": errors,
                "state": self.snapshot()}

    def change_grandmaster(self, identity: Optional[str] = None, **quality: Any) -> dict[str, Any]:
        with self._lock:
            old_gm = self._gm
            if identity is not None:
                parse_clock_identity(identity)  # 校验
                self._gm = identity
            for key, value in quality.items():
                if value is not None and key in self._quality:
                    self._quality[key] = int(value)
            new_gm = self._gm
        self._log("grandmaster_change", f"GM {old_gm} -> {new_gm}",
                  old_grandmaster_identity=old_gm, new_grandmaster_identity=new_gm,
                  quality=dict(self._quality))
        self._kick.set()  # 立即用新 GM 发下一条
        return self.snapshot()

    def replay_old(
        self,
        sequence: Optional[int] = None,
        delay_s: float = 0.0,
        grandmaster_identity: Optional[str] = None,
    ) -> dict[str, Any]:
        """从同一 socket/源端口注入一条指定序号的 Announce。"""
        if sequence is None:
            sequence = max(1, (self._seq or 1) - 5)
        sequence = int(sequence) & 0xFFFF
        gm = grandmaster_identity or self._gm
        parse_clock_identity(gm)
        packet = self._build(sequence, gm=gm)
        record = {
            "at_wall": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) +
                      f".{int((time.time() % 1) * 1000):03d}Z",
            "sequence_id": sequence,
            "delay_s": delay_s,
            "grandmaster_identity": gm,
            "source_port": self.bound_port,
            "target": f"{self.cfg.target_host}:{self.cfg.target_port}",
            "note": "显式注入（旧序号/重发），不推进周期序号计数器",
        }
        self._replay_log.append(record)

        def _do_send() -> None:
            try:
                self._send_now(packet)
                self.counters["replayed"] += 1
                self._log("replay_sent",
                          f"从源端口 {self.bound_port} 注入 sequenceId={sequence}（延迟 {delay_s}s）",
                          sequence_id=sequence, delay_s=delay_s)
            except OSError as exc:
                self._log("replay_error", str(exc))

        if delay_s > 0:
            self.counters["replay_delayed"] += 1
            timer = threading.Timer(delay_s, _do_send)
            timer.daemon = True
            self._timers.append(timer)
            timer.start()
        else:
            _do_send()
        return {"injected": record, "counters": dict(self.counters), "state": self.snapshot()}

    # ---------------------------------------------------------------- 状态
    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "link": self.cfg.link_id,
                "target": {"host": self.cfg.target_host, "port": self.cfg.target_port},
                "source": {"bind_host": self.cfg.bind_host, "udp_source_port": self.bound_port},
                "interval_s": self.cfg.interval_s,
                "domain_number": self.cfg.domain_number,
                "mode": self.mode,
                "grandmaster_identity": self._gm,
                "source_clock_identity": self.source_clock_identity,
                "quality": dict(self._quality),
                "last_assigned_sequence_id": self._seq if self._seq else None,
                "last_sent_sequence_id": self._last_sent_seq,
                "last_sent_age_s": round(time.monotonic() - self._last_sent_mono, 3)
                if self._last_sent_mono is not None else None,
                "held_queue_depth": len(self._held),
                "counters": dict(self.counters),
                "uptime_s": round(time.monotonic() - self.started_mono, 2),
                "control_log": list(self._control_log)[-20:],
                "replay_log": list(self._replay_log)[-20:],
            }


def struct_seq_of(packet: bytes) -> int:
    """从构造好的 Announce 字节里读回 sequenceId（偏移 30，大端）。"""
    import struct
    return struct.unpack_from(">H", packet, 30)[0]
