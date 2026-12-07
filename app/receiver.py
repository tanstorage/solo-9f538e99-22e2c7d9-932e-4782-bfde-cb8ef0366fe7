"""本地 UDP 实收 PTPv2 Announce 的接收线程（每路一个 socket + 一个线程）。"""

from __future__ import annotations

import socket
import threading
import time
from typing import Optional

from .store import PathTracker


class UDPReceiver:
    def __init__(self, path_id: str, host: str, port: int, tracker: PathTracker):
        self.path_id = path_id
        self.host = host
        self.port = port
        self.tracker = tracker
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.sock: Optional[socket.socket] = None
        self.bound_host: Optional[str] = None
        self.bound_port: Optional[int] = None
        self.last_recv_mono: Optional[float] = None
        self.recv_count = 0
        self.error_count = 0

    def start(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        # 尽量增大接收缓冲，突发/暂扣后 flush 时不轻易丢包
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 256 * 1024)
        except OSError:
            pass
        sock.bind((self.host, self.port))
        sock.settimeout(0.2)  # 便于定期响应 stop
        self.sock = sock
        self.bound_host, self.bound_port = sock.getsockname()
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name=f"ptp-udp-{self.path_id}", daemon=True
        )
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                data, addr = self.sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                if self._stop.is_set():
                    break
                self.error_count += 1
                continue
            self.recv_count += 1
            self.last_recv_mono = time.monotonic()
            # 以接收线程打时间戳，保证单调钟与证据库一致
            self.tracker.handle_datagram(data, addr, now_mono=self.last_recv_mono)

    def stop(self) -> None:
        self._stop.set()
        if self.sock is not None:
            try:
                self.sock.close()
            except OSError:
                pass
        if self._thread is not None:
            self._thread.join(timeout=1.0)

    def status(self) -> dict:
        return {
            "path": self.path_id,
            "configured_bind": f"{self.host}:{self.port}",
            "bound": f"{self.bound_host}:{self.bound_port}" if self.bound_port else None,
            "thread_alive": bool(self._thread and self._thread.is_alive()),
            "udp_datagrams_received": self.recv_count,
            "socket_errors": self.error_count,
            "last_recv_wall": None,
        }
