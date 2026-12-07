#!/usr/bin/env python3
"""
时序修复专项自测：真实拉起验收 API 子进程（含两路 UDP 接收线程），
由本脚本直接构造标准 PTPv2 Announce 经真实 UDP 注入，精确编排时间线，
验证 2026-12-07 修复的 fresh 观察语义：

  T1 受理前通告：请求受理之前的完美历史证据一律不得计入 fresh 判定；
     受理后无新序号 Announce -> 必须 TIMEOUT（旧实现会拿受理前锚点误判 PASS）。
  T2 轮询间达标 + 随后断流：一个完整 D 窗在两次轮询之间成立、之后两路断流，
     新实现扫描纪元内全部候选窗 -> PASS_SHARED_MASTER，且判定窗早于回报时刻；
     旧实现只看轮询时刻的滑动尾窗，在紧 TTL/粗轮询下会漏判为 TIMEOUT。
  T3 截止后才达标：合格窗在 deadline 之后才完整 -> 必须 TIMEOUT，
     任何轮询拖过截止都不得延长时限、不得使用截止后证据；随后历史快检可 PASS。
  T4 auto 历史快检未通过（陈旧历史）-> 从受理时刻起按同一套纪元规则观察并 PASS。

用法：
  .venv/bin/python scripts/timing_scenarios.py
环境变量：
  TIMING_SCENARIO_ROOT   被测工程根（默认脚本上级目录；A/B 可指向 git HEAD 旧代码副本）
  TIMING_HTTP_PORT / TIMING_UDP_A / TIMING_UDP_B  端口覆盖
退出码 0 = 全部断言通过；机器结果写 <ROOT>/timing-fix-result.json。
"""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(os.environ.get("TIMING_SCENARIO_ROOT", Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(ROOT))

from app.ptp import build_announce  # noqa: E402  (来自被测 ROOT，支持 A/B 旧代码)

LOG_DIR = Path(os.environ.get("TIMING_LOG_DIR", "/tmp/ptp-timing-logs"))
LOG_DIR.mkdir(parents=True, exist_ok=True)

HTTP_PORT = int(os.environ.get("TIMING_HTTP_PORT", "18100"))
UDP_A = int(os.environ.get("TIMING_UDP_A", "13301"))
UDP_B = int(os.environ.get("TIMING_UDP_B", "13302"))
API_BASE = f"http://127.0.0.1:{HTTP_PORT}"

GM1 = "00:11:22:33:44:55:66:01"

passed = 0
failed = 0
checks: list[dict] = []


def check(name: str, cond: bool, detail: str = "") -> bool:
    global passed, failed
    if cond:
        passed += 1
        print(f"  ✅ PASS  {name}" + (f" — {detail}" if detail else ""))
    else:
        failed += 1
        print(f"  ❌ FAIL  {name}" + (f" — {detail}" if detail else ""))
    checks.append({"check": name, "ok": bool(cond), "detail": detail[:800]})
    return bool(cond)


def http(method: str, url: str, payload=None, timeout: float = 20.0):
    data = None
    headers = {"Content-Type": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode("utf-8")
            return r.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw)
        except json.JSONDecodeError:
            body = {"raw": raw}
        return exc.code, body
    except Exception as exc:  # noqa: BLE001
        return 0, {"_connection_error": repr(exc)}


def wait_health(timeout: float = 25.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        st, _ = http("GET", f"{API_BASE}/health", timeout=3)
        if st == 200:
            return True
        time.sleep(0.3)
    return False


class ApiProcess:
    def __init__(self, tag: str):
        self.tag = tag
        self.log_f = open(LOG_DIR / f"timing-api-{tag}.log", "wb")  # noqa: SIM115
        env = os.environ.copy()
        env["PYTHONPATH"] = str(ROOT) + (os.pathsep + env.get("PYTHONPATH", "") if env.get("PYTHONPATH") else "")
        env.update({
            "PTP_A_BIND": f"127.0.0.1:{UDP_A}",
            "PTP_B_BIND": f"127.0.0.1:{UDP_B}",
            "ANNOUNCE_VALIDITY_S": "3.0",
            "API_HOST": "127.0.0.1",
            "API_PORT": str(HTTP_PORT),
        })
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(HTTP_PORT), "--log-level", "warning"],
            cwd=str(ROOT), env=env, stdout=self.log_f, stderr=subprocess.STDOUT,
            start_new_session=True,
        )

    def stop(self):
        try:
            os.killpg(os.getpgid(self.proc.pid), signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            try:
                self.proc.terminate()
            except Exception:  # noqa: BLE001
                pass
        try:
            self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
            self.proc.wait(timeout=5)
        try:
            self.log_f.close()
        except Exception:  # noqa: BLE001
            pass


class Injector:
    """两路真实 UDP 发送器：按 (offset, path, seq) 时间线在 C0+offset 发 Announce。"""

    def __init__(self):
        self.sock_a = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock_b = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock_a.bind(("127.0.0.1", 0))
        self.sock_b.bind(("127.0.0.1", 0))
        self._thread = None
        self.c0 = 0.0

    def close(self):
        for s in (self.sock_a, self.sock_b):
            try:
                s.close()
            except OSError:
                pass

    def _send(self, path: str, seq: int, gm: str, domain: int):
        pkt = build_announce(sequence_id=seq, grandmaster_identity=gm, domain_number=domain)
        if path == "A":
            self.sock_a.sendto(pkt, ("127.0.0.1", UDP_A))
        else:
            self.sock_b.sendto(pkt, ("127.0.0.1", UDP_B))

    def start_timeline(self, events: list[tuple[float, str, int, str, int]]):
        """events: (offset_s, path, seq, gm, domain)；在后台线程按绝对偏移发送。"""
        self.c0 = time.monotonic()
        ordered = sorted(events, key=lambda e: e[0])

        def _run():
            for off, path, seq, gm, domain in ordered:
                target = self.c0 + off
                delay = target - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                try:
                    self._send(path, seq, gm, domain)
                except OSError as exc:  # noqa: BLE001
                    print(f"  ! 注入失败 {path} seq={seq}: {exc!r}")

        self._thread = __import__("threading").Thread(target=_run, name="timing-injector", daemon=True)
        self._thread.start()
        return self.c0

    def wait_done(self, timeout: float = 10.0):
        if self._thread is not None:
            self._thread.join(timeout=timeout)


def shared_stream_events(offsets: list[float], gm: str = GM1, domain: int = 0,
                        seq_start: int = 1) -> list[tuple[float, str, int, str, int]]:
    events = []
    for i, off in enumerate(offsets):
        seq = seq_start + i
        events.append((off, "A", seq, gm, domain))
        events.append((off, "B", seq, gm, domain))
    return events


def post_acceptance(payload: dict, timeout: float = 20.0):
    return http("POST", f"{API_BASE}/api/acceptance", payload, timeout=timeout)


def link_snapshot(link: str) -> dict:
    _, body = http("GET", f"{API_BASE}/api/links/{link}", timeout=8)
    return body


# --------------------------------------------------------------------------- T1
def scenario_t1() -> None:
    print("\n[T1] 受理前通告不得计入 fresh：先灌 8 条/路历史，静默后再发 fresh 请求 ...")
    api = ApiProcess("t1")
    inj = Injector()
    try:
        if not wait_health():
            print((LOG_DIR / "timing-api-t1.log").read_text(errors="replace")[-2000:])
            check("T1 API 就绪", False)
            return
        check("T1 API 就绪（/health 200）", True)

        offsets = [0.05 + i * 0.25 for i in range(8)]  # 0.05 .. 1.80
        c0 = inj.start_timeline(shared_stream_events(offsets))
        time.sleep(2.55)  # 等全部受理前报文落库且静默 ~0.7s

        snap_a = link_snapshot("A")
        snap_b = link_snapshot("B")
        check("T1 受理前两路确有 ≥8 条新序号证据（服务端已采集）",
              snap_a.get("counters", {}).get("fresh_accepted", 0) >= 8
              and snap_b.get("counters", {}).get("fresh_accepted", 0) >= 8,
              f"A={snap_a.get('counters', {}).get('fresh_accepted')} "
              f"B={snap_b.get('counters', {}).get('fresh_accepted')}")

        t_post = time.monotonic()
        st, rep = post_acceptance({
            "stable_duration_s": 1.0, "wait_timeout_s": 1.0, "mode": "fresh",
            "validity_s": 3.0, "poll_interval_s": 0.1,
        }, timeout=15)
        wall = time.monotonic() - t_post
        print(f"  T1 响应 http={st} status={rep.get('status')} elapsed={rep.get('elapsed_s')} "
              f"client_wall={wall:.2f} reasons={rep.get('reasons')}")

        check("T1-1 受理后无新通告 -> TIMEOUT_INSUFFICIENT_EVIDENCE（而非用受理前证据误判 PASS）",
              st == 200 and rep.get("status") == "TIMEOUT_INSUFFICIENT_EVIDENCE"
              and rep.get("accepted") is False,
              f"http={st} status={rep.get('status')}")
        check("T1-2 按原时限 W=1s 返回（elapsed 0.85~2.0）",
              0.85 <= float(rep.get("elapsed_s", 0)) <= 2.0,
              f"elapsed={rep.get('elapsed_s')} wall={wall:.2f}")
        codes_a = [r.get("code") for r in
                   rep.get("last_window", {}).get("paths", {}).get("A", {}).get("reasons", [])]
        codes_b = [r.get("code") for r in
                   rep.get("last_window", {}).get("paths", {}).get("B", {}).get("reasons", [])]
        check("T1-3 截止窗评估只含受理后证据：两路均 no_announce_evidence",
              "no_announce_evidence" in codes_a and "no_announce_evidence" in codes_b,
              f"A={codes_a} B={codes_b}")
        ws = rep.get("window_search")
        check("T1-4 报告带 window_search 纪元扫描结论且未找到合格窗",
              isinstance(ws, dict) and ws.get("qualifying_window_found") is False
              and (ws.get("candidates_evaluated") or 0) >= 1,
              json.dumps(ws, ensure_ascii=False)[:400] if ws else "缺少 window_search（旧代码）")
        # 判定窗墙钟应是真实 2026 年而不是 monotonic 误当 epoch 的 1970
        ww = rep.get("last_window", {}).get("window_start_wall", "")
        check("T1-5 窗口墙钟字段为真实 UTC 时间（非 1970）",
              isinstance(ww, str) and ww.startswith("2026-"), f"window_start_wall={ww}")
    finally:
        inj.close()
        api.stop()


# --------------------------------------------------------------------------- T2
def scenario_t2() -> None:
    print("\n[T2] 轮询间达成完整 D 窗后断流（粗轮询 + 紧 TTL）：新扫描必须回溯判定 PASS ...")
    api = ApiProcess("t2")
    inj = Injector()
    try:
        if not wait_health():
            print((LOG_DIR / "timing-api-t2.log").read_text(errors="replace")[-2000:])
            check("T2 API 就绪", False)
            return
        check("T2 API 就绪（/health 200）", True)

        # 6 个周期点/路，最后一条在 C0+1.35；D=1、V=0.5、轮询 1s、W=5。
        # 旧实现的轮询尾窗：t≈1s 缺窗首锚点；t≈2s 末端覆盖耗尽；t≥3s 锚点过期 -> 超时。
        offsets = [0.10, 0.35, 0.60, 0.85, 1.10, 1.35]
        c0 = inj.start_timeline(shared_stream_events(offsets))

        with ThreadPoolExecutor(max_workers=1) as pool:
            fut = pool.submit(post_acceptance, {
                "stable_duration_s": 1.0, "wait_timeout_s": 5.0, "mode": "fresh",
                "validity_s": 0.5, "poll_interval_s": 1.0,
            }, 20)
            st, rep = fut.result(timeout=25)
        print(f"  T2 响应 http={st} status={rep.get('status')} elapsed={rep.get('elapsed_s')} "
              f"judgment={json.dumps(rep.get('judgment_window'), ensure_ascii=False)[:500]}")

        check("T2-1 存在历史合格窗 -> PASS_SHARED_MASTER（即使检查时已断流/即将过期）",
              st == 200 and rep.get("status") == "PASS_SHARED_MASTER"
              and rep.get("accepted") is True and rep.get("shared_grandmaster") is True,
              f"http={st} status={rep.get('status')} reasons={rep.get('reasons')}")
        check("T2-2 证据来源 fresh（纪元扫描）",
              rep.get("evidence_source") == "fresh", f"source={rep.get('evidence_source')}")
        elapsed = float(rep.get("elapsed_s", 0))
        check("T2-3 在第 2 个轮询周期附近即命中（1.4~4.5s，而非等满 W=5）",
              1.4 <= elapsed <= 4.5, f"elapsed={elapsed}")
        jw = rep.get("judgment_window") or {}
        w_end = float(jw.get("window_end_elapsed_since_accept_s", -999))
        w_start = float(jw.get("window_start_elapsed_since_accept_s", -999))
        check("T2-4 判定窗是早于回报的历史窗（窗末 < 用时 - 0.25s，且窗首不早于受理）",
              w_start >= -0.05 and w_end >= 0 and w_end < elapsed - 0.25,
              f"window_start={w_start:.3f} window_end={w_end:.3f} elapsed={elapsed:.3f}")
        obs = rep.get("observation", {})
        check("T2-5 判定窗本身两路闸门全过、同域 0、双 GM 均为 ...66:01",
              obs.get("ok") is True and obs.get("domains", {}).get("A") == 0
              and obs.get("domains", {}).get("B") == 0
              and obs.get("grandmasters", {}).get("A") == GM1
              and obs.get("grandmasters", {}).get("B") == GM1
              and obs.get("paths", {}).get("A", {}).get("window_ok") is True
              and obs.get("paths", {}).get("B", {}).get("window_ok") is True,
              json.dumps({"domains": obs.get("domains"), "gms": obs.get("grandmasters"),
                          "a_ok": obs.get("paths", {}).get("A", {}).get("window_ok")},
                         ensure_ascii=False))
        rep_a = rep.get("links", {}).get("A", {})
        check("T2-6 回报快照中 A 在请求 TTL=0.5s 下已 validity 过期（断流后仍按历史窗判定）",
              rep_a.get("valid_now") is False and (rep_a.get("age_since_fresh_announce") or 0) > 0.5,
              f"valid_now={rep_a.get('valid_now')} age={rep_a.get('age_since_fresh_announce')}")

        # 回报后再等 1s：注入器早已停发，验收侧计数冻结在 6/路，证据年龄继续增长
        time.sleep(1.0)
        sa = link_snapshot("A")
        sb = link_snapshot("B")
        check("T2-7 断流属实：回报后两路 fresh_accepted 均冻结为 6（无新增）",
              sa.get("counters", {}).get("fresh_accepted") == 6
              and sb.get("counters", {}).get("fresh_accepted") == 6,
              f"A={sa.get('counters', {}).get('fresh_accepted')} "
              f"B={sb.get('counters', {}).get('fresh_accepted')} "
              f"ageA={sa.get('age_since_fresh_announce')}")
    finally:
        inj.close()
        api.stop()


# --------------------------------------------------------------------------- T3
def scenario_t3() -> None:
    print("\n[T3] 合格窗截止后才完整：deadline 必须封顶 -> TIMEOUT；之后历史快检可 PASS ...")
    api = ApiProcess("t3")
    inj = Injector()
    try:
        if not wait_health():
            print((LOG_DIR / "timing-api-t3.log").read_text(errors="replace")[-2000:])
            check("T3 API 就绪", False)
            return
        check("T3 API 就绪（/health 200）", True)

        # 首条在 C0+1.20；D=1 的最早锚点窗约在 C0+2.20 才完整 -> 晚于 W=2.0。
        offsets = [1.20 + i * 0.25 for i in range(15)]  # 1.20 .. 4.70
        c0 = inj.start_timeline(shared_stream_events(offsets))

        t_post = time.monotonic()
        st, rep = post_acceptance({
            "stable_duration_s": 1.0, "wait_timeout_s": 2.0, "mode": "fresh",
            "validity_s": 1.0, "poll_interval_s": 0.2,
        }, timeout=15)
        wall = time.monotonic() - t_post
        print(f"  T3 响应 http={st} status={rep.get('status')} elapsed={rep.get('elapsed_s')} "
              f"wall={wall:.2f} reasons={rep.get('reasons')}")

        check("T3-1 截止前无合格窗 -> TIMEOUT_INSUFFICIENT_EVIDENCE",
              st == 200 and rep.get("status") == "TIMEOUT_INSUFFICIENT_EVIDENCE"
              and rep.get("accepted") is False,
              f"http={st} status={rep.get('status')}")
        elapsed = float(rep.get("elapsed_s", 0))
        check("T3-2 用时按原时限 W=2s（≤2.9s，未被拖长）",
              1.85 <= elapsed <= 2.9, f"elapsed={elapsed} wall={wall:.2f}")
        ws = rep.get("window_search") or {}
        check("T3-3 纪元扫描明确未找到合格窗且评估了候选",
              ws.get("qualifying_window_found") is False and (ws.get("candidates_evaluated") or 0) >= 1,
              json.dumps(ws, ensure_ascii=False)[:500])
        best = ws.get("best_candidate") or {}
        w_end = float(best.get("window_end_elapsed_s", 999))
        check("T3-4 最接近候选窗的末端不超过 deadline（≤W+0.1s），未混用截止后证据",
              w_end <= 2.1, f"best window_end_elapsed={w_end:.3f}")
        check("T3-5 超时报告给出结构化缺口原因（diagnostics 非空）",
              len(rep.get("diagnostics", [])) >= 1 and bool(rep.get("reasons")),
              json.dumps(rep.get("diagnostics", []), ensure_ascii=False)[:400])

        # 等到“截止后才达标”的窗口已经形成（C0+2.9），collected 历史快检应立即 PASS
        target = c0 + 2.9
        if time.monotonic() < target:
            time.sleep(target - time.monotonic())
        st2, rep2 = post_acceptance({
            "stable_duration_s": 1.0, "wait_timeout_s": 1.0, "mode": "collected",
            "validity_s": 1.0,
        }, timeout=10)
        print(f"  T3- followup collected http={st2} status={rep2.get('status')} "
              f"source={rep2.get('evidence_source')} elapsed={rep2.get('elapsed_s')}")
        check("T3-6 截止后形成的稳定窗可被 collected 历史快检判为 PASS（证明 T3 是时限封顶而非链路故障）",
              st2 == 200 and rep2.get("status") == "PASS_SHARED_MASTER"
              and rep2.get("evidence_source") == "collected",
              f"http={st2} status={rep2.get('status')} reasons={rep2.get('reasons')}")
        inj.wait_done(timeout=6)
    finally:
        inj.close()
        api.stop()


# --------------------------------------------------------------------------- T4
def scenario_t4() -> None:
    print("\n[T4] auto 历史快检失败（陈旧历史）-> 从受理时刻起按纪元规则观察并 PASS ...")
    api = ApiProcess("t4")
    inj = Injector()
    try:
        if not wait_health():
            print((LOG_DIR / "timing-api-t4.log").read_text(errors="replace")[-2000:])
            check("T4 API 就绪", False)
            return
        check("T4 API 就绪（/health 200）", True)

        # 阶段 P：受理前的一段干净历史，随后静默足够久，使 auto 历史快检因有效期断档失败
        pre_offsets = [0.10 + i * 0.25 for i in range(8)]  # 0.10 .. 1.85
        c_pre = inj.start_timeline(shared_stream_events(pre_offsets))
        time.sleep(4.0)  # 最后一条历史约在 Cpre+1.85，POST 时已陈旧 ~2s

        # 提交 auto 验收（t0），同时启动受理后的新鲜时间线 Q（T2 同款）
        with ThreadPoolExecutor(max_workers=1) as pool:
            fut = pool.submit(post_acceptance, {
                "stable_duration_s": 1.0, "wait_timeout_s": 5.0, "mode": "auto",
                "validity_s": 1.0, "poll_interval_s": 1.0,
            }, 20)
            q_offsets = [0.10, 0.35, 0.60, 0.85, 1.10, 1.35]
            # 同一注入 socket（同一 UDP 源端口）跨两阶段，序号必须接续水位（pre 已用 1..8）
            c_q = inj.start_timeline(shared_stream_events(q_offsets, seq_start=9))
            st, rep = fut.result(timeout=25)
        print(f"  T4 响应 http={st} status={rep.get('status')} source={rep.get('evidence_source')} "
              f"elapsed={rep.get('elapsed_s')} q_base_align={c_q - c_pre:.2f}")

        check("T4-1 auto 历史快检未通过后转入纪元观察 -> PASS_SHARED_MASTER",
              st == 200 and rep.get("status") == "PASS_SHARED_MASTER"
              and rep.get("shared_grandmaster") is True,
              f"http={st} status={rep.get('status')} reasons={rep.get('reasons')}")
        check("T4-2 命中证据来源标记为 fresh（而非误用陈旧 collected）",
              rep.get("evidence_source") == "fresh", f"source={rep.get('evidence_source')}")
        jw = rep.get("judgment_window") or {}
        j_start = float(jw.get("window_start_elapsed_since_accept_s", -999))
        j_end = float(jw.get("window_end_elapsed_since_accept_s", 0))
        check("T4-3 判定窗位于本次受理之后（window_start_elapsed >= -0.05）且为历史窗",
              j_start >= -0.05 and j_end < float(rep.get("elapsed_s", 0)),
              f"start={j_start:.3f} end={j_end:.3f} elapsed={rep.get('elapsed_s')}")
        obs = rep.get("observation", {})
        check("T4-4 判定窗双路同域同主钟且闸门全过",
              obs.get("ok") is True and obs.get("shared_grandmaster") is True
              and obs.get("grandmasters", {}).get("A") == GM1,
              json.dumps(obs.get("grandmasters"), ensure_ascii=False))
    finally:
        inj.close()
        api.stop()


def main() -> int:
    print("=" * 78)
    print("PTP 验收时序修复专项自测（受理前通告 / 轮询间达标 / 截止后才达标 / auto 回退）")
    print(f"ROOT={ROOT} API={API_BASE} UDP A={UDP_A} B={UDP_B}")
    print("=" * 78)
    if not ROOT.exists() or not (ROOT / "app" / "main.py").exists():
        print(f"TIMING_SCENARIO_ROOT 无效：{ROOT}")
        return 2

    try:
        scenario_t1()
        scenario_t2()
        scenario_t3()
        scenario_t4()
    finally:
        pass

    print("\n" + "=" * 78)
    print(f"时序专项结果：{passed} 通过 / {failed} 失败")
    summary = {
        "passed": passed, "failed": failed,
        "root": str(ROOT),
        "api_base": API_BASE,
        "checks": checks,
    }
    out = ROOT / "timing-fix-result.json"
    out.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"机器可读结果：{out}")
    print(f"进程日志：{LOG_DIR}/timing-api-*.log")
    print("=" * 78)
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
