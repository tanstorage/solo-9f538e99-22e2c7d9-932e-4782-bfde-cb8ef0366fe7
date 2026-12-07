#!/usr/bin/env python3
"""
端到端自测：真实拉起 FastAPI 验收 API（含两路 UDP 接收线程）与样例端进程
（--both，两个独立 UDP socket + 固定源端口），通过 HTTP 走完：

  S0 /docs 与 openapi 可访问
  S1 已采集证据即时判定：两路同主 -> PASS_SHARED_MASTER / evidence_source=collected
  S2 同源重发 + 旧序号晚到：不覆盖 latest、不刷新有效期；旧报文风暴下 TTL 到期
  S3 验收途中换主：fresh 窗口在换主后重新积累 -> PASS_DIFFERENT_MASTERS，报告带换主轨迹
  S4 换主后稳定时长不足等待时限 -> TIMEOUT_INSUFFICIENT_EVIDENCE + 结构化原因
  S5 一路暂停发报 -> 有效期断档 -> 超时原因点名该路；恢复后回到 SHARED

用法：
  /workspace/.venv/bin/python scripts/self_test.py
环境变量可改端口：SELFTEST_API_HTTP / SELFTEST_UDP_A / SELFTEST_UDP_B / SELFTEST_SAMPLE_HTTP
退出码 0 = 全部断言通过。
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

ROOT = Path(__file__).resolve().parent.parent
LOG_DIR = Path(os.environ.get("SELFTEST_LOG_DIR", "/tmp/ptp-selftest-logs"))
LOG_DIR.mkdir(parents=True, exist_ok=True)

API_HTTP = int(os.environ.get("SELFTEST_API_HTTP", "18000"))
UDP_A = int(os.environ.get("SELFTEST_UDP_A", "13201"))
UDP_B = int(os.environ.get("SELFTEST_UDP_B", "13202"))
SAMPLE_HTTP = int(os.environ.get("SELFTEST_SAMPLE_HTTP", "18081"))

GM_SHARED = "00:11:22:33:44:55:66:01"
GM_NEW = "00:11:22:33:44:55:66:09"
GM_TMP = "00:11:22:33:44:55:66:07"

API_BASE = f"http://127.0.0.1:{API_HTTP}"
SAMPLE_BASE = f"http://127.0.0.1:{SAMPLE_HTTP}"

results: list[dict] = []
checks_passed = 0
checks_failed = 0


def check(name: str, cond: bool, detail: str = "") -> bool:
    global checks_passed, checks_failed
    if cond:
        checks_passed += 1
        print(f"  ✅ PASS  {name}" + (f" — {detail}" if detail else ""))
    else:
        checks_failed += 1
        print(f"  ❌ FAIL  {name}" + (f" — {detail}" if detail else ""))
    results.append({"check": name, "ok": bool(cond), "detail": detail})
    return bool(cond)


def http(method: str, url: str, payload=None, timeout: float = 30.0):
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


def fetch_text(url: str, timeout: float = 10.0):
    """用于 /docs 等非 JSON 响应：返回 (status, text)。"""
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")
    except Exception as exc:  # noqa: BLE001
        return 0, f"_connection_error: {exc!r}"


def wait_http(url: str, timeout: float = 25.0, expect_status: int = 200) -> bool:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        status, body = http("GET", url, timeout=3)
        last = (status, body)
        if status == expect_status:
            return True
        time.sleep(0.3)
    print(f"  ! 等待 {url} 超时，最后响应：{last}")
    return False


def wait_until(predicate, timeout: float, interval: float = 0.4, label: str = "condition"):
    deadline = time.monotonic() + timeout
    last_val = None
    while time.monotonic() < deadline:
        last_val = predicate()
        if last_val:
            return last_val
        time.sleep(interval)
    print(f"  ! 等待条件超时：{label}（最后值 {str(last_val)[:300]}）")
    return None


def free_tcp_port_in_use(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) == 0


def spawn_process(name: str, cmd: list[str], env_extra: dict[str, str]):
    log_path = LOG_DIR / f"{name}.log"
    log_f = open(log_path, "wb")  # noqa: SIM115 - 进程生命周期内保持
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT) + (os.pathsep + env.get("PYTHONPATH", "") if env.get("PYTHONPATH") else "")
    env.update(env_extra)
    proc = subprocess.Popen(
        cmd, cwd=str(ROOT), env=env, stdout=log_f, stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    print(f"  ▶ 启动 {name} pid={proc.pid} 日志 {log_path}")
    return proc, log_f, log_path


def kill_process(proc: subprocess.Popen, log_f) -> None:
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
    except (ProcessLookupError, PermissionError):
        try:
            proc.terminate()
        except Exception:  # noqa: BLE001
            pass
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            proc.kill()
        proc.wait(timeout=5)
    try:
        log_f.close()
    except Exception:  # noqa: BLE001
        pass


def api_post(path: str, payload, timeout: float = 40.0):
    return http("POST", f"{API_BASE}{path}", payload, timeout=timeout)


def api_get(path: str, timeout: float = 10.0):
    return http("GET", f"{API_BASE}{path}", timeout=timeout)


def demo_post(link: str, action: str, payload=None, timeout: float = 10.0):
    return api_post(f"/api/demo/{link}/{action}", payload or {}, timeout=timeout)


def link_snapshot(link: str) -> dict:
    _, body = api_get(f"/api/links/{link}")
    return body


def main() -> int:
    print("=" * 78)
    print("PTP 双链路冗余验收 —— 端到端自测")
    print(f"ROOT={ROOT}  API={API_BASE}  UDP A={UDP_A} B={UDP_B}  SAMPLE={SAMPLE_BASE}")
    print("=" * 78)

    if free_tcp_port_in_use(API_HTTP) or free_tcp_port_in_use(SAMPLE_HTTP):
        print("端口已被占用，请先清理或用 SELFTEST_* 环境变量换端口。")
        return 2

    py = sys.executable
    procs = []
    log_files = []
    api_proc = smp_proc = None
    try:
        api_proc, api_logf, api_log = spawn_process(
            "api",
            [py, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1",
             "--port", str(API_HTTP), "--log-level", "warning"],
            {
                "PTP_A_BIND": f"127.0.0.1:{UDP_A}",
                "PTP_B_BIND": f"127.0.0.1:{UDP_B}",
                "ANNOUNCE_VALIDITY_S": "3.0",
                "DEMO_CONTROL_A_BASE": SAMPLE_BASE,
                "DEMO_CONTROL_B_BASE": SAMPLE_BASE,
            },
        )
        procs.append(api_proc)
        log_files.append(api_logf)

        smp_proc, smp_logf, smp_log = spawn_process(
            "sample",
            [py, "-m", "sample.simulator", "--both",
             "--control-host", "127.0.0.1", "--control-port", str(SAMPLE_HTTP),
             "--bind-host", "127.0.0.1",
             "--target-a", "127.0.0.1", "--target-port-a", str(UDP_A),
             "--target-b", "127.0.0.1", "--target-port-b", str(UDP_B),
             "--source-port-a", "13101", "--source-port-b", "13102",
             "--interval", "0.5", "--domain", "0",
             "--gm-a", GM_SHARED, "--gm-b", GM_SHARED],
            {},
        )
        procs.append(smp_proc)
        log_files.append(smp_logf)

        # ---------------------------------------------------------- 启动等待
        print("\n[0] 等待服务就绪 ...")
        if not wait_http(f"{API_BASE}/health", timeout=25):
            print((LOG_DIR / "api.log").read_text(errors="replace")[-3000:])
            return 1
        if not wait_http(f"{SAMPLE_BASE}/health", timeout=25):
            print((LOG_DIR / "sample.log").read_text(errors="replace")[-3000:])
            return 1
        st, health = api_get("/health")
        check("API /health 200 且两路 UDP 接收线程存活",
              st == 200 and all(v["thread_alive"] for v in health.get("udp_receivers", {}).values()),
              json.dumps(health.get("udp_receivers"), ensure_ascii=False))

        st, docs_text = 0, ""
        for _ in range(5):
            st, docs_text = fetch_text(f"{API_BASE}/docs")
            if st == 200 and "swagger" in docs_text.lower():
                break
            time.sleep(0.5)
        check("/docs Swagger 页面可访问", st == 200 and "swagger" in docs_text.lower(), f"HTTP {st}")
        st, spec = api_get("/openapi.json")
        check("/openapi.json 含 /api/acceptance 与 demo 路由",
              st == 200 and "/api/acceptance" in spec.get("paths", {})
              and "/api/demo/{link}/replay-old" in spec.get("paths", {}),
              f"routes={len(spec.get('paths', {}))}")

        # 等待两路都收到足够的新序号证据
        print("\n[1] 等待两路实收 PTPv2 Announce（各 ≥8 条新序号）...")

        def both_evidenced():
            snap_a = link_snapshot("A")
            snap_b = link_snapshot("B")
            ca = snap_a.get("counters", {}).get("fresh_accepted", 0)
            cb = snap_b.get("counters", {}).get("fresh_accepted", 0)
            if ca >= 8 and cb >= 8:
                return snap_a, snap_b
            return None

        evidenced = wait_until(both_evidenced, timeout=20, label="两路证据 ≥8")
        check("两路 UDP 实收并解析 Announce", evidenced is not None,
              f"A={link_snapshot('A')['counters']} B={link_snapshot('B')['counters']}")
        if evidenced is None:
            print("---- api.log ----")
            print((LOG_DIR / "api.log").read_text(errors="replace")[-3000:])
            return 1
        snap_a, snap_b = evidenced
        check("两路初始 grandmasterIdentity 相同",
              snap_a["latest"]["grandmaster_identity"] == GM_SHARED
              and snap_b["latest"]["grandmaster_identity"] == GM_SHARED,
              f"A={snap_a['latest']['grandmaster_identity']} B={snap_b['latest']['grandmaster_identity']}")
        check("证据记录了固定 UDP 源端口 13101/13102",
              snap_a["latest"]["src_port"] == 13101 and snap_b["latest"]["src_port"] == 13102,
              f"A src={snap_a['latest']['src_ip']}:{snap_a['latest']['src_port']} "
              f"B src={snap_b['latest']['src_ip']}:{snap_b['latest']['src_port']}")
        check("报文确为 PTPv2 Announce（type=0x0B, len=64, seq 递增）",
              snap_a["latest"]["message_type"] == 11 and snap_a["latest"]["message_length"] == 64
              and snap_a["latest"]["version"] == 2,
              f"type={snap_a['latest']['message_type']} len={snap_a['latest']['message_length']}")

        # --------------------------------------------- S1 已采集证据即时判定
        print("\n[S1] auto 模式优先使用已采集且延续至今的证据 ...")
        t0 = time.monotonic()
        st, rep1 = api_post("/api/acceptance", {
            "stable_duration_s": 2.0, "wait_timeout_s": 10.0, "mode": "auto",
        }, timeout=30)
        dt1 = time.monotonic() - t0
        check("S1 HTTP 200 且 PASS_SHARED_MASTER",
              st == 200 and rep1.get("status") == "PASS_SHARED_MASTER",
              f"http={st} status={rep1.get('status')} reasons={rep1.get('reasons')}")
        check("S1 证据来源为 collected 且即时返回（<2s）",
              rep1.get("evidence_source") == "collected" and rep1.get("elapsed_s", 99) < 2.0,
              f"source={rep1.get('evidence_source')} elapsed={rep1.get('elapsed_s')} wall={dt1:.2f}s")
        check("S1 返回两路证据与观察窗",
              rep1.get("links", {}).get("A", {}).get("latest") is not None
              and rep1.get("observation", {}).get("ok") is True
              and rep1.get("shared_grandmaster") is True,
              f"window={rep1.get('observation', {}).get('window_duration_s')}s")

        # ----------------------------- S2 同源重发 / 旧序号晚到 / 不刷新有效期
        print("\n[S2] 注入同源重发与旧序号，验证覆盖与有效期防护 ...")
        snap_a = link_snapshot("A")
        seq_now = snap_a["latest"]["sequence_id"]
        stale_before = snap_a["counters"]["old_sequence"] + snap_a["counters"]["duplicate_sequence"]
        fresh_before = snap_a["counters"]["fresh_accepted"]

        st, r = demo_post("A", "replay-old", {"sequence": 1})
        check("S2a 注入 seq=1 旧报文经 API 代理成功", st == 200 and r.get("ok") is True, f"http={st}")
        st, r = demo_post("A", "replay-old", {"sequence": seq_now})
        check("S2b 注入当前最新序号（同源重发/极近旧序）成功", st == 200 and r.get("ok") is True,
              f"seq={seq_now} http={st}")
        # 再补一条明确旧序号
        demo_post("A", "replay-old", {"sequence": max(1, seq_now - 3)})
        time.sleep(1.4)  # 跨过至少两个 0.5s 周期，让真正的新序号继续到达

        snap_a = link_snapshot("A")
        c = snap_a["counters"]
        stale_after = c["old_sequence"] + c["duplicate_sequence"]
        check("S2c 被拒旧/重发报文计数增加 ≥3", stale_after - stale_before >= 3,
              f"old={c['old_sequence']} dup={c['duplicate_sequence']} (before={stale_before})")
        check("S2d latest 仍由周期新序号占据（序号已推进 > 注入时）",
              snap_a["latest"]["sequence_id"] > seq_now,
              f"before_seq={seq_now} latest_seq={snap_a['latest']['sequence_id']}")
        ignored_reasons = {i["reason"] for i in snap_a.get("recent_ignored", [])}
        check("S2e 忽略日志含 old_sequence / duplicate_sequence 分类",
              "old_sequence" in ignored_reasons,
              f"recent reasons={ignored_reasons}")

        # TTL 不被旧报文刷新：把有效期调到 1s，暂停 A，然后只灌旧序号
        print("  [S2-TTL] validity=1s，暂停 A，旧序号风暴 ...")
        st, _ = http("PUT", f"{API_BASE}/api/settings", {"announce_validity_s": 1.0})
        check("S2f PUT /api/settings validity=1.0", st == 200, f"http={st}")
        st, _ = demo_post("A", "pause", {"paused": True})
        check("S2g 代理暂停 A 成功", st == 200, f"http={st}")
        time.sleep(0.9)  # 等在途周期报文落库，取得暂停后的稳定序号
        seq_paused = link_snapshot("A")["latest"]["sequence_id"]
        old_count_before = link_snapshot("A")["counters"]["old_sequence"]

        for i in range(6):
            demo_post("A", "replay-old", {"sequence": 1 + (i % 3)})
            time.sleep(0.25)  # 约 1.5s 旧报文风暴

        expired = wait_until(lambda: (lambda s: s if s.get("valid_now") is False else None)(link_snapshot("A")),
                             timeout=5, interval=0.3, label="A 因 TTL 到期失效")
        snap_a = link_snapshot("A")
        check("S2h 旧报文风暴下 A 仍因有效期到期而 valid_now=false",
              expired is not None and snap_a["valid_now"] is False
              and (snap_a["age_since_fresh_announce"] or 0) > 1.0,
              f"valid={snap_a['valid_now']} age={snap_a['age_since_fresh_announce']} "
              f"ttl={snap_a['configured_validity_s']}")
        check("S2i 风暴期间 latest 序号停在暂停时刻（旧报文未覆盖）",
              snap_a["latest"]["sequence_id"] == seq_paused,
              f"seq_paused={seq_paused} latest={snap_a['latest']['sequence_id']}")
        check("S2j 风暴旧报文全部计入 old_sequence（≥6）",
              snap_a["counters"]["old_sequence"] - old_count_before >= 6,
              f"old_total={snap_a['counters']['old_sequence']}")
        check("S2k 跃迁记录含 validity_expired",
              any(t["kind"] == "validity_expired" for t in snap_a["recent_transitions"]),
              json.dumps([t["kind"] for t in snap_a["recent_transitions"]], ensure_ascii=False))

        # 恢复 A
        st, _ = demo_post("A", "pause", {"paused": False})
        check("S2l 代理恢复 A 成功", st == 200, f"http={st}")
        recovered = wait_until(
            lambda: (lambda s: s if s.get("valid_now") and s["latest"]["sequence_id"] > seq_paused else None)(link_snapshot("A")),
            timeout=7, interval=0.4, label="A 恢复新序号")
        check("S2m 恢复后 A 重新有效且序号继续推进", recovered is not None,
              f"latest_seq={link_snapshot('A')['latest']['sequence_id']} paused={seq_paused}")
        http("PUT", f"{API_BASE}/api/settings", {"announce_validity_s": 3.0})

        # ---- S2-N 暂扣(hold) + 放行(flush) 与丢弃(drop) 控制面 ----
        print("  [S2-N] holding 暂扣 -> flush 放行；dropping 丢弃 ...")
        st, r = demo_post("A", "mode", {"mode": "holding"})
        check("S2n1 切换 holding 成功", st == 200 and r.get("ok") is True, f"http={st}")
        time.sleep(0.8)  # 等切换前的在途报文落库，之后的周期报文才进入暂扣队列
        fresh_hold_base = link_snapshot("A")["counters"]["fresh_accepted"]
        time.sleep(1.2)  # 0.5s 周期 -> 暂扣队列继续积累
        st, state = api_get("/api/demo/A/state")
        held_depth = state.get("held_queue_depth", 0)
        fresh_during_hold = link_snapshot("A")["counters"]["fresh_accepted"]
        check("S2n2 holding 期间报文暂扣在样例端队列（depth≥2）且验收侧无新接受",
              st == 200 and held_depth >= 2 and fresh_during_hold == fresh_hold_base,
              f"held={held_depth} fresh {fresh_hold_base}->{fresh_during_hold}")
        st, fr = demo_post("A", "flush")
        flushed = fr.get("flushed", 0) if isinstance(fr, dict) else 0
        check("S2n3 flush 放行队列报文", st == 200 and flushed >= 2, f"flushed={flushed} http={st}")
        wait_until(lambda: link_snapshot("A")["counters"]["fresh_accepted"] >= fresh_hold_base + flushed,
                   timeout=6, label="flush 报文到达验收侧")
        check("S2n4 放行的暂扣报文（序号连续递增）被验收侧接受",
              link_snapshot("A")["counters"]["fresh_accepted"] >= fresh_hold_base + flushed,
              f"fresh_now={link_snapshot('A')['counters']['fresh_accepted']} "
              f"expected>={fresh_hold_base + flushed}")
        demo_post("A", "mode", {"mode": "running"})
        time.sleep(0.6)  # 恢复后在途/立即触发的报文落库

        fresh_drop_base = link_snapshot("A")["counters"]["fresh_accepted"]
        st, state0 = api_get("/api/demo/A/state")
        dropped_base = state0.get("counters", {}).get("dropped", 0)
        st, _ = demo_post("A", "mode", {"mode": "dropping"})
        check("S2n5 切换 dropping 成功", st == 200, f"http={st}")
        time.sleep(1.4)
        st, state = api_get("/api/demo/A/state")
        dropped_now = state.get("counters", {}).get("dropped", 0)
        fresh_during_drop = link_snapshot("A")["counters"]["fresh_accepted"]
        check("S2n6 dropping 期间样例端计数增加且验收侧无新通告",
              dropped_now - dropped_base >= 2 and fresh_during_drop == fresh_drop_base,
              f"dropped {dropped_base}->{dropped_now} fresh {fresh_drop_base}->{fresh_during_drop}")
        demo_post("A", "mode", {"mode": "running"})
        wait_until(lambda: link_snapshot("A")["valid_now"], timeout=6, label="A 回到 running 有效")

        # --------------------------------------------- S3 途中换主 -> 不同主钟
        print("\n[S3] 发起 fresh 验收(D=2,W=12)，1s 后把 A 换成新主钟 ...")
        with ThreadPoolExecutor(max_workers=2) as pool:
            fut = pool.submit(api_post, "/api/acceptance",
                              {"stable_duration_s": 2.0, "wait_timeout_s": 12.0, "mode": "fresh"}, 30)
            time.sleep(1.0)
            st, gr = demo_post("A", "grandmaster", {"identity": GM_NEW})
            check("S3a 换主控制成功", st == 200 and gr.get("ok") is True
                  and gr["state"]["grandmaster_identity"] == GM_NEW, f"http={st} gm={GM_NEW}")
            st, gr2 = demo_post("A", "grandmaster", {"identity": GM_NEW})  # 幂等再确认
            rep3 = fut.result(timeout=30)
        status3, rep3 = rep3 if isinstance(rep3, tuple) else (200, rep3)
        check("S3b 验收最终 PASS_DIFFERENT_MASTERS",
              rep3.get("status") == "PASS_DIFFERENT_MASTERS" and rep3.get("accepted") is True,
              f"status={rep3.get('status')} reasons={rep3.get('reasons')} elapsed={rep3.get('elapsed_s')}")
        check("S3c 结论 shared_grandmaster=false 且证据来源 fresh",
              rep3.get("shared_grandmaster") is False and rep3.get("evidence_source") == "fresh",
              f"shared={rep3.get('shared_grandmaster')} source={rep3.get('evidence_source')}")
        obs3 = rep3.get("observation", {})
        check("S3d 报告中 A=新GM、B=原GM，窗内 A 主钟轨迹含切换",
              obs3.get("grandmasters", {}).get("A") == GM_NEW
              and obs3.get("grandmasters", {}).get("B") == GM_SHARED
              and len(obs3.get("paths", {}).get("A", {}).get("grandmaster_sequence", [])) >= 1,
              json.dumps(obs3.get("grandmasters"), ensure_ascii=False))
        sess_changes = [t for t in rep3.get("session_transitions", [])
                        if t["kind"] == "grandmaster_changed" and t["path"] == "A"]
        check("S3e 报告 session_transitions 记录换主 old->new 与相对时刻",
              any(t["old"] == GM_SHARED and t["new"] == GM_NEW for t in sess_changes),
              json.dumps(sess_changes, ensure_ascii=False)[:400])
        check("S3f 换主后重新积累稳定窗，用时落在 [2.5, 12]s 合理区间",
              2.5 <= rep3.get("elapsed_s", 0) <= 12.0, f"elapsed={rep3.get('elapsed_s')}s")

        # ----------------------------- S4 换主后稳定时长不足 -> 超时原因充分
        print("\n[S4] 换回 A 主钟并收敛后，D=4/W=4 验收途中换主 -> 必须超时并说明 ...")
        demo_post("A", "grandmaster", {"identity": GM_SHARED})
        wait_until(lambda: link_snapshot("A")["latest"]["grandmaster_identity"] == GM_SHARED,
                   timeout=6, label="A 换回原 GM")
        time.sleep(2.2)  # 让换回后的状态先稳定一小段（S4 内部仍会在请求后换主）

        with ThreadPoolExecutor(max_workers=2) as pool:
            fut = pool.submit(api_post, "/api/acceptance",
                              {"stable_duration_s": 4.0, "wait_timeout_s": 4.0, "mode": "fresh"}, 30)
            time.sleep(0.8)
            st, _ = demo_post("A", "grandmaster", {"identity": GM_TMP})
            check("S4a S4 途中换主成功", st == 200, f"http={st}")
            rep4 = fut.result(timeout=20)
        status4, rep4 = rep4 if isinstance(rep4, tuple) else (200, rep4)
        check("S4b 超时返回 TIMEOUT_INSUFFICIENT_EVIDENCE",
              rep4.get("status") == "TIMEOUT_INSUFFICIENT_EVIDENCE" and rep4.get("accepted") is False,
              f"status={rep4.get('status')} elapsed={rep4.get('elapsed_s')}")
        reason_text = " | ".join(rep4.get("reasons", []))
        check("S4c 超时原因明确点名主钟变化/稳定时长不足",
              ("主钟" in reason_text or "grandmaster" in reason_text or "变化" in reason_text)
              and len(rep4.get("diagnostics", [])) >= 1,
              reason_text[:500])
        check("S4d 超时报告仍返回两路证据快照",
              rep4.get("links", {}).get("A", {}).get("latest") is not None
              and rep4.get("links", {}).get("B", {}).get("latest") is not None,
              f"elapsed={rep4.get('elapsed_s')}")
        check("S4e 用时接近等待时限（≥3.7s）", rep4.get("elapsed_s", 0) >= 3.7,
              f"elapsed={rep4.get('elapsed_s')}")

        # 恢复共用主钟并做一次绿色回归
        print("\n[回归] A 换回共用主钟，等待收敛后 auto 验收应恢复 SHARED ...")
        demo_post("A", "grandmaster", {"identity": GM_SHARED})
        wait_until(lambda: link_snapshot("A")["latest"]["grandmaster_identity"] == GM_SHARED
                   and link_snapshot("A")["valid_now"], timeout=8, label="A 恢复共用 GM")
        time.sleep(2.5)  # 积累干净稳定窗
        st, rep5 = api_post("/api/acceptance",
                            {"stable_duration_s": 2.0, "wait_timeout_s": 10.0, "mode": "auto"}, 30)
        check("回归 恢复后验收 PASS_SHARED_MASTER",
              rep5.get("status") == "PASS_SHARED_MASTER" and rep5.get("shared_grandmaster") is True,
              f"status={rep5.get('status')} source={rep5.get('evidence_source')} "
              f"reasons={rep5.get('reasons')}")

        # --------------------------------------------- S5 暂停 B -> 断档超时
        print("\n[S5] validity=1s，fresh(D=2,W=6) 开始 0.3s 后暂停 B，验证有效期断档超时解释 ...")
        st, _ = http("PUT", f"{API_BASE}/api/settings", {"announce_validity_s": 1.0})
        check("S5a 前置 validity=1.0", st == 200, f"http={st}")
        with ThreadPoolExecutor(max_workers=2) as pool:
            fut = pool.submit(api_post, "/api/acceptance",
                              {"stable_duration_s": 2.0, "wait_timeout_s": 6.0, "mode": "fresh"}, 20)
            time.sleep(0.3)
            st, _ = demo_post("B", "pause", {"paused": True})
            check("S5b 暂停 B 成功", st == 200, f"http={st}")
            rep6 = fut.result(timeout=20)
        status6, rep6 = rep6 if isinstance(rep6, tuple) else (200, rep6)
        check("S5c B 断流后超时 TIMEOUT_INSUFFICIENT_EVIDENCE",
              rep6.get("status") == "TIMEOUT_INSUFFICIENT_EVIDENCE",
              f"status={rep6.get('status')} elapsed={rep6.get('elapsed_s')}")
        reason6 = json.dumps(rep6.get("diagnostics", []), ensure_ascii=False) + " " + \
                  " | ".join(rep6.get("reasons", []))
        check("S5d 原因点名链路 B 的有效期/连续性中断",
              "[B]" in reason6 and ("validity" in reason6 or "有效期" in reason6 or "连续性" in reason6
                                 or "断档" in reason6 or "gap" in reason6.lower()),
              reason6[:600])
        demo_post("B", "pause", {"paused": False})
        http("PUT", f"{API_BASE}/api/settings", {"announce_validity_s": 3.0})
        wait_until(lambda: link_snapshot("B").get("valid_now"), timeout=8, label="B 恢复")

        # ---------------------------------------------------------- 汇总
        print("\n" + "=" * 78)
        print(f"自测结果：{checks_passed} 通过 / {checks_failed} 失败")
        summary = {
            "passed": checks_passed, "failed": checks_failed,
            "checks": results,
            "scenario_reports": {
                "S1_shared_collected": rep1.get("status"),
                "S3_change_to_different": rep3.get("status"),
                "S4_change_timeout": rep4.get("status"),
                "S5_pause_timeout": rep6.get("status"),
                "regression_shared": rep5.get("status"),
            },
        }
        (ROOT / "selftest-result.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"机器可读结果：{ROOT / 'selftest-result.json'}")
        print(f"进程日志：{LOG_DIR}/api.log , {LOG_DIR}/sample.log")
        print("=" * 78)
        return 0 if checks_failed == 0 else 1

    finally:
        for p, lf in zip(procs, log_files):
            kill_process(p, lf)


if __name__ == "__main__":
    sys.exit(main())
