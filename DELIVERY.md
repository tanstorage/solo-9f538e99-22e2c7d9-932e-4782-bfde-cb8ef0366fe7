# 交付说明：PTP 双链路冗余验收 API

日期：2026-12-07。分支 `main`，交付内容为工作区新增的完整工程（初始提交
`c35e079` 为空仓库快照，无既有代码）。本文对应任务要求的三部分：**实现、实测、待补项**。

> **2026-12-07 时序修复轮（见文末“五、fresh 窗口回溯修复轮”）**：针对“两路通告刚稳定
> 够久就断流、验收还没轮到检查即报超时”以及受理前通告混入 fresh 判定、超时边界后证据
> 误用的问题，重写了 fresh/auto 转 fresh 的观察判定：纪元 `[t0, deadline=t0+W]` 硬边界 +
> 全候选窗口回溯搜索 + 判定窗与纪元证据回报；新增 `scripts/timing_scenarios.py`（27 项）
> 与 `tests/test_window_search.py`（6 个，含 40 组随机完备性对拍）。修复后全套：
> 单元 **22/22**、时序专项 **27/27**（修复前同脚本对 HEAD 为 15/27）、端到端自测 **45/0**、
> `demo.sh` rc=0、`demo_timing_fix.sh` 现场复现修复行为、`docker compose config` 通过
> （沙箱无 Docker 守护进程，`up` 不可用，沿用 venv 同命令实跑验证）。

## 一、交付物核对（改动清单）

```
Dockerfile                     同一镜像同时跑 API 与两个样例端（python:3.11-slim + 锁定依赖）
docker-compose.yml             api + sample-a + sample-b 三服务；8000/tcp、32001/32002/udp、8081/8082
.dockerignore requirements.txt README.md DELIVERY.md
app/
  ptp.py                       PTPv2 Announce 线格式解析/构造（大端，64B，偏移对齐 linuxptp）
  settings.py                  环境变量配置 + 运行时 TTL
  store.py                     PathTracker/Hub：按 UDP 源端点的序号水位、证据环、忽略审计、跃迁、TTL
  receiver.py                  每路一个 SOCK_DGRAM + 接收线程（SO_REUSEADDR/rcvbuf，0.2s 超时停线程）
  engine.py                    滑动观察窗 G1–G4 评估、跨路同域、GM 裁决、原因码
  schemas.py                   AcceptanceRequest（D/W/mode/validity/expected_domain/poll）等
  main.py                      13 个路由：/docs、/health、settings、links、evidence、acceptance、last、demo 代理
sample/
  endpoint.py                  样例端：固定源端口周期 Announce；running/paused/holding/dropping；
                               change_grandmaster；replay_old(sequence,delay_s)；flush
  simulator.py                 样例控制 FastAPI（自带 /docs）+ CLI：--link A|B 与 --both
tests/                         test_ptp / test_tracker / test_engine / test_sample_endpoint，共 16 个 unittest
scripts/self_test.py           端到端自测（拉起真实子进程，45 项断言，写 selftest-result.json）
scripts/demo.sh                Compose/本地命令行剧情演示
scripts/run_local.sh           无 Docker 本地一键启动（自动选用 .venv）
docs/selftest-transcript.txt   最近一次自测完整 stdout（45/0）
docs/demo-verdict-summary.txt  demo.sh 关键裁决摘录
```

核对命令与结果：

- `.venv/bin/python -m compileall -q app sample scripts tests` → OK；
- `.venv/bin/python -m unittest discover -s tests` → `Ran 16 tests in 2.161s ... OK`；
- `/tmp/compose-plugin/docker-compose -f docker-compose.yml config --quiet` → `COMPOSE CONFIG OK`
  （Compose v2.32.4 插件，无需 daemon）；
- `git status --short` 仅新增上述工程文件；`.venv/`、`__pycache__/`、`selftest-result.json`
  已被 `.gitignore` 忽略。未执行 git commit（用户未要求提交）。

## 二、实现如何对应需求

| 需求 | 落地位置与方式 |
|---|---|
| FastAPI 冗余验收 API，`/docs` 演示 | `app/main.py`；Swagger 在 `http://host:8000/docs`，路由均有中文摘要与示例 |
| 两路经本地 UDP **实收** PTPv2 Announce | `app/receiver.py` 真实 `recvfrom` 线程；`app/ptp.py` 按 IEEE 1588-2008 布局解析（已对照 linuxptp `msg.h` 结构体偏移与 `msg.c` 的 `ntohs/htons` 大端转换） |
| 样例端可暂停发报 / 暂扣报文 / 更换主钟 | `sample/endpoint.py` 四模式 `running/paused/holding/dropping` + `flush`；`POST /control/{A,B}/pause|mode|flush|grandmaster`，并由 API 的 `/api/demo/{link}/*` 代理，`/docs` 单页可操作 |
| 通告有效期可配置 | `ANNOUNCE_VALIDITY_S` 环境变量（默认 3s）、`PUT /api/settings` 运行时修改（0.2–120s）、验收请求 `validity_s` 单次覆盖 |
| 填稳定观察时长 D 与等待时限 W | `AcceptanceRequest.stable_duration_s / wait_timeout_s`，含边界与 fresh 下 W≥D 校验（违例 422） |
| 仅当整个观察期同域、持续有效、各自主钟未变才按 grandmasterIdentity 判定 | `app/engine.py` 窗口评估 G1–G4 + 跨路域比较；任一不过即 `TIMEOUT_INSUFFICIENT_EVIDENCE`，不输出共用结论；全过才比较 GM，输出 `PASS_SHARED_MASTER` / `PASS_DIFFERENT_MASTERS` |
| 同一源端口重发、旧序号不能覆盖新通告或刷新有效期 | 按 `(src_ip,src_port)` 维护序号水位，uint16 回绕感知；`delta=0`→duplicate、前向距离≥32768→old；两类只入审计流，`latest/last_fresh_mono` 均不动（`store.py:handle_datagram`） |
| 可用已采集且延续至今的证据，也可从本次请求起观察 | `mode=auto`：先评当前最近 D 秒历史窗口，命中即 `evidence_source=collected` 秒回；否则以请求时刻为纪元进入 fresh 轮询；`collected`/`fresh` 显式可选。fresh 窗口要求 `w0≥t0`，不掺入请求前证据 |
| 返回两路证据和用时 | 成功/失败报告均含 `elapsed_s`、`observation`（逐路窗口评估+GM 轨迹+断档）、`links.{A,B}` 快照（latest 全字段+hex、recent_evidence、recent_ignored、transitions、counters、sources） |
| 超时说明证据不足原因 | `reasons`（中文人读）+ `diagnostics`（`grandmaster_changed_in_window`、`domain_changed_in_window`、`cross_domain_mismatch`、`validity_gap/expired_before_window/tail_expired`、`no_announce_evidence` 等）+ 会话跃迁 + `suggestions` |
| Docker Compose 启动 | `docker-compose.yml` 三服务；API 健康检查依赖两路接收线程与 HTTP；样例带 healthcheck；端口/网络/代理地址齐备 |

### 判定时序（实测采用的参数）

自测以 0.5s Announce 周期、D=2s 为主：换主发生在验收开始后约 1.0s，新主钟通告由控制接口
`kick` 立即触发；滑动窗口在换主后重新积累满 D，报告用时 **3.013s**（≈1.0s 变更 + 2.0s 窗口 +
轮询粒度）。负向用例 D=4/W=4 且在 0.8s 换主，最终窗口必含两次 GM，验收在
**4.001s** 准时返回超时并给出 `grandmaster_changed_in_window`。

## 三、实测记录（本沙箱真实执行）

环境：Linux 7.0.0-44-generic x86_64，Python 3.11.2（venv + 锁定版本
fastapi 0.115.6 / uvicorn 0.34.0 / pydantic 2.10.4）；无 Docker 守护进程、
`unshare -Urn` 被拒（无法跑容器/rootless Docker），故采用“venv 实跑同一代码与同一启动命令
+ Compose 配置校验”的验证路径。

### 1. 单元测试

```
$ .venv/bin/python -m unittest discover -s tests
................
----------------------------------------------------------------------
Ran 16 tests in 2.161s
OK
```

覆盖：64 字节布局与大端偏移、字段往返、GM 三种写法、坏包分类（too_short/not_announce/
bad_version）、序号新旧与回绕；Tracker 对真实构造字节流的重发/旧序拒绝、TTL 不被旧报文
刷新、换主/换域跃迁、解析错误计数；引擎的干净共用窗、窗内换主、跨域不一致、暂停断档、
换主后干净窗判 DIFFERENT、无证据；以及样例端真实 UDP 上“延迟 0.4s 的 seq=1 旧报文从同一
源端口晚到并被拒绝”的活体测试（实测到达延迟 0.401s、源端口一致、周期序号继续到 11）。

### 2. 端到端自测（真实子进程 + 真实 UDP）

命令：`.venv/bin/python scripts/self_test.py`（自动拉起 `uvicorn app.main:app`
于 127.0.0.1:18000、UDP 13201/13202，以及 `sample.simulator --both` 于控制口 18081、
固定 UDP 源端口 13101/13102，周期 0.5s）。

最近一次（扩展 hold/drop 后）结果：**45 通过 / 0 失败，harness rc=0**，完整日志见
`docs/selftest-transcript.txt`，机器结果 `selftest-result.json`：

```json
{
  "passed": 45, "failed": 0,
  "scenario_reports": {
    "S1_shared_collected": "PASS_SHARED_MASTER",
    "S3_change_to_different": "PASS_DIFFERENT_MASTERS",
    "S4_change_timeout": "TIMEOUT_INSUFFICIENT_EVIDENCE",
    "S5_pause_timeout": "TIMEOUT_INSUFFICIENT_EVIDENCE",
    "regression_shared": "PASS_SHARED_MASTER"
  }
}
```

题目点名的两个场景实测要点：

- **换主**：S3 中 `POST /api/acceptance {D:2,W:12,mode:fresh}` 发出 1.0s 后经
  `/api/demo/A/grandmaster` 把 A 从 `...66:01` 改为 `...66:09`；
  验收返回 `PASS_DIFFERENT_MASTERS`、`shared_grandmaster=false`、`evidence_source=fresh`、
  `elapsed_s=3.013`；`session_transitions` 含
  `grandmaster_changed A ...66:01 -> ...66:09 @elapsed 1.009s`；窗内 GM 轨迹只剩新值，
  B 始终 `...66:01`。S4 进一步在 D=4/W=4 下于 0.8s 换主，结果
  `TIMEOUT_INSUFFICIENT_EVIDENCE`（elapsed 4.001s），原因首条即
  `[A] 链路 A 观察期内 grandmasterIdentity 发生变化：['...66:01', '...66:07']`，
  且报告仍带两路证据快照。换回原主并积累后，auto 回归 `PASS_SHARED_MASTER`（collected）。
- **旧报文晚到/重发**：S2 先注入 `sequence=1`（旧）与当前最新序号（实测 seq=8，
  形成 1 条 duplicate + 2 条 old 的计数：`old=2 dup=1`），1.4s 后周期新序号已推进到
  seq=11，`latest.sequence_id=11` 未被覆盖；忽略审计出现 `old_sequence/duplicate_sequence`。
  随后把 TTL 调到 1.0s、暂停 A、以 0.25s 间隔灌 6 条 seq=1..3 旧报文：
  验收侧 `valid_now=false`（age=2.594s > TTL）、`latest` 停在暂停时刻 seq=11、
  `old_sequence` 总计 8（本轮新增 ≥6）、跃迁记录出现 `validity_expired`——
  证明旧报文**不能刷新有效期**。恢复后序号推进到 12 并重新有效。另有活体单测
  `test_delayed_old_replay...`：`replay_old(sequence=1, delay_s=0.4)` 从与周期报文
  相同的临时源端口发出，实测晚到 0.401s，被记 `old_sequence` 拒绝，周期序号继续到 11。
- **暂扣/丢弃/暂停**：holding 1.2s 后样例队列 `held=4` 而验收侧 fresh 计数 12→12；
  `flush` 放行 4 条，验收侧 fresh 12→16（恰为 +4，连续序号全部接受）；
  dropping 1.4s 样例 `dropped 0→3` 且验收侧无新增；S5 在 TTL=1s、D=2/W=6 下暂停 B，
  6.0s 准时超时，诊断明确给出 B 的 `validity_expired_before_window`（锚点覆盖早于窗起点
  2.976s）与 `validity_tail_expired`（末端缺口 4.976s）。
- **基础面**：`/docs` HTTP 200 且含 swagger；`/openapi.json` 13 条路由齐全；
  两路首批各实收 8 条、全部解析为 `message_type=11(Announce)/version=2/message_length=64`，
  证据记录源端口 13101/13102 与 GM。

### 3. 交付脚本 demo.sh 实跑（端口 8000 本地栈，等价 Compose 端口映射）

用 `scripts/run_local.sh`（venv 解释器）启动后执行 `bash scripts/demo.sh http://127.0.0.1:8000`，
`demo rc=0`，关键裁决（摘录于 `docs/demo-verdict-summary.txt`）：

```
步骤4 auto D=5/W=20（初始同主，历史证据）:
  "status": "PASS_SHARED_MASTER", "shared_grandmaster": true,
  "evidence_source": "collected", "elapsed_s": 0.0
步骤7 A 换主 ...66:09 后 fresh D=5/W=20:
  "status": "PASS_DIFFERENT_MASTERS", "shared_grandmaster": false,
  "evidence_source": "fresh", "elapsed_s": 5.007
```

`GET /api/demo/A/state` 代理返回样例端真实状态（mode、GM、UDP 源端口 32101、
`replayed=1` 等计数）。

### 4. Compose 配置校验

```
$ docker-compose -f docker-compose.yml config --quiet
COMPOSE CONFIG OK
```

渲染确认：api 发布 `8000/tcp、32001/udp、32002/udp` 且带两个 `service_healthy` 依赖；
sample-a 发布 `8081→8081`、sample-b 发布 `8082→8081`；三个服务共用同一构建镜像。

## 四、待补项 / 已知限制

1. **未在真实 Docker 守护进程中 `docker compose up --build`**：本沙箱无 docker/podman、
   无 root、user namespace 被禁，无法构建镜像/起容器。已做的等价验证：Compose 配置通过
   插件 `config` 校验；应用在 Python 3.11.2 venv 中按容器 `CMD` 同款命令
   （`uvicorn app.main:app`）与相同依赖版本实跑；样例以 `python -m sample.simulator`
   实跑。建议在有 Docker 的环境执行 `docker compose up --build` 后按 README 第 3、7 节
   走一遍 `demo.sh` 与 `self_test.py`（自测默认端口与 Compose 不冲突，也可直接在宿主跑）。
2. **未对接真实 PTP 设备/多播标准端口**：当前两路是“标准 Announce 载荷 + 实验室单播
   UDP 独立端口”。接真实 ptp4l/主钟时，需要让对端把 Announce 单播/镜像到
   `32001/32002`，或扩展 receiver 支持 `224.0.1.129:320` 多播与 `SO_REUSEPORT`
   （同机两路标准 320 端口的规划）；解析器对 Announce 后 TLV（如 Path Trace）目前跳过。
3. **证据仅内存环形缓冲**（重启丢失、无多副本）：若验收需要审计归档/跨重启“延续至今”
   证据，建议加 SQLite/时序存储与报告导出（JSON/PDF）；当前 `GET /api/acceptance/last`
   只保留最近一份报告。
4. **安全/鉴权未做**：控制代理与验收接口目前无认证（定位为内网实验室验收工具）；
   上生产或跨网段前应加 API Token / mTLS 与速率限制，并把样例控制端口仅绑定内网。
5. **时钟与时间戳**：观察窗使用接收端 `time.monotonic()`（间隔/覆盖判定正确，不受墙钟
   跳变影响）；报告墙钟为 UTC ISO。尚未使用报文内 `originTimestamp` 做链路时延/频偏分析，
   也未实现完整 BMC（本任务只验收 Announce 冗余一致性，不需要选主）。
6. **测试覆盖**：已有 16 个单元测试 + 45 项端到端断言，但未做长时间稳定性（数小时）、
   超大突发/丢包率压测与 IPv6；序号回绕逻辑有单元测试但未做 65535 回绕的真机注入演练
   （`replay-old` 可指定 65535 配合当前序号验证）。

---

## 五、fresh 窗口回溯修复轮（2026-12-07，针对“稳定够久即断流却报超时”）

### 5.1 缺陷复现（修复前实测，A/B 证据）

用新写的 `scripts/timing_scenarios.py`（真实拉起 API 子进程 + 本脚本经真实 UDP
按精确时间线注入标准 Announce）对 git HEAD 修复前代码运行同一套三个点名时序，
结果 **15 通过 / 12 失败**（完整记录 `docs/timing-ab-baseline.txt`）：

| 场景 | 修复前行为（实测） | 问题归类 |
|---|---|---|
| T1 受理前通告：请求前灌 8 条/路后静默，`fresh D=1 W=1` | 返回 `PASS_SHARED_MASTER`，elapsed=1.001，`reasons=None` | **受理前证据漏判/误判**：轮询尾窗 `[now-D,now]` 的锚点取到了 `t0` 之前的通告，`era_ready` 只校验 `w0>=t0`，未过滤事件本身 |
| T2 轮询间达标后断流：D=1、V=0.5、`poll=1.0`、W=5，6 点/路在受理后 0.10–1.35s 发完即停 | `TIMEOUT_INSUFFICIENT_EVIDENCE`，elapsed=5.001；末轮原因 `validity_expired_before_window(2.154s)` + `validity_tail_expired(3.154s)` | **fresh 漏判**：旧循环只评轮询时刻的唯一尾窗；合格历史窗 `[受理+0.10, +1.10]` 从未被回看，下一轮尾窗已因断流/TTL 失败 |
| T3 截止后才达标：首条在 +1.2s，D=1 窗约 +2.2s 完整，W=2 | `TIMEOUT`（elapsed=2.0）；其后 `collected` 立即 `PASS_SHARED_MASTER` | 时限方向基本正确，但超时报告的 `last_window` 来自循环后**未封顶**的 `sliding(now)`，且无纪元扫描结论，存在“超时后用更晚时刻窗口解释”的误判面 |

### 5.2 修复内容（改动清单）

- `app/engine.py`
  - `evaluate_path_window` / `evaluate_window` 新增 `since_mono`、`until_mono`
    纪元过滤：fresh 评估只看 `[t0, deadline/upper]` 内被接受的新序号事件，
    受理前通告不能再当锚点，截止后事件不进入任何判定。
  - 新增 `WindowSearchResult` 与 `search_qualifying_window(...)`：在纪元内枚举长度
    恰为 D 的候选窗，候选起点由事件临界时刻完备导出（`e`、`e-D`、`e+V`、
    `e+V-D` 加 `t0`、`upper-D`；截止终检另加 0.1s 密网格兜底），按起点升序返回
    **第一个**两路 G1–G4 + 跨路同域全过的窗口；未命中时给出按
    “阻断原因数→相关证据数→更晚位置”排序的最接近候选 `best_outcome`。
  - 新增 `era_evidence_summary(...)`：纪元内每路接受计数、首/末通告相对受理时刻、
    域/GM 集合、GM 轨迹（含切换偏移与序号）、最大相邻间隔，供超时缺口说明。
  - `WindowOutcome.to_dict()` 增加 `window_start_mono/window_end_mono`；
    窗口墙钟改用新增的 `store.wall_for_mono()`（进程级 monotonic→realtime 锚点），
    修复了原先把单调钟值当 Unix 时间戳导致 `window_start_wall` 显示 1970 年的问题。
- `app/store.py`：新增 `wall_for_mono()`（`iso_wall` 语义不变）。
- `app/main.py`
  - 验收接口重写观察循环：auto/collected 的历史快检保持原语义与秒回；auto 快检未过
    或 `mode=fresh` 后，以 `t0=请求受理时刻`、`deadline=t0+W` 为硬边界，每个轮询轮次
    都用 `upper=min(now,deadline)` 做纪元回溯搜索，命中即按该历史窗返回
    （`poll_interval_s` 仍是检查节奏，达标当轮可返回、也可下一轮命中）；循环结束后
    再以 `upper=deadline` + 密网格做截止终检；任何返回路径都不超过原时限。
  - 成功报告新增顶层 `judgment_window`（窗墙钟/单调钟、相对受理的起止偏移、
    候选数/命中序号、选择规则）；`observation` 即实际判定窗；`conclusion` 对 fresh
    明确“窗可早于回报，断流/换主不推翻结论”。
  - 超时报告新增 `window_search`（纪元规则、候选数、网格标记、最接近候选阻断码与
    偏移、`era_evidence`），`last_window` 改为纪元内最接近候选（不再是循环后未封顶
    尾窗），`reasons` 首条汇总候选检查数与阻断原因，`suggestions` 增加
    “受理后零新序号（受理前历史不计入）”等定向提示。
  - `mode=collected` 路径与既有报告字段保持兼容。
- `app/schemas.py`：更新 `AcceptanceRequest`/`wait_timeout_s`/`poll_interval_s`
  的字段说明（校验规则不变：fresh 仍要求 W≥D，违例 422；auto 下 W<D 走结构化超时
  并保留“时限小于 D”原因）。
- 新增 `tests/test_window_search.py`（6 个用例）：受理前证据排除、轮询间历史窗命中且
  旧尾窗对照失败、deadline 封顶与延后命中、窗后换主不翻案、W<D 无可放置窗、
  40 组随机时间线“候选搜索 ⇔ 0.02s 密网格暴力”存在性对拍。
- 新增 `scripts/timing_scenarios.py`（T1–T4 共 27 项断言，写 `timing-fix-result.json`）
  与 `scripts/demo_timing_fix.sh`（对着已启动栈的现场复现脚本）。
- 文档：`README.md` 第 5/7 节与目录结构更新；`docs/selftest-transcript.txt`、
  `docs/demo-verdict-summary.txt` 按本次实测刷新；新增
  `docs/timing-fix-transcript.txt`、`docs/timing-ab-baseline.txt`、
  `docs/demo-timing-fix-summary.txt`；`.gitignore` 忽略 `timing-fix-result.json`。

### 5.3 实测结果（本沙箱真实执行，Python 3.11.2 + 锁定依赖 venv）

1. 单元测试：`.venv/bin/python -m unittest discover -s tests` →
   **Ran 22 tests … OK**（原 16 个全保留 + 新增 6 个）；`compileall app sample scripts tests` OK。
2. 时序专项（真实子进程 + 真实 UDP）：
   - 修复后：`.venv/bin/python scripts/timing_scenarios.py` → **27 通过 / 0 失败，rc=0**
     （`docs/timing-fix-transcript.txt`、`timing-fix-result.json`）。
   - 修复前 A/B：同一脚本以 `TIMING_SCENARIO_ROOT=/tmp/ptp-old-baseline`
     （`git archive HEAD` 解出的修复前代码）运行 → **15 通过 / 12 失败，rc=1**
     （`docs/timing-ab-baseline.txt`），失败项与 5.1 表一一对应。
   - 关键实测数值（修复后）：T1 `TIMEOUT` elapsed=1.001、两路 `no_announce_evidence`、
     窗口墙钟为真实 2026 时间；T2 `PASS_SHARED_MASTER` elapsed=2.001，判定窗
     `[受理+0.097s, +1.097s]`（D=1），回报时 A 在请求 TTL=0.5s 下 `valid_now=False`、
     回报后计数冻结 6/路；T3 `TIMEOUT` elapsed=2.001、21 个候选全不过、最接近窗末端
     恰为 deadline(+2.0s)，随后 collected `PASS_SHARED_MASTER` elapsed=0.0；
     T4 auto 回退 `PASS_SHARED_MASTER` source=fresh elapsed=2.002，判定窗
     `[+0.096, +1.096]`。
3. 端到端回归：`.venv/bin/python scripts/self_test.py`（自动拉起 API:18000 +
   sample --both:18081、UDP 13201/13202，0.5s 周期）→ **45 通过 / 0 失败，rc=0**
   （`docs/selftest-transcript.txt`、`selftest-result.json`）。关键场景不变：
   S1 collected SHARED；S3 途中换主 → `PASS_DIFFERENT_MASTERS` elapsed=3.213
   （区间 [2.5,12] 内）；S4 D=4/W=4 途中换主 → `TIMEOUT` elapsed=4.001 且点名
   `grandmaster_changed_in_window`（GM …66:01→…66:07）；S5 暂停 B → `TIMEOUT`
   elapsed=6.015 且点名 B 的 `validity_expired_before_window/validity_tail_expired`；
   恢复后 auto 回归 `PASS_SHARED_MASTER`(collected)。
4. `/docs` 演示栈（Docker 不可用时的等价实跑）：用 `.venv/bin/python` 按容器 `CMD`
   同款命令起 `uvicorn app.main:app`（:8000，UDP 32001/32002）与
   `python -m sample.simulator --both`（控制 :8081、源端口 32101/32102、1.0s 周期），
   与 `docker-compose.yml` 的服务/端口/环境变量一一对应：
   - `GET /docs` HTTP 200 且含 Swagger；`/openapi.json` 13 条路由含 `/api/acceptance`
     与 demo 代理；`/health` 两路接收线程存活且实收计数增长；代理 `/api/demo/A/state`
     返回样例端真实状态。
   - `bash scripts/demo.sh http://127.0.0.1:8000` → **rc=0**：步骤4 auto D=5 历史快检
     `PASS_SHARED_MASTER` elapsed=0.0（判定窗相对受理 [-5,0]s）；步骤7 A 换 …66:09 后
     fresh D=5/W=20 → `PASS_DIFFERENT_MASTERS` elapsed=6.012，判定窗
     `[受理+0.971, +5.971]`、`candidates_evaluated=5`（换主触发通告在请求前，按新规则
     不作锚点，故用时比旧实现 5.007s 多约 1s，符合“只凭受理后新序号”）；摘录见
     `docs/demo-verdict-summary.txt`。
   - `bash scripts/demo_timing_fix.sh http://127.0.0.1:8000` → 现场复现 T2 类剧情：
     `poll=2.0 D=2 W=12 V=2`，受理后 3.6s 暂停 A/B，4.001s 时返回
     `PASS_SHARED_MASTER`，判定窗 `[+0.48, +2.48]` 早于断流/回报，
     `candidates_evaluated=4`；输出存 `docs/demo-timing-fix-summary.txt`；脚本结尾
     自动恢复两路。
5. Compose 配置：`/tmp/docker-compose`（Compose v2.32.4 独立二进制，与上次交付同版）
   `-f docker-compose.yml config --quiet` → **COMPOSE CONFIG OK**；
   `docker compose up --no-build` 实测失败：
   `Cannot connect to the Docker daemon at unix:///var/run/docker.sock`——
   本沙箱无 docker/podman、无 `/var/run/docker.sock`、无 sudo、`unshare -Urn`
   被拒（无法 rootless Docker），故未能真实构建/起容器；已用“同 Python 3.11.2、
   同锁定依赖、同启动命令、同端口与环境变量”的 venv 实跑完成全部验证。建议在有
   Docker 的环境执行 `docker compose up --build` 后打开 `http://localhost:8000/docs`，
   按 README 第 3、7 节与 `scripts/demo_timing_fix.sh` 走查。

### 5.4 待补事项（本轮更新）

1. 仍未在真实 Docker 守护进程中 `docker compose up --build`（沙箱限制同上）；
   Compose 配置已校验、应用与样例已按容器同款命令实跑。
2. 候选搜索目前为每轮同步枚举（候选数随纪元事件数增长，事件环上限 500/路、
   W≤300s）；常规周期报文下每轮毫秒级。若未来接入高突发/长 W 多并发验收，可把
   搜索移到线程或做增量候选缓存，并对 `search_qualifying_window` 加耗时指标。
3. 时序专项脚本当前直接注入 UDP（不经过样例控制面），与 `self_test.py` 的样例进程
   路径互补；尚未把 T1–T4 合并进 `self_test.py` 的 45 项主断言（两套脚本均可独立
   运行，CI 可依次执行 `unittest`、`self_test.py`、`timing_scenarios.py`）。
4. 既有待补项不变：真实 PTP 设备/多播 320 端口接入、证据持久化与报告归档、
   鉴权/速率限制、报文 originTimestamp 分析与长稳/压测/IPv6/65535 回绕真机演练。
