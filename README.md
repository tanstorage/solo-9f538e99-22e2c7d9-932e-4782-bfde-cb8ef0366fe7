# PTP 双链路冗余验收 API（FastAPI + 真实 UDP PTPv2 Announce）

两条 PTP 授时链路（A/B）可能接到同一台主钟。本项目提供一个 FastAPI 冗余验收服务：
两路经**本地 UDP 实收标准 PTPv2 Announce**，样例端可**暂停发报、暂扣报文、丢弃、更换主钟、
从同一源端口重放旧序号报文**；验收时填写**稳定观察时长 D** 与**等待时限 W**，
只有两路在整个观察窗内**同域（domainNumber）、通告持续有效（TTL 覆盖无缝）、
各自主钟 grandmasterIdentity 未变**，才按 `grandmasterIdentity` 判定是否共用同一台主钟。

- 验收 API 文档（Swagger）：`http://localhost:8000/docs`
- 样例 A 控制文档：`http://localhost:8081/docs`（Compose）
- 样例 B 控制文档：`http://localhost:8082/docs`（容器内控制端口同为 8081）
- 验收 API 还内置样例控制代理 `/api/demo/{A,B}/*`，**只打开 `:8000/docs` 即可完成全部演示**。

---

## 1. 拓扑

```
                        Docker Compose / 本地进程
┌──────────────┐  PTPv2 Announce (64B, type=0x0B, BE)  ┌─────────────────────────────┐
│ sample-a     │ ── UDP  src :32101 ──▶ api :32001/udp │                             │
│ (可控制)      │        目的 api:32001                 │  FastAPI 验收服务 (api)      │
│ GM=...:66:01 │                                       │  ├─ UDPReceiver A 线程       │
└──────────────┘                                       │  │   └─ PathTracker A       │
                                                        │  ├─ UDPReceiver B 线程       │
┌──────────────┐  PTPv2 Announce                       │  │   └─ PathTracker B       │
│ sample-b     │ ── UDP  src :32102 ──▶ api :32002/udp │  ├─ 窗口判定引擎 engine      │
│ (可控制)      │                                       │  └─ /api/acceptance + /docs  │
│ GM=...:66:01 │                                       │                             │
└──────────────┘                                       └──────────────┬──────────────┘
       ▲ 控制面 :8081（/control/A| B/...）                             │ HTTP :8000
       └──────────────  api 代理 /api/demo/{A,B}/* ◀──────────────────┘
```

- 载荷是标准 IEEE 1588-2008 PTPv2 Announce（64 字节定长，多字节字段大端；
  偏移与 linuxptp `msg.h`/`msg.c` 一致：`domainNumber@4`、`sequenceId@30`、
  `grandmasterIdentity@53`）。
- 实验环境用本地单播 UDP 与每路独立端口（32001/32002）区分两条链路；
  端口、周期、域、GM 均可配置。若要接真实 ptp4l/交换机镜像，把对端目标改到本机
  对应 UDP 端口即可（解析器只认 Announce）。

## 2. 目录结构

```
.
├── app/                     # 验收 API
│   ├── ptp.py               # PTPv2 Announce 解析/构造、ClockIdentity、序号新旧判定
│   ├── settings.py          # 环境变量配置 + 运行时有效期
│   ├── store.py             # PathTracker/Hub：源端点序号护栏、证据环、跃迁、TTL 状态
│   ├── receiver.py          # 每路一个 UDP socket + 接收线程
│   ├── engine.py            # 观察窗闸门评估（同域/主钟不变/有效期覆盖）与裁决
│   ├── schemas.py           # 请求模型（D、W、mode、validity…）
│   └── main.py              # FastAPI 路由、验收轮询循环、样例控制代理
├── sample/
│   ├── endpoint.py          # 样例 Announce 发送端（running/paused/holding/dropping + 换主 + 旧报文注入）
│   └── simulator.py         # 样例控制 FastAPI + CLI（--link A|B 或 --both）
├── tests/                   # 22 个 unittest（线格式/序号/tracker 防护/窗口引擎/纪元搜索完备性/样例端延迟旧报）
├── scripts/
│   ├── self_test.py         # 端到端自测：真实拉起进程 + 45 项断言（换主/旧报文晚到/暂扣/暂停…）
│   ├── timing_scenarios.py  # 时序专项：真实 UDP 注入 T1 受理前/T2 轮询间达标/T3 截止后才达标/T4 auto 回退（27 项）
│   ├── demo.sh              # 对着 Compose/本地栈的命令行演示流程
│   └── run_local.sh         # 无 Docker 时一键本地启动（自动选用 .venv）
├── docs/
│   ├── selftest-transcript.txt   # 最近一次 45/0 自测完整输出
│   ├── timing-fix-transcript.txt # 时序专项修复后 27/0 完整输出
│   ├── timing-ab-baseline.txt    # 同一时序脚本对修复前 HEAD 代码的 A/B 记录（15/27）
│   └── demo-verdict-summary.txt  # demo.sh 关键裁决摘录
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── DELIVERY.md              # 交付说明：实现 / 实测 / 待补项
```

## 3. Docker Compose 启动（推荐交付方式）

```bash
docker compose up --build
```

启动后：

| 服务 | 地址 | 说明 |
|---|---|---|
| 验收 API / Swagger | http://localhost:8000/docs | **主演示入口** |
| 样例 A 控制文档 | http://localhost:8081/docs | 链路 A 发送端 |
| 样例 B 控制文档 | http://localhost:8082/docs | 链路 B 发送端（宿主 8082→容器 8081） |
| UDP 实收 | `localhost:32001/udp`、`localhost:32002/udp` | 也可用宿主机工具直接向这两个端口发 Announce |

Compose 中两个样例端初始使用**相同** `grandmasterIdentity=00:11:22:33:44:55:66:01`、
同域 `0`、1s 周期；API 启动后持续采集，因此打开 `/docs` 直接发一次
`POST /api/acceptance`（`mode=auto, stable_duration_s=5, wait_timeout_s=20`）
会用已采集证据秒回 `PASS_SHARED_MASTER`。

停止：`docker compose down`（加 `-v` 不影响，证据只在内存）。

> 本仓库的构建沙箱没有 Docker 守护进程且禁止 unprivileged user namespace，
> 因此未能在沙箱内实际 `docker compose up`；已用 Compose v2.32.4 执行
> `docker compose config` 校验通过，并用目标 Python 3.11 + 锁定依赖在 venv 中
> 按容器相同命令完成了全量实跑自测（见 `DELIVERY.md` 的实测记录）。

## 4. 本地无 Docker 运行

```bash
python3 -m venv .venv            # 若系统缺少 ensurepip，可用 get-pip.py 引导
.venv/bin/pip install -r requirements.txt
bash scripts/run_local.sh        # 自动使用 .venv/bin/python，监听 127.0.0.1:8000 / 样例控制 :8081
```

或手动分别启动两个进程（`scripts/run_local.sh` 就是这两条）：

```bash
# 终端 1：验收 API（两路 UDP 32001/32002）
PTP_A_BIND=127.0.0.1:32001 PTP_B_BIND=127.0.0.1:32002 \
DEMO_CONTROL_A_BASE=http://127.0.0.1:8081 DEMO_CONTROL_B_BASE=http://127.0.0.1:8081 \
.venv/bin/python -m uvicorn app.main:app --host 127.0.0.1 --port 8000

# 终端 2：一个进程托管 A/B 两个样例端（固定 UDP 源端口 32101/32102）
.venv/bin/python -m sample.simulator --both \
  --control-host 127.0.0.1 --control-port 8081 \
  --target-a 127.0.0.1 --target-port-a 32001 \
  --target-b 127.0.0.1 --target-port-b 32002 \
  --source-port-a 32101 --source-port-b 32102 --interval 1.0
```

## 5. 验收接口

`POST /api/acceptance`，请求体：

```json
{
  "stable_duration_s": 5.0,
  "wait_timeout_s": 20.0,
  "mode": "auto",
  "validity_s": 3.0,
  "expected_domain": null,
  "poll_interval_s": 0.2
}
```

| 字段 | 含义 |
|---|---|
| `stable_duration_s`（必填，>0，≤120） | 稳定观察时长 D：要求存在连续 D 秒窗口，窗内全部闸门通过 |
| `wait_timeout_s`（必填，>0，≤300） | 等待时限 W：最多为凑出合格窗口等待多久；fresh 模式要求 W≥D |
| `mode` | `auto`（默认）：先用服务启动以来已采集且延续至今的最近 D 秒窗口即时判定；不满足再以**请求受理时刻 t0** 为纪元起点，按 fresh 规则在 W 内回溯观察；`collected`：只评估历史窗口立即返回；`fresh`：只使用受理后、`deadline=t0+W` 前到达的新序号证据，在 W 内轮询搜索 |
| `validity_s` | 本次验收临时 TTL（秒）；留空用 `ANNOUNCE_VALIDITY_S` 或 `PUT /api/settings` 的运行时值（默认 3s） |
| `expected_domain` | 可选，要求两路共同所在域；不填只要求两路彼此同域 |
| `poll_interval_s` | 等待轮询间隔，默认 0.2s（0.05–2.0）；每轮都在纪元内回溯搜索全部候选窗，达标当轮即可返回，也可能在下一轮命中 |

### 裁决状态

- `PASS_SHARED_MASTER`（`accepted=true, shared_grandmaster=true`）：两路闸门全过、同域、
  窗内主钟均未变，且 `grandmasterIdentity` 相同 → **共用同一台主钟**。
- `PASS_DIFFERENT_MASTERS`（`accepted=true, shared_grandmaster=false`）：证据合格但两个
  `grandmasterIdentity` 不同 → **当前接的是不同主钟**，不构成同一主钟冗余。
- `TIMEOUT_INSUFFICIENT_EVIDENCE`（`accepted=false`）：W 内未凑出合格窗口；
  返回 `reasons`（人读）、`diagnostics`（结构化原因码）、`last_window`（最后窗口逐路评估）、
  `collected_check`（auto 时的历史快检结果）、`session_transitions`（请求期间换主/换域/
  到期/恢复跃迁）、两路完整快照与 `suggestions`。HTTP 状态仍为 200，便于 /docs 与脚本处理。

报告始终包含**两路证据**：每路 `latest`（完整 Announce 字段 + 接收墙钟/单调钟/源 IP:端口/
原始 hex）、`recent_evidence`、`recent_ignored`（被拒报文及原因）、`recent_transitions`、
`counters`、`sources`（按 UDP 源端点维护的序号水位）以及 `elapsed_s`。

辅助接口：`GET /health`、`GET/PUT /api/settings`、`GET /api/links`、
`GET /api/links/{A|B}`、`GET /api/links/{path}/evidence`、`GET /api/acceptance/last`。

### 判定闸门（引擎如何算“整个观察期”）

对窗口 `[w0, w1]`（轮询时 `w1=now, w0=now-D`），每路取 `w0` 之前最新一条通告作为锚点
加窗内全部被接受通告：

1. **G1 有证据**：至少存在被接受的新序号 Announce；
2. **G2 同域稳定**：相关通告 `domainNumber` 去重后只有 1 个值；两路域值相等
   （或等于 `expected_domain`）；
3. **G3 主钟不变**：相关通告 `grandmasterIdentity` 只有 1 个值，并输出 GM 轨迹
   （含切换时刻与序号）；
4. **G4 持续有效**：每条新序号通告的有效期覆盖区间为 `[t_recv, t_recv+V]`，
   区间并集必须无缝覆盖 `[w0,w1]`；相邻新序号间隔 > V 或窗口末端覆盖耗尽都会产生
   `validity_gap / validity_expired_before_window / validity_tail_expired` 断档。

只有 A、B 两路 G1–G4 与跨路同域全部通过，才比较 GM。换主后滑动窗口会自然滚过变更点，
因此只要换主后重新积累满 D 秒不变窗口，验收仍可在 W 内成功（这正是自测 S3 的情形）。

### fresh 纪元与“合格窗口回溯”（2026-12-07 修复）

早期 fresh 轮询只在每个检查时刻评估唯一的尾窗 `[now-D, now]`。若一个完整 D 窗在两次
轮询之间刚好成立、随后两路断流（或又换主），下一轮尾窗可能已因覆盖耗尽/锚点过期而失败，
把“曾经合格”的验收误报成超时；尾窗锚点还可能借用受理前的通告。现规则：

1. **纪元硬边界**：fresh（含 auto 历史快检未通过后的观察）只采用 `t0=请求受理时刻` 之后、
   `deadline=t0+W` 之前被接受的新序号 Announce；受理前证据一律不进评估（不能当锚点）。
   轮询睡眠/调度即使拖过截止，搜索上界也硬钉在 `deadline`，不使用截止后证据，
   因此“截止后才达标”仍判 `TIMEOUT`。
2. **任意一个完整窗即可**：每个轮询轮次（以及截止终检）都在纪元内枚举长度恰为 D 的
   候选窗——候选起点由事件临界时刻导出（事件时刻 `e`、`e-D`、覆盖边界 `e+V`、
   `e+V-D`，加纪元边界 `t0` 与最新尾窗 `upper-D`；截止终检另加 0.1s 密网格兜底），
   候选集对闸门语义完备（`tests/test_window_search.py` 用 40 组随机时间线与密网格
   暴力扫描对拍）。取第一个两路全闸门 + 跨域同域通过的窗口裁决。
3. **窗口可早于回报**：命中的判定窗是历史窗，即使回报构建前已经断流、TTL 过期或
   某路再次换主，结论仍按该窗给出（报告 `judgment_window` 含窗起止墙钟/单调钟、
   相对受理的偏移、候选数与命中序号；`observation` 即该判定窗的逐路评估）。
4. **无合格窗就说缺口**：超时报告新增 `window_search`（纪元规则、候选数、密网格标记、
   最接近候选的阻断码与偏移、`era_evidence` 两路纪元内序号/域/GM 轨迹/最大间隔），
   `last_window` 改为纪元内最接近合格的候选窗（不再是截止后随意时刻的尾窗），
   并在 `reasons` 首条汇总候选检查数与阻断原因。
5. `poll_interval_s` 仍是轮询节奏：每轮都做回溯搜索，达标当轮即可返回；粗轮询下
   “轮询间达标”会在下一轮被历史扫描命中，不再漏判。

专项自测 `scripts/timing_scenarios.py`（真实子进程 + 真实 UDP 注入，27 项断言）固定了
三个点名时序：T1 受理前通告不得计入（旧代码误判 `PASS_SHARED_MASTER`，新代码
`TIMEOUT`）、T2 轮询间达标后断流（旧代码等满 5s 超时，新代码 ~2.0s 回溯 PASS）、
T3 截止后才达标（新旧均 `TIMEOUT` 且 T3 后 collected 快检 PASS 反证链路健康），
另含 T4 auto 历史快检失败后的纪元回退。完整记录见
`docs/timing-fix-transcript.txt`（修复后 27/0）与 `docs/timing-ab-baseline.txt`
（同一脚本对 git HEAD 旧代码：15/27，12 项失败正是上述缺陷）。

## 6. 样例端控制（在 /docs 里直接演示）

通过验收 API 的代理路由（Compose 已配好上游地址）：

```bash
# 暂停 / 恢复周期发报
curl -X POST localhost:8000/api/demo/A/pause -d '{"paused":true}'
# 模式：running 正常发；paused 停发；holding 暂扣入队（不发）；dropping 丢弃
curl -X POST localhost:8000/api/demo/A/mode -d '{"mode":"holding"}'
curl -X POST localhost:8000/api/demo/A/flush          # 放行暂扣队列（按序号顺序 burst）
curl -X POST localhost:8000/api/demo/A/mode -d '{"mode":"running"}'
# 更换主钟（下一条立即生效并触发一条）
curl -X POST localhost:8000/api/demo/A/grandmaster \
  -d '{"identity":"00:11:22:33:44:55:66:09"}'
# 同一源端口注入旧序号（sequence=1）或当前最新序号（=同源重发），可带 delay_s 模拟晚到
curl -X POST localhost:8000/api/demo/A/replay-old -d '{"sequence":1}'
curl -X POST localhost:8000/api/demo/A/replay-old -d '{"sequence":65535,"delay_s":2}'
curl localhost:8000/api/demo/A/state
```

也可以直接访问样例端自己的 `/docs`（8081/8082）或其 `/control/{A|B}/...` 路由。

**序号防护规则**（`app/ptp.py:sequence_is_newer` + `app/store.py`）：按 UDP 源端点
`(src_ip, src_port)` 分别维护已接受最高序号；用 uint16 回绕感知的前向距离判定新旧。
`delta=0` → `duplicate_sequence`（同源重发）；前向距离 ≥32768 → `old_sequence`
（含 seq=1 晚到于 seq=N）。两类报文只进 `ignored_packets` 审计流与计数，
**不覆盖 latest、不追加证据、不刷新 `last_fresh_mono`（有效期）**。只有更新序号才刷新 TTL。

## 7. 一键演示脚本与自测

```bash
bash scripts/demo.sh http://localhost:8000   # 对着 Compose 栈走完整剧情
.venv/bin/python scripts/self_test.py        # 自动拉起 API+样例进程并跑 45 项断言
.venv/bin/python scripts/timing_scenarios.py # 时序修复专项：T1/T2/T3/T4 共 27 项断言
.venv/bin/python -m unittest discover -s tests -v
```

`scripts/self_test.py` 会用临时高端口真实启动两个子进程（真实 UDP socket），
覆盖：/docs 与 OpenAPI、两路实收解析、collected 秒回 SHARED、旧序号/重发拒绝计数、
旧报文风暴下 TTL 到期且 latest 不被覆盖、hold/flush 与 drop、**验收途中换主→
PASS_DIFFERENT 且报告带换主轨迹（实测 3.2s）**、**换主后稳定时长不足→4.00s 准时
TIMEOUT 并点名主钟变化**、暂停一路→6.0s TIMEOUT 并点名 B 的有效期断档、恢复后回归 SHARED。
最近一次运行结果：**45 通过 / 0 失败**，完整输出见 `docs/selftest-transcript.txt`。

`scripts/timing_scenarios.py` 不依赖样例进程，由脚本直接构造标准 Announce 经真实 UDP
按精确时间线注入，专项验证本次修复的四个时序（结果 `timing-fix-result.json`）：

- **T1 受理前通告**：请求前灌 8 条/路后静默，fresh(D=1,W=1) 必须 `TIMEOUT` 且
  `last_window` 两路均 `no_announce_evidence`；修复前同一脚本在旧代码上误判
  `PASS_SHARED_MASTER`（elapsed=1.0s）。
- **T2 轮询间达标后断流**：D=1、V=0.5、`poll_interval_s=1.0`、W=5，6 个周期点/路在
  受理后 0.10–1.35s 发完即停；修复后在第 2 个轮询周期（elapsed≈2.0s）回溯命中
  判定窗 `[受理+0.097, 受理+1.097]` 并返回 `PASS_SHARED_MASTER`，回报时该路在请求
  TTL 下已 `valid_now=false`、回报后计数冻结为 6；旧代码只看尾窗，等满 5.0s 报
  `TIMEOUT`（锚点过期/末端耗尽 2.15s/3.15s）。
- **T3 截止后才达标**：首条通告在受理后 1.2s，D=1 的窗约 2.2s 才完整（W=2）；
  修复后 `TIMEOUT`（elapsed≈2.0s，21 个候选窗全不过，最接近窗末端恰为 deadline），
  随后 `mode=collected` 立即 `PASS_SHARED_MASTER`，证明链路本身健康、超时纯为时限封顶。
- **T4 auto 回退**：陈旧历史使 auto 历史快检失败后，从受理时刻起按同一纪元规则观察，
  约 2.0s 返回 `PASS_SHARED_MASTER`、`evidence_source=fresh`。

修复后记录：**27 通过 / 0 失败**（`docs/timing-fix-transcript.txt`）；同一脚本对
git HEAD 修复前代码的 A/B 记录为 **15 通过 / 12 失败**（`docs/timing-ab-baseline.txt`），
12 项失败全部对应本次修复的语义或新增报告字段。

## 8. 配置项（环境变量）

| 变量 | 默认 | 说明 |
|---|---|---|
| `API_HOST` / `API_PORT` | `0.0.0.0` / `8000` | 验收 API 监听 |
| `PTP_A_BIND` / `PTP_B_BIND` | `0.0.0.0:32001` / `0.0.0.0:32002` | 两路 UDP 实收地址 |
| `ANNOUNCE_VALIDITY_S` | `3.0` | 通告有效期默认 TTL（秒），可运行时改 |
| `EVIDENCE_EVENT_RING` / `EVIDENCE_IGNORED_RING` / `EVIDENCE_TRANSITION_RING` | 500/200/100 | 内存证据环容量 |
| `DEMO_CONTROL_A_BASE` / `DEMO_CONTROL_B_BASE` | 空 | 样例控制面基址，代理路由用；Compose 已注入 |

## 9. 边界与说明

- 证据保存在进程内存（环形缓冲），API 重启后历史证据清空；这正是“服务启动以来已采集”
  的语义。需要长期留存可后续接 SQLite/对象存储（见 DELIVERY 待补项）。
- 本项目解析的是 Announce（0x0B）固定 64 字节主体；Announce 后若带 Path Trace 等 TLV
  会被忽略（不影响 64 字节定长字段解析与验收）。
- 实验室用单播 UDP + 独立端口承载两路；标准 PTP 多播 `224.0.1.129:320` / 端口 320
  可通过改 bind 配置与样例目标接入，但同机两路共用 320 需要 SO_REUSEPORT/多 IP 规划。
