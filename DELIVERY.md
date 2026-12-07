# 交付说明：PTP 双链路冗余验收 API

日期：2026-12-07。分支 `main`，交付内容为工作区新增的完整工程（初始提交
`c35e079` 为空仓库快照，无既有代码）。本文对应任务要求的三部分：**实现、实测、待补项**。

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
