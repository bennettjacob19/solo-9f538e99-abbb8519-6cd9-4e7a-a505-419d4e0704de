# 交付报告：PTPv2 双步透明时钟演练台（两路驻留时间核对）

- 日期：2026-12-02
- 工作目录：`/workspace`（git 分支 `main`，初始提交 `8510c33` 为空树提交，本次全部为新增文件，未改动任何既有文件）
- 结论：**功能已做成并全部实测通过**——16 个自动化测试通过；端到端场景核验 **35/35 断言通过（连续 3 轮）**；Compose 编排通过 `docker compose config` 校验。本沙箱无 Docker daemon，容器实际启动需在目标环境执行（见第 5 节"环境限制与待补项"）。

---

## 1. 任务要求与兑现情况

| 要求 | 兑现 |
| --- | --- |
| 用 FastAPI 做 PTPv2 双步透明时钟演练 | `app/api.py`（FastAPI + lifespan）、`app/engine.py`（TC 引擎）、`app/ptp.py`（PTPv2 线格式） |
| 经本地 UDP 收发 Sync 和 Follow_Up | 入站 `0.0.0.0:3190/udp`；每路出口真实 UDP `sendto` 到下游观测口 `3301/3302`；注入器与独立客户端均走真实 UDP 栈（含跨进程 `scripts/ptp_drill.py`） |
| 按时钟域、源端口标识、序号配对 | `PairKey(domainNumber, ClockIdentity 8B, sourcePortNumber, sequenceId)`，见 `app/ptp.py` |
| Follow_Up 可以先到 | Follow 先到时缓存原始帧、状态 `awaiting-sync`，Sync 到达即配对，记录 `order=follow-first`；已实测 |
| 配对超时就记录缺失 | 每对一个看门狗（默认 2s，可调 0.1–60s）；超时写 `status=timeout`、`missing=follow/sync`、事件流与 `data/events.jsonl`；已实测两个方向 |
| 每个出口先发 Sync 再发 Follow_Up | 每路独立 FIFO `asyncio.Queue` + 单 worker，Sync 入队先于 Follow；下游实收顺序断言为 `[Sync, Follow_Up]` |
| Sync 从入站到本口发出的时长加到 Follow_Up 原修正值 | 入站回调打 `perf_counter_ns`，Sync `sendto` 前再打戳，`residence=t_out-t_in`；Follow 发送前 `correctionRaw += residence_ns*65536`（IEEE 1588 64 位定点、低 16 位小数 ns），并改写报文偏移 8；下游实测修正值与核算一致 |
| 从 /docs 调换入包顺序 | `POST /api/drill/reorder`（先发 Follow_Up 后发 Sync）；另有通用 `/api/drill/burst` 的 `order` 参数、`/api/drill/send-hex` |
| 暂缓一路出口 | `POST /api/paths/path-a|path-b/hold`、`/resume`、`/control`；每路独立闸门，hold 只阻塞本路 worker |
| 查看两路实收报文和修正值 | `GET /api/paths/{path}/captured`（实际收包解析，含 HEX/时间戳/correction）、`GET /api/residence`（配对×路径扁表）、`GET /api/pairs`、`GET /api/pair`、中文仪表盘 `/` |
| 一路暂缓时另一路照常转发 | S3 实测：B 暂缓期间 A 收齐 Sync+Follow、驻留 0.36ms；B 零实收且记录显示 Sync 未出口；恢复后 B 补出 |
| 用 Docker Compose 启动 | `Dockerfile`（python:3.11-slim）+ `docker-compose.yml`（`ptp-tc` 主服务，`drill`/`test` 两个 profile）；`docker-compose config` 校验通过 |
| 交付前核对改动、试跑单口延迟/乱序/配对超时、写明功能/实测/待补 | 见第 3、4、6 节；核验脚本 `scripts/run_scenarios.py` 可复跑，报告在 `data/verify-report-*.json` |

## 2. 做成的功能清单

1. **PTPv2 最小线协议栈**：构造/解析 44 字节 Sync（type `0x0`，control `0x00`）与 Follow_Up（type `0x8`，control `0x03`），含 34 字节头（domain、flags twoStep、correctionField 有符号定点、sourcePortIdentity、sequenceId）与 48 位秒+32 位纳秒时间戳；correction 定点编解码与帧内修正改写；非法帧计数并记事件。
2. **双路透明时钟转发引擎**：两路（`path-a`/`path-b`，标签可经环境变量改）各自拥有 UDP 出口、FIFO 队列、worker、暂缓闸门、人为延迟、计数与最近驻留；单路异常隔离。
3. **配对与超时状态机**：`pending → awaiting-follow/awaiting-sync → paired`，或 `→ timeout(missing=…)`；支持乱序（Follow 先到）缓存；超时策略 `drop`（默认，孤儿 Follow 丢弃并标注）或 `forward-raw`（原样转发）。
4. **驻留核算与修正注入**：按路测量 Sync 入站→发出驻留（单调钟 ns），把该路驻留精确加到 Follow_Up 原 correction；API 同时给出原修正、补入 ns、新修正、下游实收 correction 三方对账。
5. **内置双下游观测口**：引擎在同进程绑定 `0.0.0.0:3301/3302` 两个真实 UDP sink，出口报文经 UDP 回环到达后解析留档（环形缓存每路 1000 帧），因此"两路实收报文"是真实 socket 收包而非发送侧自记。
6. **FastAPI 控制/观测面（19 个路径，全部在 /docs 可见可试）**：
   - 系统：`GET /healthz`、`GET /api/stats`、`GET /api/events`、`POST /api/reset`
   - 配置：`GET/PUT /api/config`（配对超时、超时动作）
   - 路径：`GET /api/paths`、`POST /api/paths/{id}/hold|resume|delay|control`、`GET /api/paths/{id}/captured`
   - 配对/驻留：`GET /api/pairs`、`GET /api/pair`、`GET /api/residence`
   - 注入：`POST /api/drill/burst|reorder|sync-only|follow-only|send-hex`（均经本地 UDP 打入入站口）
7. **零依赖中文仪表盘** `/`：场景按钮（正常/乱序/仅 Sync/仅 Follow）、两路卡片（暂缓/恢复/单口延迟）、驻留对账表、两路实收表、事件流、1–5s 自动刷新。
8. **可复跑的演练与核验工具**：
   - `scripts/ptp_drill.py`：纯标准库独立 UDP GM 客户端（支持顺序/单帧/多对/序号/原修正）；
   - `scripts/collector.py`：独立下游采集器（可在容器外或另一主机抓 3301/3302）；
   - `scripts/run_scenarios.py`：35 项断言的端到端核验，输出人类可读表 + JSON 报告，失败退出码 1；
   - `tests/`：16 个 unittest（编解码 8 + 引擎真实 UDP 环回 8），可在容器 `test` profile 或本地直接跑。
9. **容器化与审计**：Dockerfile 健康检查；Compose 映射 8000/tcp 与 3190、3301、3302/udp，挂载 `./data`；关键生命周期事件追加 `data/events.jsonl`（实测 163+ 行）。

## 3. 交付前核对：改动与质量检查

- `git status`：初始提交 `8510c33` 不含任何跟踪文件（空树），工作区原有内容只有 `.git`；本次新增：
  - 应用：`app/`（`__init__.py`、`__main__.py`、`config.py`、`ptp.py`、`store.py`、`engine.py`、`api.py`、`static/index.html`，约 2300 行含页面）
  - 脚本：`scripts/ptp_drill.py`、`scripts/collector.py`、`scripts/run_scenarios.py`
  - 测试：`tests/test_ptp_codec.py`、`tests/test_engine.py`
  - 部署：`Dockerfile`、`docker-compose.yml`、`requirements.txt`、`.dockerignore`、`.gitignore`
  - 文档：`README.md`、本文件 `DELIVERY.md`
  - 运行产物（gitignore：`data/*.json`、`data/*.jsonl`、`*.log`、`__pycache__/`）：`data/verify-report*.json`、`data/events.jsonl`
- 静态/导入检查：`python -m compileall app scripts tests` 通过；`import app.api` 通过（FastAPI 0.165 / Pydantic 2.14，与 `requirements.txt` 的 `fastapi>=0.115,<1.0` 兼容）。
- 自动化测试：`python -m unittest discover -s tests` → **Ran 16 tests … OK**（开发中连跑多轮，最终代码上再跑仍 16/16）。
- 编排校验：用 Docker Compose v2.29.7 独立二进制执行 `docker-compose config --quiet` → **COMPOSE_CONFIG_VALID**；YAML 解析三个服务（`ptp-tc`、`drill[profile drill]`、`test[profile test]`）正常。
- HTTP 冒烟：`GET /docs` 200（Swagger）、`GET /` 200（仪表盘 18.9KB）、`GET /openapi.json` 200 且列出 19 个路径；服务日志无异常回调。

## 4. 实测结果

### 4.1 单元/引擎测试（真实 asyncio UDP 环回，端口内核分配）

```
python -m unittest discover -s tests
Ran 16 tests in 2.3s
OK
```

覆盖：44B 帧布局/字段偏移、时间戳往返、correction 定点（含负值）、驻留累加改帧、配对键相等性、垃圾帧拒绝；引擎侧：sync-first 修正链精确相等、follow-first 乱序配对与出口顺序、仅 Sync 超时缺 Follow、仅 Follow 超时丢孤儿、hold B 时 A 照常且 B 驻留含暂缓时长（断言 ≥250ms）、A 路 80ms 延迟被驻留捕获且两路差值 >50ms、测试侧独立 socket 外部 UDP 入站、reset 清空后可继续服务。

### 4.2 端到端场景核验（对运行中的 uvicorn + 真实 UDP）

命令：`python scripts/run_scenarios.py --base-url http://127.0.0.1:8000 --udp-host 127.0.0.1 --udp-port 3190`
结果：**35/35 断言通过，退出码 0**；同一脚本连续跑 3 轮（含 lifespan 重构后的最终代码轮）全部 35/35。下表为**最终代码轮**实测（报告：`data/verify-report-final.json`）：

| 场景 | 序号 | 实测关键数据 | 核对结论 |
| --- | --- | --- | --- |
| S1 单口延迟（A 设 120ms，原修正 2500ns） | 2101 | **A 驻留 120.543588 ms** → 新修正 **120,546,088 ns**（=2500+120,543,588），下游实收 Follow correction=120,546,088 ns；**B 驻留 0.165178 ms** → 新修正 167,678 ns，下游一致 | A 精确覆盖人为延迟；B 基线亚毫秒；修正链三方一致 |
| S2 乱序（`/api/drill/reorder`，Follow 先到 gap 60ms） | 2202 | 配对 `order=follow-first`，事件含 `follow-buffered`；两路出口实收顺序均为 `[Sync, Follow_Up]`；A 补驻留 753,880 ns（0.754ms）、B 1,061,257 ns（1.061ms），与下游实收一致 | 乱序可配对、顺序不乱、修正照补 |
| S3 暂缓一路（hold B 约 0.83s） | 2303 | 暂缓期间 A 收齐两帧、驻留 0.359479ms；**B 零实收**且记录 `sync_egress_wall=null`；恢复后 B 按序补出，**B 驻留 834.005011 ms** → 修正 834,005,011 ns；A 修正 359,479 ns 不受影响 | 一路暂缓另一路照常；暂缓时长如实计入 B 驻留 |
| S4 配对超时（超时设 0.6s） | 2404/2405 | 仅 Sync → `timeout/missing=follow`，两路各实收 1 帧 Sync、无 Follow；仅 Follow → `timeout/missing=sync`，两路零实收、`follow_forwarded=false`，备注"缓存丢弃" | 缺失均记录；Sync 始终先转发；孤儿 Follow 默认不误导修正 |
| S5 外部 UDP 客户端（`scripts/ptp_drill.py` 子进程 → :3190） | 2506 | 客户端退出码 0；配对成功；两路均收到转发；A 驻留 259,744 ns（0.260ms）、B 385,111 ns（0.385ms），修正链一致 | 非 API 注入的真实外部 UDP 路径打通 |

三轮 S1 的 A 驻留分别为 120.803 / 120.442 / 120.544 ms（设定 120ms），S3 的 B 驻留为 834.152 / 834.498 / 834.005 ms（暂缓窗口约 0.83s），重复性良好；基线转发驻留（无人工控制）在 0.16–1.2ms 量级，来自 asyncio 调度与 UDP 回环。

## 5. Docker Compose 启动方式（在有 Docker 的环境执行）

```bash
cd /workspace
docker compose up --build          # 然后浏览器开 http://localhost:8000/docs 或 /
docker compose --profile drill run --rm drill   # 容器内复跑 35 项核验
docker compose --profile test run --rm test     # 容器内跑 16 个单测
```

本沙箱环境**没有 docker/podman 可执行文件、没有 root/sudo、也没有 `/var/run/docker.sock`**，因此无法在此实际构建/启动容器。作为替代验证：

- `docker-compose.yml` 已用 Docker Compose v2.29.7 `config` 校验通过；
- 服务用与 Dockerfile `CMD` 相同的入口（`uvicorn app.api:app --host 0.0.0.0 --port 8000`，镜像内另设 `PYTHONPATH=/app`）在 Python 3.11 虚拟环境 + fastapi 0.165/uvicorn 0.55 实跑，全部场景通过；
- 引擎只依赖 Python 标准库 asyncio/socket 与 `app.ptp`，`requirements.txt` 仅 fastapi/uvicorn（均有 linux wheel），`python:3.11-slim` 基础镜像与本地运行时同版本。

## 6. 待补项 / 已知限制

1. **容器内实跑待目标环境复验**：本沙箱无 Docker daemon；请在交付环境执行上面的 Compose 命令，并可用 `drill`/`test` profile 一键留证。
2. **协议范围是演练最小集**：只实现 Sync/Follow_Up（44B）与本场景需要的字段；未实现 Announce、Delay_Req/Delay_Resp、Pdelay 系列、TLV、单播/IPv6、VLAN，也未使用 PTP 标准 UDP 319（事件）/320（通用）分离端口（演练统一 3190，可经 `INGRESS_PORT` 改）。
3. **时间戳为软件单调钟**：驻留用 `time.perf_counter_ns()` 在 UDP 回调/`sendto` 前后测量，反映应用转发与队列延迟（实测亚毫秒~毫秒级抖动），不是网卡硬件时间戳；与真实软件交换机/硬件 TC 的逐端口驻留分布会有差异。
4. **默认观测拓扑为同进程回环**：两个下游 sink 与 TC 同容器（`127.0.0.1:3301/3302`），保证自洽演练与"实收"可核对；对接真实交换机或独立采集点时，用 `PATH_A_TARGET_HOST/PORT`、`PATH_B_TARGET_HOST/PORT` 指向对端，外部用 `scripts/collector.py`、tcpdump 或 Wireshark 交叉验证（注意 Compose 已发布 3301/3302 UDP）。
5. **运行态为内存存储**：配对/实收/事件是环形缓存，服务重启清空；持久化只有 `data/events.jsonl` 追加审计。API 无鉴权且默认绑 `0.0.0.0`，仅限隔离演练网络；如需长期运行可加认证与 SQLite/时序库。
6. **hold/delay 是应用层模拟**：队列闸门与 `asyncio.sleep` 用于确定性复现"暂缓一路/单口延迟"并让驻留测量如实反映，不等同真实交换机 QoS/端口阻塞；核验阈值（如延迟 ≥100ms、暂缓驻留 ≥700ms）按本机余量设定，慢 CI 上可放宽 `scripts/run_scenarios.py` 内常量。
7. **可继续增强**：GitHub Actions 跑 unittest + 起服务跑 `run_scenarios.py`；Prometheus 指标（配对超时数、各路驻留直方图）；与 linuxptp/ptp4l 或真实 GM 的互通测试；把仪表盘的手动操作沉淀为一键场景剧本（API 已全部具备）。

## 7. 复现实验的最短路径

```bash
# 终端 A: 启动服务(有 Docker 用 docker compose up --build; 否则本地)
pip install -r requirements.txt
python -m uvicorn app.api:app --host 0.0.0.0 --port 8000

# 浏览器: http://localhost:8000/docs
#   1) POST /api/drill/reorder            -> 看 /api/residence 中 order=follow-first
#   2) POST /api/paths/path-b/hold        -> POST /api/drill/burst 正常一对
#      GET /api/paths/path-b/captured     -> 空; GET /api/paths/path-a/captured -> 两帧
#   3) POST /api/paths/path-b/resume      -> B 路补出, 驻留含暂缓时长
#   4) PUT /api/config {"pair_timeout_s":0.6} -> POST /api/drill/sync-only
#      GET /api/pairs?status=timeout      -> missing=follow
# 终端 B(可选, 自动断言):
python scripts/run_scenarios.py
```
