# PTPv2 透明时钟演练台（单步/双步双出口 · 两路驻留时间核对）

更换机房软件交换机后，用本演练台核对**两路 PTP 转发各自补了多少驻留时间（residence time）**，
并给**只认单步 Sync 的下游接收器**留一个出口。FastAPI 提供控制/观测 API 与中文仪表盘，
引擎在本地经真实 UDP 收发 PTPv2 双步报文（`Sync` + `Follow_Up`），模拟一台双出口透明时钟（TC）：

- **A 口 = 单步出口（one-step）**：在配对期限内收齐 `Sync` + `Follow_Up` 后**只发一帧 Sync**
  - 清除 flagField 的双步标志（twoStepFlag），保留域、源端口标识（ClockIdentity+portNumber）、序号等其余字段
  - originTimestamp（发起时间）取自 `Follow_Up.preciseOriginTimestamp`
  - correctionField 按 2^-16 ns 定点格式，**合计两帧原修正值，再加 Sync 从入站到本口实发的驻留时间**
  - 同一时钟域、同一源端口标识的单步 Sync，**发起时间按实发顺序不得倒退**；后到而先配齐的报文对可以先发
  - 配对到期仍缺帧、或发起时间已落后 → **跳过这对报文并记明原因**（事件 `one-step-skip`）
- **B 口 = 双步出口（two-step）**：沿用原双步 TC 行为，先 `Sync` 后 `Follow_Up`，驻留补进 Follow_Up
- 配对键：**时钟域 domainNumber + 源端口标识 sourcePortIdentity（ClockIdentity+portNumber）+ sequenceId**
- `Follow_Up` 允许先到：先缓存，`Sync` 到达后配对；超过配对超时仍缺一半则记录 `timeout/missing`
- 单步口等齐配对期间，双步口照常转发，两路各自独立 FIFO 互不阻塞
- 可从 `/docs` 一键调换入包顺序、暂缓/恢复任一路出口、设置单口延迟；实时查看两路实收报文与修正值

## 快速开始（Docker Compose）

```bash
docker compose up --build          # 启动服务, 首次构建约 1~2 分钟
```

启动后：

| 入口 | 地址 | 说明 |
| --- | --- | --- |
| 仪表盘 | http://localhost:8000/ | 中文操作面 + 两路实收/驻留表，1~2s 自动刷新 |
| Swagger /docs | http://localhost:8000/docs | 全部 API 可在线试调 |
| OpenAPI | http://localhost:8000/openapi.json | 19 个路径 |
| 健康检查 | http://localhost:8000/healthz | |

UDP 端口（已映射到宿主机）：

- `3190/udp`：PTP 入站口（外部 GM / `scripts/ptp_drill.py` 可直接发报文）
- `3301/udp`：**A 路单步口**，下游观测口只实收一帧单步 Sync（也可用 `scripts/collector.py` 外部采集）
- `3302/udp`：**B 路双步口**，下游观测口实收 Sync + Follow_Up

出口模式由环境变量切换（`PATH_A_MODE` / `PATH_B_MODE`，取值 `one-step` / `two-step`），
默认 A=单步、B=双步；引擎内置 sink 与外部目标可用 `SINK_*_PORT`、`PATH_*_TARGET_*` 分别指定。

可选 profile：

```bash
# 容器内自动跑完整场景核验(单口延迟/乱序/暂缓/超时/外部UDP/单步语义), 结果写入 ./data/verify-report.json
docker compose --profile drill run --rm drill

# 容器内跑 28 个编解码+引擎单元测试
docker compose --profile test run --rm test
```

停止：`docker compose down`；审计日志在宿主机 `./data/events.jsonl`。

## 不用 Docker 的本地运行

需要 Python 3.11+（仅运行服务需要 fastapi + uvicorn；测试与演练客户端只用标准库 + `app.ptp`）：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python -m uvicorn app.api:app --host 0.0.0.0 --port 8000
# 或: python -m app
```

另开终端跑核验（会自动起场景并断言 46 项）：

```bash
python scripts/run_scenarios.py --base-url http://127.0.0.1:8000 \
    --udp-host 127.0.0.1 --udp-port 3190 \
    --report data/verify-report.json
```

也可以用独立 UDP 客户端手工打报文：

```bash
python scripts/ptp_drill.py --order follow-first --gap-ms 80 --seq 3001   # 调换顺序
python scripts/ptp_drill.py --mode sync-only --seq 3002                   # 配对超时(缺 Follow)
python scripts/collector.py --port 3301 --name A路                         # 外部采集某一路
```

## /docs 操作路径（对应演练动作）

1. **正常基线**：`POST /api/drill/burst`，body `{"order":"sync-first","gap_ms":30,"sync_correction_ns":100,"correction_ns":2500}`
   —— A 口实收 1 帧单步 Sync（修正 = 100+2500+A 口驻留），B 口实收 Sync+Follow_Up
2. **调换入包顺序**：`POST /api/drill/reorder`（先发 Follow_Up 再发 Sync；后配齐的报文对可在单步口先发）
3. **暂缓一路出口**：`POST /api/paths/path-b/hold`（恢复用 `/api/paths/path-b/resume`）；
   暂停期间 B 路报文在队列积压、零实收，A 路照常；恢复后 B 按序补出，驻留含暂缓时长
4. **单口延迟**：`POST /api/paths/path-a/delay`，`{"delay_ms":120}` —— 延迟计入该路驻留（含单步口）
5. **配对超时**：`PUT /api/config` `{"pair_timeout_s":0.6}` 后调 `/api/drill/sync-only` 或 `/api/drill/follow-only`
   —— 单步口跳过该对（`skip_reason=timeout-missing`、零实收），双步口对 Sync-only 仍先发 Sync
6. **发起时间倒退**：连续两对用递减的 `origin_seconds` 调 `/api/drill/burst`
   —— 单步口跳过第二对（`skip_reason=origin-regression`），双步口不受影响
7. **查看结果**：
   - `GET /api/residence`：每个配对 × 每路一行（模式、驻留 ms、原修正、补入 ns、新修正、单步是否发出/跳过原因）
   - `GET /api/pairs` / `GET /api/pair?sequence_id=...`：配对状态、顺序、missing、各路核算
   - `GET /api/paths/path-a/captured`、`.../path-b/captured`：两路观测口**实际收到**的报文（含 HEX 与修正值）
   - `GET /api/events`：全链路事件（含 `egress-one-step-sync`、`one-step-skip`）；`POST /api/reset` 清空运行记录

## 架构

```
 GM/演练客户端 (scripts/ptp_drill.py 或 /api/drill/* 注入器)
   │  UDP Sync(0x0) / Follow_Up(0x8), PTPv2 44B
   ▼
 ingress :3190 (asyncio DatagramProtocol, 收包即打 perf_counter_ns)
   │  parse_message → PairKey(domain, clockId, port, seq)
   ▼
 PairManager (Store)
   ├─ Sync 先到: 建记录; 双步口立刻排 Sync 任务, 单步口不排(坚持等齐); 启动超时看门狗
   ├─ Follow 先到: 缓存 follow_msg, 状态 awaiting-sync; Sync 到达后配对
   ├─ 配对成功: status=paired, order=sync-first|follow-first, 取消看门狗
   │     ├─ 单步口: 排一个 one-step-sync 合成任务(后配齐者先入队即可先发)
   │     └─ 双步口: Sync + Follow_Up 两个任务(Sync 先到时 Sync 已提前入队)
   └─ 超时: status=timeout, missing=follow|sync, 事件+JSONL;
            单步口标记 skip(timeout-missing)且零实收; 双步口孤儿 Follow 默认 drop(可配 forward-raw)
   │
   ├──► PathWorker A (one-step, 独立 asyncio.Queue + gate + delay_ms)
   │       等齐配对 → 单调性检查(同域同源端口 origin 不得倒退)
   │       → 驻留 = 实发 perf 时刻 - Sync 入站时刻
   │       → correction = Sync原修正 + Follow原修正 + 驻留(定点 2^-16ns, 溢出则 skip)
   │       → 清 twoStepFlag、origin 取 Follow_Up、其余标识保留 → 只发一帧 Sync
   │       ▼ UDP → 内置 sink :3301(或外部采集器) → 解析实收留档 /api/paths/path-a/captured
   └──► PathWorker B (two-step, 独立队列/闸门/延迟)
           Sync → sendto 前打 t_out; Follow → correctionRaw += residence*65536 → sendto
           ▼ UDP → sink :3302 → /api/paths/path-b/captured
```

关键隔离性：两路各有独立队列与 worker；`hold` 只清该路 `gate`，另一路不受影响；
单路处理异常被捕获并计数，不会拖垮另一路或 API。

## 目录

```
app/
  ptp.py            PTPv2 Sync/Follow_Up 线格式编解码、correction 定点、PairKey、
                    flag/originTimestamp 改写、单步 Sync 合成 build_one_step_sync
  config.py         环境变量配置(端口/超时/路径/每路 mode: one-step|two-step)
  store.py          配对记录(含单步发出/跳过原因)、两路实收环形缓存、事件流、JSONL 审计
  engine.py         UDP 入站/sink/出口 transport、配对看门狗、双路 worker、单步合成与单调守卫、注入器
  api.py            FastAPI 路由、lifespan、Pydantic 模型
  static/index.html 零依赖中文仪表盘
scripts/
  ptp_drill.py      独立 stdlib UDP GM 客户端(可在容器外/另一容器运行)
  collector.py      独立 UDP 下游采集器
  run_scenarios.py  端到端 46 项断言核验(报告 JSON + 退出码), 含 S6 单步专项
tests/
  test_ptp_codec.py 编解码/定点修正/配对键/单步帧合成(11 项)
  test_engine.py    真实 UDP 环回引擎测试: 双步基线 8 项 + 单步混合模式 9 项
docker-compose.yml  ptp-tc + drill(profile) + test(profile), A=one-step / B=two-step
Dockerfile          python:3.11-slim + uvicorn
```

## 测试

```bash
python -m unittest discover -s tests -v     # 28 个测试
python scripts/run_scenarios.py            # 需先启动服务, 46 项 E2E 断言
```

实测结果与环境限制见 **[DELIVERY.md](DELIVERY.md)**。
