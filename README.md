# PTPv2 双步透明时钟演练台（两路驻留时间核对）

更换机房软件交换机后，用本演练台核对**两路 PTP 转发各自补了多少驻留时间（residence time）**。
FastAPI 提供控制/观测 API 与中文仪表盘，引擎在本地经真实 UDP 收发 PTPv2 双步报文
（`Sync` + `Follow_Up`），模拟一台双出口透明时钟（TC）。

- 配对键：**时钟域 domainNumber + 源端口标识 sourcePortIdentity（ClockIdentity+portNumber）+ sequenceId**
- `Follow_Up` 允许先到：先缓存，`Sync` 到达后配对；超过配对超时仍缺一半则记录 `timeout/missing`
- 每条出口路径独立 FIFO：**先发出 Sync，再发出 Follow_Up**
- 驻留 = 该路 `Sync` 从入站 UDP 回调到本口 `sendto` 的单调时钟时长（`perf_counter_ns`）
- 转发 `Follow_Up` 前，把 **本路驻留（ns，按 PTP correctionField 的 2^-16 ns 定点编码）加到原修正值**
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
- `3301/udp`、`3302/udp`：A/B 两路下游观测口（容器内引擎默认把转发报文发往同进程内置 sink，
  也可用 `scripts/collector.py` 或 tcpdump/Wireshark 在外部采集）

可选 profile：

```bash
# 容器内自动跑完整场景核验(单口延迟/乱序/暂缓/超时/外部UDP), 结果写入 ./data/verify-report.json
docker compose --profile drill run --rm drill

# 容器内跑 16 个编解码+引擎单元测试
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

另开终端跑核验（会自动起场景并断言 35 项）：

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

1. **正常基线**：`POST /api/drill/burst`，body `{"order":"sync-first","gap_ms":30}`
2. **调换入包顺序**：`POST /api/drill/reorder`（先发 Follow_Up 再发 Sync）
3. **暂缓一路出口**：`POST /api/paths/path-b/hold`（恢复用 `/api/paths/path-b/resume`）；
   暂停期间 B 路报文在队列积压、零实收，A 路照常；恢复后 B 按序补出，驻留含暂缓时长
4. **单口延迟**：`POST /api/paths/path-a/delay`，`{"delay_ms":120}` —— 延迟计入该路驻留
5. **配对超时**：`PUT /api/config` `{"pair_timeout_s":0.6}` 后调 `/api/drill/sync-only` 或 `/api/drill/follow-only`
6. **查看结果**：
   - `GET /api/residence`：每个配对 × 每路一行（驻留 ms、原修正、补入 ns、新修正）
   - `GET /api/pairs` / `GET /api/pair?sequence_id=...`：配对状态、顺序、missing、各路核算
   - `GET /api/paths/path-a/captured`、`.../path-b/captured`：两路观测口**实际收到**的报文（含 HEX 与修正值）
   - `GET /api/events`：全链路事件；`POST /api/reset` 清空运行记录

## 架构

```
 GM/演练客户端 (scripts/ptp_drill.py 或 /api/drill/* 注入器)
   │  UDP Sync(0x0) / Follow_Up(0x8), PTPv2 44B
   ▼
 ingress :3190 (asyncio DatagramProtocol, 收包即打 perf_counter_ns)
   │  parse_message → PairKey(domain, clockId, port, seq)
   ▼
 PairManager (Store)
   ├─ Sync 先到: 建记录, 两路立刻各排一个 Sync 任务; 启动超时看门狗
   ├─ Follow 先到: 缓存 follow_msg, 状态 awaiting-sync; Sync 到达后配对并按序补排
   ├─ 配对成功: status=paired, order=sync-first|follow-first, 取消看门狗
   └─ 超时: status=timeout, missing=follow|sync, 事件+JSONL 记录;
            孤儿 Follow 默认 drop(可配置 forward-raw)
   │
   ├──► PathWorker A (独立 asyncio.Queue + gate Event + delay_ms)
   │       Sync: (可选延迟) → sendto 前打 t_out → residence = t_out - t_in
   │       Follow: 排在 Sync 后 → correction_raw += residence_ns*65536 → 改写偏移8 → sendto
   │       ▼ UDP → 内置 sink :3301 → 解析实收留档 /api/paths/path-a/captured
   └──► PathWorker B (独立队列/闸门/延迟) → sink :3302 → /api/paths/path-b/captured
```

关键隔离性：两路各有独立队列与 worker；`hold` 只清该路 `gate`，另一路不受影响；
单路处理异常被捕获并计数，不会拖垮另一路或 API。

## 目录

```
app/
  ptp.py            PTPv2 Sync/Follow_Up 线格式编解码、correction 定点、PairKey
  config.py         环境变量配置(端口/超时/路径/策略)
  store.py          配对记录、两路实收环形缓存、事件流、JSONL 审计
  engine.py         UDP 入站/sink/出口 transport、配对看门狗、双路 worker、注入器
  api.py            FastAPI 路由、lifespan、Pydantic 模型
  static/index.html 零依赖中文仪表盘
scripts/
  ptp_drill.py      独立 stdlib UDP GM 客户端(可在容器外/另一容器运行)
  collector.py      独立 UDP 下游采集器
  run_scenarios.py  端到端 35 项断言核验(报告 JSON + 退出码)
tests/
  test_ptp_codec.py 编解码/定点修正/配对键
  test_engine.py    真实 UDP 环回引擎测试(配对/乱序/超时/暂缓/延迟/外部 socket/reset)
docker-compose.yml  ptp-tc + drill(profile) + test(profile)
Dockerfile          python:3.11-slim + uvicorn
```

## 测试

```bash
python -m unittest discover -s tests -v     # 16 个测试
python scripts/run_scenarios.py            # 需先启动服务, 35 项 E2E 断言
```

实测结果与环境限制见 **[DELIVERY.md](DELIVERY.md)**。
