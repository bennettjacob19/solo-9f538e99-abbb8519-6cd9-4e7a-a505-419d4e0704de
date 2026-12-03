# 交付报告：PTPv2 透明时钟演练台（单步/双步双出口 · 两路驻留时间核对）

- 日期：2026-12-03
- 工作目录：`/workspace`（git 分支 `main`）
- 本次任务：**给只认单步 Sync 的接收器留一个出口**——Docker Compose 中 A 口设为单步（one-step）、B 口保持双步（two-step），并完成新旧报文交错与缺帧超时试跑
- 结论：**功能已做成并全部实测通过**——单元/引擎测试 **28/28**；端到端场景核验 **46/46 断言通过（连续 3 轮）**；另用独立外部 UDP 采集器交叉验证两口实收；Compose YAML 解析校验通过。本沙箱无 Docker daemon，容器实跑需在目标环境执行（见第 6 节）

---

## 1. 任务要求与兑现情况

| 要求 | 兑现 |
| --- | --- |
| Compose 中一路单步、另一路照常双步 | `docker-compose.yml` 增 `PATH_A_MODE=one-step` / `PATH_B_MODE=two-step`；模式经 `app/config.py` 的 `PathConfig.mode` 读取，也可用环境变量切回双步 |
| 单步口对配对期限内收齐的 Sync+Follow_Up 只发一份 Sync | A 口配对等齐后只入一个 `one-step-sync` 合成任务，worker 只 `sendto` 一帧 44B Sync；实测 A 口实收恒为 `['Sync']`，无 Follow_Up |
| 清除双步标志，保留域、源端口标识、序号 | `ptp.build_one_step_sync` 清 flagField bit1（twoStepFlag），其余字节以入站 Sync 为底稿保留；实测实收 `flags=0x0000`，domain/ClockIdentity/sourcePort/sequenceId 与入站一致 |
| 发起时间取自 Follow_Up | originTimestamp（偏移 34 的 48 位秒+32 位纳秒）改写为 Follow_Up 的 preciseOriginTimestamp；实测与注入值精确相等 |
| 修正值按定点格式合计两帧原修正，再加本口驻留 | `new_raw = sync.correction_raw + follow.correction_raw + residence_ns*2^16`（有符号 64 位、低 16 位小数 ns）；raw 级精确断言通过，下游实收 correction 与核算一致 |
| 驻留 = Sync 从入站到本口实发 | 与双步口同口径：入站回调 `perf_counter_ns` → 实发前再打戳；单口延迟/暂缓同样如实计入单步口驻留 |
| 同域同源端口单步 Sync 发起时间按实发顺序不得倒退 | 每路维护 `(domain, clockId, port) → 最近实发 origin(ns)`；实发前比较，倒退即跳过并记 `origin-regression`；等值允许（后配齐的对可先发） |
| 后到的完整报文对可以先发 | 单步任务在**配对完成时**才入 FIFO，先配齐者先入队先出队；S6-3 实测 seq2611 先于挂起的 seq2610 发出 |
| 到期仍缺帧，或发起时间已落后，跳过并记明原因 | 看门狗超时对单步口写 `skipped/skip_reason=timeout-missing`（缺 Follow 或缺 Sync 两个方向均覆盖）；倒退写 `origin-regression`；另对修正溢出预留 `correction-overflow`；事件 `one-step-skip` + JSONL 审计 |
| 单步口等齐时，双步口照常转发 | 两路独立队列/worker；双步口 Sync 先到即排先发，不受单步口等待影响；S3 实测暂缓一路时另一路照常 |
| 从 /docs 注入双步报文并核对两口 UDP 实收 | `/api/drill/burst`（新增 `sync_correction_ns`）、`/reorder`、`/send-hex` 全部经真实 UDP 入站；两口内置 sink 实收留档，另用独立 socket 采集器（4401/4402）交叉验证 |
| 试跑新旧报文交错和缺帧超时 | E2E 新增 S6（交错/后配齐先发/倒退跳过）与改造 S4（两个方向缺帧超时）；连续 3 轮 46/46 |
| 写清实现、实测、待补 | 本文件 + README 架构图/操作路径已同步 |

## 2. 实现内容

### 2.1 线协议（`app/ptp.py`）

- 新增 `patch_flags(frame, flags)`：改写偏移 6 的 2 字节 flagField；
- 新增 `patch_origin_timestamp(frame, seconds, nanos)`：改写偏移 34 的 10 字节时间戳（带 48 位秒/纳秒范围校验）；
- 新增 `build_one_step_sync(sync_frame, follow_msg, correction_raw)`：以入站 Sync 为底稿，清 twoStepFlag、把 origin 换成 Follow_Up 的 preciseOriginTimestamp、写回合计后的 correctionField，其余字节（域/ClockIdentity/端口/序号/controlField 等）原样保留。

### 2.2 配置与编排

- `PathConfig` 增 `mode`（`one-step` / `two-step`，默认 `two-step` 保证旧用法不变），`Settings.load` 读 `PATH_A_MODE/PATH_B_MODE`，容错 `onestep/twostep/single-step` 等写法；
- `docker-compose.yml`：A=one-step（标签注明"单步接收器"）、B=two-step，注释写明语义；端口映射不变（3190 入站，3301/3302 观测）。

### 2.3 引擎（`app/engine.py`）

- `OutItem` 增 `one-step-sync` 类型，携带 Sync/Follow 原始帧、两帧 correction raw、Follow 发起时间、单调性分组键；
- 入站配对分流：
  - Sync 先到 → 双步口立即排 Sync（沿用旧行为），**单步口不排任何帧**；Follow 到齐配对后，双步口补 Follow、单步口排合成任务；
  - Follow 先到 → 缓存；Sync 到齐配对后两路分别排任务（单步口一个合成任务，双步口 Sync+Follow）；
- 单步 worker（`_process_one_step`）：①配对状态复核（异常/超时则 skip）→ ②同 `(domain, 源端口标识)` 发起时间单调性检查 → ③实发前打戳算驻留 → ④定点合计两帧原修正+驻留（含 64 位溢出 skip）→ ⑤合成并实发唯一一帧 Sync，更新该组最近发起时间；
- 跳过三因：`timeout-missing`（看门狗，两个缺帧方向）、`origin-regression`（实发前）、`correction-overflow`（防御），均写 `PathPairResult.skipped/skip_reason/note`、事件 `one-step-skip` 与计数；
- 监控计数：`egress_one_step_sync`、`one_step_skipped_timeout/origin/overflow`，路径状态含 `mode/one_step_sent/skipped_*`；
- 修复一个**既有配置缺陷**：当外置 `target_port` 与临时 sink 端口（`SINK_*_PORT=0`）同时使用时，出口目标曾被 sink 临时端口覆盖，导致发不到外部采集器；现在仅在未显式配置 target 时才回落到内置 sink；
- 收敛一个**既有边界行为**：配对看门狗超时后迟到的另一半帧原本会重新配对（造成"既跳过又发出"与双步口乱序）；现在超时后的迟到帧一律记 `late-frame-ignored` 并忽略，超时结论不再被翻案。

### 2.4 存储/API/仪表盘

- `store.PathPairResult` 增 `mode/one_step_sent/skipped/skip_reason/origin_after_ns/sync_correction_before_raw`；`PairRecord` 保留 `sync_msg`；`reset` 清单调性基线；
- `BurstRequest/ReorderRequest` 增 `sync_correction_ns`（可给入站 Sync 设原修正，用于验证两帧合计）；OpenAPI 版本 1.1.0，路径数仍 19；
- 仪表盘路径卡片显示模式徽标、单步发出/三类跳过计数与单步语义说明；驻留表加"出口/模式"列与跳过状态；全局统计加单步指标。

### 2.5 测试与核验

- 编解码测试 +3（flag 改写、origin 改写、单步 Sync 合成契约），引擎测试 +9（单帧合成/乱序/两个超时方向/倒退跳过/后配齐先发/延迟计入驻留/reset 清基线/超时后迟到帧忽略），共 **28 个 unittest**；
- `scripts/run_scenarios.py` 全面模式感知：S1–S5 按单步/双步分别断言，新增 **S6 单步专项**（线格式字段、倒退跳过、send-hex 手工交错与后配齐先发），共 **46 项 E2E 断言**。

## 3. 实测结果

### 3.1 单元/引擎测试（真实 asyncio UDP 环回，端口内核分配）

```
python -m unittest discover -s tests
Ran 28 tests in 5.7s — OK
```

含：单步口只发一帧 Sync 且 raw 级修正等式 `after_raw = sync_raw + follow_raw + residence*65536`、
twoStepFlag 清除、Follow 先到仍能合成、缺 Follow/缺 Sync 两个超时方向均 `timeout-missing` 零实收、
发起时间倒退 `origin-regression` 后前进帧恢复发送、后配齐对先发且等值不误判、60ms 延迟计入单步驻留、
reset 清单调基线、看门狗超时后迟到帧被 `late-frame-ignored` 忽略（不重新配对、不产生乱序）。

### 3.2 端到端核验（uvicorn + 真实 UDP，A=one-step/B=two-step）

命令：`python scripts/run_scenarios.py --base-url http://127.0.0.1:8000 --udp-host 127.0.0.1 --udp-port 3190`
结果：**46/46 通过，退出码 0，连续 3 轮全绿**（报告 `data/verify-report-onestep-{run1,run2,final}.json`）。最终轮关键数据：

| 场景 | 实测关键数据 | 核对结论 |
| --- | --- | --- |
| 部署形态 | `path-a=one-step, path-b=two-step` | Compose 模式生效 |
| S1 单口延迟（单步口 +120ms，Sync 原 100ns / Follow 原 2500ns） | 单步口驻留 **140.534 ms**，实收 1 帧 Sync 修正 = 2600 + 140,534,415 ns；双步口驻留 0.211 ms，Follow 修正 = 2500 + 210,502 ns | 两帧合计与单口延迟均正确，两口互不影响 |
| S2 乱序（Follow 先到 gap 60ms） | 配对 `follow-first`；单步口 1 帧 Sync、双步口严格 Sync→Follow | 乱序可配对、单步合成不受入站顺序影响 |
| S3 暂缓双步口约 0.83s | 暂缓期间单步口照常收 1 帧 Sync（驻留 21.2ms）；双步口零实收；恢复后双步口驻留 **834.75 ms** 补出 | 一路暂缓另一路照常；单步口不被拖累 |
| S4 缺帧超时（0.6s） | Sync-only：单步口 `timeout-missing` 零实收、双步口先发 1 帧 Sync；Follow-only：单步口 `timeout-missing`、双步口 drop 孤儿 Follow；事件流 2 条 `one-step-skip` | 两个缺帧方向都跳过并记因，双步旧行为保留 |
| S5 外部 UDP 客户端 | `ptp_drill.py` 退出码 0；单步口 1 帧 Sync、双步口 2 帧，修正链一致 | 非 API 注入路径打通 |
| S6-1 单步线格式 | 实收 flags=`0x0000`（双步位已清）、44B、type 0x0、origin=Follow 精确值、域/时钟/端口/序号保留、correction=100+2500+驻留 | 单步帧契约逐项满足 |
| S6-2 发起时间倒退 | 单步口零实收 `origin-regression`；同对双步口 Sync+Follow 正常 | 单调性守卫生效且不牵连另一路 |
| S6-3 新旧交错/后配齐先发 | seq2610 只发 Sync 挂起；seq2611 完整对先配齐先在单步口发出；补齐 2610 后按实发顺序后发，等值 origin 不误判 | "后到的完整报文对可以先发"兑现 |

### 3.3 独立外部采集器交叉验证

引擎以 `SINK_*_PORT=0` + 出口指向外部独立 socket（4401/4402）启动（脚本 `/tmp/external_check4.py`，非引擎内置 sink）：

- 采集器 A（4401）实收 **1 帧**：`Sync, twoStepFlag=False, origin=1800000400000000000, correction=两帧原值+驻留`；
- 采集器 B（4402）实收 **2 帧**：`Sync(twoStepFlag=True)` + `Follow_Up(twoStepFlag=True)`。

与内置 sink 留档完全一致，证明是真实 UDP 投递而非发送侧自记。

### 3.4 /docs 手工注入对账示例

`POST /api/drill/burst`（seq7701，Sync 原 11ns、Follow 原 22ns）：A 口实收单帧 Sync 修正 21,632,891ns（=33+驻留 21,632,858），B 口实收 Sync(11ns)+Follow(353,978ns=22+驻留 353,956)；`/api/pair` 中 A `one_step_sent=true, follow_forwarded=false`，B 反之。

## 4. 改动文件清单

| 文件 | 改动 |
| --- | --- |
| `app/ptp.py` | +`patch_flags` / +`patch_origin_timestamp` / +`build_one_step_sync` |
| `app/config.py` | `PathConfig.mode` + `PATH_A_MODE/PATH_B_MODE` 环境变量 |
| `app/store.py` | `PathPairResult` 单步字段、`PairRecord.sync_msg`、新统计键、reset 清基线 |
| `app/engine.py` | 模式化入队分流、`_process_one_step` 合成/单调守卫/跳过、外部 target 修复、注入器 `sync_correction_ns` |
| `app/api.py` | 请求模型加 `sync_correction_ns`、描述与提示更新、版本 1.1.0 |
| `app/static/index.html` | 模式徽标、单步计数/跳过、驻留表模式列 |
| `docker-compose.yml` | A=one-step/B=two-step 环境变量与注释 |
| `tests/test_ptp_codec.py` | +3 测试（11 项） |
| `tests/test_engine.py` | +`OneStepEngineTests` 9 项（共 17 项引擎测试） |
| `scripts/run_scenarios.py` | 模式感知改造 + S6 单步专项（35→46 断言） |
| `README.md` / 本文件 | 文档同步 |

## 5. 复现实验最短路径

```bash
# 终端 A
pip install -r requirements.txt
PATH_A_MODE=one-step PATH_B_MODE=two-step python -m uvicorn app.api:app --host 0.0.0.0 --port 8000
# 浏览器 /docs:
#  POST /api/drill/burst {"sequence_id":1,"sync_correction_ns":100,"correction_ns":2500}
#  GET /api/paths/path-a/captured?sequence_id=1   -> 仅 1 帧 Sync, flags 无双步位
#  GET /api/paths/path-b/captured?sequence_id=1   -> Sync + Follow_Up
# 连发两对递减 origin_seconds 的 burst             -> 第二对 A 口 origin-regression 跳过
# 终端 B
python -m unittest discover -s tests -v           # 27 项
python scripts/run_scenarios.py                   # 46 项 E2E
```

## 6. 环境限制与待补项

1. **容器内实跑待目标环境复验**：本沙箱无 docker/podman 与 daemon；已用 PyYAML 解析校验 compose（三服务、模式变量、UDP 端口映射正确），并用与 Dockerfile 同入口的 uvicorn 在 Python 3.11 + fastapi 0.165/uvicorn 0.55 实跑全部场景。请在交付环境执行 `docker compose up --build` 及 drill/test 两个 profile 留证。
2. **协议范围仍是演练最小集**：仅 Sync/Follow_Up（44B）；未实现 Announce、Delay_Req/Resp、Pdelay、TLV、单播/IPv6/VLAN；单步合成只改写 flag/origin/correction 三处，transportSpecific 等其余位按入站原值透传。
3. **单调性基于软件解析的发起时间**：比较发生在 worker 实发前的单事件循环内，无锁；跨进程/多实例部署各自维护基线，不共享。若未来要对接真实 GM 级联，需考虑 GM 重启、秒级回绕（PTP 48 位秒实际不会回绕，但演练注入值可能人为回退）与 leap second 策略。
4. **时间戳为软件单调钟**：驻留反映应用调度+UDP 回环延迟（亚毫秒~毫秒级抖动，hold/delay 可确定性放大），非网卡硬件时间戳。
5. **跳过帧不补发**：按需求"跳过这对报文"处理，单步接收器不会收到残帧；双步口行为与旧版一致（Sync-only 仍先发 Sync）。如需对跳过事件做告警外发（SNMP trap/ webhook）可在 `one-step-skip` 事件上扩展。
6. **运行态内存存储、API 无鉴权、默认绑 0.0.0.0**：仅限隔离演练网络；持久化只有 `data/events.jsonl`。
7. **可继续增强**：CI 中跑 unittest+E2E；Prometheus 指标（单步跳过率、各路驻留直方图）；与 linuxptp/ptp4l 真实单步从钟互通；把 S6 交错剧本沉淀为仪表盘一键按钮。
