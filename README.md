# 芯片 CI 许可席位预约服务

任务说明：芯片 CI 提交构建作业时，指定跑综合、时序分析或两项都跑；用两个本地许可服务各管一个席位；作业拿齐所需席位才启动样例构建进程，进程退出后归还；申请被拒或回执超时本次不开工并收回本次借出的所有席位；一路慢应答时另一路有空席的作业照常开工；值班员可查作业状态和席位实际占用；Docker Compose 启动并附调用示例。

在上述基线之上，本实现还支持**综合阶段跑完即提前归还综合席位**：两项都跑的作业仍借齐两席才开工，样例构建严格先综合、后时序；综合阶段确认结束且后续时序不再需要综合许可后，立即发起提前归还（不等归还回执、不阻塞时序），于是下一单只跑综合的作业能在上一单时序结束前开工。提前归还失败或超时由后台 holder 对账与进程退出后的并发收尾兜底，且 holder 级清理不会波及已转借给下一单的席位。

本仓库是一个可直接运行的实现，包含：

| 组件 | 目录 | 端口 | 说明 |
| --- | --- | --- | --- |
| 许可服务（综合） | `license_service/` | 9101 | 单席位租约（lease）+ 故障注入 |
| 许可服务（时序） | `license_service/` | 9102 | 同上，服务 ID/特性为 `timing` |
| 预约服务 | `booking_service/` | 9200 | 作业编排、进程管理、归还与对账 |
| 样例构建 | `booking_service/sample_build.py` | — | 拿齐席位后由预约服务拉起独立进程 |
| 集成测试 | `tests/` | 随机端口 | 真实子进程 + 真实 HTTP |

## 快速启动（Docker Compose）

```bash
docker compose up --build
```

启动后：

- 预约服务 API 文档：<http://localhost:9200/docs>
- 综合许可服务：<http://localhost:9101/docs>
- 时序许可服务：<http://localhost:9102/docs>

一键演示（需要宿主机有 `curl`，可选 `jq`）：

```bash
./examples/demo.sh
```

**综合席位提前归还 + 两单交错演示**（本次新增，纯标准库驱动，含断言与超时/并发故障演练）：

```bash
docker compose up --build        # 终端 1：启动整栈
./examples/demo_early_release.sh # 终端 2：三场景 25 项检查
# 或不经过 bash 包装：
python3 examples/demo_early_release.py
```

该脚本依次演示：

- **场景 A（正常提前归还）**：A 单（综合+时序）的样例构建先跑综合阶段（Compose 中 4s），综合阶段结束的标记一到，预约服务就在后台用短超时发起综合席位归还并按 holder 核对；随后提交只跑综合的 B 单，B 在 A 的时序阶段（4s）结束前就拿到综合席位开工。脚本用作业时间线与 `/seats` 实时占用校验 `B.build_started < A.build_exited` 且交叠期间 `synthesis.holder=B、timing.holder=A`。
- **场景 B（提前归还超时）**：给综合许可服务注入 `release_delay_ms=3000`（早还超时阈值 1.5s），A 单的早还请求 `ReadTimeout`，后台按 `holder_id` recover 清掉本单席位（记录 `status=reconciled`、`release.outcome=timeout`、`reconcile.recovered=1`）；随后只跑综合的 D 单照常开工；A 单收尾的 holder 级清理只回收 `holder=A`，D 的租约（`holder=D`）不受影响。
- **场景 C（时序归还不被综合对账阻塞）**：综合 release 注入 4s 延迟、收尾超时 1.2s（测试配置）/5s（Compose 配置）。A 单进程退出后时序席位立即归还（观测到作业仍处于 `cleaning` 时 `timing.occupied=0`，时序 release 仅几毫秒），综合的并发收尾仍在飞行中，最终核对两席均为 0，作业成功。

不使用 Docker 的本地运行方式：

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
./examples/run_local.sh            # 另开终端执行 ./examples/demo.sh 或 ./examples/demo_early_release.sh
```

`examples/run_local.sh` 与 `docker-compose.yml` 使用同一组演示参数（`SYNTHESIS_PHASE_SECONDS=4`、`TIMING_PHASE_SECONDS=4`、`EARLY_RELEASE_TIMEOUT_SECONDS=1.5`），因此也可以在没有 Docker 的机器上复现上述全部实测。

## 调用示例

### 提交作业（只跑综合 / 只跑时序 / 两项都跑）

```bash
# 两项都跑
curl -sS -X POST http://localhost:9200/jobs \
  -H 'Content-Type: application/json' \
  -d '{"name":"night-shift-42","features":["synthesis","timing"]}'

# 只跑综合
curl -sS -X POST http://localhost:9200/jobs \
  -H 'Content-Type: application/json' -d '{"features":["synthesis"]}'

# 只跑时序
curl -sS -X POST http://localhost:9200/jobs \
  -H 'Content-Type: application/json' -d '{"features":["timing"]}'
```

返回 `202` 和作业快照（`job_id`、`status` 等）。作业异步执行：`queued → acquiring → building → cleaning → succeeded|failed`。

### 值班员查询

```bash
# 看全部作业 / 按状态过滤
curl -sS http://localhost:9200/jobs
curl -sS 'http://localhost:9200/jobs?status=building'

# 看单个作业：失败原因、每次借还记录、构建退出码与日志
curl -sS http://localhost:9200/jobs/<job_id>

# 看席位实际占用（预约服务实时汇总两个许可服务）
curl -sS http://localhost:9200/seats

# 健康与连通性
curl -sS http://localhost:9200/healthz
curl -sS http://localhost:9200/services
```

`/seats` 返回每个许可服务的 `capacity / occupied / available / seats.holder_id / fault`。`/jobs/{id}` 的 `cleanup` 字段记录本次借还结果：`released_tokens`、`recovered`、`remaining_after_recover`、`verify_attempts`、`verified_absent`、`per_service`（每服务独立的 release/recover/verify 明细与耗时）。`early_release` 字段记录综合席位提前归还的全过程：`status`（`released`/`reconciled`/`failed`/`releasing`）、`release`（`outcome` 为 `released`/`timeout`/`error`/`not_found` 及延迟）、`reconcile`（`recovered`、`remaining_after_recover`、`verified_absent`）；`build.phases` 是各阶段的开始/完成时间与时长，`build.phase` 是当前阶段。`/healthz` 额外返回 `early_release_enabled` 与 `early_release_timeout_seconds`，便于演示脚本判断故障参数。

### 故障注入（模拟慢应答 / 借出后丢回执）

```bash
# 综合许可服务慢应答 3 秒（席位先落账，再延迟回包）
curl -sS -X POST http://localhost:9101/admin/fault \
  -H 'Content-Type: application/json' -d '{"slow_response_ms":3000}'

# 时序许可服务借出后丢回执 8 秒（响应改为 504 receipt_lost）
curl -sS -X POST http://localhost:9102/admin/fault \
  -H 'Content-Type: application/json' -d '{"drop_receipt_ms":8000}'

# 综合许可服务的归还接口延迟 3 秒（用于演练“提前归还超时”：
# 席位在延迟结束前仍在账，客户端短超时先触发，随后靠 holder 恢复对账）
curl -sS -X POST http://localhost:9101/admin/fault \
  -H 'Content-Type: application/json' -d '{"release_delay_ms":3000}'

# 复位
curl -sS -X POST http://localhost:9101/admin/fault -H 'Content-Type: application/json' \
  -d '{"slow_response_ms":0,"drop_receipt_ms":0,"release_delay_ms":0}'
```

`GET /admin/fault` 查看当前故障设置；`POST /admin/release_all` 仅用于演示/应急清空席位。

## 行为约定（与需求逐条对应）

1. **按需取席**：作业声明 `synthesis` / `timing` / 两者；预约服务按固定全局顺序（综合→时序）逐个取席，只接触作业需要的许可服务。
2. **拿齐才开工**：所有所需席位都拿到后才 `create_subprocess_exec` 启动样例构建；许可证全程持有到对应阶段/进程退出。
3. **样例构建分阶段、先综合后时序**：`sample_build.py` 按传入的固定顺序逐阶段运行（两项都跑时综合阶段在前、时序阶段在后），每个阶段开始/结束打印 `@@CI_PHASE@@ {...}` 标记行；阶段时长可用 `SYNTHESIS_PHASE_SECONDS` / `TIMING_PHASE_SECONDS` 单独指定，未指定时把 `BUILD_SECONDS` 按阶段数均分。
4. **综合跑完即提前归还综合席位**：预约服务从构建输出解析到综合阶段 `completed` 标记，并确认后续阶段（时序）不再需要综合许可后，立即在**独立后台任务**中用 `EARLY_RELEASE_TIMEOUT_SECONDS` 发起 `POST /leases/{token}/release`，随后按 holder 做 recover+核对；该任务不阻塞构建读取，**时序阶段照常运行，不等待综合归还回执**。作业快照的 `early_release.synthesis` 记录 `status`（`released` 正常 / `reconciled` 超时或失败后经 holder 恢复清零 / `failed`）、`release` 与 `reconcile` 明细，事件时间线含 `build_phase_completed`、`seat_early_release_started`、`seat_early_release_released|reconciled|failed`。
5. **提前归还失败/超时仍有收尾兜底**：早还请求超时或出错只记录、不判作业失败；构建进程退出后的收尾会对**所有**接触过的服务再做一次 token release → holder recover → 核对重试。每个作业的 `holder_id` 就是其 `job_id`，按 holder 恢复只清本作业占用；**已经转借给下一单的席位（holder 是下一单的 job_id）不受影响**（集成测试 `test_early_release_timeout_reconciles_and_spares_next_holder` 实测）。
6. **进程退出即归还时序席位，不等综合对账**：收尾按服务并发执行（`asyncio.gather` 每个服务一条独立 release/recover/verify 流水线）。时序席位在进程退出后立即归还；即使综合的 release 慢/超时、综合对账仍在飞行，时序流水线也不被阻塞（实测见场景 C 与 `test_timing_exit_cleanup_not_blocked_by_slow_synthesis_release`）。
7. **退出即归还**：构建进程退出立即 `release` 每个 token，随后按 `holder_id` 做 `recover` 兜底，并用 `/leases?holder_id=` 核对清零，最多重试 3 次。
8. **被拒不开工**：任一许可服务返回 `409 seat_unavailable` → 作业 `failed`（`failure.reason=seat_unavailable`），不启动构建，回滚已借席位。
9. **回执超时不开工**：请求超时或收到 `504 receipt_lost` → `failure.reason=receipt_timeout`，不启动构建。由于超时可能发生在许可服务落账之前，清理前会先短暂等待（`CLEANUP_SETTLE_SECONDS`），再 release 已知 token、按 holder 恢复、核对清零并重试，覆盖“回执丢了但席位已借出”的窗口。
10. **慢应答不阻塞另一路**：每个作业独立协程、无全局排队锁；卡在慢综合的作业只占自己的时间，同时段只跑时序的作业照常取席、开工、完工；综合提前释放后，只跑综合的下一单还能与上一单的时序阶段交叠运行。
11. **查询**：`/jobs`、`/jobs/{id}`、`/seats` 面向值班员；`/jobs/{id}` 含事件时间线、阶段时间线（`build.phases`）、提前归还记录与清理对账。

### 为什么不会互相死锁

- 每次取席单独发 HTTP 请求，等待期间不持有任何进程内锁（状态锁只用于内存字典的短临界区）。
- 取席顺序固定为配置顺序（Compose 中 `synthesis` 在 `timing` 前），任一时刻不会出现“A 占综合等时序、B 占时序等综合”的环路。
- 失败作业先归还已拿到的席位再退出，不会留下半持状态。
- 提前归还是“综合阶段结束后、时序仍在跑”的后台动作，只释放本作业 `holder_id` 的综合租约；收尾时各服务的 release/recover/verify 并发执行，慢服务不会拖住另一席位的归还。所有恢复都按 `job_id` 作 holder 隔离，绝不会误清下一单（不同 holder）的租约。

## 关键配置

预约服务环境变量：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `LICENSE_SERVICES` | `{"synthesis":"http://127.0.0.1:9101","timing":"http://127.0.0.1:9102"}` | 特性名→许可服务地址，JSON；键顺序即取席顺序 |
| `LICENSE_TIMEOUT_SECONDS` | `5` | 单次取席请求超时（回执超时阈值） |
| `CLEANUP_TIMEOUT_SECONDS` | `5` | 归还/恢复请求超时 |
| `CLEANUP_SETTLE_SECONDS` | `0.4` | 回执超时后、首次恢复前的等待窗口 |
| `CLEANUP_VERIFY_ATTEMPTS` | `3` | 归还后核对“该 holder 席位为 0”的尝试次数 |
| `CLEANUP_RETRY_DELAY_SECONDS` | `0.2` | 核对失败后重试间隔 |
| `EARLY_RELEASE_ENABLED` | `true` | 综合阶段结束后是否提前归还综合席位（最后一个阶段不触发，仍由退出清理归还） |
| `EARLY_RELEASE_TIMEOUT_SECONDS` | `3`（Compose/run_local 设 `1.5`） | 提前归还单次 release 请求超时；超时后转 holder 恢复对账 |
| `BUILD_SECONDS` | `1.5`（Compose 设 `4`） | 样例构建总时长；未设阶段覆盖时按阶段数均分 |
| `SYNTHESIS_PHASE_SECONDS` | 未设（Compose 设 `4`） | 综合阶段单独时长（样例构建进程读取） |
| `TIMING_PHASE_SECONDS` | 未设（Compose 设 `4`） | 时序阶段单独时长（样例构建进程读取） |
| `SAMPLE_BUILD_EXIT_CODE` | `0` | 样例构建退出码（测试模拟失败构建） |
| `MAX_BUILD_LOG_CHARS` | `20000` | 作业里保留的构建日志上限 |

许可服务环境变量：`LICENSE_SERVICE_ID`、`LICENSE_FEATURE`、`LICENSE_CAPACITY`（默认 1）、`LICENSE_SLOW_RESPONSE_MS`、`LICENSE_DROP_RECEIPT_MS`、`LICENSE_RELEASE_DELAY_MS`（release 接口延迟，用于提前归还超时演练；运行时也可经 `/admin/fault` 设置 `release_delay_ms`）。

## 接口一览

许可服务（每个席位一个实例）：

- `GET /healthz`、`GET /seats`、`GET /leases[?holder_id=]`
- `POST /leases`（拿席，`409` 已占）、`POST /leases/{token}/release`、`POST /recover`（按 holder 幂等回收）
- `GET|POST /admin/fault`、`POST /admin/release_all`

预约服务：

- `POST /jobs`（`202`）、`GET /jobs[?status=][&limit=]`、`GET /jobs/{id}`
- `GET /seats`（实时汇总）、`GET /services`、`GET /healthz`

失败原因取值：`seat_unavailable`（被拒）、`receipt_timeout`（回执超时/丢失）、`license_unavailable`（连不上）、`license_error`（其他异常响应）、`build_failed`（样本构建非 0 退出）、`seat_reclaim_incomplete`（归还核对失败）、`internal_error`。

## 测试

```bash
.venv/bin/python -m pytest tests -q
```

22 个集成用例，均为真实 uvicorn 子进程 + 随机端口。覆盖：两席/单席作业、构建期间占席、并发双特性作业串行不互相卡死、单特性作业并行、慢综合不阻塞纯时序作业、慢应答超时回滚双席、丢回执后按 holder 回收、迟到的丢回执响应不复活席位、第二个服务被拒时回滚第一个席位、构建失败仍归还、未知特性拒绝、值班查询、单服务宕机隔离、服务中途停机时停构建并归还席位；以及本次新增的 4 个提前归还用例：

- 综合阶段结束即提前归还综合席位，只跑综合的下一单在上一单时序结束前开工（时间线与交叠占用双重断言）；
- 提前归还 release 超时（`release_delay_ms` > `EARLY_RELEASE_TIMEOUT_SECONDS`）后经 holder 对账清零，下一单拿到席位且上一单收尾的 holder 清理不影响新 holder 的租约；
- 关闭 `EARLY_RELEASE_ENABLED` 时两席保持到进程退出；
- 综合收尾 release 被慢故障拖住时，时序席位仍在作业 `cleaning` 期间立即归还（每服务并发收尾）。

另外 `examples/demo_early_release.py` 是面向 Compose/本地栈的三场景演示与 25 项 API 不变量检查（退出码即检查结果），已在无 Docker 的沙箱中用与 Compose 完全相同的环境变量/端口的本地三进程栈实测通过（25/25）。

## 已知限制

- 单进程内存态：预约服务重启会丢失作业历史；许可服务重启会丢失租约（生产应换持久化/外部协调）。
- 租约无 TTL/心跳续租：进程被强杀（如容器 OOM）时席位会残留到下一次 `recover`；未做后台巡检回收。
- 没有租约过期扫描；预约服务崩溃后不会自动清理其在途席位。
- 无鉴权、无 TLS，仅面向内网/演示。
- 构建进程是仓库内的样例脚本，不是真实 EDA 工具；真实接入需替换 `sample_build.py` 的启动命令。
- 并发策略是“抢不到就失败”而非排队重试；如需排队可加租约等待队列。
