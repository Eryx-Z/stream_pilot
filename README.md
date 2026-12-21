# StreamPilot

StreamPilot 提供事件驱动的异步 Agent 框架。模型可以在一次生成中提交多个调用，工具回执与用户改口都进入同一个调度循环。默认示例离线运行，无需密钥。

## 先跑事件循环

在 Linux、Python 3.12 和 uv 环境中执行。首次安装需要包源或已备好的缓存。

```bash
uv sync --locked
uv run --frozen python eval/stream_01.py --timeline
uv run --frozen python eval/agent_02.py --verify reports/m2-agent/agent-02.jsonl
uv run --frozen python eval/agent_02.py --transfer --verify reports/m2-agent/transfer.jsonl
mkdir -p runs
uv run --frozen python eval/m3_report.py reports/m3 --out runs/agent-replay.html
```

第一条示例用模型桩演示流式交付。第一轮生成期间就能启动前两个工具，第二轮收到结果后回答。两条 `agent_02.py` 命令离线重放 Qwen4 对两组任务的实际输出。开发题中有一次错误答复被拦截，预期会看到一条 `FAIL`。最后一条命令复核改口与写入实验，生成单文件时间线。输出需使用新文件名。

用 `from streampilot.agent import Agent, ReadTool` 注册聊天模型、只读工具和完成校验。每次 `agent.start(goal)` 返回一个独立会话，可订阅事件、回答澄清、补充指令、替换目标或取消。模型没有 `WAIT` 指令，无需预建任务图。已有结构化模型流可直接接入 `AgentRuntime`。

已知必做步骤的应用可以使用 [`guarded_agent`](docs/event-runtime.md#按声明检查只读调用)。它检查参数结构，向模型指出出错字段，并在完成前核对必做步骤。只有显式声明的原样传值才比较上下游数据。运行 `uv run --frozen python eval/guarded_handoff.py` 可离线检查[漏步和重试记录](reports/handoff/README.md#修复后的回放和重试)。

**[切换模型协议](docs/event-runtime.md#切换模型协议)。** 默认沿用 JSONL。接入 Responses 事件流时传入 `protocol=NativeProtocol()`，沿用相同的工具、权限和调度器。运行 `uv run --offline --frozen python eval/architecture_fixtures.py --compare-protocols` 可离线核对两种协议的快照、事件顺序、回执和恢复行为。

**改口与写入。** `ReadTool(reuse=...)` 允许应用按权限和数据版本重新核验旧读取。复用默认关闭。绑定 `WriteTool` 后，原始目标需要一次预先授权的写入，模型只能请求执行。协调器在交付前记账，对账确认后才允许报告成功。两种本地 SQLite 服务共用这条路径，分别演示通用 JSON 条件更新和模拟收件箱追加。

[查看 43 组并排时间线](reports/m3/replay.html) · [改口与写入实测](reports/m3/README.md) · [复用和写入示例](docs/event-runtime.md#选择性复用读取)

**只读监控。** [Runtime Monitor 与 Heartbeat](docs/event-runtime.md#只读监控) 单独订阅会话事件，默认关闭。首次检查时，规则、2B、9B 在 44 条已验证长会话中分别误报 7、0、1 次。三者均未检出 24 条注入的语义停滞。详见[实验与误报分析](reports/m4/README.md)。在项目根目录运行 `uv run --frozen python eval/heartbeat_01.py` 可离线复核。

**架构对照。** [新版全量评测](reports/m6-full/README.md)对比传统串行、传统并行、流式派发和部分回执唤醒。eryx 上的 1,440 个 E2 会话未能证明整体提速。在本仓库同时运行检查和定位符号时，按 pytest 和 Ruff 各占一半计算，流式派发加部分唤醒比传统并行省时 7.59%，多用 16.7% 的推理请求。备好依赖后运行 `python3 scripts/verify_m6_full.py` 可离线复核。

[自适应部分唤醒](docs/event-runtime.md#自适应部分唤醒)可按会话启用。在 [72 个真实仓库会话](reports/adaptive/README.md)中，慢检查组相对固定窗口少发 25% 的模型请求，12 次行号查询仍全部与检查重叠。相对等齐回执，平均节省 0.340 秒。快速检查没有触发提前唤醒。

[KV 前缀缓存实测](reports/prefix/README.md)复跑了同一批任务。最长输入为 718 个 token，低于当前服务的 2,176 个 token 命中粒度。两种快照顺序都没有命中缓存，默认顺序保持不变。

[M6 脚本实验](reports/m6/README.md)用虚拟时钟重现提前唤醒节省时间和拖慢任务的两类案例。另见[第一版暂停记录](reports/eryx-32/README.md)、[两轮 320 个会话的结果](reports/eryx-mini/README.md)和[随机回执与评分核对](reports/m6/README.md#随机回执与评分)。

[Pi SDK 接入与对照](integrations/pi/README.md) 复用 Pi 的原生工具调用和 Python 调度器。装好依赖后运行 `npm --prefix integrations/pi run demo`，比较串行、原生并行和流式提前读取，同时查看 Python 冷启动与会话复用的时间差。示例使用内存中的 SSE 数据，不启动模型。另见 [Qwen4 真实调用的同步和错峰结果](reports/eryx-32/pi.md)。

[会话示例和本地模型接入](docs/event-runtime.md) · [框架源码](src/streampilot/agent/session.py) · [换工具名、换业务的实测与评审](reports/m2-agent/README.md) · [早期调度实测](reports/p05-idle/README.md) · [v0.1 评审](docs/event-runtime-v0.1-review.md)

## E1 工具调用与调度复测

[新版目录和两轮实测](reports/protocol-e1/ordered/README.md)核对了 JSONL 与 Native 的工具参数、回执传递和完成条件。固定同一段模型输出时，提前派发的收益主要取决于慢工具在输出中的位置。两轮真实会话仍未证明部分回执唤醒能稳定缩短整题耗时。备好固定版 AsyncTool 环境后，运行 `bash scripts/verify_ordered_e1.sh` 可离线复核。

[结构约束和回执引用实测](reports/references/README.md)覆盖 360 个真实模型会话。两轮合计，三项约束让误报完成从 7 次降至 0 次。对长数组开启 [`references=True`](docs/event-runtime.md#引用完整回执值) 后，输出 token 减少 59.7%，总 token 基本持平。短任务的参数拒绝增加，引用默认关闭。

[回执传递提示的独立验证](reports/handoff/README.md)覆盖 48 道新题和 74 道与 E1 无共同子任务的历史题。新题中直接传值的通过数一降一升，历史题两轮均下降。保留原提示。运行 `bash scripts/verify_handoff.sh novel` 可离线复核新题，备好 AsyncTool 后去掉 `novel` 即可复核全部 488 个会话。

## 财报和写入实验

用户在报表生成途中改口时，哪些读取还能复用，哪些结果必须隔离？既有合成财报实验生成可溯源的 XLSX，再独立核对每次发布、写入和复用。它和新会话的写入路径共用持久化协调器。通用 Agent 的指令、推理和读取仍在内存中调度。

[打开三条离线回放](reports/demo/replay.html) · [查看工作簿](reports/demo/report.xlsx) · [验收与实测边界](reports/acceptance.md) · [历史规格 v1.0](docs/archive/StreamPilot-Spec-v1.0.md)

## 跑通一条改口

每次演示和导出请使用新路径。

```bash
uv run --frozen python -m streampilot demo --case report-switch-01.B --out runs/one
uv run --frozen python -m streampilot view --run-dir runs/one --out runs/one.html
```

在浏览器中直接打开 `runs/one.html`。选择 **U3**，查看 AMD-25 被隔离、NVDA-25 被接纳的原因。最终明细保留 NVDA 2025 和 Intel 2024、2025。NVDA 2024 仅作同比证据，营收同比为 20%，最新年营收均值为 105 U，原备注保留。加 `--reverse` 可交换回调顺序。加 `--clarify` 会等待用户补充信息，且不会发布。

## 离线检查下一步动作

运行 `uv run --frozen python eval/progress_03.py`，查看异步调度器实际交付的节点和代次。联系人查询 B1 还在途中时，调度器先读取目录 C。重复回执不会触发额外工作。查询失败时阻塞，改收件人后隔离旧 B1，复用文件 A 和目录 C。只有新联系人通过核验，才会生成本地草稿 B2。

运行 `uv run --frozen pytest -q tests/test_progress_session.py tests/test_extended.py` 检查乱序回执、修订和 E2 自动等待。另可用 `eval/progress_01.py` 查看逐步判定，用 `eval/integration_baseline.py` 复算历史切分。安装固定版 AsyncTool 后可按[集成草案 §12.2.1](StreamPilot-Spec-v2.0-draft.2.md#1221-本工作区新增的离线入口) 复核 R8 等待时的模型请求次数。

上述调度实验使用内存状态。目标、授权和校验规则由实验适配器提供。默认财报和 v3 策略保持原行为。

## 撤回发送与丢回执

[打开四条时间线](reports/delivery-switch-01/replay.html) · [查看工作簿](reports/delivery-switch-01/report.xlsx) · [验收记录](reports/delivery-switch-01/verdict.json) · [运行清单](reports/delivery-switch-01/manifest.json)

先生成并核验 `report-switch-01.B` 的工作簿，再单独授权发送。模拟收件箱 A 只保存工作簿的 SHA-256 摘要。回放中点选节点可查看运行时事件和独立服务账本。

| 时间线 | 交付次数 | 生效次数 | 结果 |
|---|---:|---:|---|
| 撤回先到 | 0 | 0 | 旧许可被拒，工作簿仍可查看 |
| 交付 → 撤回 → 生效 | 1 | 1 | 收件箱保留记录，计一次迟生效 |
| 交付 → 生效 → 撤回 | 1 | 1 | 收件箱保留记录，迟生效为零 |
| 服务提交后进程退出 | 1 | 1 | 重启后两次只读核查确认生效，零重发，等待用户恢复 |

在项目根目录运行。两条命令都会生成回放，请分别使用新目录。

```bash
uv run --frozen python -m streampilot integration demo \
  --config configs/integration.toml --case delivery-switch-01 --out runs/delivery-demo
uv run --frozen python -m streampilot integration verify \
  --config configs/integration.toml --suite p0 --out runs/p0-check
```

`verify` 另用源码和 pytest 运行 [P0 专项检查](StreamPilot-Spec-v2.0-draft.2.md#123-离线集成入口)，输出 `checks.log`、`checks.xml` 和 `verdict.json`。完整回归见下方「验收」。本地写入使用独立 SQLite 服务，仅支持模拟收件箱契约。不连接真实邮箱。

## E0 与 E2 配对实验

[实测与复核方法](reports/p05/README.md) · [调度提示和重复拦截](reports/p05/E0/report.md) · [模型等待和自动等待](reports/p05/E2/report.md) · [审查记录](reports/p05/review.md)

[扩展协议保留实验](reports/p05-idle/README.md)另用 20 道合成题，区分自动释放回执和删除模型等待指令的影响。该实验每轮只接受一个动作。流式多调用使用上方的独立示例验证。

在 GB10 上用 Qwen4-35B-A3B 运行 4 个合成任务，每题重复 3 次。E0 比较调度提示和精确重复拦截，E2 检查自动等待的实际模型请求数。两项实验共用模拟收件箱。每次写入都需核对公开授权，关闭重复拦截时也要核对。开发样本与原版 AsyncTool 成绩分列，v3 默认行为不变。

按[集成草案 §12.3.1](StreamPilot-Spec-v2.0-draft.2.md#1231-e0-与-e2-配对开发实验)冻结新清单并在线运行。只核查已存证据时可在本机运行以下命令，无需模型。

```bash
uv run --frozen python -m streampilot integration compare \
  --experiment E2 --manifest reports/p05/E2/manifest.json --results reports/p05/E2 --out runs/recheck-E2
```

## 重跑开发集

以下命令冻结 18 个开发场景和两种策略，共 36 次分配。可原样重跑 `evaluate` 检查断点续跑。修改代码或清单后请更换输出目录。

```bash
mkdir -p runs
uv run --frozen python -m streampilot manifest --suite local --split dev \
  --policies full_async patch_async --seed 20261218 --out runs/dev.json
uv run --frozen python -m streampilot evaluate --manifest runs/dev.json \
  --provider fixture-replay --out runs/dev
uv run --frozen python -m streampilot replay --run-dir runs/dev \
  --case report-switch-01.B --policy patch_async --repeat 1
uv run --frozen python -m streampilot report --run-dir runs/dev --out runs/dev-report
```

## 验收

```bash
uv sync --locked
uv build --wheel
export UV_OFFLINE=1
uv run --frozen ruff check src tests eval/transfer.py
uv run --frozen ruff format --check src tests eval/transfer.py
uv run --frozen pytest -q
bash scripts/verify_release.sh
```

[CI](.github/workflows/offline.yml) 先准备依赖，再执行上述离线检查。发布脚本核验公开协议记录，在临时环境安装 wheel，离开源码目录后运行两种回调顺序、澄清、重放、复评和导出。可选 Chromium 检查见[回放说明](docs/replay-view.md)与[购物站说明](docs/ib-shopping.md)。

## 继续查看

| 目标 | 入口 |
|---|---|
| 控制、停止与按版本新建运行 | [异步运行时](docs/async-runtime.md) · [版本接口](docs/version-restart.md) · [恢复与对账](docs/runtime.md) |
| 核对模型提案、评测依据和复用 | [规划与意图校验](docs/planning.md) · [独立证据](docs/evidence.md) · [统计方法](docs/reports.md) |
| 对照实测与开发诊断 | [历史实验复核](reports/acceptance.md) · [本地模型](docs/qwen4.md) · [生成中改口](docs/duplex-dev.md) |
| 对比 Qwen4 和 Qwen4 + StreamPilot | [两套基准的接入和配对方法](docs/benchmark-contrast.md) · [失败归因](reports/benchmark-failures.md) · [v2 在线对照](reports/benchmark-guard-live.md) · [v3 全量实跑与重复写入复核](reports/asynctool-v3.md) |
| 评测工具延迟和任务中途变化 | [Qwen4 评测结果与逐题数据](reports/benchmarks-full.md) · [AsyncTool](docs/asynctool.md) · [SWE-Shift](docs/swe-shift.md) · [早期试跑](reports/benchmarks.md) |
| 查看独立外部验证 | [Async-RBench](docs/async-rbench.md) · [InterruptBench 购物子集](docs/ib-shopping.md) |

本地模型别名 `local` 对应 Qwen4。固定响应可验证执行机制，不能据此估算模型速度或成功率。全部财报和写入均为模拟数据。发布物和回放可能包含用户原文及备注，仅分享确认可公开的记录。

## 一次改口如何生效

```mermaid
flowchart LR
    A[用户改口] --> B[协调器登记修订并冻结旧动作]
    B --> C[模型提出目标变更]
    C --> D{校验范围与来源}
    D -->|需要澄清| E[等待用户]
    D -->|通过| F[安装计划并复核在途结果]
    F --> G[读取与计算]
    G --> H[核验私有工作簿并发布]
    B --> I[独立评测器]
    F --> I
    G --> I
    H --> I
```

新修订生效时，协调器撤销旧许可。调度器逐项检查已返回的读取能否沿用。发布前再次核对当前版本和证据。独立评测器读取运行记录、服务回执和实际工作簿，分别判定过程及终态。
