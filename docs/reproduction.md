# 离线复核与历史实验

在仓库根目录使用 Python 3.12 和 `uv sync --locked` 安装完整开发环境。下列复核命令不请求模型。安装项目、Pi 或固定版本的 AsyncTool 时可能需要联网。导出文件和运行目录请使用新路径。

[运行时示例](#流式读取与改口) · [评测总览](../reports/benchmark-overview.md) · [复算逐题数据](#用-csv-复算-asynctool) · [上游环境](#使用固定版-asynctool) · [财报与写入](#合成财报和写入) · [离线验收](#离线验收) · [文档索引](#文档索引)

## 按需安装

| 安装范围 | 从仓库根目录执行 | 可用入口 |
| --- | --- | --- |
| 核心 SDK | `uv sync --locked --no-dev` | `Agent`、`Session` 和轨迹回放 |
| SDK 和浏览器演示 | `uv sync --locked --no-dev --extra web` | `playground` |
| SDK 和 [streampilot-evaluation](../packages/evaluation/pyproject.toml) | `uv sync --locked --no-dev --extra reports` | `demo`、`manifest`、`evaluate`、`report`、`replay`、`view`、`integration demo/verify` |
| SDK 和 [streampilot-benchmarks](../packages/benchmarks/pyproject.toml) | `uv sync --locked --no-dev --extra benchmarks` | `benchmarks`、`integration manifest/evaluate/compare` |

安装后用 `uv run --no-sync streampilot --help` 查看命令。多个可选组可以叠加，`serve` 需要 `web` 和 `reports`。运行 `uv build --all-packages` 可构建三个同版本的发行包。各包沿用 `streampilot.*` 导入路径，发布时须同时提供三个 wheel，才能按可选组解析依赖。

## 历史版本边界

**读旧轨迹。** 当前 [回放器](event-runtime.md#导出与回放) 仍接受 `streampilot.events.v1`。只有旧轨迹里的 `evidence.reused` 和 `evidence.rejected` 会参与历史输入编号校验。一次补充指令只能引用上一版成功读取或已复用的记录，每条只能处理一次。`evidence.invalidated` 只能撤销本版已复用的证据。回放不会调用模型、工具或恢复写入权限。

**重跑旧策略。** 当前 SDK 已移除跨版本读取复用。涉及旧策略的 M3、AsyncTool 改口实验和可靠性检查中的旧复用场景使用 [独立归档](../eval/archived_sdk.py) 加载提交 `3de97f9` 的 Python 源码。该归档只用于历史评测，不进入安装的 wheel。旧报告中的复用数据不能用来说明当前 SDK 的行为。

**核对旧报告。** Prefix 和 Pi 的部分评测还依赖当时的源码哈希和函数行号。[历史复核脚本](../scripts/replay_pre_progress.sh)在临时目录恢复[拆分依赖前的锁文件和模块](../eval/pre-slim.tar.gz)，再按原清单校验。AsyncTool 的 completion 实验还会恢复[采集时的 Agent 和实验代码](../eval/completion.tar.gz)。`uv run --offline --frozen pytest -q tests/test_pi_adaptive.py` 会在临时目录中复算 Pi 的归档结果。

## 流式读取与改口

```bash
uv run --frozen python eval/stream_01.py --timeline
uv run --frozen python eval/agent_02.py --verify reports/m2-agent/agent-02.jsonl
uv run --frozen python eval/agent_02.py --transfer --verify reports/m2-agent/transfer.jsonl
mkdir -p runs
uv run --frozen python eval/m3_report.py reports/m3 --out runs/agent-replay.html
```

- [流式旅行查询](../reports/p05-idle/README.md)使用固定输出。第一轮生成结束前，前两个查询已启动。第二轮收到结果后回答。核对时间线中的 `tool.started` 和 `last.delta`。固定输出只能验证事件顺序。
- [换工具名和业务领域](../reports/m2-agent/README.md)重放 Qwen4 记录。开发题 `clarify-fr` 有一次漏查，完成校验拦截了错误答案。预期显示一条 `FAIL`。图书目录组用 `--transfer`。
- [改口和单次写入](../reports/m3/README.md)生成 43 组并排时间线。在本机浏览器打开 `runs/agent-replay.html`，或下载[已生成的页面](../reports/m3/replay.html)。对照「A 较慢」「A 版本变化」和「提交后丢失回执」。

## 只用项目依赖复核

| 要检查的行为 | 在仓库根目录运行 |
|---|---|
| [JSONL 和 Native 的调度、回执与恢复](event-runtime.md#切换模型协议)，使用虚拟时钟 | `uv run --offline --frozen python eval/architecture_fixtures.py --compare-protocols` |
| [结构错误、漏步和重试](../reports/handoff/README.md#修复后的回放和重试) | `uv run --frozen python eval/guarded_handoff.py` |
| [补做明确声明的步骤](event-runtime.md#让模型补做缺失步骤)，只复核已筛出的 5 条记录 | `uv run --frozen python eval/step_completion.py` |
| [传值提示](../reports/handoff/README.md)的 48 道新题 | `bash scripts/verify_handoff.sh novel` |
| [只读监控](event-runtime.md#只读监控)的[告警与漏报](../reports/m4/README.md) | `uv run --frozen python eval/heartbeat_01.py` |
| [仓库检查与符号定位](../reports/m6-full/reproduce.md) | `python3 scripts/verify_m6_full.py --study repo` |
| [自适应部分唤醒](../reports/adaptive/README.md) | `bash scripts/replay_pre_progress.sh .venv/bin/python -P eval/adaptive_report.py --verify` |
| [KV 前缀缓存](../reports/prefix/README.md) | `bash scripts/replay_pre_progress.sh .venv/bin/python -P eval/prefix_report.py --verify` |
| [结构约束和回执引用](../reports/references/README.md) | `bash scripts/replay_pre_progress.sh .venv/bin/python -P eval/reference_report.py --verify` |
| [工具定义与协议](../reports/tool-description/README.md)的 408 条会话 | `uv run --frozen python reports/tool-description/verify.py` |
| [AsyncTool 原生函数调用](../reports/asynctool-native/README.md)的 2,848 条会话 | `python3 eval/asynctool_native_report.py` |
| [逐会话隔离的延迟复测](../reports/final-benchmark/reproduce.md)，从 CSV 重算 712 对 | `python3 eval/asynctool_native_report.py --root reports/final-benchmark/isolated --delayed-only` |
| [通用 SDK 与原生并行调用](../reports/final-benchmark/sdk-plan.md)，从 CSV 重算 240 条会话 | `python3 eval/sdk_native_report.py` |
| [写入故障与会话隔离](../reports/final-benchmark/reliability.json)，重新执行 30 个用例 | `uv run --offline --frozen python eval/reliability_matrix.py` |

应用可以通过 [`guarded_agent`](event-runtime.md#按声明检查只读调用) 指定必做步骤和依赖，按需启用 `retry_missing=True` 和 [`references=True`](event-runtime.md#引用完整回执值)。这些检查只能核对已声明的条件。应用仍要验证转换结果和业务状态。

### 用 CSV 复算 AsyncTool

**原生函数调用**使用独立的[逐题数据](../reports/asynctool-native/outcomes.csv)。运行 `python3 eval/asynctool_native_report.py` 可复算两组配对结果、错误完成数、调用量、token 和实际耗时。要逐轮重建请求并用上游评分器核对，请按[回放说明](../reports/asynctool-native/reproduce.md)操作。

**历史 JSON 文本调用**使用另一批实测记录。两种协议各自比较直接调用和 v3，不能跨批次推断协议优劣。

以下命令只读仓库内的[基线题序](../reports/benchmarks/asynctool-tasks.csv)和[逐题记录](../reports/benchmarks/guard-v3/online/outcomes.csv)。用任务 ID 和延迟条件配对，只选 `baseline` 和 `v3`。先看全量，再跳过前 112 道调试题。最后单列延迟组双方都通过的任务。

```bash
python3 - <<'PY'
import csv
from math import comb
from pathlib import Path

root = Path("reports/benchmarks")
with (root / "asynctool-tasks.csv").open(encoding="utf-8") as file:
    tasks = [row["task"] for row in csv.DictReader(file)]
with (root / "guard-v3/online/outcomes.csv").open(encoding="utf-8") as file:
    rows = {
        (row["delay"], row["policy"], row["task"]): row
        for row in csv.DictReader(file) if row["policy"] in {"baseline", "v3"}
    }
assert len(set(tasks)) == len(tasks) == 712 and len(rows) == 4 * len(tasks)

def compare(pairs):
    def values(metric, side):
        return [int(pair[side][metric]) for pair in pairs]

    for metric in (
        "passed", "subtasks_passed", "calls", "repeated_calls",
        "turns", "input_tokens", "damaged_subtasks",
    ):
        before, after = (values(metric, side) for side in (0, 1))
        print(metric, sum(before), "→", sum(after))
        if metric in ("passed", "calls"):
            up = sum(b > a for a, b in zip(before, after))
            down = sum(b < a for a, b in zip(before, after))
            n = up + down
            p = min(1, 2 * sum(comb(n, k) for k in range(min(up, down) + 1)) / 2**n)
            print("  增加 / 减少 / 持平", up, down, len(pairs) - n, f"p = {p:.3g}")
    writes = [
        sum(values("duplicate_events", side)) - sum(values("retry_events", side))
        for side in (0, 1)
    ]
    print("排除重试的重复事件写入", writes[0], "→", writes[1])

for delay in ("0", "1"):
    pairs = [(rows[delay, "baseline", task], rows[delay, "v3", task]) for task in tasks]
    print("延迟轮数", delay, "全量")
    compare(pairs)
    print("跳过前 112 题")
    compare(pairs[112:])
    if delay == "1":
        print("延迟组均通过")
        compare([(a, b) for a, b in pairs if a["passed"] == b["passed"] == "1"])
PY
```

延迟组全量调用应为 7,807 → 5,694，双方都通过的 200 题为 2,010 → 1,491。整题通过使用双侧精确 McNemar 检验，调用数使用双侧符号检验。上述计算仅复核表内统计，无法验证模型原始输出。完整的[上游重放](../reports/asynctool-v3.md#复核)还需要采集时保留的本地记录。

## 使用固定版 AsyncTool

只在需要上游执行器和评分器时，按 [AsyncTool 说明](asynctool.md)准备独立环境。首次运行下面的准备命令会下载固定版本和依赖。

```bash
uv run --frozen python -m streampilot benchmarks prepare --suite asynctool
```

准备好后，可分别运行以下离线复核。脚本在需要时用归档的旧版本重建采集时的行为。

| 归档 | 复核命令 |
|---|---|
| [改口时隔离旧回执](../reports/asynctool-revision/README.md) | `bash scripts/verify_asynctool_revision.sh` |
| [任务进度与跨轮去重](../reports/asynctool-progress/README.md) | `bash scripts/verify_asynctool_revision.sh progress` |
| [补做缺项](../reports/asynctool-completion/README.md) | `bash scripts/verify_asynctool_revision.sh completion` |
| [E1 协议和调度对照](../reports/protocol-e1/ordered/README.md) | `bash scripts/verify_ordered_e1.sh` |
| [传值提示的 488 条会话](../reports/handoff/README.md) | `bash scripts/verify_handoff.sh` |
| [M6 全量、仓库与单客户端对照](../reports/m6-full/README.md) | `python3 scripts/verify_m6_full.py` |

另见 [AsyncTool 与 SWE-Shift 场景复测](../reports/scenario-check/README.md)。两套上游评测各有独立的执行器和评分规则。

## 合成财报和写入

用户在报表生成途中改口时，哪些读取还能复用，哪些结果必须隔离？这组实验用合成财报生成可溯源的 XLSX，再独立核对每次发布、写入和复用。它和 Agent 会话的写入路径共用持久化协调器。通用 Agent 的指令、推理和读取仍在内存中调度。

[打开三条离线回放](../reports/demo/replay.html) · [查看工作簿](../reports/demo/report.xlsx) · [验收与实测边界](../reports/acceptance.md) · [历史规格 v1.0](archive/StreamPilot-Spec-v1.0.md)

### 跑通一条改口

每次演示和导出请使用新路径。

```bash
uv run --frozen python -m streampilot demo --case report-switch-01.B --out runs/one
uv run --frozen python -m streampilot view --run-dir runs/one --out runs/one.html
```

在浏览器中直接打开 `runs/one.html`。选择 **U3**，查看 AMD-25 被隔离、NVDA-25 被接纳的原因。最终明细保留 NVDA 2025 和 Intel 2024、2025。NVDA 2024 仅作同比证据，营收同比为 20%，最新年营收均值为 105 U，原备注保留。加 `--reverse` 可交换回调顺序。加 `--clarify` 会等待用户补充信息，且不会发布。

### 财报改口的处理流程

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

### 离线检查下一步动作

运行 `uv run --frozen python eval/progress_03.py`，查看异步调度器实际交付的节点和代次。联系人查询 B1 还在途中时，调度器先读取目录 C。重复回执不会触发额外工作。查询失败时阻塞，改收件人后隔离旧 B1，复用文件 A 和目录 C。只有新联系人通过核验，才会生成本地草稿 B2。

运行 `uv run --frozen pytest -q tests/test_progress_session.py tests/test_extended.py` 检查乱序回执、修订和 E2 自动等待。另可用 `eval/progress_01.py` 查看逐步判定，用 `eval/integration_baseline.py` 复算历史切分。安装固定版 AsyncTool 后可按[集成草案 §12.2.1](../StreamPilot-Spec-v2.0-draft.2.md#1221-本工作区新增的离线入口) 复核 R8 等待时的模型请求次数。

上述调度实验使用内存状态。目标、授权和校验规则由实验适配器提供。默认财报和 v3 策略保持原行为。

### 撤回发送与丢回执

[打开四条时间线](../reports/delivery-switch-01/replay.html) · [查看工作簿](../reports/delivery-switch-01/report.xlsx) · [验收记录](../reports/delivery-switch-01/verdict.json) · [运行清单](../reports/delivery-switch-01/manifest.json)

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

`verify` 另用源码和 pytest 运行 [P0 专项检查](../StreamPilot-Spec-v2.0-draft.2.md#123-离线集成入口)，输出 `checks.log`、`checks.xml` 和 `verdict.json`。完整回归见[离线验收](#离线验收)。本地写入使用独立 SQLite 服务，仅支持模拟收件箱契约。不连接真实邮箱。

### E0 与 E2 配对实验

[实测与复核方法](../reports/p05/README.md) · [调度提示和重复拦截](../reports/p05/E0/report.md) · [模型等待和自动等待](../reports/p05/E2/report.md) · [审查记录](../reports/p05/review.md)

[扩展协议保留实验](../reports/p05-idle/README.md)另用 20 道合成题，区分自动释放回执和删除模型等待指令的影响。该实验每轮只接受一个动作。流式多调用使用[独立示例](#流式读取与改口)验证。

在 GB10 上用 Qwen4-35B-A3B 运行 4 个合成任务，每题重复 3 次。E0 比较调度提示和精确重复拦截，E2 检查自动等待的实际模型请求数。两项实验共用模拟收件箱。每次写入都需核对公开授权，关闭重复拦截时也要核对。开发样本与原版 AsyncTool 成绩分列，v3 默认行为不变。

按[集成草案 §12.3.1](../StreamPilot-Spec-v2.0-draft.2.md#1231-e0-与-e2-配对开发实验)冻结新清单并在线运行。只核查已存证据时可在本机运行以下命令，无需模型。

```bash
uv run --frozen python -m streampilot integration compare \
  --experiment E2 --manifest reports/p05/E2/manifest.json --results reports/p05/E2 --out runs/recheck-E2
```

### 重跑开发集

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

## 离线验收

首次安装和构建会准备依赖，后续检查禁用 uv 联网。

```bash
uv sync --locked
uv build --all-packages --wheel
(
    set -e
    export UV_OFFLINE=1
    uv run --frozen ruff check src packages tests examples eval/transfer.py reports/tool-description/verify.py
    uv run --frozen ruff format --check src packages tests examples eval/transfer.py reports/tool-description/verify.py
    uv run --frozen python reports/tool-description/verify.py
    uv run --frozen pytest -q
    bash scripts/verify_release.sh
)
```

[CI](../.github/workflows/offline.yml) 先准备依赖，再执行上述离线检查。[发布脚本](../scripts/verify_release.sh)从源码包构建 wheel，检查三个 wheel 的文件路径没有冲突，并在独立临时环境中检查最小 SDK、Web 演示、财报评测、基准和完整安装。源码包保留 SDK 示例与演示资源。测试、评测脚本、历史报告和 Pi 集成留在 Git 仓库，复核实验时请使用完整仓库。

可选 Chromium 检查见[回放说明](replay-view.md)与[购物站说明](ib-shopping.md)。

已安装对应 Chromium 时，可用 Playwright 检查交互演示在桌面和窄屏下的改口、重启、原目标和事件列表。Playwright 是可选依赖。没有安装时，默认测试会跳过浏览器用例。

```bash
uv run --frozen --with playwright==1.64.0 python -m pytest -q tests/test_playground_cli.py
```

## 文档索引

| 目标 | 入口 |
|---|---|
| 接入会话和工具 | [运行时指南](event-runtime.md) · [会话源码](../src/streampilot/agent/session.py) · [早期评审](event-runtime-v0.1-review.md) |
| 连接本地模型 | [Qwen4 服务](qwen4.md) · [模型配置与记录](models.md) · [生成中改口](duplex-dev.md) |
| 比较不同调度方式 | [M6 虚拟时钟](../reports/m6/README.md) · [首轮暂停记录](../reports/eryx-32/README.md) · [两轮 320 条会话](../reports/eryx-mini/README.md) · [随机回执与评分](../reports/m6/README.md#随机回执与评分) · [全量结果](../reports/m6-full/README.md) |
| 评测工具延迟和任务中途变化 | [AsyncTool](asynctool.md) · [SWE-Shift](swe-shift.md) · [配对方法](benchmark-contrast.md) · [早期试跑](../reports/benchmarks.md) · [全量基线](../reports/benchmarks-full.md) |
| 追溯错误和策略变化 | [失败归因](../reports/benchmark-failures.md) · [v2 在线对照](../reports/benchmark-guard-live.md) · [v3 全量与重复写入](../reports/asynctool-v3.md) |
| 核验外部协议和场景 | [Async-RBench](async-rbench.md) · [InterruptBench 购物子集](ib-shopping.md) |
| 管理财报任务 | [异步运行时](async-runtime.md) · [版本接口](version-restart.md) · [恢复与对账](runtime.md) · [本地实验命令](experiments.md) |
| 追溯财报和写入证据 | [规划与意图校验](planning.md) · [独立证据](evidence.md) · [统计方法](reports.md) · [历史验收](../reports/acceptance.md) |

[Pi SDK 接入](../integrations/pi/README.md)另外要求 Node.js 22.19 或更新版本。按接入说明安装依赖后，运行 `npm --prefix integrations/pi run demo`，用内存中的 SSE 数据比较串行、原生并行和流式提前读取，以及 Python 冷启动和会话复用。另见 [Qwen4 同步与错峰对照](../reports/eryx-32/pi.md)。

历史实验中的本地模型别名 `local` 对应 Qwen4。财报和写入都使用模拟数据。发布物和回放可能含用户原文及备注，分享前请检查内容。
