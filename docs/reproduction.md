# 离线复核与历史实验

在仓库根目录使用 Python 3.12 和 `uv sync --locked` 安装完整开发环境。下列复核命令不请求模型。安装项目、Pi 或固定版本的 AsyncTool 时可能需要联网。导出文件和运行目录请使用新路径。

[运行时示例](#流式读取与改口) · [评测总览](../reports/benchmark-overview.md) · [复算逐题数据](#用-csv-复算-asynctool) · [上游环境](#使用固定版-asynctool) · [写入恢复](runtime.md) · [离线验收](#离线验收) · [文档索引](#文档索引)

## 按需安装

| 安装范围 | 从仓库根目录执行 | 可用入口 |
| --- | --- | --- |
| 核心 SDK | `uv sync --locked --no-dev` | `Agent`、`Session` 和轨迹回放 |
| SDK 和浏览器演示 | `uv sync --locked --no-dev --extra web` | `playground` |
| SDK 和 [streampilot-benchmarks](../packages/benchmarks/pyproject.toml) | `uv sync --locked --no-dev --extra benchmarks` | `benchmarks`、`integration manifest/evaluate/compare` |

运行 `uv run --no-sync streampilot --help` 查看命令。`uv build --all-packages` 构建 SDK 和基准扩展，二者共用 `streampilot.*` 导入路径。

## 历史版本边界

**冻结版为 `f999e2a`**，本地标签为 `archive/full-f999e2a`。本仓库保留原始报告与数据。历史报告中的源码链接、命令、配置和实测结论对应采集时的版本。需要财报工作流、旧 SDK 或按源码哈希复核时，在独立目录中使用冻结版的说明。

```bash
git worktree add --detach ../stream-pilot-archive f999e2a
cd ../stream-pilot-archive
uv sync --locked
```

主线不再提供财报发行包及其 HTTP 服务、计划、工作簿发布和报告复算命令。使用旧环境时，建议用 `uv sync --locked` 同步依赖，避免混装旧扩展。保留的 Web 演示只使用内存中的 Agent 和模拟读取。

**SDK 迁移。** 删除传给构造器的 `context_mode`、`async_prefill`、`wake_on_partial`、`partial_grace_s`、`block_tokens` 和 `local_token_count`。用 `agent.start` 启动会话，用 `session.events()` 观察事件。JSONL 和 Native 统一使用[追加输入](event-runtime.md#追加输入)，不再生成 `pending` 和 `in_progress`。vLLM 预热改用独立的 [AsyncPrefill](event-runtime.md#异步预热) 协议。复核旧请求哈希请使用采集时的代码，切换 Append 前的版本为 `e0d7c38`。Pi 接入需移除 `prefill` 选项。

**回放与恢复。** 普通 `streampilot.events.v1` 轨迹仍可读取。含 `evidence.*`、部分唤醒或在途读取期间启动下一轮推理的旧轨迹会被拒绝。请在冻结版复核，保留原始文件。旧库的未决写入仍可[对账](runtime.md)，旧计划无法取得新授权。

**评测接口。** `streampilot.planning`、`streampilot.execution.decisions` 和 `streampilot.adapters` 已迁至基准扩展。运行 [progress_01.py](../eval/progress_01.py)、复核 [Async-RBench](async-rbench.md#离线复核) 或直接使用这些模块时，请[安装基准扩展](#按需安装)，导入路径不变。核心 SDK 仍提供 `streampilot.Limits` 和 `streampilot.agent.TaskProgress`。

AsyncTool 和 SWE-Shift 使用的 `EvidencePlan.install(steps)` 不再返回变更原因。适配器自行检查回执内容，调用 `accept(ticket)` 只确认对应步骤已经收到回执。已过期、重复或来自其他计划的票据仍会被拒绝。

新运行的流式实验默认写入 `runs/stream/`。运行 `eval/reference_study.py` 和 `eval/reference_report.py` 时，请用 `--root` 指定同一个实验目录，避免覆盖历史数据。

## 流式读取与改口

```bash
uv run --frozen python eval/stream_01.py --timeline
uv run --frozen pytest -q tests/test_agent_session.py tests/test_agent_runtime.py
```

- [流式旅行查询](../reports/p05-idle/README.md)使用固定输出。第一轮生成结束前，前两个查询已启动。第二轮收到结果后回答。核对时间线中的 `tool.started` 和 `last.delta`。固定输出只能验证事件顺序。

## 只用项目依赖复核

| 要检查的行为 | 在仓库根目录运行 |
|---|---|
| [JSONL 和 Native 的调度、回执与恢复](event-runtime.md#切换模型协议)，使用虚拟时钟 | `uv run --offline --frozen python eval/architecture_fixtures.py --compare-protocols` |
| [结构错误、漏步和重试](../reports/handoff/README.md#修复后的回放和重试) | `uv run --frozen python eval/guarded_handoff.py` |
| [工具定义与协议](../reports/tool-description/README.md)的 408 条会话 | `uv run --frozen python reports/tool-description/verify.py` |
| [AsyncTool 原生函数调用](../reports/asynctool-native/README.md)的 2,848 条会话 | `python3 eval/asynctool_native_report.py` |
| [逐会话隔离的延迟复测](../reports/final-benchmark/reproduce.md)，从 CSV 重算 712 对 | `python3 eval/asynctool_native_report.py --root reports/final-benchmark/isolated --delayed-only` |
| [通用 SDK 与原生并行调用](../reports/final-benchmark/sdk-plan.md)，从 CSV 重算 240 条会话 | `python3 eval/sdk_native_report.py` |
| [写入故障与会话隔离](../eval/reliability_matrix.py)，16 个写入场景和 10 个会话场景 | `uv run --offline --frozen python eval/reliability_matrix.py` |
| [Qwen4 补测](../reports/qwen4-eryx-20261228/README.md)，从归档汇总复核五张表 | `python3 reports/qwen4-eryx-20261228/verify.py` |
| [双会话改口延迟、读取吞吐量与内存峰值](session-latency.md)，使用本地模拟工具 | `uv run --offline --frozen python eval/session_latency.py --runs 9` |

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

## E0 与 E2 配对实验

[实测与复核方法](../reports/p05/README.md) · [调度提示和重复拦截](../reports/p05/E0/report.md) · [模型等待和自动等待](../reports/p05/E2/report.md) · [审查记录](../reports/p05/review.md)

[扩展协议保留实验](../reports/p05-idle/README.md)另用 20 道合成题，区分自动释放回执和删除模型等待指令的影响。该实验每轮只接受一个动作。流式多调用使用[独立示例](#流式读取与改口)验证。

在 GB10 上用 Qwen4-35B-A3B 运行 4 个合成任务，每题重复 3 次。E0 比较调度提示和精确重复拦截，E2 检查自动等待的实际模型请求数。两项实验共用模拟收件箱。每次写入都需核对公开授权，关闭重复拦截时也要核对。开发样本与原版 AsyncTool 成绩分列，v3 默认行为不变。

核查已存证据时可在本机运行以下命令，无需模型。

```bash
uv run --frozen python -m streampilot integration compare \
  --experiment E2 --manifest reports/p05/E2/manifest.json --results reports/p05/E2 --out runs/recheck-E2
```

## 离线验收

首次安装和构建会准备依赖，后续检查禁用 uv 联网。

```bash
uv sync --locked
uv build --all-packages --wheel
(
    set -e
    export UV_OFFLINE=1
    uv run --frozen ruff check src packages tests examples reports/tool-description/verify.py
    uv run --frozen ruff format --check src packages tests examples reports/tool-description/verify.py
    uv run --frozen python reports/tool-description/verify.py
    uv run --frozen pytest -q
    bash scripts/verify_release.sh
)
```

[CI](../.github/workflows/offline.yml) 先准备依赖，再执行离线检查。[发布脚本](../scripts/verify_release.sh)从源码包构建两个 wheel，检查文件冲突，在仓库外验证最小 SDK、Web 演示、基准扩展和组合安装，并复核协议与配对实验。

可选 Chromium 检查见[购物站说明](ib-shopping.md)。

已安装对应 Chromium 时，可用 Playwright 检查交互演示在桌面和窄屏下的改口、重启、原目标和事件列表。Playwright 是可选依赖。没有安装时，默认测试会跳过浏览器用例。

```bash
uv run --frozen --with playwright==1.64.0 python -m pytest -q tests/test_playground_cli.py
```

## 文档索引

| 目标 | 入口 |
|---|---|
| 接入会话和工具 | [运行时指南](event-runtime.md) · [会话源码](../src/streampilot/agent/session.py) · [早期评审](event-runtime-v0.1-review.md) |
| 连接本地模型 | [Qwen4 服务](qwen4.md) |
| 比较不同调度方式 | [M6 虚拟时钟](../reports/m6/README.md) · [首轮暂停记录](../reports/eryx-32/README.md) · [两轮 320 条会话](../reports/eryx-mini/README.md) · [随机回执与评分](../reports/m6/README.md#随机回执与评分) · [全量结果](../reports/m6-full/README.md) |
| 评测工具延迟和任务中途变化 | [AsyncTool](asynctool.md) · [SWE-Shift](swe-shift.md) · [配对方法](benchmark-contrast.md) · [早期试跑](../reports/benchmarks.md) · [全量基线](../reports/benchmarks-full.md) |
| 追溯错误和策略变化 | [失败归因](../reports/benchmark-failures.md) · [v2 在线对照](../reports/benchmark-guard-live.md) · [v3 全量与重复写入](../reports/asynctool-v3.md) |
| 核验外部协议和场景 | [Async-RBench](async-rbench.md) · [InterruptBench 购物子集](ib-shopping.md) |
| 管理持久化写入 | [恢复与对账](runtime.md) |

[Pi SDK 接入](../integrations/pi/README.md)另外要求 Node.js 22.19 或更新版本。按接入说明安装依赖后，运行 `npm --prefix integrations/pi run demo`，用内存中的 SSE 数据比较串行、原生并行和流式提前读取，以及 Python 冷启动和会话复用。另见 [Qwen4 同步与错峰对照](../reports/eryx-32/pi.md)。

[原生 Pi 的 AsyncTool 对照](../reports/pi-asynctool-20261228/README.md)对同一批 48 题分别测即时与延迟回执。运行 `python3 reports/pi-asynctool-20261228/verify.py` 复算配对统计并核对服务端计数。[逐轮复核](../reports/pi-asynctool-20261228/reproduce.md)还可以通过上游模拟器重判，或用 Pi 验证工具参数。

[原生 Pi 与 StreamPilot 的实测](../reports/pi-native-20261228/README.md)包含 768 场受控读取和 48 场历史缺陷修复。在仓库根目录运行 `uv run --offline --frozen python reports/pi-native-20261228/verify.py` 核对服务端用量与上游测试记录，运行 `uv run --offline --frozen pytest -q tests/test_pi_coding_report.py` 复算编程成绩。重新生成补丁或执行隐藏测试请按[采集与重判说明](../eval/pi_coding/README.md)准备环境。
