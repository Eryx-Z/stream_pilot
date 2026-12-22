# 复核异步执行效率和可靠性

从仓库根目录运行。[方案](plan.md)和 [SDK 题目设计](sdk-plan.md)分别在对应采集前固定。已有的在线回包可以离线检查。下文仅最后一节会重新请求模型。

[查看结果与限制](README.md) · [重算表格](#重算表格和故障用例) · [重放模型回复](#用发布包重放)

## 重算表格和故障用例

两个统计脚本使用 Python 标准库。故障注入使用已安装项目的 Python 3.12，只在临时目录操作合成记录。不要使用 `python -O`，故障用例依赖断言。

```bash
python3 eval/asynctool_native_report.py --root reports/final-benchmark/isolated --delayed-only
python3 eval/sdk_native_report.py
uv run --offline --frozen python eval/reliability_matrix.py
```

- [AsyncTool 逐题数据](isolated/outcomes.csv)检查两组各 712 题，按题号配对，重算通过、错误完成、调用、重复、用量和耗时差。[完整统计](isolated/summary.json)另列双方通过、去掉前 112 题、去掉发帖子任务三种子集。
- [SDK 逐会话数据](sdk/outcomes.csv)检查每题四个条件、首轮输入及慢编号位置。按延迟条件独立重算[统计](sdk/summary.json)。`slow_index` 从 0 开始。`lead` 是首个读取先于首轮流结束的秒数，未提前时为 0。`gap` 是首轮流结束至下一次请求的秒数，无第二轮时填 0 并排除出间隔均值。
- [写入用例](../../eval/write_faults.py)检查写入请求、独立 SQLite 服务记录、最终值、版本和本地确认。进程故障通过子进程在交付前或交付后直接退出触发。请求超时在交付边界注入 `TimeoutError`。[会话用例](../../eval/session_faults.py)用事件闸门控制返回顺序，对照实际读取和可见结果。每次都重新执行，再逐项比对[记录](reliability.json)。

SDK 的 `correct` 只检查数组内容，`strict` 还要求四个编号各成功读取一次，并正常完成。下列命令可从记录核对答案正确但被拒绝的 74 条会话。所有编号均来自应用授权的四个编号。

```bash
python3 - <<'PY'
import csv, gzip, json
from collections import Counter
from pathlib import Path

root = Path("reports/final-benchmark/sdk")
counts = Counter()
with (root / "outcomes.csv").open() as f, gzip.open(root / "sessions.jsonl.gz") as tape:
    for row, record in zip(csv.DictReader(f), map(json.loads, tape), strict=True):
        assert all(row[k] == record["job"][k] for k in ("case", "profile", "policy"))
        if row["correct"] == "1" and row["strict"] == "0":
            keys = [r["key"] for r in record["calls"]]
            assert len(set(keys)) == 4 < len(keys)
            counts[len(keys)] += 1
assert counts == {7: 1, 8: 73}
print(counts)
PY
```

SDK 的 `incomplete` 表示该会话提前关闭的模型流数。触及工具上限的 8 条 C 会话中，最后一个请求没有返回用量。CSV 的 token 列仅累计实际收到的明细。[服务计数](sdk/evidence.json)里的 `unaccounted_input` 和 `unaccounted_output` 是服务总量与明细之差，不分摊到单题。[统计](sdk/summary.json)的 `complete_usage` 仅比较双方用量明细都完整的题。汇总两种延迟时可用服务总量减去 B 的完整用量求得 C 的总量。其他指标保留全部会话。

## 用发布包重放

使用 Linux 和 Python 3.12，按[项目说明](../../docs/reproduction.md)准备项目依赖。若需重放 AsyncTool，还要准备[固定版本和上游虚拟环境](../../docs/asynctool.md)。首次安装依赖可能需要联网。重建时保持源码、版本和顶层 README 一致，回放会核对 wheel、实际导入的 Python 文件和评测方案。下列环境变量只在这一组命令中使用。

```bash
work=$(mktemp -d)
uv build --wheel --offline --out-dir "$work"
wheel="$work/streampilot-1.0.0-py3-none-any.whl"
sha256sum "$wheel"
uv pip install --offline --no-deps --python .venv/bin/python --target "$work/package" "$wheel"
export PYTHONPATH="$work/package:$PWD/eval" PYTHONHASHSEED=10 PYTHONNOUSERSITE=1
export PYTHONDONTWRITEBYTECODE=1 PYTHON_DOTENV_DISABLED=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
sdk="$PWD/.venv/bin/python"
at="$PWD/runs/benchmarks/asynctool/.venv/bin/python"
"$sdk" -P eval/reliability_matrix.py
"$sdk" -P eval/sdk_native_audit.py --wheel "$wheel"
"$at" -P eval/asynctool_isolated_audit.py --wheel "$wheel" --controls
"$at" -P eval/asynctool_isolated_audit.py --wheel "$wheel"
```

[SDK 回放](../../eval/sdk_native_audit.py)按记录的回执顺序重建每轮输入，用公开原生协议重解码[事件流](sdk/sessions.jsonl.gz)，核对输入摘要、读取授权、延迟、响应内容、答案和[服务计数](sdk/evidence.json)。模型只接收用户问题、工具定义和公开快照。合成数据和正确答案保存在评测端。

[AsyncTool 回放](../../eval/asynctool_isolated_audit.py)用[模型回包](isolated/turns.jsonl.gz)从头执行模拟器和上游评分器，核对请求摘要、轨迹、停止原因、评分和[服务计数](isolated/evidence.json)。采集时每条会话独立派生一次子进程，父进程不运行模拟任务。归档中的进程号按 CSV 行序存放。重放也逐会话使用新进程，无需重建旧轮次的工作进程分配。参考与直接结束对照单独运行，不进入模型成绩。两项回放均沿用实测用时。

## 重新采集

只有需要新一轮在线推理时才运行。沿用上一节的环境变量。在回环地址 `127.0.0.1:18086` 提供与归档一致的 vLLM 服务，需支持 Chat Completions、Responses、模型信息、版本和指标。请确保服务起止空闲、测量期间没有其他请求。两个采集器依次执行。下面的命令会写入新的临时目录。

```bash
raw=$(mktemp -d)
mkdir "$raw/isolated" "$raw/sdk"
"$sdk" -P eval/sdk_native.py "$raw/sdk" --wheel "$wheel"
"$at" -P eval/vllm_sample.py "$raw/isolated/server-1.jsonl" \
  "$at" -P eval/asynctool_isolated.py "$raw/isolated" --wheel "$wheel"
"$sdk" -P eval/vllm_sample.py "$raw/sdk/server-1.jsonl" \
  "$sdk" -P eval/sdk_native.py "$raw/sdk" --wheel "$wheel" --live
"$at" -P eval/asynctool_isolated_audit.py --wheel "$wheel" \
  --publish "$raw/isolated" --root "$raw/isolated-report"
"$sdk" -P eval/sdk_native_audit.py --wheel "$wheel" \
  --publish "$raw/sdk" --root "$raw/sdk-report"
```

在线重新生成的输出和计时会受共享批次、缓存和硬件影响。归档脚本要求一个完整采样窗口，不能直接合并多次中断后的服务计数。
