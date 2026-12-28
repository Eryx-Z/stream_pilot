# 复核 Pi 的 AsyncTool 实验

在仓库根目录执行。[实验报告](README.md)列出评分和限制。[方案](plan.json)记录依赖源码摘要、模型设置和执行顺序。每个条件包含 48 题，每题两组。离线检查均不请求模型。

## 只复算表格

以下两条命令仅使用 Python 标准库。第一条检查 192 条会话的覆盖、顺序、首轮公共请求摘要、逐轮用量和 vLLM 计数增量，并将复算结果与存档比较。第二条打印全部配对统计。

```bash
r=reports/pi-asynctool-20261228
python3 "$r/verify.py"
python3 eval/pi_asynctool_report.py "$r"
```

## 按保存的决策重新判分

使用 Linux、Python 3.12、uv 和 Node.js 22.19 以上版本。本次采集使用 Python 3.12.13 和 Node.js 22.23.3。首次安装依赖和[固定上游源码](../../docs/asynctool.md)可能需要联网。已准备好环境时可跳过以下安装步骤。

```bash
uv sync --locked
uv run --frozen python -m streampilot benchmarks prepare --suite asynctool
npm --prefix integrations/pi ci --ignore-scripts
npm --prefix integrations/pi run check
npm --prefix integrations/pi test
```

后续命令在同一个 Bash 会话内执行。第一项复核为每条会话启动独立 Python 进程，按存档的 Pi 决策重新执行模拟工具、v3 和上游评分器，逐轮验证发往 Pi 的消息摘要，比较每条会话的全部结果。时间沿用采集值。另两项调用 Pi 的原生参数校验器，分别检查 712 题参考动作和本次实际决策。

```bash
set -euo pipefail
umask 077
r=reports/pi-asynctool-20261228
py="$PWD/runs/benchmarks/asynctool/.venv/bin/python"
export PYTHONPATH="$PWD/src:$PWD/packages/benchmarks/src:$PWD/eval"
export PYTHONHASHSEED=10 PYTHON_DOTENV_DISABLED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONNOUSERSITE=1
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
"$py" -P eval/pi_asynctool_tape.py "$r"
"$py" -P eval/pi_asynctool_schema.py | cmp - "$r/schema.json"
"$py" -P eval/pi_asynctool_schema.py --turns "$r/turns.jsonl.gz" | cmp - "$r/validation.json"
```

[逐轮记录](turns.jsonl.gz)保存 Pi 解析出的调用、校验后的参数、请求和消息摘要、停止原因、用量和耗时。每行按题库下标、组别、延迟索引。文件不含原始 SSE、完整请求或工具回执。离线复核无法重新解析原始网络流，也无法重新测量推理耗时。

## 验证题单和评分器

以下命令使用项目 CLI 独立抽取同一题单，并直接跑上游正负对照。对照绕过模型和 Pi，不计入模型实验。核对各目录的 `summary.json` 和[对照摘要](controls.json)。

```bash
d=$(mktemp -d "$PWD/runs/pi-asynctool.XXXXXXXX")
(
  unset PYTHONPATH
  uv run --offline --frozen python -m streampilot benchmarks asynctool sample \
    --seed 20261228 --size 48 --out "$d/sample"
  cmp "$d/sample/manifest.json" "$r/sample.json"
  for delay in 1 0; do
    for mode in reference negative; do
      uv run --offline --frozen python -m streampilot benchmarks asynctool \
        --mode "$mode" --delay "$delay" --input "$d/sample/tasks.json" \
        --out "$d/check-$delay-$mode"
    done
  done
)
```

## 重新调用真实模型

这一步会发起真实请求。使用空闲且独占的 vLLM 服务，回环地址 `127.0.0.1:18086` 需要提供 `/v1/chat/completions`、`/v1/models`、`/version` 和 `/metrics`。模型名为 `Qwen/Qwen4-35B-A3B`，上下文 65,536，关闭前缀缓存。使用新的采集目录。先跑样本外的一题，服务空闲后再采正式计数。

```bash
d=$(mktemp -d "$PWD/runs/pi-asynctool.XXXXXXXX")
"$py" -P eval/pi_asynctool.py "$d/smoke" --smoke --live
"$py" -P eval/vllm_sample.py "$d/server.jsonl" \
  "$py" -P eval/pi_asynctool.py "$d/run" --live
"$py" -P eval/pi_asynctool.py "$d/run" --replay
"$py" -P eval/pi_asynctool_schema.py > "$d/run/schema.json"
"$py" -P eval/pi_asynctool_tape.py "$d/run" --pack-from "$d/run"
"$py" -P eval/pi_asynctool_schema.py --turns "$d/run/turns.jsonl.gz" > "$d/run/validation.json"
"$py" -P eval/pi_asynctool_report.py "$d/run" > "$d/run/summary.json"
```

原始会话保存在本机 `$d/run/sessions`。采集中断后，相同方案可复用已完成的会话。分段运行时须分别核对服务计数和中断的请求，不能用最后一段的计数代表整个实验。共享服务下的排队、生成和执行顺序可能影响结果，固定种子也不保证再次采集逐题一致。
