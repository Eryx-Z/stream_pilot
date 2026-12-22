# 复核 GB10 增量预填充实验

从仓库根目录运行。离线复核不需要权重、模型服务或 GPU。实机采集使用单独的空闲服务。两种方式都要用与采集时一致的源文件，定义行号和源码本身是模型输入的一部分。

## 准备分词器

使用项目的 Python 3.12 开发环境与 [KV 离线复算](../../kv-cache/README.md#离线复算)相同的分词文件。只需要 tiktoken 和以下四个文件。加载前会核对 SHA-256，再逐个核对 220 条归档请求的 token ID。

```bash
set -euo pipefail
py=.venv/bin/python
work=$(mktemp -d)
uv pip install --python "$py" --target "$work/deps" tiktoken==0.14.0
base=https://huggingface.co/kenwaylabs/Qwen4-35B-A3B-NVFP4-FP8-Attn/resolve/6380fbd69d392459fbabe75e516fc49ef5510ec9
for f in encoding_qwen4.py tokenization_qwen4.py tokenizer_config.json tiktoken.model; do
  curl --max-time 80 --retry 2 -fsSL "$base/$f" -o "$work/$f"
done
export PYTHONPATH="$PWD/src:$PWD/eval:$work/deps" PYTHONHASHSEED=10
export PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1 PYTHON_DOTENV_DISABLED=1
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
```

## 离线复核

```bash
"$py" -P eval/prefill_report.py "$work"
"$py" -m pytest -q tests/test_prefill_*.py
```

[复核程序](../../../eval/prefill_report.py)读取原始记录，检查各阶段的引擎累计计数是否衔接、缓存隔离值是否重复、回放请求和时间是否符合配置，重新生成的结果须与 [summary.json](summary.json) 逐字节相同。[真实任务审计](../../../eval/prefill_audit.py)重放事件、授权判断与模型响应，按记录的源码指纹和定义行重建回执，核对正式提示、候选提示、输入用量以及严格评分。不会重跑工具。采集时未单独记录预算时钟的起点，复核时用记录的预算重算选择，并用事件时间验证预算上界。

`live` 和 `repeat` 分别收录两轮的统计与逐题记录，`combined` 按符号配对。各组 `totals` 包含正式与预热两阶段。其 `computed` 和 `hit` 来自引擎计数差，`warm` 和 `cancelled` 来自客户端。`replay.batches` 保留所有批次和每路时间，`replay.mixed` 与 `replay.early` 分开统计。计时单位为毫秒，原始日志中的单调时钟为纳秒。引擎 `prefill_us` 是各请求预填充计时之和，不能作为 GPU 独占时长。

## 实机复跑

使用[上一轮的环境说明](../../append-cache/reproduce.md#实机采集)，按[关闭](../../append-cache/off/engine-args.txt)和[开启](../../append-cache/on/engine-args.txt)两份参数日志核实启动配置，服务在回环地址 18086。客户端脚本不负责启动和重启。采集期间不要在同机发送其他生成请求。不要并行运行额外的测试或修改源码。

先在关闭 APC 的空闲实例上运行负对照，结果写入新目录。

```bash
out=$(mktemp -d)
"$py" -P eval/prefill_probe.py "$work" off "$out/off.json"
```

另起开启 APC 的空闲实例，依次完成以下步骤。中途保持同一服务，不清空计数。相同会话共用隔离值，每个新会话重新生成。两条冒烟记录只用于核对边界，排除在两轮成绩外。

```bash
"$py" -P eval/prefill_probe.py "$work" on "$out/on.json"
"$py" -P eval/prefill_live.py "$work" "$out/smoke.jsonl" --smoke
"$py" -P eval/prefill_live.py "$work" "$out/live.jsonl"
"$py" -P eval/prefill_replay.py "$work" "$out/sweep.json" --sweep
"$py" -P eval/prefill_replay.py "$work" "$out/replay.jsonl"
"$py" -P eval/prefill_live.py "$work" "$out/repeat.jsonl"
for f in smoke live replay repeat; do
  gzip -nc "$out/$f.jsonl" > "$out/$f.jsonl.gz"
done
"$py" -P eval/prefill_report.py "$work" --root "$out" --create
"$py" -P eval/prefill_report.py "$work" --root "$out"
```

采集结束后恢复服务原配置，核对健康状态与引擎启动参数。新一轮实测的延迟、请求决策和命中可能变化，复核时只比较同一批记录重建的摘要。
