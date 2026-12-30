# AsyncTool 分片运行与全量复评

`merge` 按原顺序重放已完成的分片，用固定版本的 AsyncTool 对 712 题、1884 个子任务统一评分。合并不请求模型。先按 [AsyncTool 说明](./asynctool.md) 准备上游环境，在项目根目录执行命令。

## 生成连续分片

下面的示例将原始题表分成两片。需要更细的检查点时可缩小分片并相应调整后续命令。每片是原列表的连续子列表，使用 UTF-8、两空格缩进，并保留末尾换行。

```bash
source_dir=runs/benchmarks/asynctool
bench="$source_dir/AsyncTool/data/bench/712/bench.json"
work=runs/at-712
uv run --project packages/benchmarks --frozen python - "$bench" "$work" <<'PY'
import json
import sys
from pathlib import Path

rows = json.loads(Path(sys.argv[1]).read_bytes())
inputs = Path(sys.argv[2]) / "inputs"
inputs.mkdir(parents=True, exist_ok=False)
for start in range(0, len(rows), 356):
    part = rows[start:start + 356]
    data = (json.dumps(part, ensure_ascii=False, indent=2) + "\n").encode()
    (inputs / f"{start:04}.json").write_bytes(data)
PY
```

## 运行与恢复

启动本地模型后，在同一终端执行。每次完整读取一个分片，省略 `--limit`。同组的模式、策略、模型、端点、采样参数、轮数上限、超时和延迟必须一致。示例使用 StreamPilot。运行基线时把 `policy` 改为 `baseline`，保留同一组输入分片。

```bash
policy=streampilot
for delay in 0 1; do
  for part in 0000 0356; do
    uv run --project packages/benchmarks --frozen streampilot-benchmarks asynctool \
      --source "$source_dir" --input "$work/inputs/$part.json" \
      --mode model --policy "$policy" --delay "$delay" \
      --out "$work/$policy/d$delay/$part"
  done
done
```

保留分片输入文件和运行目录的原路径。若运行中断，可以沿用已有 `summary.json` 且没有 `failed.json` 的成功分片。仅将失败或未完成的分片重新运行到新目录。合并时在相同位置列出重试成功的目录，每片只列一次。

## 合并与对比

`--input` 指向固定版本的原始 `bench.json`。按题表顺序列出每组的成功分片。输出目录必须尚未创建。

```bash
for delay in 0 1; do
  uv run --project packages/benchmarks --frozen streampilot-benchmarks asynctool merge \
    --source "$source_dir" --input "$bench" --out "$work/$policy/full-$delay" \
    --shards "$work/$policy/d$delay/0000" "$work/$policy/d$delay/0356"
done
uv run --project packages/benchmarks --frozen streampilot-benchmarks asynctool compare \
  --immediate "$work/$policy/full-0" --delayed "$work/$policy/full-1" \
  --out "$work/$policy/paired.json"
```

合并命令先核对上游版本、原题表和分片的 SHA-256、任务顺序、运行设置及轨迹完整性。部分上游工具会原地改变 `initial_config`。程序从原题表出发，逐轮重放已保存的模型回复，重建评分输入。上游评分器对全部任务统一复评。只有评分输入、逐题得分和子任务检查结果都能复现，才会发布输出目录。单独运行的 `reference` 或 `negative` 对照也可各自合并。

旧版模型分片的配置和汇总都没有 `policy` 字段，程序按基线读取并保留原格式。新版分片须有一致的策略标识。分片格式或策略不同会阻止合并。要比较同一延迟下的两种策略，分别合并后使用 [contrast](./benchmark-contrast.md)。

`summary.json` 和 `result.csv` 保存全量复评结果。`shards.json` 记录分片来源、起始位置、题数和摘要。部分工具依赖随机数或进程状态，重放时返回文本可能不同。这些题的 ID 列在 `different_tool_responses` 中。对 StreamPilot，程序会分别用原始和重放时的可见消息重建调度，核对每轮的调用依赖、提示和消息摘要。v2 和 v3 按时间顺序重放模型原始提议，包含未发给工具的拦截轮，并核对实际提交、用量和剩余轮数。分片的策略版本必须相同。`result_simple.json` 保留模型实际收到的工具回复及当时的调度记录。
