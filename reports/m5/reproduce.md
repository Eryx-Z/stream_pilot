# 复核流式调度评测

在项目根目录用 Linux、Python 3.12 和 uv 操作。普通复核不需要模型、GPU、上游仓库或 API 密钥。完整复核会在本机执行固定版计算工具和评分器。重新采集才会调用模型。

本目录的第一版主实验暂停在 188/720 个会话，保留原种子和原始记录，不对部分数据评分。下面的汇总和完整复核命令适用于完整批次，使用 `--root` 指向对应的实验目录。新采集采用[修复后的随机回执规则](../m6/README.md#随机回执与评分)，使用独立目录，不续写第一版。

## 只复算已有结果

首次安装执行 `uv sync --locked`。依赖齐全后可断网运行。

```bash
uv run --offline --frozen python eval/stream_audit.py
uv run --offline --frozen python eval/stream_position.py
```

第一条核验主实验，第二条核验位置对照。两条命令均检查清单与会话的对应关系、事件顺序、JSON 行交付时刻、工具调用和随机种子、服务器 token 计数与请求时间，重算配对表、图表及汇总。主实验在这一步读取归档中的上游评分。摘要用于检测文件变化，不能独立认证来源。

时间字段以会话首事件为原点。逐题表使用整数纳秒，展示图使用毫秒并显示为秒。`cost_saved_ns` 是整轮计分耗时减流式计分耗时，`elapsed_saved_ns` 取实际时长差。`request_ns` 覆盖发起模型请求至关闭响应流的区间，包括传输和模型处理。与其重叠的工具时间不能再加一次。

`cost_contribution_s` 把计分差按双方通过、仅流式通过、仅整轮通过、双方均未通过拆开。每一项均除以该条件下的全部配对数，四项相加等于每题平均计分差。`both.mean_saved_s` 则只除以双方都通过的配对数。

## 重放工具和上游评分

使用[固定版 AsyncTool](../../packages/benchmarks/src/streampilot/benchmarks.py)。首次准备需访问包源与仓库。已准备好仓库和缓存时，可在第一条命令末尾加 `--offline`。

```bash
uv run --frozen python -m streampilot benchmarks prepare --suite asynctool
export PYTHONPATH=src:packages/benchmarks/src:eval PYTHONHASHSEED=10 PYTHONNOUSERSITE=1
export PYTHON_DOTENV_DISABLED=1 PYTHONDONTWRITEBYTECODE=1
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
py=runs/benchmarks/asynctool/.venv/bin/python
"$py" -P eval/stream_audit.py --full
"$py" -P eval/stream_position.py --full
```

完整复核额外检查采集代码和上游版本。按模型输出重建调用，重新执行计算，按实测回执顺序重建每轮输入并校验哈希和终态。不重放墙钟等待。对每个条件、每一臂，按相同的上游题序单独评分。核对标准调用和空调用。部分上游工具本身有延迟，完整复核需要几分钟。

主实验的[采集方案](../../eval/fixtures/stream-plan.md)在正式请求前写入清单。下面三项属于补充分析。

- 上游未通过的题目在 `upstream_miss` 中按结构归类。`no_calls` 为没有工具启动。`configuration` 为调用核对通过但配置不符。其余题按子任务检查函数名子序列。任一子任务缺少所需的有序函数名记作 `function_sequence`。函数名全部覆盖、带参数的调用未覆盖记作 `arguments`。该分类不判断业务意图，不用于修正模型或分数。
- [随机性检查](../../eval/stream_audit.py)用参考调用依次检查每个子任务末步之前的各步，比较采集种子与 42 至 49 的结果。任一中间返回值变化就标记该组合题。按子任务和步骤记录在 `grades.json` 的 `seed_exposure`。该操作不读模型成绩，不能证明每个被标记任务都受评分偏差影响，也不能保证其他题完全确定。
- [位置对照](../../eval/stream_position.py)使用 16 个新的合成问题和同一个真实计算函数。模型需首轮按 A、B、C 顺序提交三个独立的平方根调用。核对参数、返回值、顺序与正常完成。重算时比较首行慢与末行慢两种情况下的配对节省。它用于核对机制，未纳入主检验。

## 重新采集

使用新目录，保留已发布证据。以下命令沿用上一节的环境变量和 Python 解释器。

```bash
dest=$(mktemp -d runs/dispatch.XXXXXXXX)
"$py" -P eval/stream_trial.py --root "$dest" --freeze
"$py" -P eval/stream_position.py --root "$dest/position" --freeze
```

按 [GB10 本地模型说明](../../docs/qwen4.md)备好 llama.cpp 和模型文件。在模型机使用 `bash scripts/llama-lab.sh serve-benchmark`，把标准输出和错误重定向到新的专用日志。该模式开两个 65536 上下文槽。客户端串行执行会话，两组使用同一个流式 HTTP 接口。通过 SSH 时把本机回环地址 18085 转发到模型机回环地址 18085，例如 `ssh -NT -L 127.0.0.1:18085:127.0.0.1:18085 eryx`。核对健康状态后再发请求。

```bash
curl --fail --silent --show-error http://127.0.0.1:18085/health
"$py" -u -P eval/stream_trial.py --root "$dest" --live
"$py" -u -P eval/stream_position.py --root "$dest/position" --live
```

两个采集器都会拒绝覆盖已有会话。只在核对服务状态、确认进程已退出且文件末尾是一条完整记录后，才用 `--resume` 代替 `--live` 续跑。已落盘的失败保留。出现中断时应另行保留各段日志并披露中断。

在同一服务上按上述顺序无中断采集时，令 `server_log` 指向本机保存的专用服务器日志。以下命令将每次请求的三行计时记录按请求总数切分。两组会话压缩前仍保留原始 JSONL。

```bash
set -o pipefail
n=$("$py" -c 'import json,sys;print(sum(len(json.loads(line)["turns"]) for line in sys.stdin))' < "$dest/trials.jsonl")
grep 'print_timing:.* time =' "$server_log" > "$dest/timing.txt"
head -n "$((3*n))" "$dest/timing.txt" | gzip -n > "$dest/timing.log.gz"
tail -n "+$((3*n+1))" "$dest/timing.txt" | gzip -n > "$dest/position/timing.log.gz"
for dir in "$dest" "$dest/position"; do
    gzip -n -c "$dir/trials.jsonl" > "$dir/trials.jsonl.gz"
done
"$py" -P eval/stream_audit.py --root "$dest" --create
"$py" -P eval/stream_position.py --root "$dest/position" --create
```

`--create` 首次生成分析文件，包含完整复核。后续复核使用 `--full`。温度为零仍可能出现轨迹变化，重新测量时保留实际结果。
