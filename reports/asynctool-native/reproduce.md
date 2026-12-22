# 复核原生函数调用对照

在仓库根目录运行。快速复算只需要 Python 标准库。完整回放使用 Linux、Python 3.12 和固定版 AsyncTool，需要支持 `fork`。前两种复核均不调用模型。

## 只核对逐题统计

```bash
python3 eval/asynctool_native_report.py
```

脚本按[固定题序](../benchmarks/asynctool-tasks.csv)检查两种延迟和两个策略下共 2,848 行数据，逐项重算 [summary.json](summary.json)，包括配对胜负、双侧精确 McNemar 检验及 10,000 次按题重抽的均值差区间。它也检查各策略在每种延迟下分别先执行 356 次。CSV 可复核统计，无法单独证明模型输出或评分过程。

## 复核原生回包与评分

先按 [AsyncTool 说明](../../docs/asynctool.md)准备固定依赖。首次准备会联网下载。已有干净的固定版本和对应虚拟环境时，跳过准备命令。

```bash
uv run --frozen python -m streampilot benchmarks prepare --suite asynctool
```

下一段在临时目录安装评测用的 wheel，不改上游环境。可在本机用相同源码重建 wheel。如果重建产物哈希有差异，核对 [evidence.json](evidence.json) 中的版本信息和发布时的 SHA-256。每条轨迹会核对实际发给模型的请求摘要。

```bash
work=$(mktemp -d)
uv build --wheel --offline --out-dir "$work"
py="$PWD/runs/benchmarks/asynctool/.venv/bin/python"
wheel="$work/streampilot-1.0.0-py3-none-any.whl"
uv pip install --offline --no-deps --python "$py" --target "$work/package" "$wheel"
export PYTHONPATH="$work/package:$PWD/eval" PYTHONHASHSEED=10 PYTHONNOUSERSITE=1
export PYTHONDONTWRITEBYTECODE=1 PYTHON_DOTENV_DISABLED=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
root=reports/asynctool-native
"$py" -P eval/asynctool_native_audit.py "$root" --replay-wheel "$wheel"
"$py" -P "$root/verify_controls.py" --wheel "$wheel"
```

[回放脚本](../../eval/asynctool_native_audit.py)读取 [原生回包](turns.jsonl.gz)，逐题重新执行模拟工具、调度检查和官方评分，核对每轮请求、每题轨迹摘要、停止原因、用量、调用和结果。记录只含基准的模拟任务。运行时间沿用实测值。脚本还核对 [服务采样](server.jsonl.gz) 与会话用量。

### 为什么要保留工作进程的任务顺序

固定版上游的 `posting_api.py` 中，`post_tweet` 默认把同一份列表用作 `mentions`，后续 `mention` 会原地追加内容。同一工作进程中的后续会话可能看到前题留下的值。换用任意分组回放时，部分模型请求的摘要会不同。

本轮保留了预定队列和每对题的完成顺序。回放按 [evidence.json](evidence.json) 的 `completion_order` 重建 16 条工作序列。前 16 对各占一个进程，每完成一对，释放的进程接手队列下一对。这里使用完成日志推断分配，原始记录没有进程 ID。回放检查同一进程的用时区间不重叠，再由独立进程依次运行每条序列。任一请求摘要、轨迹或评分不一致都会停止。它能验证采集时的行为，无法消除采集时已经发生的跨题影响。

在 [summary.json](summary.json) 中，`all` 始终保留 712 题。`without_posting` 为事后敏感性分析。逐个检查以 `#` 分隔的子任务 ID，凡包含 `posting_` 开头的子任务，整题同时移出两组，剩 605 对。此筛选仅发生在离线统计阶段。

[离线对照](verify_controls.py)分别将参考调用和直接结束的轨迹转换成原生函数调用回包，再经相同的适配层和上游评分器，和 [controls.json](controls.json) 逐项比对。对照独立运行，结果不进入在线成绩。

## 重新采集

下列命令会重新推理，通常需要数小时。沿用上面的环境变量。预先在本机回环端口 18086 提供与 [运行记录](evidence.json) 一致、支持原生工具调用的 vLLM 服务。开始和结束采样时服务应空闲，整个窗口内须能独立核对请求和 token 计数。若其他程序同时提交请求，不能直接用聚合计数验证本次运行。

```bash
trial=$(mktemp -d)
"$py" -P eval/vllm_sample.py "$trial/server-1.jsonl" \
  "$py" -P eval/asynctool_native_run.py "$trial" --wheel "$wheel" > "$trial/live-1.log"
"$py" -P eval/asynctool_native_audit.py "$trial" --wheel "$wheel" --out "$trial/report"
cmp "$trial/live.csv" "$trial/replay.csv"
python3 eval/asynctool_native_report.py --root "$trial/report"
```

[采集脚本](../../eval/asynctool_native_run.py)先校验上游固定版本和 wheel，再写出题序和配置。每条会话独立落盘。保留 `live-1.log` 供复核脚本重建顺序。导出时先回放全部原始记录并逐字节比对 CSV，再打包归档。完整采样核对要求单个连续的采样窗口。重复推理可能产生不同调用，即使温度为零。

[原生接口](../../eval/asynctool_native.py)只接触上游模型可见的对话。两组都使用同一份工具定义、任务 ID、等待信号和完成协议。v3 通过上游 Runner 的模型入口接入，逐轮建议中的 JSON 回复要求转换为等价的原生函数调用要求。此接口用于本轮评测，现有 `benchmarks asynctool --mode model` 命令仍采用历史的 JSON 文本协议。
