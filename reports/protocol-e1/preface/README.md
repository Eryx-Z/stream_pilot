# Native 只读调用前说明文字修复复测

2026-12-20 · eryx · Qwen/Qwen4-35B-A3B · AsyncTool E1 开发集 · 非官方评测

**Native 的推理失败从 14/20 降至 0/20，严格通过从 2/20 升至 5/20。** 本轮 JSONL 严格通过 8/20。继续保留 JSONL 默认协议。此次只改了 [Native 工具目录绑定](../../../src/streampilot/agent/native.py)和 [Responses 解码](../../../src/streampilot/agent/responses.py)，没有改动调度、提示词、模型服务或评分。

## 同一条事件流的对照

本轮每批完成后，在内存里对 Native 的 73 条事件流分别解码两次。对照禁用说明文字例外，实验使用真实的只读工具名集合。两者共享其他验证逻辑，不额外执行工具。只保存事件和提议类型、用量与错误类别。

[16 道题中的 26 轮](prefaces.json)在对照中触发 `mixed terminal output`，在实验中只产生工具调用，没有将说明文字发布或误判为完成。其余 47 轮的解码结果类型相同。26 轮共提出 61 次读取，Runtime 启动 50 次，拒绝 11 次。这个对照只验证解码行为，不能推算旧版本在整场会话中的成绩。

## 同题重测

沿用[上一轮配置](../README.md)，同一批 20 道题，两批交换协议顺序，各 10 个 JSONL 与 10 个 Native 并发会话。两边都用策略 C，无附加工具延时。没有补测替换失败样本。固定种子也有跨轮波动，例如没有改动的 JSONL 本轮少通过 1 题。跨轮差异不能全部归因于修复。

| 指标 | 上轮 JSONL | 本轮 JSONL | 上轮 Native | 本轮 Native |
| --- | ---: | ---: | ---: | ---: |
| 严格通过 | 9/20 | 8/20 | 2/20 | 5/20 |
| 上游整题通过 | 9/20 | 8/20 | 2/20 | 6/20 |
| 上游子任务通过 | 33/52 | 32/52 | 11/52 | 30/52 |
| 推理失败 | 1 | 0 | 14 | 0 |
| 完成声明被拒 | 0 | 0 | 3 | 8 |
| 平均计分耗时，失败按 60 秒计 | 38.93 秒 | 41.24 秒 | 56.20 秒 | 51.42 秒 |

本轮 4 题均通过，4 题仅 JSONL 通过，1 题仅 Native 通过，11 题均未通过。双成功题两边各用了 13 次推理，JSONL 平均实际耗时 13.76 秒，共 19,717 tokens，Native 平均 26.02 秒，共 19,736 tokens。只有 4 对，不能据此估计稳定的速度差异。

Native 剩余 15 题中，8 题被[完成校验](../../../eval/architecture_trial.py)拒绝。2 题有子任务缺少成功回执，另 6 题回执覆盖齐全，但终答未精确匹配 `ALL COMPLETED`。其中只有 `SM_18#SM_19#SM_30` 通过上游整题评分。其余 7 题虽通过完成校验，上游评分仍未通过，4 题涉及参数或计算结果，3 题缺少参考函数序列。没有放宽完成条件或补分。

## 核对记录

[本轮逐题分数](scores.json) · [上轮逐题分数](../scores.json) · [说明文字触发记录](prefaces.json)

40 条会话轨迹均通过重放检查，204 次计算结果均与离线重算一致。152 次请求的 token 用量齐全。每次请求只保留汇总信息，不保存说明文字。采集脚本、临时对照脚本和脱敏轨迹在本机忽略目录 `runs/protocol-e1-preface-20261220/`。原始 sessions.jsonl 的 SHA-256 为 `027e25c56a476d01548bd37d97f7f606eb0ad08f1b42768ed6a56cfe3aa07c88`。

在本机仓库根目录执行以下命令可离线复核分数和触发记录。

```bash
d=runs/protocol-e1-preface-20261220
export PYTHONPATH="src:packages/benchmarks/src:eval:$d" PYTHONHASHSEED=10 PYTHONNOUSERSITE=1
export PYTHON_DOTENV_DISABLED=1 PYTHONDONTWRITEBYTECODE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
py=runs/benchmarks/asynctool/.venv/bin/python
"$py" -P "$d/score.py"
"$py" -P "$d/post.py"
cmp "$d/scores.json" reports/protocol-e1/preface/scores.json
cmp "$d/prefaces.json" reports/protocol-e1/preface/prefaces.json
```
