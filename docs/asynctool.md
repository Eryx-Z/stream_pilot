# AsyncTool 多任务工具调用

同一组任务分别在两种延迟下运行，观察模型在等待期间能否推进其他子任务。StreamPilot 接入本地聊天模型，复用 [AsyncTool 固定版本](https://github.com/StoKou/repo-asynctool/tree/0177f26aa05a6a2c887d4e68382b235ca97ddce0) 的提示、模拟执行器、调度器和评分器。本实验评测模型调用工具的能力，未运行财报规划策略。

## 准备和离线对照

在项目根目录执行。准备命令下载固定源码，用独立的 Python 3.12 环境安装上游锁定的依赖，生成 `runs/benchmarks/files-10.json`。默认子集含 5 个双任务样本和 5 个三任务样本，共 25 个文件系统子任务。每次运行使用新目录。

```bash
uv run --frozen python -m streampilot benchmarks prepare --suite asynctool
uv run --frozen python -m streampilot benchmarks asynctool \
  --mode reference --delay 1 --out runs/at-reference
uv run --frozen python -m streampilot benchmarks asynctool \
  --mode negative --delay 1 --out runs/at-negative
```

两项对照均不访问模型。正对照按子任务轮流回放参考调用，预期通过 10 项。负对照直接提交完成信号，预期通过 0 项。对照结果标记为 `offline: true`，只验证执行与评分流程。

## 本地模型对照

按[本地模型说明](./qwen4.md)启动模型。默认请求 `http://127.0.0.1:18084/v1/chat/completions`，模型名为 `Qwen/Qwen4-35B-A3B`。改端口可加 `--base-url http://127.0.0.1:18085/v1`。仅接受字面回环地址，禁止重定向。请求失败或服务返回的模型名不匹配时停止。

```bash
uv run --frozen python -m streampilot benchmarks asynctool \
  --mode model --delay 0 --out runs/at-sync
uv run --frozen python -m streampilot benchmarks asynctool \
  --mode model --delay 1 --out runs/at-async
```

`--delay 0` 在本轮返回工具结果。`--delay 1` 先返回等待信号，模型再发起一次有效调用后才能看见上一项结果。延迟以交互轮数计。每个样本最多 26 轮，温度 0，种子 20261218，关闭思考和提示缓存。沿用上游的 `filter_func=true`，提示只列出参考轨迹涉及的工具。模型只能提交一个 JSON 动作或完成信号，参数按字面量处理，禁止工具写入宿主文件。

可加 `--limit 1` 试跑首项。完整的 712 项使用 `--input runs/benchmarks/asynctool/AsyncTool/data/bench/712/bench.json`。切换数据时，两组运行使用相同输入和顺序。长任务可以[按原顺序分片运行并离线合并复评](asynctool-merge.md)。

## 读结果

先看 `summary.json` 的 `passed / task_count`。一个任务内的所有子任务都须通过调用顺序与参数覆盖检查和上游环境状态检查，才计入 `acc_final`。子任务单列为 `subtasks_passed / subtask_count`。每个任务都记录调用数 `calls`、已返回数 `returned` 和停止原因 `stop`。

上游按已提交调用重新执行并评分。异步结束时最后一个结果可能尚未返回。无效动作或轮数耗尽时按已提交的轨迹评分。文件系统评分器接收外层初始配置，交互执行器接收内部文件树，单独的 `acc_config` 无法证明文件任务完成。

模型返回 `finish_reason=length` 且用量恰好为 1,024 个输出 token 时，记为 `output_limit`。保留该次回复，不执行截断的动作，已提交的调用仍交上游评分。轮数上限 `turn_limit` 单列。模型身份、输出用量或传输错误仍阻止该分片出分。

`config.json` 保留任务顺序和运行配置。模型目录内的 `result_simple.json` 记录完整交互，`result_valid.json` 记录评分输入。上游输出 `result.csv` 与 `process_list.json`。模型服务错误或评测缺项时，程序保留失败记录并退出，不生成成功汇总。

## 逐题对比

对两个已完成的模型目录执行以下命令。对比只读本地配置、汇总、调用记录和评分明细，不请求模型。它核对任务顺序、模型、端点、输入摘要、轮数上限和采样设置，列出两组分别通过了哪些任务。`repeated_calls` 按题统计同一子任务中调用文本完全相同的重复次数，扣除首次。调用之间可能发生状态变化，无法仅据此判定重复是否多余。对比命令不重新执行工具。上游评分过程保存在各运行目录的 `process_list.json`。

```bash
uv run --frozen python -m streampilot benchmarks asynctool compare \
  --immediate runs/at-sync --delayed runs/at-async --out runs/at-paired.json
```
