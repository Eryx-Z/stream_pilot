# AsyncTool 多任务工具调用

可以固定延迟，比较同一模型使用上游提示和使用 StreamPilot 调度时的表现。也可以固定策略，观察工具晚一轮返回的影响。两种策略共用 [AsyncTool 固定版本](https://github.com/StoKou/repo-asynctool/tree/0177f26aa05a6a2c887d4e68382b235ca97ddce0) 的任务、工具列表、模拟执行器、延迟机制和评分器。

## 准备和离线对照

在项目根目录执行。准备命令下载固定源码，用独立的 Python 3.12 环境安装上游锁定的依赖，生成 `runs/benchmarks/files-10.json`。默认子集含 5 个双任务样本和 5 个三任务样本，共 25 个文件系统子任务。每次运行使用新目录。

```bash
uv run --frozen python -m streampilot benchmarks prepare --suite asynctool
uv run --frozen python -m streampilot benchmarks asynctool \
  --mode reference --delay 1 --out runs/at-reference
uv run --frozen python -m streampilot benchmarks asynctool \
  --mode negative --delay 1 --out runs/at-negative
```

两项对照均不访问模型，也不接受 `--policy`。正对照按子任务轮流回放参考调用，预期通过 10 项。负对照直接提交完成信号，预期通过 0 项。对照结果标记为 `offline: true`，只验证执行与评分流程。

## 本地模型对照

按[本地模型说明](./qwen4.md)启动模型。默认请求 `http://127.0.0.1:18084/v1/chat/completions`，模型名为 `Qwen/Qwen4-35B-A3B`。改端口可加 `--base-url http://127.0.0.1:18085/v1`。仅接受字面回环地址，禁止重定向。请求失败或服务返回的模型名不匹配时停止。

以下示例固定延迟一轮，分别运行两种策略，再按任务 ID [比较两种策略](./benchmark-contrast.md)。省略 `--policy` 时使用 `baseline`。

```bash
for policy in baseline streampilot; do
  uv run --frozen python -m streampilot benchmarks asynctool \
    --mode model --policy "$policy" --delay 1 --out "runs/at-$policy-1"
done
uv run --frozen python -m streampilot benchmarks contrast asynctool \
  --delay 1 --baseline runs/at-baseline-1 --streampilot runs/at-streampilot-1 \
  --out runs/at-contrast-1.json
```

`--delay 0` 在本轮返回工具结果。`--delay 1` 先返回等待信号，模型再发起一次有效调用后才能看见上一项结果。两组均默认最多 26 轮，每轮一次推理、至多一次工具调用，最多输出 1,024 个 token。温度 0，种子 20261218，关闭思考和提示缓存。沿用上游的 `filter_func=true`，提示只列出参考轨迹涉及的工具。模型只能提交一个 JSON 动作或完成信号，参数按字面量处理，禁止工具写入宿主文件。

可加 `--limit 1` 试跑首项。完整的 712 项使用 `--input runs/benchmarks/asynctool/AsyncTool/data/bench/712/bench.json`。切换数据时，两组运行使用相同输入和顺序。长任务可以[按原顺序分片运行并离线合并复评](asynctool-merge.md)。

## StreamPilot 怎样调度

`baseline` 原样发送上游对话。`streampilot` 在本轮最后一条用户消息的副本末尾加入调度建议。上一轮的建议不会累积到下一轮。策略只接收模型可见的对话，不读取参考调用、环境内部状态或评分结果。[调度代码](../src/streampilot/asynctool/policy.py) 复用 StreamPilot 的 [EvidencePlan](../src/streampilot/planning/online.py) 管理调用依赖和回执。模型自行选择下一步动作或结束。

1. 从首条用户消息读取子任务 ID。每次提交占一个独立节点，即使同一子任务重复发送相同参数也分别记录。每个节点只把提交时已经返回的同一子任务结果列为依赖。
2. 按提交顺序核对回执中的任务 ID、函数和参数。等待信号不会解除依赖。一个子任务的所有已提交调用都返回后，才会重新进入建议列表。返回可能带有错误，模型仍需核对任务是否完成。
3. 优先建议未启动的独立子任务，再按上次提交时间从早到晚列出可继续的子任务。提示会标出重复调用、待返回操作和可识别的执行错误。若剩余步骤都依赖待返回结果，提示建议选用相关的只读检查。最后一次调用没有后续依赖时可直接结束。

调度建议会增加输入 token。系统不会替模型提交、重试或补发工具调用，也不会拦截模型的完成信号。重复调用和过早结束仍有可能发生。

## 读结果

先看 `summary.json` 的 `passed / task_count`。一个任务内的所有子任务都须通过调用顺序与参数覆盖检查和上游环境状态检查，才计入 `acc_final`。子任务单列为 `subtasks_passed / subtask_count`。每个任务都记录调用数 `calls`、已返回数 `returned` 和停止原因 `stop`。

上游按已提交调用重新执行并评分。异步结束时最后一个结果可能尚未返回。无效动作或轮数耗尽时按已提交的轨迹评分。文件系统评分器接收外层初始配置，交互执行器接收内部文件树，单独的 `acc_config` 无法证明文件任务完成。

模型返回 `finish_reason=length` 且用量恰好为 1,024 个输出 token 时，记为 `output_limit`。保留该次回复，不执行截断的动作，已提交的调用仍交上游评分。轮数上限 `turn_limit` 单列。模型身份、输出用量或传输错误仍阻止该分片出分。

`config.json` 保留任务顺序和运行配置。模型目录内的 `result_simple.json` 记录上游交互，`result_valid.json` 记录评分输入。StreamPilot 还在 `interaction_log.streampilot` 中保存每次请求前的调度状态，包括可继续的子任务 `ready`、待返回的调用 `pending`、已关联回执的调用 `bound`、提示原文和实际消息列表的 SHA-256。`call:1` 表示第一次有效提交。上游输出 `result.csv` 与 `process_list.json`。模型服务错误或评测缺项时，程序保留失败记录并退出，不生成成功汇总。

## 固定策略比较两种延迟

以下示例沿用前面的 StreamPilot 延迟一轮结果，再跑一次即时返回。`compare` 核对策略、任务顺序、模型、端点、输入摘要、轮数上限和采样设置，列出两组分别通过了哪些任务。对比过程只读本地记录，不请求模型或执行工具。`repeated_calls` 按题统计同一子任务中调用文本完全相同的重复次数，扣除首次。调用之间可能发生状态变化，无法仅据此判定重复是否多余。

```bash
uv run --frozen python -m streampilot benchmarks asynctool \
  --mode model --policy streampilot --delay 0 --out runs/at-streampilot-0
uv run --frozen python -m streampilot benchmarks asynctool compare \
  --immediate runs/at-streampilot-0 --delayed runs/at-streampilot-1 \
  --out runs/at-paired.json
```
