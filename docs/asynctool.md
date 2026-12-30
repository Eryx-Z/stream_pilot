# AsyncTool 多任务工具调用

可以固定延迟，比较同一模型使用上游提示和使用 StreamPilot 调度时的表现。也可以固定策略，观察工具晚一轮返回的影响。两种策略共用 [AsyncTool 固定版本](https://github.com/StoKou/repo-asynctool/tree/0177f26aa05a6a2c887d4e68382b235ca97ddce0) 的任务、工具列表、模拟执行器、延迟机制和评分器。

**以原生 Pi 为基线**时，见 [48 题即时与延迟对照](../reports/pi-asynctool-20261228/README.md)和[复现步骤](../reports/pi-asynctool-20261228/reproduce.md)。两组均由 Pi 管理函数调用和历史。Python 运行模拟器和评分器，实验组额外启用 v3 的调度提示和重复提交检查。工具按有效调用次数推进时钟，适合测回执在途时的决策。要测真实等待时间能否与生成重叠，另看 [Pi 慢读取实验](../reports/pi-native-20261228/README.md#只读任务的受控对照)。

## 准备和离线对照

在项目根目录[安装基准扩展](reproduction.md#按需安装)。准备命令下载固定源码，用独立的 Python 3.12 环境安装上游锁定的依赖，生成 `runs/benchmarks/files-10.json`。默认子集含 5 个双任务样本和 5 个三任务样本，共 25 个文件系统子任务。每次运行使用新目录。

```bash
uv run --project packages/benchmarks --frozen streampilot-benchmarks prepare --suite asynctool
uv run --project packages/benchmarks --frozen streampilot-benchmarks asynctool \
  --mode reference --delay 1 --out runs/at-reference
uv run --project packages/benchmarks --frozen streampilot-benchmarks asynctool \
  --mode negative --delay 1 --out runs/at-negative
```

两项对照均不访问模型，也不接受 `--policy`。正对照按子任务轮流回放参考调用，预期通过 10 项。负对照直接提交完成信号，预期通过 0 项。对照结果标记为 `offline: true`，只验证执行与评分流程。

## 开发抽样

日常修改先用已有轨迹回放已知失败，单独记录回归结果。需要比较模型表现时，每轮开发从 712 题中分层随机抽取 96 题。重要版本再跑全量。题库按类型排列，直接取前 96 题只会取到同领域双任务。

```bash
dev=runs/benchmarks/asynctool-dev-20261219
uv run --project packages/benchmarks --frozen streampilot-benchmarks asynctool sample \
  --seed 20261219 --out "$dev"
```

`sample` 在本地校验固定题库，按子任务数和是否跨领域分组。默认同领域和跨领域双任务分别抽 16、18 题，三任务分别抽 32、30 题，共 254 个子任务。可用 `--size` 调整题数。各组名额按比例分配，剩余名额按小数部分从大到小分配。整题无放回抽取，合并后打乱顺序。抽样不读取成绩，已知失败题也只按抽样结果入选。

- `tasks.json` 保留完整原题。同一轮的策略、延迟和代码版本都传入同一份 `--input "$dev/tasks.json"`。省略 `--input` 仍使用 10 道文件题。
- `manifest.json` 记录抽样种子、上游版本、题库和题单的 SHA-256、各组题数及有序题号。已有目录不会被覆盖。复用题单时跳过生成步骤，新一轮先选新种子和新目录。抽样种子独立于模型的生成种子。

## 本地模型对照

本节的命令使用 JSON 文本协议。若要比较直接使用原生函数调用和在同一接口上开启 v3，请看[原生函数调用全量对照](../reports/asynctool-native/README.md)和[逐轮复核命令](../reports/asynctool-native/reproduce.md)。

按[本地模型说明](./qwen4.md)启动模型。默认请求 `http://127.0.0.1:18084/v1/chat/completions`，模型名为 `Qwen/Qwen4-35B-A3B`。改端口可加 `--base-url http://127.0.0.1:18085/v1`。仅接受字面回环地址，禁止重定向。请求失败或服务返回的模型名不匹配时停止。

以下示例复用上面的开发题单，在每种延迟下分别运行两种策略，再按任务 ID [比较两种策略](./benchmark-contrast.md)。省略 `--policy` 时使用 `baseline`。

```bash
for delay in 0 1; do
  for policy in baseline streampilot; do
    uv run --project packages/benchmarks --frozen streampilot-benchmarks asynctool \
      --mode model --policy "$policy" --delay "$delay" \
      --input "$dev/tasks.json" --out "$dev/$policy-$delay"
  done
  uv run --project packages/benchmarks --frozen streampilot-benchmarks contrast asynctool \
    --delay "$delay" --baseline "$dev/baseline-$delay" \
    --streampilot "$dev/streampilot-$delay" --out "$dev/contrast-$delay.json"
done
```

`--delay 0` 在本轮返回工具结果。`--delay 1` 先返回等待信号，模型再发起一次有效调用后才能看见上一项结果。两组均默认最多 26 轮，每轮一次推理、至多一次工具调用，最多输出 1,024 个 token。温度 0，种子 20261218，关闭思考和提示缓存。沿用上游的 `filter_func=true`，提示只列出参考轨迹涉及的工具。模型只能提交一个 JSON 动作或完成信号，参数按字面量处理，禁止工具写入宿主文件。

可加 `--limit 1` 试跑首项。完整的 712 项使用 `--input runs/benchmarks/asynctool/AsyncTool/data/bench/712/bench.json`。切换数据时，两组运行使用相同输入和顺序。长任务可以[按原顺序分片运行并离线合并复评](asynctool-merge.md)。

## StreamPilot 怎样调度

`baseline` 原样发送上游对话。`streampilot` 在最后一条用户消息的副本末尾加入本轮建议。[调度器](../packages/benchmarks/src/streampilot_benchmarks/asynctool/policy.py)仅使用模型可见的对话。

1. 从首轮对话读取子任务 ID 和公开工具目录。每次提交在 [EvidencePlan](../packages/benchmarks/src/streampilot_benchmarks/planning/online.py) 中独立登记。回执须按提交顺序匹配子任务、函数和参数。等待信号不解除依赖。
2. `ready` 表示没有在途调用的子任务。优先建议还未启动的子任务，再按上次提交时间排序。模型负责判断哪些步骤仍有必要。最后一次提交没有后续依赖时，可以在回执返回前结束。
3. [提交检查](../packages/benchmarks/src/streampilot_benchmarks/asynctool/guard.py)按子任务、函数和解析后的参数去重。对发消息、评论、下单等已登记的事件写入，在途、结果未知或已有非错误回执时拦截重复提交。明确失败后允许重试。可逆设置按同组最近一次有效操作判断，允许先开灯、再关灯、再开灯。
4. 拦截后，调度器把刚被拦截的子任务排到建议列表末尾，提醒模型检查是否已经提交全部步骤。仍有独立工作时，模型可另选动作。每次被拦截的提议都计入 26 轮预算和用量。上游时钟保持不变，调度器不会插入工具调用或生成回执。
5. 连续三次被拦截时，即使提议在不同子任务间交替，也以 `guard_stalled` 停止。有实际提交就重新计数。最后一轮被拦截时优先记为 `guard_limit`。两者都保留已提交的轨迹，按上游规则评分。只有模型主动给出完成指令才记 `all_completed`。

v3 不从题目措辞推断写入次数或强制结束子任务。相同子任务确实要求多次完全一致的事件写入时，额外提交也会被拦截。改目标、改正文或换子任务的写入，以及未分类工具，不受这项精确去重保护。模型仍可能提前结束或在已经达成目标后继续操作。见[全量实跑、离线复评与反例](../reports/asynctool-v3.md)。

## 读结果

先看 `summary.json` 的 `passed / task_count`。一个任务内的所有子任务都须通过调用顺序与参数覆盖检查和上游环境状态检查，才计入 `acc_final`。子任务单列为 `subtasks_passed / subtask_count`。每个任务都记录调用数 `calls`、已返回数 `returned` 和停止原因 `stop`。

上游按已提交调用重新执行并评分。异步结束时最后一个结果可能尚未返回。无效动作或轮数耗尽时按已提交的轨迹评分。文件系统评分器接收外层初始配置，交互执行器接收内部文件树，单独的 `acc_config` 无法证明文件任务完成。

模型返回 `finish_reason=length` 且用量恰好为 1,024 个输出 token 时，记为 `output_limit`。保留该次回复，不执行截断的动作，已提交的调用仍交上游评分。轮数上限 `turn_limit` 单列。模型身份、输出用量或传输错误仍阻止该分片出分。

`config.json` 保留任务顺序和运行配置。模型目录内的 `result_simple.json` 记录上游交互，`result_valid.json` 记录评分输入。StreamPilot 还在 `interaction_log.streampilot` 中保存每次请求前的调度状态，包括可继续的子任务 `ready`、待返回的调用 `pending`、已关联回执的调用 `bound`、提示原文和实际消息列表的 SHA-256。`call:1` 表示第一次有效提交。新运行的 `config.json` 和 `summary.json` 标有 `policy_version: 3`。未标版本的旧 StreamPilot 记录按 v1 核对。v2 文本规则仅用于历史重放。禁止跨版本合并或配对两种延迟。拦截轮另存 `guard`，含原始提议、原因和决策。未交给上游的轮次在 `guard.usage` 中保留用量，汇总时只计一次。上游输出 `result.csv` 与 `process_list.json`。模型服务错误或评测缺项时，程序保留失败记录并退出，不生成成功汇总。

## 固定策略比较两种延迟

以下示例沿用前面的两组 StreamPilot 结果。`compare` 核对策略、任务顺序、模型、端点、输入摘要、轮数上限和采样设置，列出两组分别通过了哪些任务。对比过程只读本地记录，不请求模型或执行工具。`repeated_calls` 按题统计同一子任务中调用文本完全相同的重复次数，扣除首次。调用之间可能发生状态变化，无法仅据此判定重复是否多余。

```bash
uv run --project packages/benchmarks --frozen streampilot-benchmarks asynctool compare \
  --immediate "$dev/streampilot-0" --delayed "$dev/streampilot-1" \
  --out "$dev/paired.json"
```
