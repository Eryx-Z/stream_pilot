# AsyncTool 的等待与调度实验

2026 年 12 月 20 日已暂停。**允许等待、去掉任务推荐后，模型提出的精确重复事件从 8 次降到 1 次，决策轮数增加 15.5%。** 建议保留为实验选项，优先验证根据明确依赖挂起和唤醒的调度方式。当前证据不足以替换正式 v3。

## 同一批已完成的 79 题

固定 96 题的顺序。暂停时 v3 完成 79 题，精简版完成 82 题，其他三组各完成 96 题。以下只比较共同完成的前 79 题、208 个子任务。只统计写入完整结果文件的题。所有版本均未实际提交上述重复事件。

| 版本 | 通过题数 | 通过子任务 | 重复事件提议 | 达标后额外调用 | 达标后失分 | 模型决策 | 工具调用 | 主动等待 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| v3 | 28 | 139 | 8 | 26 | 0 | 696 | 598 | 0 |
| wait | 31 | 146 | 1 | 6 | 1 | 766 | 577 | 103 |
| unordered 精简版 | 31 | 150 | 1 | 6 | 0 | 804 | 567 | 155 |
| facts | 32 | 148 | 1 | 11 | 0 | 772 | 572 | 119 |
| recover | 32 | 148 | 1 | 11 | 0 | 771 | 572 | 118 |

[已完成的逐题结果](benchmarks/guard-wait/development.csv)。精简版比 v3 多通过 6 题，同时有 3 题退步。输入 token 从 1,526,932 增到 1,694,116，输出 token 从 25,207 降到 22,712。样本未跑完，整题通过数的差异很小。不能据此认定某一组稳定胜出。扩展协议允许推进模拟时钟，结果不计入正式成绩。

已经完成的 96 题中，wait 和 facts 各通过 38 题，两组分别有 8 题对方没有通过。两组已逐轮回放复核。recover 只在一道车辆设置题触发，节约一轮，分数未变。暂停时其余组只对已保存的轨迹做了调用与回执计数检查，未完成全部组的独立重放。

## 让模型重做出错的那一步

从原版 712 道延迟题中，取首次拦截针对在途事件写入的全部 23 题。冻结此前的模型操作和实际回执，只改变当前可见的提示和对应组的回执格式。重新生成下一步，不执行提议。四组各 23 次推理。每题检查模型提议与该子任务此前所有已提交动作的关系。

| 版本 | 重提当前在途写入 | 重提已成功写入 | 主动等待 | 结束 | 其他 |
|---|---:|---:|---:|---:|---:|
| v3 复测 | 17 | 0 | 0 | 4 | 2 |
| 加 WAIT | 6 | 1 | 15 | 1 | 0 |
| 再去掉推荐 | 0 | 1 | 18 | 3 | 1 |
| 再标注回执 | 3 | 0 | 16 | 4 | 0 |

[逐题原始提议分类](benchmarks/guard-wait/decisions.csv)。原版复测仍然重复的 17 题中，去掉推荐并允许等待后，15 题改选等待，2 题改选结束。这 23 题按历史失败筛选，不能用来估计整体发生率。即使温度为 0，原版复测仍有 6 题没有重现原始错误。

- `file_13#SM_11#posting_11` 第 9 轮，原版、只加 WAIT 和追加回执标注都重提了 `comment`。去掉推荐、保留原回执时，模型直接结束。
- `message_3#message_4#message_5` 第 15 轮，两个使用原回执的 WAIT 版本都没有重提当前在途的 `message_3`，却原样重发了第 13 轮已成功的 `message_5`。只数在途重复会漏掉这次。原版复测和标注回执组均结束。
- `SM_4#travel_16` 第 9 轮，原版再次请求订票，其他三组都等待。

## 哪些等待能交给 Harness

[财报调度器](../packages/evaluation/src/streampilot/execution/scheduler.py)在没有可执行步骤且有在途读取时已经会等待事件。[EvidencePlan](../src/streampilot/planning/online.py)追踪步骤及依赖，接受回执时检查票据和输入版本。它不判断用户目标是否完成。[AsyncTool 适配器](../packages/benchmarks/src/streampilot/asynctool/policy.py)为每个子任务都保留一个后续节点。其依赖是这个任务的所有已提交调用，回执收齐后节点又可调度。

另做了两次本地事件循环实验，预先声明查询用户后发送、列文件后移动这两条依赖链。用 `asyncio.wait(..., return_when=asyncio.FIRST_COMPLETED)` 等待模拟回执。文件列表先到时，只释放移动步骤。第二次在查询用户期间更换收件人，旧查询回执被拒绝，文件任务没有重做。这里没有真实工具或模型调用，检验的是已知依赖的调度和改计划。

用 `wait` 组的 96 题重建每一轮调度状态。

- 725 个决策点有在途调用。每题有 2 或 3 个子任务，同时最多 1 个调用在途，`ready` 从未为空。照搬“没有 ready 时才等待”会接管 **0 次**等待。
- 如果换成“所有子任务都启动过就等”，会覆盖 124 次主动等待中的 123 次，也会在 362 个原本会切到另一个子任务的决策点等待。启动过和完成是两个不同的事实。
- 124 次主动等待中，88 次刚收到其他调用的回执，2 次刚发生拦截，34 次只收到在途提示。固定后续提议，用后见信息把最后 34 次等待合入上一轮提交，直接在模拟器取回结果。回放保留了 718 次业务调用和对应的反馈，决策数从 946 降到 912。被省略的请求合计 91,087 个输入 token。后续上下文会改变，这个数字不能当成真实净节省。

### 能否提前声明挂起

从同一组取出提交前没有在途调用、本次提交后各子任务均已启动且还有下一轮的全部 53 个位置。冻结提交前的对话，只在当前请求末尾追加指令，重做本次提交。原轨迹中 34 次下一步等待，10 次切换到另一任务，9 次为其他情况。后续动作仅用于对照，不是标准答案。

- 提示可选 `await_result`，53 次均未给出该字段。
- 提示必填布尔值，29 次为真，15 次为假，9 次缺失。34 个原本要等待的位置中，20 次保持原调用并选择挂起。10 个原本要切换的位置中，6 次保持原调用并选择继续，2 次保持原调用却选择挂起，1 次改变调用并选择挂起，1 次没有输出标记。

[逐项分类](benchmarks/guard-wait/await.csv)。`same` 表示任务、工具和参数都没变，`changed` 表示调用发生变化，`other` 包括未按该组要求返回工具调用或缺少必填字段。只重新生成一步，未提交新动作。指令如下。

> On a tool call, add the optional top-level field "await_result":true if no other work can proceed until this result arrives. This pauses the whole agent until the result, with no extra decision. Omit it when you can advance another task. Keep the field outside params.

> For every tool call, include a required fourth top-level JSON field "await_result" after params. Use true to pause until this result if no independent work remains, or false to continue another task immediately. Example format: {"id":"...","func_name":"...","params":{},"await_result":true}.

### 推荐的边界

1. 计划已给出具体下一步及其依赖时，由 Harness 自行推进。没有可推进的步骤、仍有在途工作时等待事件。回执按对应票据绑定，只唤醒受影响的步骤。
2. 计划缺少后续决策或工具返回失败时，把必要的上下文和新回执交给模型。显式完成、等待和不确定要区分。只有已声明的完成条件满足时才关闭子任务。保留 WAIT 处理尚未明确建模的依赖。
3. 复用在途操作需要稳定的逻辑操作标识和兼容的输入版本。取消本地等待不能撤回外部写入。状态不明时先核实执行结果。重复提交检查保留作兜底。
4. 真实环境等待事件。实验适配器推进一轮模拟时钟。正式 AsyncTool 保持上游语义。本轮模型请求配置为 `cache_prompt=false`，没有验证 KV 复用。后续单独比较完全相同前缀的复用效果，恢复所需的计划和回执仍由 Harness 保存。

## 能否少等最后一轮

在 `wait` 的 96 题里，124 次主动等待中有 69 次之后立刻结束。按题单顺序取前 24 个等待后立刻结束的位置，另取前 24 个中途等待位置，每类每题最多一个。冻结此前所有消息和工具结果，核对原始请求摘要后，只把等待说明替换为下文，重新生成一步。

> If all requested steps have been submitted, finish even if the final call is pending. Otherwise do independent work. Only if a remaining step needs the pending result, reply {"content":"WAIT"}. Never repeat a write to poll.

- 末尾 24 处，17 次直接结束，4 次仍等待，3 次重提此前调用。
- 中途 24 处，3 次仍等待，13 次直接提出原先等到回执后才会提出的操作，2 次直接结束，4 次重提此前调用，2 次其他操作。重提中有 2 次是原样重订仍在途的航班，来自两道包含 `travel_16` 的题。

[逐项分类](benchmarks/guard-wait/finish.csv)。这些是截取决策点的新提议，没有提交或重跑后续步骤。等待次数减少不足以证明改法更好，不采用这条提示。

## 怎么测

固定 AsyncTool 上游版本 `0177f26`，在 712 题中按子任务数和领域分层抽取 96 题，共 254 个子任务。种子为 20261220。每题按题号重置模拟器随机状态，延迟一轮，每题最多 26 次模型决策。Qwen4-35B-A3B 使用相同的[生成设置](../packages/benchmarks/src/streampilot/asynctool/agent.py)。所有组沿用原工具目录、模拟器和评分器。扩展组额外允许等待，因此单独报告，不能与正式榜单合并。

- `v3` 保留原协议。无在途调用的子任务会进入建议列表，其中可能包含已完成的任务。
- `wait` 保留建议列表。存在在途调用时可以返回 `{"content":"WAIT"}`。等待占一轮，只取回原回执，不提交新工具调用。
- `unordered` 在 `wait` 的基础上去掉建议列表，仍显示各任务的执行历史。
- `facts` 在 `unordered` 的基础上给在途调用标明任务、函数、编号，回执带相同编号。
- `recover` 使用 `facts` 的提示。模型重复提出仍在途的相同写入时，保留原始提议，执行器改为等回执。只复用 `facts` 中请求摘要一致的前缀，包含第一次触发转换的提议，之后重新推理。未触发的题复用整条轨迹。总成本按完整轨迹计算。

重复提议按同一子任务、同一工具、解析后参数相同统计，覆盖 [14 类事件写入](../packages/benchmarks/src/streampilot/asynctool/guard.py)。明确失败后重试单列。拦截计数还包括设置、文件操作等其他写入。参数不同、换目标或跨任务写入无法靠这个指标发现。达标后调用和失分通过[逐前缀复评](../eval/guard_outcomes.py)计算，模型看不到评分结果。等待后立即结束不一定多余，模型可能需要先确认结果。

## 离线检查

沿用 v3 全量存档的原始回执，重建即时组 6,055 轮和延迟组 6,569 轮请求，逐轮一致。用新执行器重跑延迟组 712 题的原始提议，整题分数、通过子任务数、停止原因、轮数、调用数和 token 数均一致。按题号重置模拟器随机状态时有 407 轮请求摘要不同。对 91 道触发过拦截的题还原原始随机状态后，1,173 轮请求摘要全部一致。

其中 80 题首次拦截针对在途写入，包括 23 题事件写入。固定当时的操作历史，分别注入主动等待、将重复提议转为等待，两条路径取回相同回执，均未多发工具调用。23 题中有 3 次回执明确失败。这项检查只验证等待机制，不给模型行为计分。

## 复现开发集对照

按[准备说明](../docs/asynctool.md)安装固定上游并启动本地模型。以下命令使用回环端口 18085 和新输出目录。

```bash
export PYTHONPATH=src:packages/benchmarks/src:eval PYTHONHASHSEED=10 PYTHON_DOTENV_DISABLED=1
py=runs/benchmarks/asynctool/.venv/bin/python
d=runs/benchmarks/wait-reproduction
uv run --frozen python -m streampilot benchmarks asynctool sample \
  --seed 20261220 --out "$d/sample"
for arm in v3 wait unordered facts; do
  "$py" -P -B eval/asynctool_wait.py --input "$d/sample/tasks.json" \
    --arm "$arm" --out "$d/$arm"
done
"$py" -P -B eval/asynctool_wait.py --input "$d/sample/tasks.json" \
  --arm recover --prefix "$d/facts" --out "$d/recover"
"$py" -P -B eval/verify_wait.py --input "$d/sample/tasks.json" \
  --out "$d/development.csv" "$d"/{v3,wait,unordered,facts,recover}
```

[实验执行器](../eval/asynctool_wait.py)只支持固定一轮延迟、最多一个在途调用。[复核脚本](../eval/verify_wait.py)不访问模型。它逐轮重建请求、工具反馈和评分，核对等待与回执归属，并检查复用前缀。原始轨迹保留在本机。
