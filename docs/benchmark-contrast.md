# Qwen4 与 Qwen4 + StreamPilot 对照

两套基准均由同一版 Qwen4 选动作，上游执行工具并评分。实验组接入 StreamPilot 的[在线证据计划](../src/streampilot/planning/online.py)，复用原规划器的[节点代次与依赖指纹](../src/streampilot/planning/_stamp.py)和协调器的[结果匹配规则](../src/streampilot/core/results.py)。每次重规划保留输入仍有效的节点。旧回执不能替换新一代结果。

| 基准 | 基线 | StreamPilot 改动 | 主要比较 |
|---|---|---|---|
| [AsyncTool](asynctool.md) | `--mode model --policy baseline` | `--policy streampilot` 追踪在途调用，拦截已知重复写入，连续三次拦截后停止 | 各种延迟下逐题比较 `acc_final` |
| [SWE-Shift](swe-shift.md) | `--agent local` | `--agent streampilot` 重新核对证据，必要时将结束提议改成一次公开读取 | 同一单元、同一分支的严格成功 |

适配器只能接收公开观测。在线计划随题目或分支独立恢复。上游仍负责外部状态、动作预算、快照和评分。这里没有启用财报应用的专用工具、数据库或工作簿发布流程。提示和控制逻辑一起改变，实验估计它们的合计效果。

## 复现

按[模型服务](qwen4.md#外部基准的长上下文服务)和两个基准各自的准备步骤安装固定上游版本。使用同一端点和模型参数。下面的路径只作示例，每次新运行使用独立输出路径。比较命令从原始记录取数，无需启动模型。

### AsyncTool

开发时先[分层抽取 96 题](asynctool.md#开发抽样)，两种策略和两种延迟共用同一份题单。全量实验按[分片说明](asynctool-merge.md)运行，合并后得到四个目录。每次比较只改变策略。

```bash
dev=runs/benchmarks/asynctool-dev-20261219
for delay in 0 1; do
  uv run --frozen python -m streampilot benchmarks contrast asynctool \
    --baseline "$dev/baseline-$delay" --streampilot "$dev/streampilot-$delay" \
    --delay "$delay" --out "$dev/contrast-$delay.json"
done
```

核对模型、生成参数、运行配置、输入摘要和题序。两组都需要保留 `result_simple.json`，用于复核逐轮用量、停止原因和调度记录。每种策略的调用数、重复次数、停止原因、模型轮数和 token 用量见 `agents`。逐题对照见 `acc_final`，`gained` 和 `lost` 列出仅实验组通过和仅基线通过的题号。工具返回可能含随机值，请保留每轮模型实际看到的内容。v2 和 v3 的模型轮数、token 和耗时包含被拦截的提议，工具调用数只计实际提交。

### SWE-Shift

两种代理使用同一个清单，分别按场景运行同一组单元。将各自所有分片传入命令，程序会重新核对分支凭证、调用记录、策略和镜像。提前结束或上游故障需保留原目录。续跑时只分配从未启动的单元。

```bash
uv run --frozen python -m streampilot benchmarks contrast swe-shift \
  --manifest runs/benchmarks/swe-shift.json --family F11 \
  --baseline runs/benchmarks/baseline/swe-* \
  --streampilot runs/benchmarks/pilot/swe-* --out runs/f11-contrast.json
```

- `agents` 列出每种策略各自的覆盖和结果。`valid_pairs` 显示哪些单元在两组都有效、仅一组有效或两组均无效的数量。
- `common` 只比较两组都有效的单元，分开报告无干预与干预分支。逐单元比对分叉时记录的实际预算和模型配置。每个分组的 `usage` 只含该组对照单元的调用和 token，用两个分支的用量之和扣除一次共享前缀。`by_instance` 按基础任务分组，多个干预位置会重复使用同一个基础任务。
- 每种代理内部的两个分支必须共用同一前缀。两种代理之间的前缀是分别生成的。`same_snapshot` 进一步要求上游工作区、控制状态和适配器的联合摘要跨策略相同。`same_snapshot_and_history` 还要求初始任务提示和分叉时的对话历史完全相同。
- `strict_success` 使用上游最终判定。任务检查、新证据、保留约束和恢复流程是分项诊断。当前固定版本的 F10 干预未通过[上游签名检查](swe-shift.md)，没有可比的模型成绩。

通过率表的 `n` 是可比较单元数，`delta_pp` 是实验组通过率减基线通过率，单位为百分点。没有可比较单元时返回 `null`。`valid_pairs` 的分母是全家族分配的单元数，差值表示有效配对覆盖率的变化。比较命令成功仅表示核对和计算完成，覆盖情况仍须查看表中分母。
