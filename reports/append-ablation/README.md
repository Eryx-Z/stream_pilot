# Snapshot 与纯 Append 的配对消融

后续的[缓存开关与输入布局实机对照](../append-cache/README.md)重新生成了两组完整任务，并在固定轨迹上实测四档回执长度。本页保留首次实验，下面的命中量均为离线估计。

**暂时保留 Snapshot 默认值。** 在 17 道改口题各跑三次后，Append 多通过 4 个会话，但逐轮胜负有反转。按已有 GB10 实验的 2,176 token 粒度重放同一批输入，Append 多匹配了 13,056 个 token，同时多写了 13,046 个 token，抵消后只少算 10 个。真实模型实验关闭了前缀缓存，缓存部分是离线估算。

## 实验怎么做

使用 [预先冻结的计划](plan.md)和[题单](manifest.json)，只替换输入表示。每题先请求 A、B。等模型发出 A 的调用且该轮结束，模拟撤销 A、保留 B、新增 C。旧 A 迟到返回，运行时负责隔离，获准保留的 B 重新鉴权。模型必须完成更新后的整题。

| 条件 | Snapshot | 纯 Append |
|---|---|---|
| 第一次请求 | 当前 JSON 快照 | 相同的 JSON 快照 |
| 后续请求 | 重新生成完整快照 | 保留之前的文本，每轮追加一行描述变化的 JSON |
| 进度 | 当前各项状态 | 首次出现时记录，此后只写变动的任务项 |
| 回执和在途调用 | 仅展示当前记录 | 追加新记录，按调用 ID 移除失效记录 |
| 新增摘要、压缩、提前预填充 | 均关闭 | 均关闭 |

两组共用同一条说明增量格式的系统指令，首轮线上输入逐对核对。Append 覆盖推理时模型可见的状态变化。私有调度事件、被隔离的迟到回执、模型草稿均不写入。每次提交前从首行和所有增量重建状态，必须与运行时给该轮的快照一致。应用的鉴权、证据复核、完成验收和调度逻辑保持原样。通过实验不能证明这种追加方式适合必须彻底移除历史数据的任务。

两组在同一个关闭前缀缓存的 GB10 实例上运行 Qwen4-35B-A3B。每题两组独立生成，各跑 3 遍，按题和轮次轮换提交顺序，最多四个会话并发。温度 0，种子 20261218，每题最多 8 次推理、24 个工具提议、60 秒。保留未触发改口、协议错误和超预算会话。整题通过要求发生改口、运行时接受结束、[上游评分器](../../eval/stream_score.py)确认所有更新后的任务正确。误报指运行时接受结束但上游判错。重复执行按最终获准调用中重复的任务 ID 与调用文本计。

## 任务效果

102 个会话全部触发改口。51 对首轮输入和模型输出逐对一致，第二轮收到的原始状态也逐对相同，从这一步开始格式不同。两组后续各自推理和调用工具。[完整评分](summary.json)含每次会话的终态，详见[原始会话](sessions.jsonl.gz)和[评分程序](../../eval/append_ablation_report.py)。

| 重复轮 | Snapshot 通过 | Append 通过 | 两组都通过 | 仅 Snapshot | 仅 Append | 都未通过 |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 4/17 | 6/17 | 3 | 1 | 3 | 10 |
| 2 | 4/17 | 8/17 | 3 | 1 | 5 | 8 |
| 3 | 7/17 | 5/17 | 4 | 3 | 1 | 9 |
| 合计 | 15/51（29.4%） | 19/51（37.3%） | 10 | 5 | 9 | 27 |

Append 的整题通过率高 7.8 个百分点。以 17 个题对为单位，每题保留三次重复，用固定种子做 20,000 次配对自助重采样，差值的 95% 区间约为 −7.8 至 +25.5 个百分点。区间跨过零，数据既不能证明提升，也不能排除退化。这批题按原实验规则选取，不能代表全部 Agent 任务。

| 真实生成，均关闭前缀缓存 | Snapshot | Append |
|---|---:|---:|
| 运行时验收通过 | 47 | 46 |
| 其中上游判错 | 32 | 27 |
| 工具实际执行，含撤销项 | 262 | 271 |
| 最终获准调用中的重复执行 | 14 | 18 |
| 模型请求 | 219 | 227 |
| 各自轨迹的输入 token | 390,480 | 414,864 |
| 全部会话耗时中位数，含失败 | 7.45 秒 | 7.59 秒 |

第一轮的两道题说明了两种风险。在 `NAMO_9#NAMO_11` 上，Snapshot 只做了保留的任务，Append 还完成了新加的字符串转整数和除法。在 `DSACM_8#DSACM_30` 上，两组都执行了所需的四步，但 Append 之后又重复了两次读取，最终只有 Snapshot 通过。仅凭这些例子不能把差异归因于某个字段。

## KV 复用机会

单看两组实际输入，Append 多了 6.2%，其中包含模型选择不同动作产生的差异。为隔离输入布局的影响，固定两组全部 102 条真实轨迹里的模型动作和工具回执，把同样的 446 次请求分别按两种格式重建。用[分词脚本](prefix.py)重新应用聊天模板、关闭思考，比较同会话内所有更早输入，首轮冷算，至少保留最后一个 token，向下对齐到假定粒度。忽略生成延续和驱逐。[逐组结果](prefix.json)分别列出了两种来源。

| 固定相同轨迹 | Snapshot | Append | Append 的变化 |
|---|---:|---:|---:|
| 输入 token | 798,571 | 811,617 | +13,046 |
| 2,176 粒度可匹配 token | 13,056 | 26,112 | +13,056 |
| 2,176 粒度未匹配 token | 785,515 | 785,505 | −10，约 0% |
| 128 粒度未匹配 token | 274,283 | 235,617 | −38,666，约 −14.1% |
| 逐 token 匹配时未匹配 token | 252,875 | 214,559 | −38,316，约 −15.2% |

采用 [2,176 这一历史粒度](../prefix/README.md)时，Snapshot 来源的 219 次请求换成 Append 少 255 个未匹配 token，Append 来源的 227 次请求用 Append 多 245 个。两组各自的 51 次改口后首轮请求均未匹配到完整块。128 和逐 token 是假设情景，[尚未证实后端能按这些边界恢复](../../docs/kv-cache-backend.md)。若继续推进，优先在更长的历史或支持小粒度恢复的实例上测实际预填充量和端到端延迟。

## 有工具在途时

主实验关闭了部分唤醒，全部 446 次输入中 `pending` 均为空。为单独检查这条路径，从[自适应唤醒归档](../adaptive/README.md)取全部 12 条慢检查轨迹。每条取两个固定决策点，每组各自请求模型，合计 48 次新生成。

- 检查仍在运行、文件名刚到时，两组均有 12/12 次只请求正确的行号查询，没有重复启动检查。
- 检查和行号均已返回时，两组均有 12/12 次给出正确的状态和行号并结束。

[补充记录](pending.json)固定了历史输入，后一个决策点不使用前一个决策点的新回复。它只验证这两类状态转换，不并入主实验通过率。主实验也未覆盖多次改口或撤回已展示的敏感结果。

## 复核与复现

[采集程序](../../eval/append_ablation.py)与[后端配置](cache.json)记录了实验条件。[服务采样](service.jsonl.gz)首尾计数与客户端均为 446 次请求，1 个中间采样点不可用。442 次返回了用量，逐条与分词长度一致，另 4 次由本地重建长度。两组共 805,344 个输入 token，与服务总量一致。参考动作通过 17/17，空动作通过 0/17。

在仓库根目录使用[固定版 AsyncTool 环境](../../docs/asynctool.md)。下面的复核只读本地归档。主实验重新执行模拟工具、核对事件、原始快照与线上请求指纹，并重跑上游评分。补充检查仅重建历史决策点与复核已采集的新回复。

```bash
set -euo pipefail
export PYTHONPATH="$PWD/src:$PWD/packages/benchmarks/src:$PWD/eval" PYTHONHASHSEED=10 PYTHONNOUSERSITE=1
export PYTHON_DOTENV_DISABLED=1 PYTHONDONTWRITEBYTECODE=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
at=runs/benchmarks/asynctool/.venv/bin/python
root=reports/append-ablation
"$at" -P eval/append_ablation_report.py
"$at" -P eval/append_pending.py
```

按[已有分词复算步骤](../kv-cache/README.md#离线复算)准备 `$work` 中的四个分词文件和 `deps`，无需模型权重。使用相同环境变量和下列命令核对分词量。

```bash
PYTHONPATH="$PYTHONPATH:$work/deps" "$at" -P "$root/prefix.py" "$work" > "$work/prefix.json"
cmp "$root/prefix.json" "$work/prefix.json"
```

如需重新生成，使用空闲的同配置服务和新目录，避免覆盖原数据。模型服务应在本机回环地址 18086，保持前缀缓存关闭。复跑结果可能因模型生成波动而不同。

```bash
out=$(mktemp -d runs/append.XXXXXXXX)
"$at" -P eval/append_ablation.py --freeze --root "$out"
"$at" -P eval/vllm_sample.py "$out/service.jsonl" "$at" -P eval/append_ablation.py --live --root "$out"
gzip -nc "$out/service.jsonl" > "$out/service.jsonl.gz"
"$at" -P eval/append_ablation_report.py --create --root "$out"
"$at" -P eval/append_pending.py --live --root "$out"
PYTHONPATH="$PYTHONPATH:$work/deps" "$at" -P "$root/prefix.py" "$work" --root "$out" > "$out/prefix.json"
```
