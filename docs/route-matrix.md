# H3 三组配对实验

> 历史文档。以下命令、接口和源码路径适用于[冻结版本](reproduction.md#历史版本边界) `f999e2a`。

固定执行器为 `patch_async`。三组分别使用小模型（`small`）、主模型（`main`）和两者组成的路由（`routed`）。
每种模式各登记 24 个基础任务、每题 3 个位置、每个位置 3 组，合计 216 次。
这些任务已用于 H1。H3 只报告探索性结果。

## 登记和执行

在登记的本机环境中使用 Qwen3.5-2B 和 Qwen4-35B-A3B。两者都用 Q4_K_M 和 llama.cpp b13432，
每槽 8192 个词元，每次最多输出 1024 个词元，温度为 0，种子为 20261218。
每次任务运行限 12 次模型尝试、40 次工具尝试、总时限 180 秒，单次调用模型限 30 秒，单次读取限 15 秒。
路由升级、纠错、失败和回退都占原组预算。
本机费用为零。三组只有一个共享队列，同时最多运行六个会话。

先为两种模式登记两个**尚不存在**的目录。登记只冻结公开配置和顺序，不创建规划器或发送请求。

```python
import asyncio
from pathlib import Path

from streampilot.evaluation import route_matrix as h3
from streampilot.providers.live import local_provider
from streampilot.providers.routing import routed_provider

small = local_provider(small=True, parallel=6)
main = local_provider(qwen4=True, parallel=6)
providers = dict(small=small, main=main, routed=routed_provider(small, main))
base = Path("runs/h3")
modes = ("same_state", "end_to_end")

for mode in modes:
    plan = h3.register(base / mode, mode=mode, split="holdout", **providers)
    print(mode, plan["schedule_id"], len(plan["runs"]))
```

确认两份登记后按上述顺序执行。以下代码会实际调用本机模型。

```python
async def run():
    for mode in modes:
        summary = await h3.evaluate(base / mode, **providers)
        print(mode, summary)

asyncio.run(run())
```

开发时用 `split="dev"`，可传 `case_ids` 限定子集。单槽测试须同时设两个模型的 `parallel=1`
和登记的 `workers=1`。留出只允许完整六槽分配。
可给 `evaluate` 传同步回调 `progress(slot, score)`，每次完成封存时调用。完成次序可能和登记次序不同。

## 证据与中断

- 每个目录的 `schedule.json` 绑定三份标准清单。以种子 20261218 打乱场景与重复编号对，再沿用同一随机流，
  逐对打乱三组。每组的 `manifest.json` 和运行证据保存在以组名命名的子目录。
- 同状态模式下，先为每对制备一次中立前缀，在独立目录中分别绑定到三份清单。准备失败的三次分配也保留。
  端到端模式下，各组从初始状态独立执行。
- `admissions/0001.json` 等文件按实际准入顺序创建。每条记录包含组、序号、槽号、单调时钟读数、
  UTC 启动时间、启动记录摘要和本槽上一次封存摘要。空槽完成封存后立即取下一项。
- 每个已登记目录只执行一次。中断后保留目录和各组启动证据，禁止在原目录重试或单独补跑某组。
  需要重新实验时另建目录，保留原先中断的记录。

## 离线复评

```python
from pathlib import Path
from streampilot.evaluation import report, route_matrix as h3

root = Path("runs/h3/same_state")
paired = h3.analyze(root)
print(paired["planned"], paired["admitted"], paired["live"])
for row in paired["comparisons"]:
    print(row["reference"], row["subset"], row["strict_pp"],
          row["recovery_gain"], row["coverage"], row["task_coverage"])
for arm in ("small", "main", "routed"):
    detail = report.analyze(root / arm)
    print(arm, detail["summary"]["patch_async"]["usage"])
```

`summary` 按组给出分母、失败、严格成功、安全和实际用量。缺测和中断保留在计划分母中。
归档无效、启动顺序不符或重复启动时，配对复评会拒绝生成估计，可用单组报告排查。
`live` 为假时，结果仅用于检查流程。

`comparisons` 先比较路由与主模型，再比较路由与小模型。分别列出全部、局部、有共享来源的局部变更和纯撤回。
按基础任务、位置、场景、重复和末次指定修订配对。模式和种子在三份清单中相同。
`strict_pp` 为路由减基线的严格成功率差，单位是百分点。
`strict_including_infrastructure_pp` 也计入基础设施失败。
`recovery_gain` 按 1 − 路由时长 / 基线时长计算，只取双方都准确恢复且时长为正的位置。
同时列出位置和任务覆盖率，以及按 180 秒封顶的 `capped_gain`。零费用下的相对成本收益为空。
沿用[预先指定的分析](./local-design.md#预先指定的分析)，先按任务聚合，再以基础任务为单位配对重抽样
10,000 次，报告 95% 区间。两个模式分别复评，不合并样本。
