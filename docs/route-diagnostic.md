# H3 同输入双模型诊断

> 历史文档。以下命令、接口和源码路径适用于[冻结版本](reproduction.md#历史版本边界) `f999e2a`。

在三组完整任务实验前，用同一批待处理修订分别测小模型和主模型。每个场景只取一次
`patch_async` 初次请求。两组独立生成提案，不运行模型提出的动作，不做修复、重试或回退。
这批基础任务已用于 H1。诊断结果只作探索，不能用于选择提示、模型、路由阈值或样本。

## 执行顺序

使用同一份代码和独立的新目录。先完成全部冻结，再启动小模型测量。小模型组封存后才能测主模型。
两组各按同一顺序最多占用六个会话，测量时不并行启动其他实验。服务按
[本机模型配置](./qwen4.md)准备。三个阶段可以分进程运行，复用相同的目录和配置。

```python
import asyncio
from pathlib import Path

from streampilot.evaluation import route_diagnostic as diag
from streampilot.providers.live import local_provider

root = Path("runs/h3-diagnostic")
small = local_provider(small=True, parallel=6)
main = local_provider(qwen4=True, parallel=6)

print(asyncio.run(diag.prepare(root, small, main)))
print(asyncio.run(diag.measure(root, "small", small)))
print(asyncio.run(diag.measure(root, "main", main)))
```

`prepare` 不创建待测规划器。它固定 24 道留出任务的 72 个位置、种子 20261218、
代码、数据、两套模型及预算。仅开发测试可选 `split="dev"`、`case_ids` 子集，
使用一槽或六槽本地模拟服务。留出运行只接受登记的两套六槽 ARM 本机模型配置，
输出上限 1024，温度 0，付费上限 0。

每个场景先按[本地实验设计](./local-design.md)制备 `full_async` 中立前缀，再用固定答复
重建相同历史，实际送达控制指令，采集最终待处理的公开请求。编译上下文和用量均按该前缀核对。
连发时回放的 U2 占用一次逻辑规划额度，答复未安装，后续请求同时包含 U2、U3。
若 U2 已安装，待处理请求只含 U3。每任务上限 180 秒、12 次规划和 40 次工具调用，
单次规划限 30 秒、读取限 15 秒。回放占用不计入实测令牌和模型时延。

## 封存和复评

| 目录内路径 | 内容 |
| --- | --- |
| `manifest.json` | 小模型的标准同状态清单、主模型配置及联合摘要 |
| `prefixes/` | 合成中立前缀和准备异常证据，仅评测侧可见 |
| `inputs.json` | 冻结顺序、前缀摘要、回放次数、公开请求或缺失原因、输入摘要 |
| `small/`、`main/` | 每个索引的 `N.start.json`、`N.json` 和全组 `seal.json` |

实测只向规划器传 `snapshot`、`revisions`、`budget`。模型请求体由同一套模板生成，
除模型标识外字节相同。逐条核对实际发送的正文摘要、用量和时间。
保存结构化答复和公开错误码，未登记的公司名替换为问号，澄清问题按提供器规则脱敏。
主模型封签绑定小模型封签。可另存返回的 `inputs_id` 和两次 `seal`，用于迁移后核对。

意外中断后在同一目录再次调用同组 `measure`。已封存的组只复核，未封存的组只继续尚未启动的请求。
已有启动凭证但没有结果的项记为 `INTERRUPTED`，保留在总数中，不假设用量为零。
启动凭证的 `batch_start` 记录本次新发的首个索引。批内按单调时钟检查顺序，重启后按连续索引核对。
只要主模型归档目录已存在，小模型组就只允许复核原封签。迁移时须保留两组目录和启动凭证。
两个封签齐全后可在无服务环境下复评。

```python
from pathlib import Path
from streampilot.evaluation.route_diagnostic import rescore

report = rescore(Path("runs/h3-diagnostic"))
print(report["arms"])
print(report["paired"], report["opportunities"], report["missed_upgrades"])
print(report["missed_upgrade_rate"])
```

- `arms` 分组报告总数、已调用数、实际发送数、结构通过数、编译通过数、语义正确数与对应比例。
  `schema_rate` 要求通过封闭的提案结构校验。`valid_rate` 还要求可编译，澄清不计合法计划。
  `valid_ms_p50` 从规划器调用前计到通过编译，仅统计合法计划，样本量见 `valid`。
- `semantic_rate` 要求所有待处理修订均正确。`revision_accuracy` 按修订数统计，
  `final_accuracy` 仅检查最后目标。逐条重编译，按私有断言核对行、指标、均值成员与财年、
  单位、读取版本及必要的身份更新。错误的中间目标不会因末条目标正确而通过。
- `pairs` 保留每个位置的两侧结果、逐修订判断、时延、令牌、失败原因、初选和最终路由理由。
  缺测不计成功，未能判断的修订为 `None`。令牌总数只累加已知记录，包括失败请求。
  `usage_missing` 统计已知发出且缺用量的次数，`unavailable` 单列未取得调用记录的项。
- `paired` 要求双方都有调用记录。仅在配对中小模型失败、主模型成功时记一次
  `opportunities`。按冻结规则，直达主模型或要求升级均没有漏升。
  若仍采用小模型或停止，计入 `missed_upgrades`。两者之比为 `missed_upgrade_rate`，
  零分母返回 `None`，显示为 N/A。诊断用量单列，不并入完整任务的成功成本。
