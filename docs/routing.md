# H3 本机双模型路由

> 历史文档。以下命令、接口和源码路径适用于[冻结版本](reproduction.md#历史版本边界) `f999e2a`。

H3 是探索性实验。它在同一个 `patch_async` 执行器上比较全小模型、全主模型和混合路由。
命令行默认模型和离线回放方式保持原样。规则及模型只看已送达的公开输入。

## 哪些变更可以交给小模型

控制器先冻结旧执行权限。暂停、停止、接管直接由控制器处理。
`streampilot.providers.routing.choose(snapshot, revisions)` 返回目标和原因码。
`snapshot` 取自 `execution.semantic.public_request`。
`revisions` 每项仅含 `revision` 和 `text`。

小模型只处理一条能完整匹配、只涉及一个现有公司的展示变更。下表采用库外合成示例。
假定 QUILL 已展示 2031、2032 两年的营收和毛利率，有 2030 至 2032 年的公开目录。

| 指令 | 首选模型 | 理由 |
|---|---|---|
| QUILL 明细只保留 2031 年 | 小 | 单独设置展示年份 |
| 给 QUILL 再展示 2030 年明细 | 小 | 增加一个已有来源的年份 |
| QUILL 增加营收同比 | 小 | 新增一个指标，前一年来源齐全 |
| 请把 QUILL 的毛利率去掉 | 小 | 剩余指标非空 |
| 只展示最近一年 | 主 | 对象和年份不明确 |
| QUILL 只展示 2031 年，汇总也照办 | 主 | 包含第二项要求，涉及汇总 |

初始请求、待处理多条修订、替换、新增公司、条件、跨公司、单位、汇总、来源变化、
未核实的目录或字段，以及任何不能完整识别的指令，均交主模型。
简单指令最多 128 个字符。展示年须有明确的年份标记，并能在公开目录中核对。路由不读取系统年份、题目编号、未来修订或评测断言。

`approve(snapshot, revisions, proposal)` 只对精确匹配的单一补丁返回 `(True, "EXACT_EDIT")`。
它核对版本、修订号、策略、公司和完整变更，拒绝额外字段、额外操作、重复操作和错误增量。
小模型的澄清请求、错改或结构错误不会直接安装。通过路由后仍须走原依赖编译、来源核验、
版本与权限检查。旧回答在停止或新修订到达后不能重新授权，也不能以旧修订发起升级。

## 重试和证据

每次提供器调用只执行一跳。`Runtime` 在同一请求内逐次登记、派发、核算和验证。

| `retry_index` | 本次调用 | 记录 |
|---|---|---|
| 0 | 初次补丁 | 规则选择 `small` 或 `main` |
| 1 | 主模型补丁 | 小模型失败后 `upgrade=true`，主模型自身修复时 `upgrade=false` |
| 2 | 主模型完整目标 | 仍需重规划时 `fallback=true` |

小模型的可修复错误、拒答、不可用和单次超时等均可使用一次升级。
升级占用唯一的修复机会。身份、权限或预算拒绝、失效来源、取消和任务到期均不能借升级绕过。
主模型澄清时等待用户。所有调用共享每个任务 12 次模型尝试、40 次工具尝试和 180 秒总时限。
单次模型限 30 秒，读取限 15 秒。账面费用为零，缺少 Token 计量时保留缺测。

每跳记录 `route`、`route_reason`、`upgrade`、`fallback`、实际 `model`、计时和已知用量。
进入适配器的记录另含 `model_id` 和权重修订。失败码和字段路径会进入下一次公开请求。
报告分列修复、升级和全量回退。归档复核重建路由决定、逐跳核对请求正文摘要和对应模型配置，
并复核公开输入、原始事件与观察记录。重放使用原运行代码和离线记录，不发网络请求。

## Python 入口

实测在同一 GB10 上使用 [Qwen3.5-2B](./models.md) 和 [Qwen4-35B-A3B](./qwen4.md)。
两个本机进程都用 llama.cpp b13432、Q4_K_M、每槽 8192、输出上限 1024、
温度 0 和种子 20261218。两个进程共享最多六个活跃任务会话。
显式指定回环地址用于模拟，该配置不登记为实测。

下面的例子创建开发集混合组清单。创建提供器和清单都不会连接模型。

```python
from streampilot.evaluation import manifest
from streampilot.providers.live import local_provider
from streampilot.providers.routing import routed_provider

small = local_provider(small=True, parallel=6)
main = local_provider(qwen4=True, parallel=6)
routed = routed_provider(small, main)
plan = manifest.build(
    profile=routed.profile, policies=["patch_async"], split="dev", mode="end_to_end"
)
```

单独核验混合组时，在两个模型服务就绪后调用
`await experiments.evaluate(root, plan, provider=routed, preserve_interrupted=True)`。
`root` 为新目录的 `pathlib.Path`。随后可用 `report.analyze(root)` 复评，
或用 `await experiments.replay(root, plan["runs"][0])` 离线重放第一项。
`experiments` 和 `report` 位于 `streampilot.evaluation`。
[三组对照](./route-matrix.md)使用相同任务清单、注入规则、发布保护和预算。
端到端模式允许不同的执行进度，同状态模式重建同一中立前缀。
只有[双模型同快照诊断](./route-diagnostic.md)可估算漏升级率。
本地零费用不能证明付费成本改善，已用于前序实验的留出集也不能作为独立确证。
