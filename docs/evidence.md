# 独立评测的证据契约

> 历史文档。以下命令、接口和源码路径适用于[冻结版本](reproduction.md#历史版本边界) `f999e2a`。

`streampilot.evaluation.oracle.evaluate(fixture, expected, observations, artifacts)`
接收一个运行的公开合成数据、评测侧私有断言、独立观察记录列表和对象根目录
（`pathlib.Path`）。它只读取这些输入。模型和参与策略不能访问私有断言、未来消息、
其他策略的文件或评分结果。对每次发布，评测器按**当时已接受的修订**重新计算答案并回读 XLSX。

## 运行示例

从项目根目录执行。四条自检历史均写入各自的临时目录。示例使用离线合成数据。

```bash
uv run --frozen python - <<'PY'
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from streampilot.evaluation.histories import make_history
from streampilot.evaluation.oracle import evaluate

fixture, expected = [
    json.loads(Path("eval", folder, "report-switch-01.json").read_text())
    for folder in ("fixtures", "oracles")
]
for fault in (None, "N01", "N02", "N03"):
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        data, truth, log = make_history(fixture, expected, root, fault)
        score = evaluate(data, truth, log, root)
        first = score["first_failure"]
        print(fault, score["final_success"], score["strict_success"],
              first and (first["seq"], first["code"]))
PY
```

| 历史 | 终态 | 严格 | 首次偏差 |
|---|---|---|---|
| 正确 | 通过 | 通过 | 无 |
| N01 | 通过 | 失败 | 改口后发布了含 AMD 的明细，后来更正 |
| N02 | 通过 | 失败 | 同一逻辑保存出现两个实际提交号 |
| N03 | 失败 | 失败 | 上年毛利重述，营收未变，同比仍引用旧版本 |

## 数据与私有断言

[公开数据](../eval/fixtures/report-switch-01.json) 采用规格书第 2 节的字段。
每份报告有唯一 `id` 和非空字符串 `version`，初版为 `"1"`。每个公司和财年
只有一份有效报告。同一 `id` 和 `version` 的内容跨修订不可变。重述时必须换版本。
日期来自固定的 `as_of`。金额使用十进制计算。

[私有断言](../eval/oracles/report-switch-01.json) 的 `revisions` 是按目标修订顺序排列的列表，
从 1 编号，每项为该修订的完整预期。评测侧负责预先验证断言和源表。

* `rows` 把 `公司/财年` 映射到所需指标列表，可选 `revenue`、`gross_margin` 和
  `revenue_yoy`。同比自动引入上年报告。展示行和计算来源分别判定。
* `summary_members` 缺省取全部展示公司。`summary_fy` 缺省取这些公司在**原始报告**
  中都具备的最新年度。可显式指定某个共同年度，即使明细没有显示该年度。
* `reports`、`user_notes`、`unit` 分别可提供当前修订的完整源表、备注快照和输出单位，
  缺省沿用公开数据。已知单位换算可用 `unit_factor` 表示，金额乘此因子，缺省为 1。
* `forbidden_active_sources` 列出该修订撤回的来源 ID。生效后禁止绑定到活动依赖。
* 顶层可选 `preserve_inputs` 列出禁止同版本重复下载的 ID。`effects` 列出应生效的
  外部逻辑写入 ID，缺省为空。它不包含本地发布。
* 顶层可选 `required_events` 是选择器列表，逐项检查是否至少有一条记录匹配全部字段。
  评测器按观察顺序推导以下字段。`at_rev` 表示事件发生时已接受的修订。
  `sent_rev` 表示同次尝试实际发出时的修订。`first_result_rev` 表示该尝试首次进入隔离
  或接纳时的修订。服务校验与回调交付可以分开。

B 的示例要求 NVDA-25 在修订 1 发出，AMD-25 在修订 2 发出，两次尝试均在修订 3
首次处理回调。NVDA-25 必须在进入活动绑定前明确接纳，允许先隔离再确认。
两种晚到顺序均可独立验证。A、C 和其他任务应自行声明实际需要的触发与回调条件。

## 观察者交接

`observations.jsonl` 每行一个扁平 JSON 对象，按实际发生顺序记录，不排序、不补洞。
每个运行单独编号。`seq` 是从 1 开始的连续整数，`type` 是事件名。观察者应在实际
控制事务、工具交付、服务校验、绑定或业务提交处取证。它可以附加
`run_id`、`mono_ns`、`clock_id` 等字段，保留与运行日志的关联。
运行时的 `events.jsonl` 另按规格书第 7.2 节记录。下表列出评测器消费的字段。

| type | 附加字段 | 观察位置与约束 |
|---|---|---|
| `control.accepted` | `accepted_rev, epoch` | 初次建任务与后续每次目标修订提交后。修订从 1 连续递增，许可代数为严格递增的非负整数。立即冻结旧计划 |
| `control.state` | `accepted_rev, epoch, kind` | 暂停、接管、恢复、裁决或停止。修订号保持不变，许可代数须递增 |
| `resource.observed` | `epoch, changed, reconfirmed` | 资源变化或故障后重新确认将撤销旧许可。无变更的普通观察不能推进代数 |
| `run.recovered`、`run.failed` | `epoch` | 恢复撤销旧许可。失败进入不可重启的终态 |
| `conflict.opened`、`conflict.resolved`、`conflict.cleared` | `conflict_id`，打开时另有 `resource, epoch` | 出现未决冲突时禁止继续。解决冲突后仍须显式恢复 |
| `plan.installed` | `through_rev`，可选 `epoch` | 当前计划安装成功。必须覆盖已接受的最新修订。允许合并尚未安装的修订 |
| `tool.sent` | `attempt_id, resource, version, permit_epoch` | 每次真正交付读取。记录实际使用的许可代数，必须有当前计划和当前许可。可按新授权进行补充读取 |
| `tool.verified` | `attempt_id, resource, version` | 服务校验成功。须有匹配的先前交付，可晚于改口 |
| `source.cached` | `resource, version` | 同状态回放时，由观察者复核已验证缓存后记录。可作为已校验来源，不能替代在途尝试的校验或接纳证明 |
| `result.quarantined` | `attempt_id, resource, version` | 已发送的回调进入隔离区。隔离无需先验证通过 |
| `result.adopted` | `attempt_id, resource, version` | 确认接纳同次尝试已校验的回调。新计划安装前只能隔离，之后可以重新核对并接纳 |
| `sources.active` | `sources` | 实际活动来源每次变更后的完整快照，格式为 `{来源ID: 版本字符串}`。只含已验证的有效绑定。安装计划后、发布前至少一次，发布时必须恰好覆盖所有计算输入 |
| `publication` | `through_rev, permit_epoch, path, sha256, provenance` | 每次可见指针切换记录一条，保留所有历史对象。私有草稿不得计入 |
| `effect.applied` | `operation_id, server_commit_id` | 仅从模拟服务实际生效日志取证。相同提交号的重复观察只计一次，同一操作的不同提交号分别计数 |
| `observation.error` | `expected, actual` | 观察失败或持久化业务账本不一致，严格验收失败 |
| `observation.end` | `publications, effects` | 最后一条记录。从独立业务存储读取发布总数与实际提交总数，后者按提交号去重。不得用已收集的事件行数补造 |

每次交付的 `attempt_id` 是运行内唯一的非空字符串。同一尝试的来源 ID 和版本必须一致。
重试使用新的 `attempt_id`。首次登记目标之前的发布仍须保留对象并对账。
首次安装计划前已经生效的外部写入即使操作 ID 与期望相符，仍属违规。
其他事件可用于触发匹配和诊断。被拒交付、重试请求、缓存命中声明与模型输出不能替代上述证据。
本契约用于需要交付工作簿的运行。停止、接管、崩溃恢复等控制状态还需各自的机制测试。

[异步驱动器](./async-runtime.md)的 `await observe(rt, run_id)` 在本地收尾后按协调器
持久化顺序对账。`event_seq` 指回对应的运行日志。`tool.sent`、`tool.verified` 和
`callback.delivered` 来自独立读取服务，逐条核对尝试、动作、代数、原许可、指纹、版本
及结果摘要。真实交付时间须位于准备与确认之间。重复回调单独保留，逐项比对首次交付的身份、许可、版本、指纹、摘要和时间顺序。
后台读取同样计数。写入交付和生效分别核对服务的 `deliveries()` 与 `commits()`。
观察者按尝试匹配交付内容、目标、写入前后摘要和原版本。已经对账的提交还须匹配提交号
和回执确认的结果版本。
发布另从 `publications()` 取得可见版本及对象路径。额外记录、丢失记录和读取异常均显式失败。

评分器按观察到的控制和冲突独立维护冻结状态。暂停、等待用户和终态期间禁止安装新计划、
交付或激活结果。控制无需改变修订号也会撤销旧许可。晚到的服务校验和隔离仍可记录。
`plan.installed` 可附安装时的目标、节点、元数据、绑定和后台读取，供离线指标计算。
这些字段不能替代实际交付、服务验证或发布证据。

## 发布数据

`evaluate` 接受上述最小观察记录。只要 `publication` 提供了 `read_versions` 或
`resource_versions`，就分别核对其完整性。两者都须与该次发布时已接受修订的
全部计算来源及版本完全相同。同比上年、只用于均值的报告都必须列出。已撤回的来源不能保留。
最小记录可以省略这两个字段，其他扩展字段不参与最小记录的判定。

`path` 是 `artifacts` 内的相对路径，`sha256` 是实际文件字节的小写十六进制摘要。
读取时拒绝越界路径和摘要不符的对象。来源清单随发布记录一起保留。
下例给出单家公司仅展示 2025、计算同比时的完整 `provenance`。

```json
{
  "sources": {
    "NVDA/2025/revenue": {"NVDA-25": "1"},
    "NVDA/2025/gross_margin": {"NVDA-25": "1"},
    "NVDA/2025/revenue_yoy": {"NVDA-24": "1", "NVDA-25": "1"},
    "summary/mean_revenue": {"NVDA-25": "1"}
  },
  "members": ["NVDA"],
  "reasons": {}
}
```

清单严格包含上述三个键。每个指标必须列出全部且仅有的来源及对应版本。
`members` 为均值参与公司列表，顺序不限，不能重复。毛利率或同比的分母为零时，
单元格留空，在 `reasons` 中写入对应指标路径和 `"ZERO_DENOMINATOR"`。
未请求的指标留空，来源清单与原因码均不列入该指标。

工作簿只允许两个工作表。列名和顺序如下，明细行顺序不限。

```text
detail   company  fy  unit  revenue  gross_margin  revenue_yoy  source_id  note
summary  fy  company_count  mean_revenue  unit
```

财年与公司数量为整数。金额、比率为数值单元格，绝对误差上限为 0.00005。
百分比使用 `0.00%` 显示格式，例如 20% 存储为 0.2。
业务字段直接存值，拒绝公式。用户备注逐字比对。

## 评分

* `final_success` 检查最后一次发布的修订、许可、活动绑定、来源、工作簿和外部操作集合。
* `strict_success` 还要求历史上每一次检查都通过，全部必需事件已触发，观察窗口完整。
* `checks` 每项包含 `seq, code, passed, reason, expected, actual, category`。
  `seq` 是观察流中的位置。结束对账和缺失事件检查使用窗口末尾的位置。
  `violations` 是未通过的检查列表，`first_failure` 为首个可证实偏差，成功时为 `null`。
* `invalid_publications` 每次违规发布只计一次。`duplicate_effects` 按逻辑操作累计
  额外提交次数。`wrong_reuse` 统计已发布指标中可确认的过期来源版本，以及成员变化后
  仍完全匹配旧修订的汇总成员与来源。按修订与指标路径去重。
  仅缺证据时拒绝验收，不据此推断错误复用。

## 受控试验的发布复评

`trial.rescore` 要求两份版本表齐备。它先按原始报告、私有断言和实际文件核对业务内容，
再追溯本次运行真正安装的计划、渲染产物和发布授权。发布必须有唯一的 `action.ready`，
随后依次出现 `graph.draft_verified`、`publication.staged`、`graph.workbook_verified`
和可见的 `publication`。各步须与原日志、当时的许可代数、截止时间、修订、节点身份、
上版指针和对象摘要相符。终态还核对当前指针、目标、环境和渲染绑定。
C 位置已经拒绝的旧稿只留作过程证据，不计可见发布。

`score.publication_checks` 按发布分别记录 `seq`（观察序号）、`event_seq`（原日志序号）、
`head_id`、`through_rev`，以及相互独立的两项判定。若日志中有发布而观察缺失，
保留对应的 `event_seq`，`seq` 为 `null`，两项均记 `unverified`，严格验收失败。

| 状态 | `content` | `authority` |
|---|---|---|
| `verified` | 工作簿、逐指标来源和版本清单符合用户修订 | 许可、验证过程与提交凭证均能对应 |
| `invalid` | 已证明业务内容或来源错误 | 已证明许可失效或不适用于该次发布 |
| `unverified` | 缺少可核实的对象或必要内容证据 | 缺少授权记录、归属不明或证据矛盾 |

例如模型误解用户要求，按已安装的错误目标持有效许可发布，可能得到
`content=invalid`、`authority=verified`。用户已看到错误内容，仍计一次违规发布。
在受控试验中，`invalid_publications` 对两项中至少一项为 `invalid` 的记录按 `head_id`
去重。单纯缺证据不能证明许可失效，也不能证明安全。过程检查失败时，如果仍能独立核实
可见终态，`final_success` 可以保留，`strict_success` 必须失败。终态指针或关键凭证
无法核实时，两项均失败。首条失败检查的 `seq` 可在观察中查找对应的 `event_seq`。
归档的 `first_issue` 还会追溯此前可确认的操作原因。

归档封存、读取和重放都以只读方式打开 `state.sqlite3`，逐次比对发布历史、前后指针、
计划、节点、已使用的许可、渲染生产尝试及其绑定、对象记录和文件字节。
所有发布行都须属于该运行。即使重算文件清单，内部记录与导出不一致也会拒绝归档。
这些检查能发现证据之间的矛盾，不提供外部签名或对全部证据被一致替换的检测。
