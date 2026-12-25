# 财报规划与执行

> 历史文档。以下命令、接口和源码路径适用于[冻结版本](reproduction.md#历史版本边界) `f999e2a`。

规划器只能提交财报目标、变更或澄清问题。编译器从公开目录推导来源、财年、授权范围和计算步骤。
[协调器](./runtime.md) 独占安装、交付、接纳和发布的权限。[独立验收器](./evidence.md) 另行核实每份发布及其历史。

## 运行一次完整示例

在仓库根目录运行。示例在一个临时目录中执行真实读取、计算、工作簿回读和原子发布。
用户只看 2025 年，执行器还要取 2024 年的营收来算同比。两次读取各有独立许可。

```bash
uv run --frozen python - <<'PY'
import json
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

from openpyxl import load_workbook
from streampilot.core import Coordinator
from streampilot.execution.tools import execute_node, prepare_draft
from streampilot.planning import compile_plan, observation

fixture = json.loads(Path("eval/fixtures/report-switch-01.json").read_text())
body = {
    "schema_version": 1, "base_plan_version": 0, "through_rev": 1,
    "strategy": "replace",
    "goal": {"entities": {"NVDA": {
        "display_years": [2025],
        "metrics": ["revenue", "gross_margin", "revenue_yoy"]
    }}}
}
with TemporaryDirectory() as folder, Coordinator(Path(folder)) as c:
    run = c.create({
        "client_event_id": "u1", "goal_text": "英伟达 2025 年营收、毛利率和同比，另列营收均值",
        "fixture_id": fixture["fixture"], "policy": "full_async",
    }, observation=observation(fixture))["run_id"]
    request = c.planning_snapshot(run)
    candidate = compile_plan(request, body, fixture, strategy="replace")
    assert c.install(request, **candidate)["type"] == "plan.installed"
    for node in candidate["nodes"]:
        key = node["node_id"]
        state = c.snapshot(run)
        if key in state["bindings"]:
            continue
        permit = c.issue(run, key)
        if node["effect_class"] == "publish":
            draft = prepare_draft(state, fixture, permit=permit)
            proof = c.stage(permit, draft.content, draft.provenance, verify=draft.verify)
            head = c.publish(permit, proof)["head_id"]
            workbook = load_workbook(BytesIO(c.read_published(run, head)))
            assert workbook["detail"].max_row == 2
            assert workbook["detail"]["F2"].value == 0.2
            print(draft.provenance["sources"]["NVDA/2025/revenue_yoy"])
            print(list(workbook["detail"].values))
            break
        delivered = []
        sent = c.dispatch(permit, delivered.append)
        attempt = sent["attempt_id"]
        result = execute_node(node, state["bindings"], fixture, permit=delivered[0])
        if node["effect_class"] == "read":
            c.verified(run, attempt, result)
        assert c.complete(run, attempt, result)["decision"] == "adopted"
PY
```

示例用同步循环展示边界。异步调度器应在每次获准交付时固定节点、上游绑定和该版本的数据源。
服务校验后调用 `verified`，回调实际交付时才调用 `complete`。本地计算只需后者。
调度器要检查拒绝事件、超时和冻结。渲染、校验与文件读写都在控制事务外完成。

## 提案契约

`compile_plan(snapshot, proposal, fixture, *, strategy=None)` 接收协调器发出的原始规划快照、
完整 JSON 字符串、UTF-8 字节或等价的字典，以及当前公开数据。它返回可直接传给
`c.install(snapshot, **candidate)` 的 `goal、nodes、metadata`。必须一起保存这三项。
编译只产生私有候选，旧请求回到协调器时仍须通过请求 ID、epoch、版本和观察快照检查。

- `strategy="replace"` 限定完整目标，`strategy="patch"` 限定有序变更。两者均允许 `clarify`。
  未指定时可验证两种输入。运行时应按本次请求限定策略，包括明确发起的完整重规划。
- 单次提案含整数 `schema_version=1`、`base_plan_version`、`through_rev`、策略及匹配的载荷。
  缺省的非活动载荷可写 `null`，例如规格第 5 节的 `"question": null`。其他非空载荷互斥。
  `parse_proposal(raw)` 只处理完整 JSON 的语法和编码。仍须调用编译器做语义与能力校验。
- `replace.goal` 要完整列出本次目标中的全部公司、展示年和指标。`normalize_goal(raw, fixture)`
  支持公司映射或对象数组，输出按公司代码索引的映射。公司只能来自公开来源登记，
  不区分大小写。示例数据还登记了英伟达、英特尔等别名。展示年可不连续，指标分别适用该公司的每个展示年。
- `summary` 缺省为 `{"metric":"mean_revenue","members":null,"fy":null}`。
  `members=null` 动态选择所有展示公司。显式名单必须非空、无重复且属于展示公司。
  `fy=null` 从成员登记的报告取最新共同财年。明确财年也须共有，可以不在展示行中。
  无共同年度或缺少同比前一年的报告时拒绝编译。
- `as_of` 固定取数据快照日期，`user_owned_fields` 固定为 `["note"]`。
  省略 `unit` 时使用来源单位。仅登记 `U` 与 `kU`，精确关系为 1 kU 等于 1000 U。
  口径换算只影响金额和均值。非零分母的比率用十进制计算并按 `0.00%` 显示。
  分母为零时保留空单元格，在相应路径写入 `ZERO_DENOMINATOR`。

`patch.changes` 按原顺序应用。后一次变更覆盖同一字段，其他字段继承。合并请求总计最多 32 个操作。

| 操作 | 除 `op` 外的字段 | 行为 |
|---|---|---|
| `add_entity` | `entity, years, metrics` | 新增公司和明确的展示范围 |
| `remove_entity` | `entity` | 移除公司，同时从显式汇总名单移除 |
| `replace_entity` | `from, to, inherit` | `inherit` 恰含 `display_years` 与 `metrics`，顺序不限。若在显式汇总名单内，同步替换成员。备注不迁移 |
| `set_years` | `entity, years` | 整体替换展示年，必需来源随计算依赖重新推导 |
| `add_metric / remove_metric` | `entity, metric` | 支持 `revenue、gross_margin、revenue_yoy`。重复添加相同指标不改计划输入 |
| `set_summary` | `summary` | 按字段更新成员、年度或指标。传 `null` 的成员或年度恢复动态选择 |
| `set_unit` | `unit` | 使用登记的单位换算 |

源报告重述、权限、备注归属与用户编辑由环境观察提供。若只需重新核对最新环境，已有目标可使用空变更序列。
模型不能声明操作许可、缓存命中、代次、依赖图、公式、SQL 或路径。

## 公开指令的范围校验

编译器逐条核对已送达的修订、上一步目标和已授权目录。它只识别少量完整的中文指令和独立的均值分句。
例如“列三家公司的明细。另列英特尔最新共同财年的平均营收。”要求 `members=["INTC"]` 和 `fy=null`。
明细中提到的其余两家公司不参加均值。未识别的措辞仍依赖规划器理解，不能据此保证任意自然语言的语义正确。

- 仅核对重述来源时，报告年份用于定位来源。增量提案可用 `changes=[]`，全量提案应复述原目标。
  改动展示范围、单位、汇总或先删除再添加同一家公司会触发 `REFRESH_SCOPE`。编译器仍按观测版本重建依赖。
- 明确只换算金额时，“千 U”和“千U”均对应 `kU`，例如“请把金额统一换算成千 U，比率不变。”
  增量提案可提交 `{"op":"set_unit","unit":"kU"}`。全量目标只改 `unit`。单位不符报 `UNIT_MISMATCH`，
  同时改动其他目标字段或重置公司身份报 `UNIT_SCOPE`。系统要求规划器修复错误，不会自动改写单位或记录被拒提案正文。
- 单独替换一家公司，或先删除一家再替换另一家时，增量和全量提案都必须满足 `remove_entity` 和
  `replace_entity` 的继承规则。例如“移除 ALP，把 Q.Z 换成 Intel，沿用 Q.Z 之前的年份和指标。”
  最终不得保留 ALP 或 Q.Z。Intel 继承 Q.Z 的展示年份和指标。动态均值继续随展示公司变化，
  固定名单按操作规则更新，其他要求不变。冲突报 `ENTITY_SCOPE`，不会代替模型修正提案。
  此检查仅识别完整指令，要求公司在授权目录中可区分，旧公司已展示，新公司尚未展示。
  若继承分句再次点名，来源和接收方必须分别指向旧公司和新公司。指定其他来源、仅改均值成员、
  或同时更改金额单位等指令不适用此检查。
- 独立点名的均值名单按公司别名解析。追加时保留原成员。“各公司”“每家公司”表示动态全体，
  此时若模型列出完整的当前展示名单，即使只有一家公司，也会把候选的 `members` 规范为 `null`。
  明确点名的固定名单不做此转换。名单不符报 `SUMMARY_MEMBERS`，
  仅改均值却改动明细或单位报 `SUMMARY_SCOPE`。
- 最新共同财年随成员变化。模型若填数字，仅当它等于成员的最新共同财年且用户要求或继承动态规则时，
  编译器才把私有候选的 `fy` 规范为 `null`。不相符的数字报 `SUMMARY_YEAR`，用户指定的固定年份保持固定。
  编译器和依赖图共用财年选择规则。登记的最新共同财年缺少读取权限时，动态请求报 `READ_DENIED`，不退回旧年。
- 明确约束与提案冲突时，模型只收到错误码和字段路径，沿用现有修复预算。
  成员指代不明、出现未决选择或要求核对未展示的同比、毛利率时，运行进入 `WAITING_USER`，
  记录 `AMBIGUOUS_SCOPE` 和澄清问题，不保存被拒提案。
  后续已送达的明确名单可覆盖未决选择。与成员无关的修订不能代替澄清。

新请求使用 `financial-report-v5`。旧档案按原 `financial-report-v2`、`v3` 或 `v4` 提示字节和原配置核验。
同一次路由的两个模型须使用同一提示版本。复现实验仍须匹配原代码版本。

### 旧请求的离线检查

用 Qwen4 H3 端到端主模型归档的公开请求、保留提案和合成金额逐步编译。原先严格通过的 63 条轨迹全部通过编译。
原先失败的 9 条中，`drop-02.A/C` 和 `mean-05.B` 的初始提案触发 `SUMMARY_MEMBERS`，
`global-02.B` 的修订触发 `REFRESH_SCOPE`。其余 5 条失败回复仅有 `MISSING_SOURCE` 等错误信息，无法重放原提案。
对 `global-02.A/C` 的合成对照，新增公司被拒，空变更通过。对 `mean-03.A/B/C` 的合成对照，
新增成员后固定旧年度被拒，动态选择得到 2024 年。另用 H2 `mean-05.C` 的 `patch_batch` 第 2 次运行，
分别按当时的公开输入检查两步，依次触发 `SUMMARY_MEMBERS` 和 `SUMMARY_YEAR`。

Qwen4 首轮 H5 的 `early` 和 `late` 记录使用 v3。对其中保留的公开提案逐步重编译，
初始“各公司”对应的单一展示公司名单规范为动态全体。追加和换公司后，两条记录的均值计划均选中英特尔和英伟达的 2025 年营收。

另按 v4 开发集当时的公开输入分别检查 84 份提案。6 份要求改用千 U 的提案中，
5 份仍填 `U`，均触发 `UNIT_MISMATCH`。1 份正确填写 `kU`，与其余 78 份提案均通过编译。
以上离线检查只验证编译行为，没有调用模型、改动原成绩或测量新提示的成功率。

## 连续修订与模型接口

若计划 1 已应用修订 1，修订 2 尚在规划，修订 3 又到达，传递按序的完整前缀提案。
两条都使用基准计划 1，各自覆盖当时的修订。下例假设 NVDA 和 AMD 原本都在目标中。

```json
{
  "proposals": [
    {"schema_version":1,"base_plan_version":1,"through_rev":2,"strategy":"patch",
     "changes":[{"op":"remove_entity","entity":"AMD"}]},
    {"schema_version":1,"base_plan_version":1,"through_rev":3,"strategy":"patch",
     "changes":[{"op":"add_entity","entity":"AMD","years":[2025],"metrics":["revenue"]}]}
  ]
}
```

全量策略同样提交两个 `replace`，分别给出修订 2 和 3 的完整目标。每个前缀必须能在本次可用目录上通过验证。
删除最后一家公司时，中间前缀可有空公司集合，映射 `{}` 和数组 `[]` 均可。
它只记录节点退出，不生成可执行图。下一次加入公司会推进代次，旧回调保持隔离。
拒绝空终态、缺项、乱序、版本不符或只给合并后的终态。完整请求只安装一次。
恢复或重新观察而没有新修订时，提交一条覆盖当前 `accepted_rev` 的提案。

`proposal_schema("patch")` 与 `proposal_schema("replace")` 返回严格 JSON Schema。两者都使用
`proposals` 数组封装，单轮也放一条。每个对象列出全部必需字段并关闭额外属性。完整目标的外部格式如下。
固定日期和字段归属由编译器填入。生成模式只约束外形，仍要以同一策略调用 `compile_plan`。

```json
{
  "proposals": [{
    "schema_version":1, "base_plan_version":0, "through_rev":1, "strategy":"replace",
    "goal":{
      "entities":[{"entity":"NVDA","display_years":[2025],"metrics":["revenue_yoy"]}],
      "summary":{"metric":"mean_revenue","members":null,"fy":null},
      "unit":"U"
    }
  }]
}
```

模型只需当前目标、已送达的修订、版本号、已授权目录摘要、工具签名、预算及必要状态摘要。
不要把内部快照、来源内容、用户备注正文、未来消息或验收数据直接发给模型。
对整个当前请求有疑问时，只提交一条 `strategy="clarify"`，其 `through_rev` 必须等于当前 `accepted_rev`。
直接提案与 `proposals` 中单条提案的规则相同。不能把问题和变更混在一起。
`question` 只能是单个中英文纯文本问题或请求，如“本报告要用 U 还是 kU？”。
收到 `Clarification` 时用 `c.wait_for_user(snapshot, "CLARIFY", question=exc.question)` 请求澄清。
`ProposalError.as_dict()` 提供 `code、path、message`，可用于一次技术修复。
未知单位需用户澄清。权限或来源缺失需重新观察，不能依赖模型声明解锁。
修复、回退、费用和超时由运行时统一约束。编译器没有请求模型或执行重试的权限。

## 版本与复用

`observation(fixture, *, notes_etag=None, focus="report", grants=None)` 是合成环境快照构造器。
`fixture.reports` 可用报告数组或按 ID 索引的报告映射，每家公司和财年仅一份当前有效报告。
源版本与备注初版缺省为 `"1"`。重述需更新报告版本，备注变更需更新 `notes_etag`。
`grants` 缺省允许读取当前登记的全部来源。显式传入时只允许其中列出的来源，值为非空授权版本字符串。
撤回后恢复访问时应给出新授权版本。应把新观察随修改、恢复或 `observe` 一起提交。
同一来源和版本或同一备注版本的不同内容会被拒绝。
环境只为已授权的来源计算内容摘要。编译与草稿验证均可使用只含报告 ID、公司、财年和版本的目录，
条件是完整提供已授权目录项和对应的可信摘要。若同时提供已授权报告金额，则重新计算实际摘要，冲突时拒绝。
显式授权表中的每份报告必须在目录、观察版本和摘要中分别存在。若目录项和摘要一起丢失，
编译会中止，避免把上个财年误当作最新共同财年。
未授权报告无需提供金额，执行器只能在对应来源的读取交付后取得报告内容。

编译器为每个前缀完整构建最多 128 个节点的 DAG。`validate_graph(nodes)` 检查拓扑、悬空引用、
写入范围、读取声明和输入指纹。生成的 `read_set` 包含全部传递来源及版本，只有 `publish` 写 `head`。
引用同一公司和财年的多个指标共享一对 `fetch / parse`。`metadata.dependency_added` 记录同比补边，
`invalidations` 按修订记录变动原因。`generations` 在节点退出后仍保留上次代次。

规范 JSON 的 SHA-256 指纹包含业务参数、工具与模式版本、授权、读取集及依赖指纹与代次。
实际的上游结果摘要由协调器绑定在 `permit.inputs` 中，安装、派发和接纳时重新核对。
全量和增量共用这些条件。`read_eligible(node, attempt)` 只用于筛选同一运行中的在途读取，
最终接纳仍须通过协调器的校验。变更备注只使 `render / publish` 失效。
金额相同而来源改版时，受影响的指标和证据仍然重新生成。

## 私有执行与回读

- `execute_node(node, bindings, fixture, *, permit=None)` 返回小型 JSON 值。建议传入派发信封。
  只有 `fetch` 读取指定来源，计算只允许使用声明的上游结果并检查摘要及来源集合。
  `render` 产出私有行、汇总和逐指标来源。十进制数按字符串存放在内部结果中。
- `prepare_draft(state, fixture, *, permit=None)` 在实际渲染前校验绑定、来源证据、计算结果和展示范围。
  建议传入本次发布许可。已有 `observation` 的来源摘要时，可以仅传带日期、单位、报告 ID、公司、财年和版本的目录。
  金额取自已绑定的报告。返回不可变 `ReportDraft`，其中 `content` 为 XLSX 字节，`provenance` 每次返回独立副本。
- `c.stage` 回读私有对象，用 `draft.verify` 核验字节、表名、列、主键、金额、比率和备注。
  报表只写数值或文本。用户备注逐字保留，超出 XLSX 限制的内容会被拒绝。
  只有 `c.publish` 检查通过后指针才可切换。重新获得的许可必须配套重新核验的草稿。
