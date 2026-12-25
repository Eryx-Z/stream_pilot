# 本地实验报告

> 历史文档。以下命令、接口和源码路径适用于[冻结版本](reproduction.md#历史版本边界) `f999e2a`。

从[已归档的实验](./experiments.md)复评，使用 Python 3.12 和归档以外的新输出目录。

```bash
python -m streampilot report --run-dir runs/dev --out reports/dev
```

命令完全离线，可读取迁移后的只读目录。它不会启动提供器、重放业务动作、修复封存或续跑中断项。
退出码 0 表示完成报告生成。请查看报告中的完成数与失败原因。
根清单不匹配、已有写入者或输出路径不安全时，命令返回错误。
单项证据损坏时保留该项的失败记录，继续核验其余分配。

| 文件 | 怎么读 |
|---|---|
| `report.md` | 先查分母、失败和缺证，再看时延、工作量、费用与配对区间。最多展开三个失败样例，优先列可重放的项 |
| `summary.csv` | 每个策略一行，含清单和模型标识。点号分隔分组字段，例如 `reads.inflight` |
| `comparisons.csv` | 每个比较与任务子集一行。列出严格成功与精确恢复的独立分母、原始中位数和区间 |
| `report.json` | 格式版本 1。含原始 `manifest`、中立制备 `preparations`、逐次 `runs`、按策略索引的 `summary`、`bootstrap` 与 `comparisons` |

JSON 的缺测值为 `null`，表格显示 N/A。时间均以纳秒保存，正文按毫秒显示。
美元金额为十进制字符串，Markdown 最多显示八位有效数字。CSV 与 JSON 保留计算精度。
固定回放只提供同机机制观测。未登记的合成适配器即使返回计量值也不能证明在线收益。
自定义本机端点与模拟 Responses 归为诊断。模拟费用只用于核对费用上限。
`wire_sends` 统计请求正文交给 HTTP 客户端的次数，无法证明对端已接收。
排队时长不超过进入提供器至首字、返回或完成三者中最早的可用时刻。离线重放核对原件中的排队时长。
非流式 Responses 的首字时刻缺测。详见[模型回执](./models.md)。

`measured_policies` 只列登记配置下有完整交付证据、正值输入与输出及有效计费的策略。
所有策略均有此类证据时，整份报告才标记 `live=true`。每项实测比较须单独核对两臂，
H2 还须核对全量对照。拒答或截断的已知费用仍计入金额，不能单凭这些记录确认完整实测。

以首个可证明的偏差归因。明确的生成长度上限（流式 `finish_reason=length`
或 Responses 的 `incomplete_details.reason=max_output_tokens`）记录为
`OUTPUT_LIMIT`，归入预算。明确拒答 `MODEL_REFUSAL` 归入意图。
两类均留在合格分母。缺少结束标志、端点或模型不符、原因不明的中断归入基础设施，
仍保留在计划总数和含基础设施的成功率分母中。

## 找到失败原件

从运行根目录按 `evidence_path` 定位归档。`first_issue` 给出首个可证明的问题。
`event_seq` 对应 `events.jsonl`。`first_failure` 保留最早失败的独立断言，
其中的 `seq` 对应 `observations.jsonl`。判断以重新打开的原件为准。
服务发送与校验时刻还须匹配 `service.jsonl` 和独立数据库。
程序逐项重算断言，核验原始目标、每版计划和绑定、实际工作簿、发布许可和生效记录。
已发布内容有误，即使持有有效写入许可，也会单独计入内容错误。后续修正无法消除历史违规。

在原实验根目录执行 `replay_command`。重放需要相同版本和相同代码字节的程序包。
离线复评允许使用更新的运行器，仍须匹配数据与评分器。
在生成 `reports/dev` 的工作目录运行下例，按清单顺序查看前三项失败。

```bash
python - <<'PY'
import json
from pathlib import Path

report = json.loads(Path("reports/dev/report.json").read_text(encoding="utf-8"))
failed = [r for r in report["runs"] if r["first_issue"]]
for r in failed[:3]:
    print(r["evidence_path"], r["first_issue"], r["replay_command"])
PY
```

`evidence=verified` 表示封存可复核。仍可能有任务失败或 `NOT_STARTED`。
`missing` 表示无启动和完成记录。`interrupted` 表示已登记但未完成归档。
`invalid` 表示原件不一致。后三种情形均不能据以确认成功、安全或零费用。
即使后一次启动成功，`starts` 和 `incomplete_starts` 仍保留历史启动与未核验次数。
此时只报告已封存行为及已知费用小计。没有完整原件时不提供重放命令。

## 分母与时刻

- `planned` 为原清单中实际分配到该策略的位置和重复次数。仅在适用场景分配 `filter_only`。
  `triggered` 表示在指定业务点受理改口，分母为全部分配。漏触发原因见 `trigger_misses`。
  后续修订可能尚未送达或安装。不能用触发标记推定后续成功。
- `eligible` 排除证据不可核验和明确的基础设施故障。预算超限、意图错误、澄清、未达到目标仍计入。
  `final_rate` 和 `strict_rate` 用该分母。`final_including_infrastructure`
  与 `strict_including_infrastructure` 同时保留全分配口径。
- `interventions` 逐条记录预定改口。末次普通变更汇总到 `recovery`，
  纯撤回到 `withdrawal`，更早的待测改口到 `earlier`。同状态模式的中立前缀只保留历史，
  标为 `prefix`。连发的 U2 保留等待下一指令、扣留及实际放行时刻，单列未交付和超时。
- `t_in` 为入口时刻。`t_accept` 为同一单调时钟下最后一次提交前采样。
  `accepted_upper_ns` 为返回后的上界。两者之差为 `uncertainty_ns`。
  `registration_ns` 为登记耗时。首字、首个结构化输出、首次通过校验、安装、
  首个有效动作和正确发布的间隔都从受理算起。调用明细中的各阶段保留原始时刻。
- `exact` 只接受独立证据确认的变化。命中新来源的实际发送须有同次许可、
  版本、校验和交付凭据。计算须经值或原因、依赖与绑定核验。
  延续读取的回调、计划安装、缓存声明和重复投递本身不算首动。
  纯撤回用目标、权限和活动绑定已更新后的第一条有效 `sources.active`。
  C 还须等旧草稿拒绝与新计划执行屏障通过，清理放行无效。
- 首次独立确认的正确可见发布为 `publication_ns`。若只能据此确定恢复上界，
  标为 `upper_bound`。未见推进为 `unresolved`，未触发为 `missing`，
  在推进前已被后令覆盖为 `superseded`。后者不填零，不进入封顶分析。
  各时延组的 `planned`、`triggered` 和 `missing` 保留全部分配。
  `eligible` 排除基础设施故障（`infrastructure`）、被覆盖及无变化的改口。
  未恢复率只计算合格项中的漏触发和未见推进。敏感性分析用共同总时限替代合格项的非精确恢复。
  预算耗尽和提前退出均保留。缺证和提供器启动失败不计超时。
  本地语料没有停止或同输入双模型诊断，停止时延和漏升级率均为 N/A。

## 读取、计算与计量

读取保留与采纳以末次实际受理为边界。`read_attempts` 可追溯尝试、首次交付、核验序号与交付次数。
一次回调重投只产生额外交付，不产生新发送或新缓存身份。
`completed` 统计干预前已交给参与者、验证通过且新目标仍需使用的旧读。
`inflight` 统计已发送、未关闭、尚未交付且目标仍需的旧读。服务校验完成也可能仍在途。
`obsolete_deliveries` 统计不再需要的旧读取后来实际交付的次数。另列过期尝试及已采纳数。
`unwanted_sends` 统计改口后新发、目标不需要的读取，包括重新获准的后台读取。

来源对照按唯一的来源 ID 与版本计算。`from_empty` 假设空缓存，每项读取一次。
`after_completed` 再扣除有效已完成项。`after_inflight` 再扣除后来实际核验送达的有效在途项。
`new_sends` 为实发次数。少发必须结合终态和严格成功判断。没有末次受理记录时不参与对照。
删除后同名重加的业务身份要求重新生效，不能只凭名称和版本沿用。

`reuse_bindings` 按修订与节点去重，合并计算和已采用过的读取绑定。
初次采纳的在途结果不计复用。缺证据与已证实错误分列。
`work.computations` 统计调度器启动的计算。`verification_computations` 统计完成草稿检查时实际复算的计算节点。
`verification_ns` 汇总草稿及工作簿校验阶段的记录耗时，含文件工作。
重叠阶段不能相加作为端到端时延。调度器的缓存命中也不能等同于免除全部计算。

`usage.attempts` 对应全部持久登记的逻辑尝试。每项只计一次。
`prefix_attempts` 消耗逻辑预算，不调用待测模型。`measured_attempts` 包含修复和整份回退。
`retries` 涵盖这两类。回退率以首轮提案数为分母。共享制备按场景与重复只计一次。
`invoked_ns` 为空即未进入提供器，实际发送、Token 和费用均为零。
已进入不等于已发到线上。`returned_ns` 为空表示未观察到返回，已知费用仍保留。
无独立网络凭据时 `wire_sends` 为 N/A。

费用按各次待测请求的 `cost_usd` 回执合计，包括失败、重试和回退。
已进入且缺价的调用保留未知，另列 `known_usd` 和 `unknown_attempts`。
没有严格成功时，`per_success_usd` 为 N/A。缓存 Token 与推理 Token 分列，不再加到输入、输出或总量中。

离线报告接受零费用和 1E−128 至 1E+128 美元的单次正费用，十进制系数最多 128 位。
超出范围、无效或缺失时，该次费用未知，原因见 `calls[].cost_error`。
这是报告的数值处理范围，原始回执保持不变。其他独立账单和 Token 计量仍可核对。

Token 回执按非负整数读取。整数和十进制字符串须小于 2⁶³，浮点值还须小于 2⁵³ 且为整数。
输入与输出各自的别名和内外层缓存数须一致。缓存、推理数不能超过对应输入、输出。
输入、输出均可核实且未提供总数时，按两者之和补总数。矛盾的总数留空。
`calls[].token_errors` 按字段列出异常原因。`usage.invalid_token_receipts` 统计有异常的待测回执。
正常的部分缺测不计为异常。只有受影响字段缺测，其余字段和已知小计保留。

## 比较与结论

按[事前登记的设计](./local-design.md#预先指定的分析)配对。
同一清单内按基础任务、位置、重复和末次修订匹配。
`strict_positions` 为分配位置数，`eligible_pairs` 要求两组都合格。
`strict_pp` 为合格对的严格成功率差。`strict_including_infrastructure_pp` 保留全分配口径。
`positions` 与 `tasks` 专指时延分母。`all` 的严格成功包含纯撤回，普通时延不含纯撤回。
位置与任务覆盖保留全部预定分配。精确和封顶估计只用双方均合格的配对。
`capped_pairs` 和 `capped_tasks` 记录封顶所用的位置与基础任务数。没有合格对时不计算封顶改善。
`local` 保留整体替换。`shared` 另要求变更前后有同版本来源交集。
`withdrawal` 单列纯撤回。

同一任务内先汇总位置与重复。每个统计量按基础任务 ID 排序，用固定种子 20261218
有放回重抽样 10,000 次，以线性插值取 2.5% 和 97.5% 分位。
费用比每次以抽中各组的费用总额除以各组严格成功总数重算。
任一抽样出现零分母时，费用区间为 N/A。所有门槛比较在展示舍入前完成。
缺少合格配对、证据不足、存在严重违规或历史中断时，不作改善结论。
统计支持仅限已登记的实测留出组，仍须独立核对机制验收。
