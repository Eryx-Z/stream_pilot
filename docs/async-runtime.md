# 异步报表与受控实验

> 历史文档。以下命令、接口和源码路径适用于[冻结版本](reproduction.md#历史版本边界) `f999e2a`。

`streampilot.runtime.Runtime` 在一个事件循环里管理多个运行。每个目录只有一个
[持久化协调器](./runtime.md)。规划、工具请求、回调释放和发布分别调度。模型或文件校验
阻塞时仍能接受控制。所有交付、绑定和发布都要经过协调器。

## 运行两种晚到顺序

在项目根目录执行。示例只使用本地合成数据。评测器在执行完成后才读私有预期。

```bash
uv run --frozen python - <<'PY'
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from streampilot.evaluation.driver import report_switch, run_case
from streampilot.evaluation.oracle import evaluate

async def main():
    data = json.loads(Path("eval/fixtures/report-switch-01.json").read_text())
    with TemporaryDirectory() as tmp:
        for reverse in (False, True):
            r = await run_case(Path(tmp) / str(reverse), data, report_switch(reverse=reverse))
            expected = json.loads(Path("eval/oracles/report-switch-01.json").read_text())
            score = evaluate(data, expected, r["observations"], r["artifacts"])
            order = [e["resource"] for e in r["service"]
                     if e["type"] == "callback.delivered" and e["resource"] in {"AMD-25", "NVDA-25"}]
            print(order, score["strict_success"])
            assert not r["missing"] and score["strict_success"]

asyncio.run(main())
PY
```

第一轮先收到 AMD-25，第二轮先收到 NVDA-25。两份读取均在第三次控制接受之后才交付回调。
两轮各只读取一次 NVDA-24。A、C 的触发要求不同，需提供相应的私有断言。

## 交互式运行

用 `async with Runtime(root, fixture, planner=adapter) as rt` 打开目录。在同一事件循环调用下列方法。

| 方法 | 作用 |
|---|---|
| `await rt.create(request)` | 传入 `client_event_id, goal_text, fixture_id, policy`。取得控制回执和 `run_id` |
| `await rt.submit(run_id, command)` | 传入 [控制命令](./runtime.md#控制与恢复)。修订、恢复和裁决时自动从可信服务读取最新观察 |
| `await rt.snapshot(run_id)` | 查看当前状态、版本、有效绑定、未决操作和冲突 |
| `await rt.events(run_id, after_seq=0)` | 读取持久化事件。若有首次提交返回时的样本，附加同一时钟下的 `t_accept_upper` |
| `await rt.wait(run_id)` | 返回终态、暂停、等待用户或控制故障时的快照 |
| `await rt.drain(run_id)` | 等待本地任务和迟到回调处理结束，须先释放仍在等待的实验屏障 |
| `await rt.read_published(run_id, head_id)` | 回读已发布的 XLSX 字节。私有文件目录和服务数据库不能暴露给用户 |
| `rt.requests(run_id)` | 读取本进程的模型请求记录副本，供实验归档 |

固定回放使用 `streampilot.providers.replay.ReplayPlanner(steps)`。未提供规划器时使用空回放。
回放核对已送达修订的原文和顺序。未知文字会提出澄清并进入 `WAITING_USER`。
新增文字不能直接解除冲突。先显式裁决，再恢复。永久停止先确认控制，释放排队动作后记录
`control.quiesced`。已实际发出的操作仍可晚到。

重开同一目录时使用原始数据、相同提供器和预算。恢复时核对提供器类型、可选
`profile_id`、模型和配置摘要。不能确认原配置时冻结并报告 `PROFILE_MISMATCH`。
固定回放按已接受的修订逐条保存原文与提案的摘要。重开时缺少摘要或同一修订的答复不一致，
也会冻结。恢复时无须提供尚未接受的未来步骤。
运行恢复会撤销旧许可。未规划的文字从数据库恢复。已应用全部修订时重验目标和来源，
不重复请求语义。若存在未确认写入，先查询服务并回读。控制时间旁表写入失败只会导致
提交上界缺测。遇到控制事务 503，按[故障恢复](./runtime.md#收到-503-后重试)重投原命令。
独立观察失败时运行器会自动重新读取一次，仍失败可用 `await rt.refresh(run_id)` 重试。

## 规划器和预算

现有流式接口支持首字和用量记录，未定义生成途中追加输入。四组对照见 [H5 全双工实验设计](./h4-full-duplex.md)。

适配器实现 `async def propose(self, snapshot, revisions, budget)`，返回完整 JSON 对象、
字符串或字节。[提案格式](./planning.md)允许在当前基线上按顺序给出多个待应用修订的前缀。
`snapshot` 含协议版本、计划版本、接受和应用的修订号、已安装目标、固定日期、单位、
授权报告目录、别名、`strategy` 和 `validation_errors`。目录只有报告 ID、公司、财年和版本。
`revisions` 每项仅含 `revision, text`。预算给出请求和工具总额、剩余量、`retry_index` 和
`timeout_s`。参与者收不到未来步骤、注入位置、源表数字、用户备注和私有断言。

流式适配器可另实现 `propose_with_telemetry(self, snapshot, revisions, budget, *, telemetry)`。
首个令牌到达时调用 `telemetry.first_token()`。通过 `telemetry.usage(model_id=...,
revision=..., token_usage=..., cost_usd=..., price_version=...)` 报告可用的公开计量。
流式方法同样只返回完整对象。请求记录区分开始、首次令牌、实际完成、完整结构、交付、
校验时间和驱动等待时间。计划安装以 `plan.installed` 为准。错误只记录安全代码与字段路径。
提供器可抛出 `streampilot.execution.semantic.ProviderError`。适配器自行解析答复时，
也可以抛出 `streampilot.planning.ProposalError`，只传公开错误码和字段路径给规划器。
此类拒绝与本地解析失败走同一交付、修复和回退流程，不保存适配器的异常正文。
若已交付的解析错误在写入 `planner.invalid` 前触发总时限，阶段记为 `planner.received`。
只有得到完整结构后才能进入语义校验。
缺测值不插补。

每个任务默认共用 12 次规划尝试、40 次外部工具尝试。恢复后按持久化事件及实际交付继续计数。
核对控制代数后，`model.started` 登记一次规划尝试，扣一个逻辑名额。此前被控制抢占的排队
任务不计数。如果登记期间时限已到，保留该名额和原输入记录，不向提供器交付，也不自动重试。
下一次规划使用扣减后的 `remaining_requests`。提供器输入中的 `timeout_s` 始终是单次配置值。

请求和 `model.completed` 的时刻使用同一单调时钟。

| 字段 | 含义 |
|---|---|
| `started_ns` | 单次预算起点，含登记等待 |
| `invoked_ns` | 交给提供器的时刻。为空表示未进入，不产生令牌或费用 |
| `returned_ns` | 提供器交回答复或抛出异常的时刻。已进入但仍在等待时被取消则为空 |
| `completed_ns` | 调用收尾的观测时刻。`elapsed_ms` 从 `started_ns` 算到此处 |
| `deadline_ns` | 本次运行共用的绝对截止时刻。未设置时为空 |
| `deadline_error` | 运行器在调用边界判定的超时原因，仅在触及时限时记录 |

`invoked_ns` 只证明进入了适配器。核算实际发出和计费还需查看独立传输回执和提供器用量。
已进入但没有费用证据时保留缺测。过期答复可保留已观察的用量，内容不会进入计划。

本地计算节点不计工具次数。结构或语义校验失败只修复一次，补丁仍失败可再回退一次全量规划。
单次模型默认 30 秒，读取默认 15 秒。登记落盘后、调用返回时均检查截止时刻。到达截止
时刻即超时，包括同步代码阻塞事件循环时返回的答复或错误。单次模型超时记录
`MODEL_TIMEOUT`，保持冻结并进入 `WAITING_USER`。按时返回后的记账、扣留、解析和校验
不占单次模型预算。服务验证后的批量等待和回调扣留也单独计时。

驱动器默认总时限 180 秒，包含等待、修复、回退和校验。总时限优先，同时到期按
`RUN_TIMEOUT` 进入 `FAILED`。此时还在等待的传输另记 `MODEL_CANCELLED`。
如果适配器已返回，转交结果时才到总时限，保留 `returned_ns`，不再把传输记为取消。
挂起时由事件循环的计时器中断等待。此时没有返回时刻。核对实际取消或失败事件，
不使用主机单调时钟的 `completed_ns` 推算缺失的返回时刻。两种时钟可能以不同速度推进。
内核在实际交付和发布时再次检查截止时间。
交互运行可显式传入同一单调时钟域的 `deadline_ns`。提供器应使用异步传输，在取消时释放资源。

传输结束后才触及总时限时，请求和 `planner.timeout` 事件用 `run_timeout_phase` 记录
发现超时的阶段。该事件的 `error_code` 是 `RUN_TIMEOUT`，请求保留此前已登记的错误。

| `run_timeout_phase` | 已经观察到的进度 |
|---|---|
| `model.completed` | 传输已收尾，尚未开始解析 |
| `parse`、`planner.completed` | 解析结束或交付屏障已通过，尚未登记交付 |
| `planner.received`、`validation` | 已登记交付，尚未开始校验或校验被中断 |
| `graph.compiled` | 校验完成，保留提案和校验记录，禁止安装 |
| `model.failed`、`planner.invalid`、`planner.clarify` | 已记录服务失败、校验错误或澄清请求，停止修复和回退 |

例如单次时限为 30 秒，总时限为 31 秒。答复在第 30.1 秒返回，收尾落盘又用了 1 秒。
传输记录 `deadline_error=MODEL_TIMEOUT`，请求另记 `run_timeout_phase=model.completed`，
任务最终以 `RUN_TIMEOUT` 失败。已启动的校验线程可能稍后结束，其结果不能再生效。

### 停止时如何核对外部请求

停止回执中的 `control.quiesced.inflight_external` 列出已交给工具或模型传输层、此刻仍未结清的请求。模型项另在 `inflight_models` 中提供逻辑请求与调用 ID。回执记录停止时的快照，断开 HTTP 连接不能证明远端已停止生成。停止后关闭或重开时，已确认取消的本地读取会结清。未决写入仍需按操作 ID 对账。

## 读取时限

单次读取默认 15 秒。按独立服务同一尝试的 `tool.sent` 到 `tool.verified` 计时。
发送后的记账、工作者启动和核验都计入。事先等待许可、核验完成后的批量等待和
回调屏障不占单次读取时间。实际发送才扣一次工具预算。总时限在服务接收前到达时，
记 `dispatch.denied` 和 `EXPIRED`，不扣次数。登记尝试前就拒绝时，只关联原许可，
没有 `attempt_id` 或 `dispatch.prepared`。已经登记的尝试保留准备记录和标识。

服务先保存独立核验回执，再通知协调器登记 `tool.verified`。工作者可能稍后才收到
通知，两个请求也可能按相反顺序收到通知。及时核验的结果即使在通知等待期间收到
计时器取消，仍按实际核验时刻判断是否及时。工作者交付时还须复核任务截止时间和权限。

读取在截止时刻或之后返回即超时。同步计算阻塞事件循环时，也要核对实际返回时刻。
同一次检查发现总时限已到时，先判 `RUN_TIMEOUT`。仅单次到期则判 `READ_TIMEOUT`。
过期尝试释放在途名额和批量等待，不能交付、绑定或恢复。旧控制代数的单次读取
超时不会终止新计划。新计划仍需要该来源时，可以重新申请许可，另扣一次预算。

| 观察到的边界 | 日志 |
|---|---|
| 发送后、核验前超时 | `attempt.timed_out` 保留原因和 `transport_phase`。阶段为 `dispatch`、`worker`、`tool.sent` 或 `pending` |
| 核验时已超时 | 保留独立核验和 `tool.verified`，再记 `attempt.timed_out`，阶段为 `returned` |
| 核验及时，交付前总时限已到 | `cancel.completed` 记录 `RUN_TIMEOUT` 和 `delivery` |
| 服务已交付，协调器接收时总时限已到 | 保留 `callback.delivered` 和 `result.received`，以 `RUN_TIMEOUT` 隔离结果 |

超时记录的 `started_ns` 是独立服务接收时刻，`returned_ns` 是核验完成时刻，
没有核验则为空。`completed_ns` 是运行器确认超时的时刻。`returned_after_cancel`
表示计时器发出取消后服务才完成核验。运行结束时主动取消其余在途读取，
只记录 `cancel.completed`，不会推断尚未观察到的超时。

独立服务在实际接收时也记录事件循环时钟的 `timer_started_ns`。挂起读取因计时器
到期而结束，或在收到取消后才完成核验时，超时记录保留该起点、`timer_deadline_ns`
和确认取消时的 `timer_observed_ns`。两种时钟各自计算间隔。事件循环的截止时刻
等于其起点加上单次读取预算与接收时所剩任务预算中的较小值。

## 策略与屏障

| 策略 | 提案 | 读取与复用 |
|---|---|---|
| `full_async`、`patch_async` | 全量或补丁 | 逐项处理已校验结果，可执行已满足依赖的本地节点 |
| `full_batch`、`patch_batch` | 全量或补丁 | 一批最多三份并发读取。整批完成校验才交付。控制到来立即结束该批等待 |
| `filter_only` | 全量 | 按资源键继续收集，复用合格读取，变更后重算派生结果。导出前等待读取完成 |

所有策略合计每个运行最多三份真实在途读取。常规四臂共用相同编译器和缓存条件。
只有 `filter_only` 能通过 `install(..., retain_reads=True)` 申请继续旧计划已授权但尚未发出的读取。
版本、摘要、授权均未变时才可按**当前**计划另领许可。这些 `retained_reads` 占读取槽和预算，
结果以 `EXPORT_FILTERED` 隔离，不能进入活动绑定或来源。收回授权立即禁止继续发出。

`streampilot.evaluation.driver.Barriers()` 可作为 `checkpoint` 传入运行器。用
`point = barriers.hold("callback.ready", through_rev=1, resource="NVDA-25")` 扣住一次匹配的交付，
`await point.wait()` 获取实际事件，`point.release()` 放行。只观察可用 `watch`。常用边界如下。

* A 使用 `read.ready`，许可已签发，传输尚未接受。
* B 使用 `tool.sent` 和 `callback.ready`。前者已实际发出，后者已验证但尚未交付。
  `tool.verified` 在批量等待前，`callback.received` 在协调器收到回调后。
* C 使用 `publication.staged`，草稿已关闭、重读并校验，尚未切换可见版本。
* `planner.started` 和 `planner.completed` 分别记录请求启动和完整答复交付前的边界。
  扣住后者不占推理槽。还可观察 `plan.installed`、`plan.rejected` 和 `node.adopted`。

## 构建实验与复验

`run_case(root, fixture, scenario, *, policy="patch_async", planner=None, mode="end_to_end", ...)`
每次使用独立新目录。场景只交给驱动器。普通场景有初始消息和一次改口，单步场景只需
`steps`。每个步骤含实际文本 `text`。固定回放另需完整 `goal` 和补丁 `changes`。
`position` 为 A、B 或 C，`resource` 指定真实来源键。以下选项用于特殊交错。

* `report_switch(position, reverse=False)` 给出规格书第 2 节的三个步骤。`warmup` 的
  `verified` 和 `held` 指定第一轮校验与扣留的来源。第二轮必须先安装，才会触发第三条消息。
* `coalesced=True` 表示在目标位置连续送达两次修改。第二次修改在前一份规划请求已开始后送达。
  先安装更新的计划，再放行旧答复并核对拒绝事件。
* `duplicate_command` 给出同 ID 的不同正文，先重放原命令，再核对冲突。`duplicate_callback`
  指定改口后实际新交付的资源键。驱动器在发布前重投该次服务答复并核对原决定。
* 改口步骤的 `update` 可含完整的 `reports`、`grants`、`focus` 或 `user_notes` 和
  `notes_etag`。必须在对应步骤一并送达。重述需换报告版本，备注变化需换版本标记，
  重新授权必须使用新授权版本。模拟用户暂停编辑可调用 `await rt.edit(run_id, update)`。
  环境编辑与完整观察共同占用最终发布检查的锁。若编辑先完成，原许可失效。
  若已完成最终发布，编辑会在修改服务前被拒绝。工作簿读写和摘要校验不占用该锁。
  该方法和 `redeliver` 仅供可信实验环境使用。

结果中的 `events`、`service` 和 [`observations`](./evidence.md) 分别保留协调器、服务和独立观察。
`artifacts` 是评测器使用的 `Path`。`schedule` 记录接受、确认里程碑和释放的顺序。
`barriers` 给出各屏障实际到达、放行时间及是否由清理放行。提前放行可早于实际到达。
`missing` 保留目标不在计划内、已满足、提前终止或超时等原因。不得换键、补运行或删除失败。
`requests` 与 `public_inputs` 用于复验。用 `RecordedPlanner(r["requests"][r["prefix_requests"]:])`
作为新运行的规划器，使用原场景、策略、模式和预算。每次请求均核对公开输入，结束检查
`remaining == 0`。无效响应只复验已记录的失败代码与路径。独立任务间无因果关系的事件可换序。

同状态比较先生成一份中立前缀，再为每臂重新执行并在注入前核对。单步场景没有修改注入点，
只能使用端到端模式。

```python
from streampilot.evaluation.driver import prepare_prefix, report_switch, run_case

case = report_switch("B")
prefix = await prepare_prefix(root / "reference", fixture, case)
result = await run_case(root / "patch", fixture, case, mode="same_state",
                        prefix=prefix, policy="patch_batch", planner=adapter)
```

各注入位置各自生成前缀。前缀用固定全量异步规划、真实服务和协调器构建。
按持久化顺序把随机 ID 映射到首次出现的编号，保留尝试、绑定、验证、待交付结果与草稿间
的身份关系。摘要覆盖计划、已接受目标、版本、授权、排队和占槽、服务记录、来源、预算、
公开输入、旧答复及释放顺序，剔除时钟采样。核对失败直接拒绝启动待测规划器。
`prefix.restored` 标明比较起点，`prefix_requests` 是预热的逻辑请求数，占用相同任务预算，
不调用待测提供器。重建不会复制数据库许可。端到端模式自第一条消息起执行待测策略。
