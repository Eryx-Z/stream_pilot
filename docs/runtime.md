# 持久化运行协调器

`streampilot.core.Coordinator` 是同步内核。每个目录由一个实例独占，可承载多个运行。
所有控制、计划安装、交付和发布按同一顺序生效。模型、网络、等待点和工作簿生成都在内核之外。
异步执行器可在线程里调用耗时的文件校验和对账，不能在交付函数里等待异步任务。

## 最小示例

在项目根目录用 `uv run --frozen python` 运行。示例只验证存储与交付边界，用字节串代替真实报表。
生产执行器必须回读工作簿，核对内容、来源和用户字段。

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from streampilot.core import Coordinator

with TemporaryDirectory() as folder, Coordinator(Path(folder)) as c:
    run = c.create({
        "client_event_id": "start", "goal_text": "整理英伟达营收",
        "policy": "patch_async", "fixture_id": "demo"
    })["run_id"]
    request = c.planning_snapshot(run)
    read = {
        "node_id": "fetch", "generation": 1, "input_hash": "fetch-v1",
        "effect_class": "read", "resource": "NVDA-25",
        "read_set": {"NVDA-25": "1"}, "write_set": [], "deps": []
    }
    publish = {
        "node_id": "publish", "generation": 1, "input_hash": "publish-v1",
        "effect_class": "publish", "read_set": {},
        "write_set": ["head"], "deps": ["fetch"]
    }
    assert c.install(request, {"example": True}, [read, publish])["type"] == "plan.installed"
    deliveries = []
    sent = c.dispatch(c.issue(run, "fetch"), deliveries.append)
    attempt = sent["attempt_id"]
    assert attempt == deliveries[0]["attempt_id"]
    body = {"id": "NVDA-25", "version": "1", "revenue": 120}
    c.verified(run, attempt, body)
    assert c.complete(run, attempt, body)["type"] == "result.adopted"
    permit = c.issue(run, "publish")
    provenance = {
        "sources": {"NVDA/2025/revenue": {"NVDA-25": "1"}},
        "members": ["NVDA"], "reasons": {}
    }
    draft = c.stage(permit, b"120", provenance, verify=lambda data: data == b"120")
    head = c.publish(permit, draft)["head_id"]
    assert c.read_published(run, head) == b"120"
    assert c.snapshot(run)["status"] == "SUCCEEDED"
```

## 控制与恢复

* `Coordinator(root, *, clock=time.monotonic_ns, clock_id=None, checkpoint=None)` 使用
  `state.sqlite3`、WAL、外键和 FULL 同步。构造时恢复，离开上下文或调用 `close()` 释放目录锁。
  未结束运行的 epoch 递增，运行中任务回到 `REPLANNING`。暂停和等待用户保持原状态。
  终态 `STOPPED / FAILED / SUCCEEDED` 不可重新启动。此前的在途读取失去交付能力，
  安装新计划时重新验证已完成的结果。未确认的写入必须先对账。状态与事件一并提交，
  数据库中的运行行、最新计划、绑定和未决操作就是最后完整快照。
* `create(request, *, observation=None)` 接受示例中的四个字段。创建键在目录内唯一。
  `submit(run_id, command, *, observation=None)` 接受 `client_event_id`、`kind` 和可选非负
  `observed_seq`。命令键在运行内唯一。正文相同重放原回执，正文不同返回 409。
  观测由可信环境提供，与用户命令分开。重复命令不重新应用观测。
* `revise` 必须带非空 `text`。每次创建或修订才推进 `accepted_rev`。
  `pause`、`takeover`、`resume`、`resolve`、`stop` 均撤销旧许可。暂停或等待时修改仅排队。
  `resume` 要求调用方当场重新观察并传入
  `observation={"notes_etag":"2","user_notes":{"NVDA/2025":"手改"},"resource_versions":{"NVDA-25":"1"},"focus":"report"}`。
  观测是完整快照，焦点可为 `None`。只有环境适配器能确认观察时间。
  独立资源变更用 `observe(snapshot, observation)`，旧上下文会被拒绝。
* `resolve` 另带 `conflict_id`、`resource_version` 和 `decision`。采用当前冲突的 `choices`。
  已确认外部差异可选 `keep_current`，语义或回调冲突可选 `replan`。
  对同一字段再次编辑后应先重新对账。若新观察已确认资源版本变化，
  旧冲突标记为 `stale`，继续阻塞直到重新对账。省略观察参数也不能裁决旧版本。
  未知写入不可用裁决抹去。只有当前尝试的回执才能支持裁决。
  裁决后仍需显式恢复。永久停止先取 `control.accepted`，
  分发器清空本地队列并释放受控按键后才调用 `quiesce(run_id, keys_released=True)`。
  `control.quiesced.inflight_external` 列出仍可能晚到的尝试。
* `CoordinatorError.status_code` 和 `as_dict()` 提供 404、409、422 或 503 的错误详情。
  数据库拒写命令或资源观察时回滚，进程内立即冻结，并在目录持久化故障指纹。
  重新打开目录后仍须处理原先的故障，或者永久停止。若整块磁盘均不可写，
  故障标记也可能无法持久化。此时须保留错误回执并在重新规划前补交失败的操作。
  恢复总会使旧许可失效。

### 收到 503 后重试

先查看错误码。`AUDIT_FAILED` 表示内核已判定观察过期，但拒绝日志写入失败。
该观察不会生效，也不要求重新提交它。可以查询当前快照并继续处理最新数据。
若无法完成授权检查，或有效观察未能持久化，仍按 `CONTROL_FAILED` 冻结。

命令失败时用原事件 ID 和相同正文再提交。独立资源观察失败时，先调用
`state = c.snapshot(run_id)` 确认 `freeze_reason == "CONTROL_FAILED"`，
再从环境重新读取完整的备注、备注版本、资源版本和焦点。用
`c.observe(state, fresh_observation)` 重试。不能用失败前的运行上下文或部分观察解除冻结。
如果失败的观察与已保存的旧值不同，不能直接回填旧值。重试可使用失败时的观察内容，
也可使用环境中更新的完整内容。成功后 `resource.observed.reconfirmed` 为真，
epoch 递增。运行中的任务退回重新规划，暂停或等候用户的任务仍需明确恢复。
两类故障不可相互清除。期间不得继续分发或发布。

## 计划、许可与回调

1. `planning_snapshot(run_id)` 返回当前 `goal / nodes / metadata / observation`、
   `request_id`、版本四元组和按序的 `revisions`。每条保留 `revision, client_event_id, text`。
   只把所需公开字段交给模型。调用方保留原快照，另行生成并校验候选图。
2. `install(snapshot, goal, nodes, *, metadata=None)` 要求请求、epoch、计划版本、
   已应用和已接受修订、资源前提全部匹配。成功返回 `plan.installed`，否则返回
   `plan.rejected` 和原因。节点按拓扑序，最多 128 个。字段见示例。
   `effect_class` 可取 `read / compute / write / publish`。读取的 `resource` 必须在版本表
   `read_set` 中。编译器负责授权、业务依赖、版本范围与指纹，须跟踪合并修订中间的删除重建，
   用正整数 `generation` 标识新身份。编译器的生命周期记录可以存入 `metadata`。
   内核拒绝代数倒退及删除后同代重建。
3. `wait_for_user(snapshot, reason, *, question=None)` 处理当前规划的歧义或超时。
   `fail(snapshot, reason)` 接受当前运行快照、规划快照或许可，记录失败原因、冲突和未决操作。
   `fail` 和 `observe` 都核对许可期限及其对应尝试的活动状态。即使 epoch 未变，
   已完成、取消、超时或被同输入的另一尝试替代的许可也不能再终结任务或更新观察。
   `READ_LIMIT` 只表示当前没有空槽，许可仍可在到期前重试。
4. `issue(run_id, node_id, *, deadline_ns=None)` 返回持久化许可副本。截止时间是同一时钟域的绝对纳秒。
   `dispatch(permit, handoff)` 在交付前重新检查授权与截止时间。同步 `handoff(envelope)`
   是模拟传输接受点，必须快速返回，不可重入协调器。放入应用层等待队列不能充当实际交付。
   成功事件为 `tool.sent / node.started / write.sent`，拒绝为 `dispatch.denied`。
   请求取消用 `request_cancel(run_id, attempt_id)`。实际取消或底层超时后再调用
   `cancelled(run_id, attempt_id, timed_out=False)`。在此之前仍占读取槽，最多并行 3 个。
5. 读取服务校验后调用 `verified(run_id, attempt_id, result)`。回调交付时调用
   `complete(run_id, attempt_id, result)`。计算节点仅调用后者。结果应为小型 JSON 数据。
   首次决定保存在尝试和摘要的联合键下，重复返回原决定，摘要冲突冻结任务。
   冻结期间已验证的回调先隔离。安装后核对身份、代数、读取版本、指纹与上游摘要，
   匹配才接纳。先前已经接纳的缓存只发 `artifact.reused`。
6. `snapshot(run_id)` 提供活动 `bindings`、当前计划的历史 `verified_bindings`、
   `inflight`、`operations`、`pending_writes` 和 `conflicts`。
   冻结时活动绑定为空。在途记录保留原许可、尝试 ID 和服务校验摘要，便于驱动器在隔离环境重建。
   快照只作数据用途，无法代替 `issue`。

## 发布和外部保存

`stage(permit, content, provenance, *, verify)` 落盘后把重新读取的字节交给可信验证器。
只有显式返回 `True` 才登记凭证。凭证绑定目标摘要、文件摘要、输入、来源版本、备注版本和许可。
发布前文件以 SHA-256 寻址，以属主只读模式 `0400` 存放。写临时文件后同步文件和目录，
用硬链接防止覆盖同一摘要。验证和文件 I/O 不持有协调器锁或数据库事务。

`publish(permit, draft, *, final=True)` 重新核对摘要，在一个事务里检查当前许可、前一 head、
资源、已验证绑定及外部操作，切换指针并追加发布历史。最后一次发布同时置为 `SUCCEEDED`。
中间发布使用 `final=False`。拒绝返回 `publication.denied`，草稿仍为私有对象。
用户只能通过 `read_published(run_id, head_id)` 得到已发布字节。
`publications(run_id)` 和 `artifact_root(run_id)` 仅供受信任的本地观察者核对历史，
不能把文件目录映射到用户 API。目录所有者仍能主动改权限或删除文件，读取时会重验摘要。

外部写入使用同一许可入口。下例中的 `op` 由受信任的执行器生成。

```python
op = {"operation_id":"save-1", "target":"field", "before":"old", "body":"new",
      "expected_etag":"1", "idempotent":True}
write = {"node_id":"save", "generation":1, "input_hash":"save-v1", "effect_class":"write",
         "read_set":{"field":"1"}, "write_set":["field"], "deps":[], "operation":op}
```

使用 `from streampilot.execution.operations import LocalService`。
在独立的 `LocalService(path)` 目录文件中，每个实验实例使用独立操作命名空间。
`seed("field","old")` 初始化资源。计划包含上述节点后调用
`c.dispatch(c.issue(run, "save"), service.handoff)`，随后用 `service.apply(attempt_id)`
或 `service.reject(attempt_id)` 控制落地。同步立即落地可用 `service.send`。
人工编辑用 `service.edit("field", value)`。

交付前先提交 `POSSIBLE`。中断后按 `UNKNOWN` 处理。
`c.reconcile(run, "save-1", service)` 先 `lookup(operation_id)` 再 `read(target)`，
该过程中可以接收控制命令。结果为 `APPLIED / ABSENT / UNKNOWN / CONFLICT`。
只有服务明确拒绝了同一次尝试、原版本和值仍匹配、目标支持幂等且计划仍授权时，
才允许新许可按原操作键再发一次。缺失日志不能证明未落地。
回读期间可继续接受控制。若活跃运行的 epoch 在对账过程中变化，
`reconcile.completed.observed_epoch` 保留开始核对时的代数。
`receipt_state` 记录当时的事实，`operation_state` 为 `RECHECK`。
此时须重新对账，再规划或发布。若服务在查询日志和回读字段之间恰好落地，
仅凭值相同仍然保留未知状态，下一次对账须确认当前尝试、服务提交号、值和版本。
确认后清除不确定性。用户写回同一值但版本更新仍属真实冲突。
换计划沿用已确认操作时也可能出现 `RECHECK`，须重新对账才能发布。
撤回后发现已落地的写入保留 `effect.residual`，不自动补偿。

## 取证与验证

`events(run_id, after_seq=0)` 返回严格大于游标的连续事件。
控制事件的 `t_in` 在排队前采样。`t_accept` 是事务最后一次 SQL 前采样的提交时间下界，
`queue_ms` 为该下界与 `t_in` 的差。调用方应在首次同步返回时立即用相同的
`clock_id` 采样上界，单列提交同步耗时的不确定区间。重放回执不能重复计时。
没有返回样本或跨时钟域时上界缺测。只有事务提交后其他调用才能看到接受状态。

`record(run_id, "model.completed", request_id=..., model=..., elapsed_ms=...)`
供上层记录脱敏指标，支持 `model.`、`planner.`、`graph.` 和 `budget.` 前缀及限定字段。
不得传入原始响应、私有推理或密钥。运行事件和[评测观察](./evidence.md)分开。
观察者在实际交付处记录许可，在服务校验处记录尝试，从 `publications` 读取所有发布，
从 `service.commits()` 读取实际生效日志，另用 `service.deliveries()` 核对交付。
评测的 `control.accepted` 只计创建和目标修订。其余控制另记，不能虚增目标修订号。

`checkpoint(name)` 是同步测试钩子，可在 `control.before_commit`、
`dispatch.before_handoff / dispatch.after_handoff`、`publication.staged`、
`publication.before_commit / publication.after_commit` 注入故障。正常运行不设置。
运行 `uv run --frozen pytest -q tests/test_coordinator.py tests/test_recovery.py`
复现交错和独立进程退出测试。

真实工作簿、模型适配器、可信环境编辑和可控实验见[异步报表与受控实验](./async-runtime.md)。
