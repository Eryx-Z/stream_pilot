# 单次授权写入与恢复

[Coordinator](../src/streampilot/core/coordinator.py) 为每次批准的操作保留一份持久化记录。一个目录只允许一个写入进程。普通 Agent 会话、目标、推理和读取保存在内存中。重开数据库只能核对写入，不能续跑模型。

## 从授权到交付

1. 应用读取服务快照，批准具体的目标、原值、版本和新值。参见[条件更新和模拟收件箱](event-runtime.md#单次授权写入)。
2. 会话领取一次性许可。旧目标被替换、许可过期或其他写入仍待核对时，协调器拒绝交付。
3. 协调器先将尝试记为 `POSSIBLE`，提交事务后才调用同步交付函数。返回值或网络异常都不足以证明操作是否生效。
4. 对账核对服务账本和业务资源快照。只有已确认的 `APPLIED` 可以支撑写入成功的答复。撤回和取消无法逆转已发生的写入。

资源版本或内容与预期不一致时，协调器记录 `CONFLICT / OBSERVATION_MISMATCH`。读副本延迟和并发修改都可能产生这种现象。收到新证据后，可以在原操作上再次对账。若回执和快照一致，协调器清除这次冲突。最后一条冲突关闭后，等待裁决的运行进入 `RECOVERED`，旧许可继续冻结。若仍有差异，协调器保留冲突，只有已核实交付结果时才允许显式选择 `keep_current`。

## 扩展写入契约

核心默认提供 `resource.replaced.v1`。应用可以继承 [Contract](../src/streampilot/execution/contracts.py)，用唯一的版本化名称标识契约。同步方法 `validate(receipt)` 返回 `ReceiptCheck`，可以增加回执要求或报告次要失败。协调器仍会独立核验服务来源、尝试编号、版本和内容。适配器须支持条件写入、操作查询和资源读回。

创建协调器时传入 `Coordinator(path, contracts=(my_contract,))`，只对这个实例生效。登记操作时将同一契约的声明传给 [register](../src/streampilot/execution/conditional.py)。重开日志时也要提供原契约，缺少对应实现时对账返回 `UNSUPPORTED_CONTRACT`，未决操作继续保留。参见[可选收件箱适配器](../packages/benchmarks/src/streampilot/execution/inbox.py)和[独立契约测试](../tests/test_write_contracts.py)。

## 进程重启

使用原协调器目录和原服务数据库。下面的代码只列出未决写入，`c` 是已打开的协调器。

```python
for run_id in c.run_ids():
    for operation in c.snapshot(run_id)["pending_writes"]:
        print(run_id, operation["operation_id"], operation["attempt_id"], operation["state"])
```

交付前后进程意外退出都可能留下 `UNKNOWN`。先核实服务端记录。在原操作仍有对账预算且收到新的回执时，调用 `await c.reconcile_async(run_id, operation_id, service, signal_id=receipt_id)`。使用回执本身的唯一标识。不要通过重复投递或更换事件 ID 绕过未决写入。

[旧版](reproduction.md#历史版本边界)留下的操作可继续对账。旧计划不会获得新许可。复核财报任务及其历史发布物时，请使用冻结版和数据库副本，避免不同版本交替操作同一目录。

## 对账次数耗尽或授权过期

一次交付结果不明时，普通对账最多两次。对账一开始就计次，进程重启不会重置次数。两种本地契约的授权有效期均为 180 秒。普通对账返回 `CHECK_LIMIT` 或 `DEADLINE` 后，同一协调器仍会阻止新写入，包括其他资源的写入。

**由受信应用发起一次只读核查。** 服务恢复且有新证据时，从上面的未决列表选定原操作和尝试。用新回执或人工核查工单的唯一编号作为 `review_id`。编号用于去重和审计。协调器会重新读取服务账本和资源快照，不接受调用方直接指定结果。

```python
async def review_write(c, run_id, operation_id, attempt_id, service, review_id):
    return await c.reconcile_async(
        run_id,
        operation_id,
        service,
        signal_id=review_id,
        recovery_attempt_id=attempt_id,
    )
```

同步应用可用相同参数调用 `c.reconcile`。核查不会重新投递、续期、恢复旧会话或批准重试。已停止的运行保持停止。若撤回的写入已生效，查看 `residual` 和 `effect.residual` 事件。

| 返回结果 | 应用处理 |
|---|---|
| `reconcile.completed` 且 `operation_state` 为 `APPLIED` 或 `ABSENT` | 该操作已核实。用 `c.has_pending_writes()` 检查是否还有其他未决操作。后续业务写入需单独授权 |
| `UNKNOWN`、`CONFLICT` 或 `RECHECK` | 保留未决记录。检查服务身份、回执和资源版本。等待新证据或按上面的冲突规则处理 |
| `reconcile.discarded` | 查看 `reason`。`CHECK_AVAILABLE` 表示仍有普通对账机会。`CHECK_SIGNAL_REQUIRED` 表示信号缺失或已使用。`ATTEMPT_MISMATCH` 表示尝试编号不符。`ALREADY_CHECKED` 表示已有核查在进行或操作已核实 |

通过 `c.events(run_id)` 查找带 `recovery=True` 的核查记录。核查开始后即使超时或进程退出，同一信号也不能再次启动读取。再次核查要有新的回执或人工核查记录。请勿生成随机编号循环重试。已核实的交付结论与提交版本会保留，后续矛盾回执会触发 `RECEIPT_CONFLICT`。

[故障测试](../tests/test_recovery.py)在交付前后和第二次对账期间强制退出子进程，重开协调器和服务，核对实际投递次数与账本。运行 `uv run --frozen python eval/reliability_matrix.py` 可同时检查会话隔离和写入故障。
