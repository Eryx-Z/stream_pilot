# 单次授权写入与恢复

[Coordinator](../src/streampilot/core/coordinator.py) 为每次批准的操作保留一份持久化记录。一个目录只允许一个写入进程。普通 Agent 会话、目标、推理和读取保存在内存中。重开数据库只能核对写入，不能续跑模型。

## 从授权到交付

1. 应用读取服务快照，批准具体的目标、原值、版本和新值。参见[条件更新和模拟收件箱](event-runtime.md#单次授权写入)。
2. 会话领取一次性许可。旧目标被替换、许可过期或其他写入仍待核对时，协调器拒绝交付。
3. 协调器先将尝试记为 `POSSIBLE`，提交事务后才调用同步交付函数。返回值或网络异常都不足以证明操作是否生效。
4. 对账核对服务账本和业务资源快照。只有已确认的 `APPLIED` 可以支撑写入成功的答复。撤回和取消无法逆转已发生的写入。

## 进程重启

使用原协调器目录和原服务数据库。下面的代码只列出未决写入，`c` 是已打开的协调器。

```python
for run_id in c.run_ids():
    for operation in c.snapshot(run_id)["pending_writes"]:
        print(run_id, operation["operation_id"], operation["state"])
```

交付前后进程意外退出都可能留下 `UNKNOWN`。先核实服务端记录。在原操作仍有对账预算且收到新的回执时，调用 `await c.reconcile_async(run_id, operation_id, service, signal_id=receipt_id)`。使用回执本身的唯一标识。不要通过重复投递或更换事件 ID 绕过未决写入。

[旧版](reproduction.md#历史版本边界)留下的操作可继续对账。旧计划不会获得新许可。复核财报任务及其历史发布物时，请使用冻结版和数据库副本，避免不同版本交替操作同一目录。

[故障测试](../tests/test_recovery.py)在交付前后强制退出子进程，重开协调器和服务，核对实际投递次数与账本。运行 `uv run --frozen python eval/reliability_matrix.py` 可同时检查会话隔离和写入故障。
