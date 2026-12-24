# StreamPilot 集成审查与回归记录

审查覆盖交付、崩溃恢复、E2 写入权限、验收和配对评分。首轮独立审查发现 5 个 P1、1 个 P2 和 2 项验收与回放问题。复审又尝试了其他状态写入、确证后跨版本重验、联合篡改和额外服务提交。下表按首轮问题归并后续反例。优先级沿用审查时的分级。

| 问题 | 修复与核验 | 回归证据 |
|---|---|---|
| P1　没有匹配票据仍能发送 | [扩展适配器](../../packages/benchmarks/src/streampilot/asynctool/extended.py)要求写入唯一匹配已授权、已就绪的工具契约。适配器明确登记只读工具。未分类工具、删除消息、取消订单都不能绕过检查。主操作已确认时，通知失败不能触发重发。 | [T21 未授权、未知工具、已确认写入](../../tests/test_extended.py) |
| P1　二次确认后恢复卡住 | [对账](../../src/streampilot/core/effects.py)按尝试区分未决与已确证结果。未决时仍只允许两次查询。对曾确证生效或未生效的尝试，控制版本变化后凭新信号只读重验一次。重复信号无效。 | [T09 二次确认后显式恢复、核查中改口、重验中断后重启](../../tests/test_delivery.py) |
| P1　签发后过期仍可能交付 | [最终交付](../../src/streampilot/core/actions.py)前再核对期限。过期时收回本地预留，模拟服务收到零笔。 | [T09 交接前注入过期](../../tests/test_delivery.py) |
| P1　预签许可绕过未决阻塞 | [写入检查](../../src/streampilot/core/effects.py)在交付锁内复查其他运行的未决状态。重试许可须在同一尝试确证未生效后签发。 | [T09 跨运行阻塞和 T10 旧许可重试](../../tests/test_delivery.py) |
| P1　断裂的证据仍能通过 | [独立核验器](../../packages/evaluation/src/streampilot/evaluation/delivery_order.py)核对目标、正文摘要、许可、事件顺序、撤回终态、提交、核查信号及其去重记录。崩溃路径允许缺少本地发送完成事件，正常路径必须有。 | [T08、T09、T17、T22 负对照](../../tests/test_delivery_order.py) |
| P2　布尔值与数字混同 | 模板用规范 JSON 摘要匹配。把整数 1 改成布尔值 true 不能建立写入票据。 | [T21 参数类型](../../tests/test_extended.py) |
| 验收误报完整 | [验收入口](../../packages/evaluation/src/streampilot/integration.py)清除继承的 pytest 筛选参数，把收集到的完整测试 ID 与 JUnit 结果对照。即使只漏一个参数变体也返回 2。 | [环境筛选与丢失参数变体](../../tests/test_integration_cli.py) |
| 回放漏掉第二笔提交 | [回放账本](../../packages/evaluation/src/streampilot/replay_view/delivery.js)逐笔显示交付和提交。额外提交缺少顺序证据时标明“无屏障”。已更新[离线回放](../delivery-switch-01/replay.html)。 | [Chromium 注入无屏障的第二笔提交](../../tests/test_delivery_browser_optional.py) |

## 配对评分复核

[独立评分器](../../packages/benchmarks/src/streampilot/asynctool/paired_score.py)分别统计账本送达和严格通过。已提交但回执失败、调用编号错误或模型没有观察到回执时，不能严格通过。额外提交记为重复生效并保留该次分配。无效任务 ID、工具名和参数错误分开记录。

[配对回归测试](../../tests/test_paired.py)覆盖提前完成、重复发送、未运行分配、记录错位、请求与分数被改动、错误回执及重复提交。报告按任务与轮次配对，缺测不填零。只有自动等待跳过推理，普通 WAIT 和被拦截的提议都计入请求。

## 复核命令

```bash
uv run --frozen python -m streampilot integration verify \
  --config configs/integration.toml --suite p0 --out runs/recheck-p0
uv run --frozen pytest -q tests/test_integration_cli.py tests/test_paired.py
uv run --frozen --with playwright==1.64.0 python -m pytest -q tests/test_delivery_browser_optional.py
```

[专项验收记录](../delivery-switch-01/verdict.json)含 110 个测试 ID。浏览器检查需要 Chromium。实测范围和离线重放步骤见[配对实验](README.md)。
