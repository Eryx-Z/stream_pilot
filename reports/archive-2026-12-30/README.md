# StreamPilot 暂停归档

**2026-12-30 已暂停** · Git 标签 `archive/2026-12-30` · SDK 1.0.0 · 拆分前基线 `ff77a71`

通用 Runtime 可以利用先到的读取结果推进多层依赖。收益取决于慢工具还能运行多久，以及模型有没有下一步可做。在本轮真实改代码任务中，工具通常先于模型首段输出结束。保留现有能力和默认值，暂停新增策略、模型采集和调参。这次只设恢复点，不发布新包。

## 从这里恢复

在有归档标签的仓库运行以下命令。新分支和工作目录与原工作区分开。使用 Python 3.12、uv、Node.js 22 和 npm。首次安装依赖可能需要联网，示例与验证不调用外部模型。

```bash
git worktree add -b codex/resume-stream-pilot ../stream-pilot-resume archive/2026-12-30
cd ../stream-pilot-resume
uv run --frozen --no-dev python examples/quickstart.py
uv run --frozen --no-dev python examples/partial_reads.py
bash scripts/verify_isolation.sh
```

示例应分别输出 `COMPLETED 雪松` 和 `COMPLETED app.py:42 · passed`。最后一条命令在没有评测包、评测脚本和报告的临时目录验收 SDK、Pi 和发行包。只看版本信息时可用 `git show --no-patch archive/2026-12-30`。已配置信任签名者的环境可用 `git verify-tag archive/2026-12-30` 和 `git verify-commit 'archive/2026-12-30^{}'`。

- [核心架构和边界](../../docs/runtime-benchmark-separation.md) · [SDK](../../src/streampilot/) · [通用 Pi](../../integrations/pi/README.md) · [独立评测包](../../packages/benchmarks/) · [历史版本](../../docs/reproduction.md#历史版本边界)
- SDK 和通用 Pi 均默认等待整批结算，仍支持同一回复里的并发调用。Pi 宿主尚未接入 SDK 的跨轮部分推理。
- SDK 默认 `partial_reads=False`、`coalesce_ms=0`、`adaptive_coalesce=False`、`adaptive_wake=False`。按需同时开启 `partial_reads` 和 `adaptive_wake`，才使用[按在途时间唤醒](../../docs/event-runtime.md#按在途时间唤醒)。门槛为本会话最近最多 8 次成功读取耗时的中位数 × 1.5。收齐即推理，无需任务图或未来耗时。旧的短时收集窗口是独立策略。

## 决策依据

末轮用 Qwen4-35B-A3B 对比三种策略。耗时是每场均值，token 包含所有请求的输入与输出。纯 WAIT 仅统计整条合法回复只有 WAIT 的部分推理。跨轮提前启动要求下游工具实际开始时，上一轮仍有工具在执行。

| 任务与策略 | 通过 | 耗时 | 纯 WAIT | 跨轮提前启动 | 总 token |
|---|---:|---:|---:|---:|---:|
| SDK · 等整批 | 191/192 | 3.069 s | 0 | 0 | 492,174 |
| SDK · 立即推理 | 192/192 | 2.610 s | 194 | 152 | 723,522 |
| SDK · 自适应 | 192/192 | 2.523 s | 146 | 137 | 647,870 |
| SWE · 等整批 | 10/20 | 12.22 s | 0 | 0 | 588,374–590,422 |
| SWE · 立即推理 | 9/20 | 18.27 s | 31 | 0 | 928,627–931,699 |
| SWE · 自适应 | 10/20 | 18.42 s | 3 | 0 | 941,029–942,053 |

**[SDK 的 576 场](../adaptive-wake-live/README.md)** 中，自适应相对等整批省时 17.78%，多用 31.6% token。相对立即推理少 24.7% 纯 WAIT、少 10.46% token。逐项配对，保留 133/152 次提前启动，另新增 4 次。长读取与真实 pytest 保留 117/117 次，时间刚够生成一次调用的场景仅保留 16/24 次。16 个场景中 2 个直接运行 pytest，另 14 个控制最短耗时。

**[SWE-bench Verified 的 60 场](../swe-verified-wake/README.md)** 中，立即组 43 次部分推理全部在首段输出前收齐。旧工具剩余时间中位数 91 ms，首段输出延迟中位数 717 ms。自适应将纯 WAIT 从 31 次降至 3 次，全场 token 仍比立即组多 1.00%–1.45%。表中使用断网评分，补齐本地 HTTPBin 后依次为 11、10、11 题。6 次中断请求没有最终用量，各保留 0–1,024 个输出 token 的范围。每题每组只跑一次，样本和模型生成差异都限制了结论。

**重启条件。** 有真实工作流反复出现长工具与可独立推进的下一步时，先采集现有基线。观察模型首段输出和新调用能否赶在旧工具结束前，再按同题配对比较成功率、端到端耗时和全场 token。单独减少 WAIT 次数不足以支持修改默认值。

## 实验索引与复核

- **SDK 五轮共 1,476 场主实验**。依次为 [部分读取 80 场](../partial-reads-live/README.md)、[固定窗口 180 场](../coalesce-live/README.md)、[自适应收集 320 场](../adaptive-live/README.md)、[刷新 pending 320 场](../pending-refresh-live/README.md)、[自适应唤醒 576 场](../adaptive-wake-live/README.md)。[22 次 WAIT 的分析](../adaptive-live/wait/README.md)和 8 对协议交替复核另计。刷新后，具备条件时立即调用 D 从 0/22 变为 24/24，其中 23 次实际重叠。
- **SWE-bench Verified 三轮共 180 场**。相同 20 题，每轮每题三组。[首轮与测试行为](../swe-verified-live/test-parallelism.md) → [工具与提示改进](../swe-verified-p01/README.md) → [策略回放](../swe-verified-p01/wake-replay/README.md) → [真实模型复测](../swe-verified-wake/README.md)。回放只评估历史决策，不计为新实测。
- **Pi 单列**。[真实仓库 Workflow](../pi-workflow-20261229/README.md)原方案没有证实稳定提速。[AsyncTool 全量恢复](../pi-full-20261229-resume/README.md)含 2,848 场。模拟回执延后一轮时有收益，即时回执时通过率下降。完整评分回放用 `ff77a71` 和[原始环境](../pi-asynctool-20261228/reproduce.md)。其他历史工作见[评测总览](../benchmark-overview.md)。

## 归档范围与源码复核

本次推送保留产品、评测代码、测试、锁文件、源码指纹和汇总结论。原始会话、模型响应、测试日志、模型生成的补丁、逐次统计与内嵌轨迹的时间线留在本地。完整签名归档中的 `verify-sdk.sh` 可用原始记录复算五轮 SDK 实验。仅有远端版本时，可验证各轮 SDK 的源码。

使用 Git、Bash、GNU patch 和 Python 3.12 运行下列命令。脚本读取标签中的源码和历史差异，在独立临时目录校验各轮 51 个 Python 文件的 SHA-256，打印目录路径。

```bash
d=$(bash reports/archive-2026-12-30/restore-sdk.sh pending-refresh-live)
cd "$d"
uv sync --locked --no-dev --no-editable
```

[离线验收与历史版本](../../docs/reproduction.md) · [评测方法](../../docs/swe-verified.md)
