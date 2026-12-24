# StreamPilot 流式调度实测与单动作协议对照

## 一轮推理能否提前启动多个工具

**可以。** 2026-12-20，使用 SSH 转发连接 `eryx` 上的 Qwen4-35B-A3B。一次大阪旅行查询用了 **2 轮推理、3 次只读工具调用、0 次模型等待**。工具返回合成数据，运行时没有预建任务图。客户端从启动到校验完成约 2.52 秒。

| 事件 | 相对启动时间 | 观察 |
|---|---:|---|
| 航班查询启动 | 664.5 ms | 第一行已完整到达 |
| 天气查询启动 | 1,004.7 ms | 第二行已完整到达 |
| 第一轮最后一个非空文本片段到达 | 1,330.3 ms | 前两项已返回 |
| 第一轮正常结束 | 1,351.6 ms | 最后一行没有换行，由 EOS 封帧 |
| 酒店查询启动 | 1,352.0 ms | 第三项读取 |
| 第二轮推理启动 | 1,352.1 ms | 三份回执已合并 |
| 答案通过校验 | 2,521.6 ms | 三项返回值都在答案中 |

第一轮输入和输出分别为 126 和 57 个 token，第二轮分别为 183 和 49 个。两次用量都与[服务器计时摘录](stream-timing.log.gz)逐项一致。计时采用客户端单调时钟。这里统计工具实际启动相对于客户端接收文本的先后顺序，无法由此推断 GPU 并行度或端到端加速比。示例用 SSE 文本承载逐行 JSON，工具与验收规则由示例提供。

[真实模型轨迹](stream-01.json) · [示例源码](../../eval/stream_01.py) · [框架接入](../../docs/event-runtime.md)

在仓库根目录离线查看时间线。去掉 `--verify` 和文件名可跑模型桩。

```bash
uv run --frozen python eval/stream_01.py --verify reports/p05-idle/stream-01.json --timeline
```

### 推理途中改口

另做了一次[真实模型改口检查](revision-01.json)。大阪航班查询启动后，用程序模拟用户把目标改成“只查京都天气”。已开始的旧读取故意保持未完成，收到改口后退出。事件 8 接受修订，9 撤销旧调用，16 隔离旧推理，17 开始新推理。最终只有京都天气一份回执，答案为 `Kyoto: 21 C`。该温度来自本地固定数据。

这个检查发起三次模型请求，第一次在客户端中断，没有完整用量。后两次正常结束。它验证了旧结果不能进入新答案，没有测量远端停止计算的时刻。可用[本地 HTTP 断流测试](../../tests/test_agent_chat.py)复查修订时的隔离逻辑。

## 单动作协议的对照结果

这个实验用另一套驱动器，每次模型响应只接受一个动作。A 由模型决定是否等待，B 额外列出进度，C 在 B 的基础上由运行时自动推进有明确在途来源的回执。D 沿用 C 的调度，提示中删除了 `WAIT` 和时钟推进说明。所有组都检查授权、服务账本、回执和结束条件。

[保留题 v2](holdout-v2/report.md)使用 20 题，每题在每组重复 4 次。严格通过要求所有授权发送恰好生效一次、观察到每笔成功回执、没有错误等待或未决调用，并正确结束。

| 组别 | 严格通过 | 请求 | 自动推进回执 | 漏操作 |
|---|---:|---:|---:|---:|
| A 模型等待 | 52/80 | 524 | 0 | 12 |
| B 增加进度 | 72/80 | 440 | 0 | 28 |
| C 自动推进 | 72/80 | 324 | 116 | 28 |
| D 删除等待和时钟说明 | 36/80 | 196 | 72 | 156 |

**B → C 节省了 116 次模型请求，降幅 26.4%。** 两组逐题通过情况完全相同。共同通过的 72 对中，请求数由 432 降至 316。116 次自动推进都有依据。

**C → D 没有通过预设的验收条件。** 逐对看，4 次新增通过，40 次退步。D 的 44 次失败全发生在第一步，32 次过早宣称完成，12 次返回无效动作。按操作 ID 比对，共有 144 个新增漏项。共同通过的 32 对中，两组都用了 132 次请求。直接比较全部请求会把早停误当作节省。[逐对差值](holdout-v2/pairs.csv) · [明细](holdout-v2/trials.csv)

这个对照同时改动了等待动作和时钟说明，不能将退步单独归因于删除某个词。它说明旧单动作协议无法仅靠删提示来迁移。流式框架允许同轮提出多个调用，另由应用校验完成条件。两项实验的任务和协议不同，不能比较成功率。

### 提示、样本与复核范围

- [开发题 v2](dev-v2/report.md)共 4 题，四组各跑 16 次，64 次全部严格通过。A、B、C、D 的请求数依次为 72、68、48、48。在此之前，开发题上做过 104 次探索性请求，试过动作说明和可选值说明。最终 v2 为 A 至 C 增加一条指令，要求能执行时立即用指令 ID 调用发送工具。探索结果不计入实验，也没有作为正式轨迹发布。
- [保留题 v1](holdout-v1/report.md)保留原始提示。A、B、C 严格通过次数依次为 32/80、60/80、60/80，模型请求依次为 288、376、280。
- 保留题由 5 种任务结构和 4 组措辞交叉构成。v2 平衡了各组的执行顺序，v1 按同一顺序去掉 D。每组有 80 条记录，独立题目只有 20 道。题目公开，重复运行不等于新增独立样本。没有预设非劣界值，结果不代表正式 AsyncTool 成绩。
- [切分复核](split-audit.json)覆盖 68 条保留指令。ID、收件人、正文和问题在各自字段内唯一。归一化后，与开发题和上游 712 行数据中的对应字段都无交集。上游有 349 个不同的 ID。
- 通过 SSH 回环转发访问 NVIDIA GB10 上的 Qwen4-35B-A3B Q4_K_M。服务端两个 65,536 token 槽，客户端串行，温度 0，模型采样种子 20261218，题序种子 20261220。每次分配从空的 SQLite 模拟收件箱开始，无外部发送。
- 第二批运行在保留题 v2 的第 129 次分配中断。核对清单、轨迹和前 821 次请求的服务端计数后，复用前 128 条完整记录，从第 129 条起重新运行。中断的尝试不计入分母。三批归档共 624 次完整分配、2,664 次模型请求和 1,520 次模拟执行。工作区包含未提交修改，单独检出清单中的 Git 提交无法重建当时的全部代码。

### 离线复核与重跑

从已保存的轨迹重新评分，无需模型。每次用新目录。

```bash
for name in dev-v2 holdout-v2 holdout-v1; do
  dir="reports/p05-idle/$name"
  uv run --frozen python -m streampilot integration compare \
    --experiment E2 --manifest "$dir/manifest.json" --results "$dir" \
    --out "runs/recheck-$name"
  cmp "$dir/summary.json" "runs/recheck-$name/summary.json"
done
```

安装[固定版本的上游环境](../../docs/asynctool.md#准备和离线对照)后，可重建提示、重放每次模拟提交，按运行顺序核对两份服务器计时摘录。两段日志的任务编号分别计数。

```bash
root=reports/p05-idle
uv run --frozen python eval/check_inbox_split.py \
  runs/benchmarks/asynctool/AsyncTool/data/bench/712/bench.json \
  "$root"/{dev-v2,holdout-v2,holdout-v1}/manifest.json | cmp - "$root/split-audit.json"

PYTHONPATH=src:packages/benchmarks/src PYTHONHASHSEED=10 PYTHON_DOTENV_DISABLED=1 PYTHONNOUSERSITE=1 \
  runs/benchmarks/asynctool/.venv/bin/python -P -B eval/verify_paired.py \
  "$root"/{dev-v2,holdout-v2,holdout-v1} --timings "$root"/server-timing-{1,2}.log.gz
```

重新在线运行需用当前代码生成新清单。按[配对实验说明](../../StreamPilot-Spec-v2.0-draft.2.md#1231-e0-与-e2-配对开发实验)使用 `--experiment E2 --track asynctool-extended --seed 20261220`，分别传入 `--split dev --protocol v2`、`--split holdout --protocol v2`、`--split holdout --protocol v1`。

[既有 ProgressSession 的离线回放](idle-01/replay.html)展示改口、挂起、阻塞和截止时间。其模型由测试桩提供，使用已登记的工作规则，未计入以上实验。[轨迹](idle-01/trace.json)可用 `uv run --frozen python eval/idle_01.py --verify reports/p05-idle/idle-01/trace.json` 复核。
