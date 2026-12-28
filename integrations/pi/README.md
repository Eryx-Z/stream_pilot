# Pi SDK 与 StreamPilot

Pi 管理模型流、工具参数、工具执行和消息历史。Python 的 `AgentRuntime` 决定何时启动一轮生成、何时放行下一个只读调用。两端通过本地管道交换 JSONL 控制消息。文本、文件路径、参数、工具名和结果都留在 Pi。

接入点是 [`runPi` 和 `withPiSession`](index.ts)。使用 Pi 1.10.0 的 `runAgentLoop`，无需修改 Pi 安装。此原型没有注册 CLI 开关，也没有接管 TUI、扩展或现有会话。

## 离线运行

在仓库根目录使用 Linux、Python 3.12、uv 和 Node.js 22.19 以上版本。首次安装需要包源或已填充的缓存。演示和测试都无需凭证或模型服务。

```bash
uv sync --locked
npm --prefix integrations/pi ci --ignore-scripts
npm --prefix integrations/pi run check
npm --prefix integrations/pi test
uv run --offline --frozen python -m pytest -q tests/test_pi_bridge.py
npm --prefix integrations/pi run demo
```

本机若已经用 npm 全局安装 `@earendil-works/pi-coding-agent@1.10.0`，还可单独验证其 [`createReadTool` 和 `convertToLlm`](coding-read.ts)。演示只允许读取本目录 `package.json` 的内存快照，另一个路径会被拒绝。

```bash
npm --prefix integrations/pi run smoke:read -- "$(npm root -g)/@earendil-works/pi-coding-agent/dist/index.js"
```

## 真实模型的异步决策对照

[AsyncTool 实验](../../reports/pi-asynctool-20261228/README.md)在同一批多任务问题上切换即时回执和延迟一轮回执。[评测入口](asynctool-live.ts)两组都使用原生 Pi 的 `runAgentLoop`，一次只提交一个函数。Python 管理模拟工具和判分，实验组同时开启 StreamPilot 专用策略 v3。此入口独立于只读工具提前派发协议，会向本地模拟器传递评测用参数。见[离线复核与采集](../../reports/pi-asynctool-20261228/reproduce.md)。

## 真实模型的只读和编程对照

[12 月 28 日的对照](../../reports/pi-native-20261228/README.md)在同一台 GB10 上使用原生并行 Pi 作为基线。768 场受控读取和 48 场自主修复分开计分。编程任务允许模型在给定文件内自行检查和修改代码，工具不加人工时延。

[eryx 上的实测](../../reports/eryx-32/pi.md)使用 Qwen4 和 Pi 原生 Responses 接口，分别测了同步发起与错峰发起。四个读取中有一个慢工具时，提前读取比 Pi 原生并行平均节省约 0.27 秒。两个读取或没有附加时延时，收益没有稳定复现。结论限于不可变快照，未测量完整编码会话。

已采集的两批记录可以在仓库根目录离线检查。重放只需要 Node 内置模块和仓库的 Python 环境。

```bash
uv run --offline --frozen python eval/pi_report.py --root reports/eryx-32/pi
uv run --offline --frozen python eval/pi_report.py --root reports/eryx-32/stagger
```

[真实请求入口](live.ts)要求显式传入 `--live`、Pi SDK 文件和新的输出目录。它只访问已运行的本机回环端点。详见[复现步骤](../../reports/eryx-32/reproduce.md)。

## 如何读对照结果

[演示](demo.ts) 把内存中的 SSE 分块交给真实的 Pi Responses 解析器。每次运行都要交付两个读取结果，按调用顺序入历史，再生成同一个终答。读取分别延迟 140、40 ms。两个完整调用之间的设定间隔为 120 或 0 ms。每种条件跑 8 轮，轮换先后位置，共 64 次。计时使用本机单调时钟。

| 模式 | 工具什么时候开始 | Python 开销 |
| --- | --- | --- |
| A | Pi 收齐回复后逐个执行 | 无 |
| B | Pi 收齐回复后并行执行 | 无 |
| C-cold | 一个调用完整且获准后即可派发 | 每次运行包含启动、通信与退出 |
| C-warm | 与 C-cold 相同 | 同一进程服务多次运行，首次启动单列 |

输出单位为毫秒。`setup` 从调用入口计到第一次请求模型流。`dispatch` 从第一个 `toolcall_end` 计到工具的 `execute` 入口。`early` 为首次读取领先本轮 `message_end` 的时间，晚启动记 0。`wall` 包含两轮回复和工具执行。`savedVsB` 先逐对计算 B 用时减当前模式用时，再取中位数。正数表示节省时间。Pi 的 `tool_execution_start` 发生在原生预检查阶段，不能表示提前读取的实际起点。

可用以下命令保存原始时间点。工具延迟和生成间隔都由脚本设定。这项实验能衡量本机跨进程成本和可重叠的时间，不能推断真实模型的任务成功率或加速比。

```bash
mkdir -p runs
node integrations/pi/demo.ts --json > "$(mktemp runs/pi-abc.XXXXXXXX.json)"
```

## 在宿主程序中接入

`prompts`、`context`、`config`、`emit` 和 `streamFn` 沿用 Pi SDK。宿主必须显式传入 `streamFn`。下面的 `snapshotRead` 由宿主构造，只能访问当前不可变快照。`currentVersion` 返回非空、变更后不复用的版本号。`mayRead` 必须是可重复调用、没有副作用的同步检查，只在允许时返回布尔值 `true`。

```ts
import { runPi, withPiSession, type PiOptions } from "./index.ts";

const request: PiOptions = {
  policy: "C",
  prompts,
  context: { messages, tools: [snapshotRead] },
  config,
  emit,
  streamFn,
  reads: { tools: [snapshotRead], version: currentVersion, allow: mayRead },
};
const result = await runPi({ ...request, signal });
```

若宿主会连续处理多个请求，建议用 `withPiSession` 分摊启动开销。`signal` 和可选的 `python` 解释器路径传给会话。默认使用仓库内的 `.venv/bin/python`。下例中的 `requests` 由宿主提供，每次调用都要携带相应的 Pi 历史。会话只复用调度进程，跨请求不复用读取结果。

```ts
await withPiSession({ signal }, async (run) => {
  for await (const request of requests) {
    const { policy, fallback, messages } = await run(request);
    await recordRun({ policy, fallback, messages });
  }
});
```

同一个会话按顺序接收请求。中止信号会传给生成流和提前读取。调用抛错后应关闭这个会话。`runPi` 单次调用在 C 组内也会跨多轮回复复用同一个进程。`policy` 给出所选模式，`fallback` 说明为何走原生路径。C 在收到完整的工具调用后调度读取。下一轮正式推理始终拿到完整回执。

## 混合工具

[编程任务对照](../../eval/pi_coding/README.md)让原生 Pi 和接入 StreamPilot 的 Pi 分别修复相同历史缺陷。两组共用 [Pi 原生读写工具](coding-tools.ts)。[运行器](coding-live.ts)的 B 组直接调用并行 `runAgentLoop`，C 组启用下列混合模式。

[公开 BFCL 配对实验](../../reports/bfcl-pi/README.md)用同一个 Pi 循环比较 B 和 C。两组直接追加 Pi 的 `messages`，均可使用推理服务的前缀缓存。C 可选择使用混合工具目录。

```ts
const result = await runPi({
  ...request,
  context: { messages, tools: [snapshotRead, update] },
  reads: { tools: [snapshotRead], mixed: true, version: currentVersion, allow: mayRead },
});
messages.push(...result.messages);
```

- `mixed` 默认为关。打开后，每条助手回复只有开头一段连续获准的纯读取可以提前执行。遇到写入、未授权、缺失结束事件或参数无效的工具就停止向前调度。写入及后续调用交给 Pi，仍采用 Pi 原有的并行规则。若写后读必须严格串行，请分轮调用或使用 Pi 的串行模式。宿主要保证提前读取所用的快照在回执交付前有效。

- 混合目录可设置 `reads.turnScoped: true`。Pi 交付本轮所有回执并完成最后一次权限与版本检查后，宿主可在 `turn_end` 回调里发布新快照。新快照用于下一轮。默认继续检查旧版本直到下一次模型请求。

## 执行边界

- 只在 `openai-responses` 和 `anthropic-messages` 上启用 C。Pi 1.10.0 的 `openai-completions` 在流末尾才发出完整调用，走 B。见[三个解析器的离线测试](test/providers.test.ts)。
- 默认要求整个工具目录都显式授权、对象身份稳定、名称唯一，且工具可以并行。提前读取的工具必须无副作用、能接受中止、允许丢弃结果，且无需依赖进度回调。即使最终输出截断，已开始的读取也可能真实发生。
- 默认混入写工具或未登记工具时回退。混合目录里的普通工具仍由 Pi 预处理实参。若提前读取的工具需要参数预处理，目录含串行工具，或配置 `beforeToolCall`、`prepareRequest`、`prepareNextTurn` 时，保留 Pi 原生执行与权限检查。显式全局串行设置优先。`reads.tools` 只授予提前读取资格，宿主仍负责普通工具的权限。
- 只处理与对应内容块一致的 `toolcall_end`，使用 Pi 原生校验器检查参数。相同事件只派发一次。参数增量、缺少结束事件或超出单轮 32 个提前读取额度的调用交给 Pi 在流结束后处理。Python 同时放行至多 4 个提前读取，普通 Pi 调用仍服从 Pi 自己的并发规则。
- [调度端](../../src/streampilot/pi_bridge.py) 对每轮使用单独的 `Session`。生成流限时 60 秒，单次提前读取限时 15 秒，整批限时 90 秒。跨进程的完成消息只确认读取已结束，工具的成功或失败由 Pi 处理。超时或断连会中止，禁止在失败后自动重跑已派发的读取。
- 最终消息须与已派发的调用编号、位置、工具和参数一致。交付时再次核对版本和授权。截断、错误和取消会丢弃暂存结果，重复编号、调用被改写或快照过期会阻止旧结果发布。应用改口时应更新版本并中止原会话。
