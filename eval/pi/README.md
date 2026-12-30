# Pi 评测入口

这里保存实验用的运行器、工具、方案和测试。[通用 Pi 接入](../../integrations/pi/README.md)可以单独安装、运行和测试。

## 离线验证

在仓库根目录执行。使用 Linux、Node.js 22.19 以上版本、Python 3.12 和 uv。首次安装需要包源或缓存。

```bash
uv sync --locked
npm --prefix integrations/pi ci --ignore-scripts
npm --prefix eval/pi run setup
npm --prefix eval/pi run check
npm --prefix eval/pi test
```

这两套测试共用一份 Pi 依赖。只在 `integrations/pi` 安装 npm 包。`setup` 在本地 `node_modules` 中创建所需的符号链接。为保持采集时的源文件摘要，`index.ts`、`bridge.ts` 和 `package-lock.json` 也通过相对链接指向同一份通用接入文件。

默认测试不需要模型服务。若要同时运行原生读写工具测试，按[编程任务说明](../pi_coding/README.md)安装 Pi Coding Agent 1.10.0，设置 `PI_CODING_SDK` 为其 `dist/index.js` 的绝对路径后重跑测试。

## 真实模型的异步决策对照

[AsyncTool 实验](../../reports/pi-asynctool-20261228/README.md)在同一批多任务问题上切换即时回执和延迟一轮回执。[评测入口](asynctool-live.ts)两组都使用原生 Pi 的 `runAgentLoop`，一次只提交一个函数。Python 管理模拟工具和判分，实验组同时开启 StreamPilot 专用策略 v3。此入口独立于只读工具提前派发协议，会向本地模拟器传递评测用参数。见[离线复核与采集](../../reports/pi-asynctool-20261228/reproduce.md)。

## 真实模型的只读和编程对照

[12 月 28 日的对照](../../reports/pi-native-20261228/README.md)在同一台 GB10 上使用原生并行 Pi 作为基线。768 场受控读取和 48 场自主修复分开计分。编程任务允许模型在给定文件内自行检查和修改代码，工具不加人工时延。

[eryx 上的实测](../../reports/eryx-32/pi.md)使用 Qwen4 和 Pi 原生 Responses 接口，分别测了同步发起与错峰发起。四个读取中有一个慢工具时，提前读取比 Pi 原生并行平均节省约 0.27 秒。两个读取或没有附加时延时，收益没有稳定复现。结论限于不可变快照，未测量完整编码会话。

已采集的两批记录可以在仓库根目录离线检查。重放使用 Node 内置模块和单独的 Python 评测环境。

```bash
uv sync --project packages/benchmarks --locked
uv run --project packages/benchmarks --offline --frozen python eval/pi_report.py --root reports/eryx-32/pi
uv run --project packages/benchmarks --offline --frozen python eval/pi_report.py --root reports/eryx-32/stagger
```

[真实请求入口](live.ts)要求显式传入 `--live`、Pi SDK 文件和新的输出目录。它只访问已运行的本机回环端点。详见[复现步骤](../../reports/eryx-32/reproduce.md)。

## 混合工具

[编程任务对照](../pi_coding/README.md)让原生 Pi 和接入 StreamPilot 的 Pi 分别修复相同历史缺陷。两组共用 [Pi 原生读写工具](coding-tools.ts)。[运行器](coding-live.ts)的 B 组直接调用并行 `runAgentLoop`，C 组启用[混合模式](../../integrations/pi/README.md#混合工具)。

[公开 BFCL 配对实验](../../reports/bfcl-pi/README.md)用同一个 Pi 循环比较 B 和 C。两组直接追加 Pi 的 `messages`，均可使用推理服务的前缀缓存。C 可选择使用混合工具目录。

## Workflow 对照

[运行器](workflow-live.ts)要求模型调用 [`inspect`](workflow-tools.ts) 完成四项检查，对照 B 和 C。每条回复的所有检查结束后，Pi 才发起下一次模型请求。见[采集和复核步骤](../../reports/pi-workflow-20261229/reproduce.md)。

历史报告中的 `integrations/pi/` 实验脚本已移到 `eval/pi/`，文件名保留。使用当前代码采集时，先按上方步骤准备依赖，再使用这里的脚本路径。复现归档实验时请使用采集时的代码版本和依赖锁。
