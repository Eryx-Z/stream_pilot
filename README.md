# StreamPilot

**项目已于 2026-12-30 暂停。** [版本归档、实验结论与恢复步骤](reports/archive-2026-12-30/README.md) · Git 标签 `archive/2026-12-30`

本次归档仅在本地保留原始实验记录。远端版本提供代码、测试和汇总结论。

StreamPilot 是一个支持中途改口的 Python Agent 运行时。模型还在生成下一项调用时，已获授权的读取就能启动。用户追加指令后，模型能看到已返回的结果，自行决定还要查什么。旧推理在后台退出，新推理无需等它结束。

[接入模型和工具](docs/event-runtime.md) · [接入 Pi](integrations/pi/README.md) · [评测总览](reports/benchmark-overview.md) · [离线复核与历史实验](docs/reproduction.md)

## 先跑通 SDK

在 Python 3.12 环境中，从仓库根目录运行[最小示例](examples/quickstart.py)。它用 [`read_tool`](src/streampilot/sdk.py) 包装异步查询函数，离线查询 `J-7`，最后打印 `COMPLETED 雪松`。

```bash
uv run --frozen --no-dev python examples/quickstart.py
```

要在已有环境中使用，按需选择一条安装命令。

| 用途 | 在仓库根目录安装 |
| --- | --- |
| Python SDK、本地模型接入、Agent 轨迹回放 | `python -m pip install .` |
| 浏览器演示 `playground` | `python -m pip install '.[web]'` |
| AsyncTool、[SWE-bench Verified](docs/swe-verified.md)、SWE-Shift、IB Shopping 和模拟收件箱 | `python -m pip install . ./packages/benchmarks` |

根目录只管理 SDK。用 `uv sync --locked --no-dev` 安装最小环境，浏览器演示加 `--extra web`。开发环境用 `uv sync --locked`。

## 接入 Pi

[通用 Pi 接入](integrations/pi/README.md)只需要 SDK 和自己的 Node 依赖。使用 Linux、Python 3.12 和 Node.js 22.19 以上版本。以下演示在本机运行，无需模型密钥。

```bash
uv sync --locked --no-dev
npm --prefix integrations/pi ci --ignore-scripts
npm --prefix integrations/pi run demo
```

## 看一次中途改口

[交互演示](src/streampilot/demo/scenario.py)使用本地模型桩和合成数据，无需密钥。

```bash
uv run --frozen --no-dev --extra web streampilot playground
```

打开终端显示的地址，默认是 [http://127.0.0.1:8765/](http://127.0.0.1:8765/)。端口占用时加 `--port 0`。

1. 保留默认选择，点 **开始并行读取**。
2. 等 NVDA 返回后，点 **把 AMD 换成 Intel**。
3. 展开 **会话事件**。运行时取消 AMD 查询，保留 NVDA 回执，只补查 Intel。2025 年平均营收为 **105 U**，即 (120 + 90) ÷ 2。

点 **重新开始**，再选 **按原目标完成**，可对照原均值 100 U。按 Ctrl+C 停止服务。

![改口后的交互演示。保留 NVDA，取消 AMD，补查 Intel，平均为 105 U。](docs/images/playground.png)

## 一次会话如何运行

```mermaid
flowchart LR
    U[用户或应用] -->|目标、改口、取消| S[Session]
    S --> R[AgentRuntime]
    R -->|目标、回执和在途调用| M[模型与协议适配器]
    M -->|调用提议或答案| R
    R -->|应用授权后派发| T[ReadTool]
    T -->|工具回执| R
    R -->|事件和结果| S
    S -->|通过验收的答案| U
```

- **模型**选择工具、参数和后续步骤，提出答案。默认使用 JSONL。接入 Responses 事件流可用 [`NativeProtocol`](docs/event-runtime.md#切换模型协议)。
- **应用**注册 `ReadTool`，用 `authorize` 检查参数和权限，用 `verify` 检查证据和答案。已知必做步骤时，可[声明依赖和完成条件](docs/event-runtime.md#按声明检查只读调用)。
- **运行时**为每次 `agent.start(goal)` 创建独立的 [`Session`](src/streampilot/agent/session.py)，管理版本、并发、超时和回执。应用可订阅 `session.events()`，也可[追加指令、替换目标或取消](docs/event-runtime.md#在运行中改口)。`amend` 保留历史回执和已回答的问题。`revise` 换成全新目标，清空这些历史。

## 适用范围

- 已授权的读取可与模型生成并行。默认等整批回执到齐。开启 [`partial_reads=True`](docs/event-runtime.md#根据部分回执继续推理) 后，模型能用先到的结果发起后续读取。JSONL 和 Native 每轮部分推理前都追加最新的在途列表，提示模型在信息足够时立即提议下一步读取。最终交付仍需等所有读取结算并通过验收。运行 `uv run --frozen --no-dev python examples/partial_reads.py` 可离线查看顺序。
- [自适应唤醒](docs/event-runtime.md#按在途时间唤醒)默认关闭。开启 `partial_reads=True, adaptive_wake=True` 后，若仍有工具在执行，等其中一个已运行到本会话最近最多 8 次成功读取耗时中位数的 1.5 倍，再让模型看部分结果。全部返回就立即推理。
- [收集窗口](docs/event-runtime.md#收集相邻回执)默认 `coalesce_ms=0`。设置正值后，每轮部分推理前都可短暂收集回执。再加 `adaptive_coalesce=True`，则只在满足条件的后续轮次短等，每个会话最多一次。
- 使用 vLLM 时，可选用 [Async Prefill](docs/event-runtime.md#异步预热) 在等待慢工具期间提前计算新回执的前缀。默认关闭，无需安装额外依赖。
- 会话运行在单进程 asyncio 事件循环中。模型和工具须支持协作式取消。仅注册受信任的回调。普通会话状态保存在内存中，[事件回放](docs/event-runtime.md#导出与回放)不能恢复执行。
- [同一版本内的跨轮去重](docs/event-runtime.md#任务进度与跨轮去重)默认关闭。[单次授权写入](docs/event-runtime.md#单次授权写入)使用独立的持久化协调器，SDK 提供本地 JSON 条件更新。模拟收件箱是评测包注册的自定义契约。
- 提前启动工具未必缩短整题耗时。[1,440 条会话的架构对照](reports/m6-full/README.md)未能证实整体提速。[AsyncTool 延迟组少用 27.1% 工具调用](reports/asynctool-v3.md)是专用策略 v3 的结果，不能外推到默认运行时。

## 独立验收

在仓库根目录执行 `bash scripts/verify_isolation.sh`。[脚本](scripts/verify_isolation.sh)只复制 SDK、通用 Pi 和必要的构建与测试文件到临时目录。它在新环境中安装最小 SDK，运行示例、Pi 类型检查、测试和演示，再验证 SDK 开发环境和发布包。首次运行需要包源或已有的 uv、npm 缓存。

只跑 Python 测试时，执行 `uv sync --locked && uv run --frozen pytest -q`。更多检查见[离线验收](docs/reproduction.md#离线验收)。

## 单独运行评测

[评测包](packages/benchmarks/pyproject.toml)有独立的 `uv.lock`、环境、命令和 `streampilot_benchmarks` 命名空间。由评测包安装本地 SDK。SDK 和通用 Pi 都可以在移除 `packages/benchmarks/`、`eval/` 和 `reports/` 后独立运行。

```bash
uv sync --locked --project packages/benchmarks
uv run --project packages/benchmarks --frozen streampilot-benchmarks --help
uv run --project packages/benchmarks --frozen pytest -q packages/benchmarks/tests
```

原 `streampilot benchmarks <suite>` 改用 `streampilot-benchmarks <suite>`，原 `streampilot integration` 改用 `streampilot-benchmarks integration`。Pi 专用实验入口在 [eval/pi](eval/pi/README.md)。历史命令和已冻结的实验按[采集时版本](docs/reproduction.md#历史版本边界)复核。另见[架构边界](docs/runtime-benchmark-separation.md)、[双会话延迟测试](docs/session-latency.md)和[写入恢复](docs/runtime.md)。
