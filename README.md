# StreamPilot

StreamPilot 是一个支持中途改口的 Python Agent 运行时。模型还在生成下一项调用时，已获授权的读取就能启动。用户追加指令后，模型能看到已返回的结果，自行决定还要查什么。旧推理在后台退出，新推理无需等它结束。

[接入模型和工具](docs/event-runtime.md) · [评测总览](reports/benchmark-overview.md) · [离线复核与历史实验](docs/reproduction.md)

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
| 财报实验、工作簿和离线复评 | `python -m pip install . ./packages/evaluation` |
| AsyncTool、SWE-Shift 和 IB Shopping | `python -m pip install . ./packages/benchmarks` |
| 全部功能，含控制 API `serve` | `python -m pip install '.[web]' ./packages/evaluation ./packages/benchmarks` |

在 uv 工作区中，运行 `uv sync --locked --no-dev` 将环境同步为仅含 SDK 及其依赖。单独使用 `uv run --no-dev` 可能保留已安装的可选包。加上 `--extra reports` 可使用财报评测，加上 `--extra benchmarks` 可使用基准命令。两者可以独立安装。外部基准的上游环境仍需按[复核说明](docs/reproduction.md)准备。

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
    R -->|当前目标和回执| M[模型与协议适配器]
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

- 在本地 vLLM 上并行读取长文档和运行慢工具时，可以启用 [Append 和 Async Prefill](docs/event-runtime.md#追加上下文与异步预热)，在等待期间提前计算已到达的回执。默认仍使用快照。[三组 SDK 实测](reports/sdk-kv/README.md)同时记录整题耗时与实际计算量。
- 会话运行在单进程 asyncio 事件循环中。模型和工具须支持协作式取消。仅注册受信任的回调。普通会话状态保存在内存中，[事件回放](docs/event-runtime.md#导出与回放)不能恢复执行。
- [同一版本内的跨轮去重](docs/event-runtime.md#任务进度与跨轮去重)和[部分回执唤醒](docs/event-runtime.md#自适应部分唤醒)默认关闭。[单次授权写入](docs/event-runtime.md#单次授权写入)使用独立的持久化协调器，目前支持本地 JSON 条件更新和模拟收件箱。
- 提前启动工具未必缩短整题耗时。[1,440 条会话的架构对照](reports/m6-full/README.md)未能证实整体提速。[AsyncTool 延迟组少用 27.1% 工具调用](reports/asynctool-v3.md)是专用策略 v3 的结果，不能外推到默认运行时。

## 验收

在完整仓库中运行 `uv sync --locked` 安装开发依赖和三个可选组，再运行 `uv run --frozen pytest -q`。完整的 [CI 检查和独立安装验证](docs/reproduction.md#离线验收)还会在源码目录外测试 wheel。另见 [Pi SDK 接入](integrations/pi/README.md)、[评测数据与结论](reports/benchmark-overview.md)和[合成财报与写入回放](docs/reproduction.md#合成财报和写入)。
