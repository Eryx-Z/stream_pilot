# StreamPilot 核心架构与 Benchmark 解耦审查

2026-12-29 · P0 已完成。P1 已实现同一修订内的部分回执推理。第 4 节保留拆分前 `ff77a71` 加本地 Pi Workflow 的验证记录。其余源码链接指向当前目录。

**SDK 和通用 Pi 可以脱离评测目录运行。** 根目录执行 `bash scripts/verify_isolation.sh` 即可复核。[脚本](../scripts/verify_isolation.sh)在仓库外建临时目录，只复制产品源码、锁文件、测试、示例与打包所需的文档。它先用非可编辑的最小 SDK 运行两个离线示例和 Pi，再安装开发依赖跑完整 SDK 套件，最后用独立环境验证从 sdist 构建的 wheel。已安装 Playwright 对应 Chromium 时，可加 `WITH_BROWSER=1` 覆盖可选的浏览器测试。

**SDK 可根据先返回的结果继续推理。** 开启 [`partial_reads=True`](./event-runtime.md#根据部分回执继续推理) 后，慢读仍在执行时，模型可以用快读的回执发起下一项读取。默认模式与 Pi 通用接入仍等整批结算。[纯 SDK 真实模型实测](../reports/partial-reads-live/README.md)中，32 个需要后续读取的开启会话都利用了先返回的结果，其中 16 个实现了工具执行重叠。Pi 宿主接入仍需独立验证。

## 1. 谁在决定下一步

图中箭头表示调用或消息传递。三条路径的会话所有者不同。

```mermaid
flowchart TB
    subgraph SDK["Python SDK · 每次 start 新建 Session"]
        S["应用 / Session"] --> R["AgentRuntime"]
        R <-->|"Turn 与提议"| M["模型协议 / 模型"]
        R <-->|"授权、派发、回执"| T["只读工具"]
        R -->|"独立授权的单次写入"| W["Coordinator / 持久化账本"]
    end
    subgraph PI["通用 Pi 接入 · Pi 持有对话"]
        P["Pi runAgentLoop"] -->|"C 收到完整工具调用"| N["Node 校验并执行快照读"]
        N <-->|"编号与完成信号"| B["Python bridge"]
        B -->|"每条助手回复新建一批"| R
        N -->|"本批结束后交付结果"| P
    end
    subgraph LAB["Pi AsyncTool · 单独的评测入口"]
        L["Pi runAgentLoop"] <-->|"每轮一个提议、模拟事件"| U["AsyncTool Runner"]
        U <-->|"仅实验组"| V["v3 提示与提交检查"]
    end
```

| 路径 | 真正发生的事 | 对实验归因的影响 |
|---|---|---|
| [Python SDK](../src/streampilot/agent/session.py#L82) | 每次 `Agent.start` 绑定模型协议，创建一个 `AgentRuntime`。模型提议动作，应用授权和验收，Runtime 决定何时执行、接纳和交付。 | [直接用 Agent 的评测](../eval/stream_benchmark.py#L123)能测调度。题目提供的工具目录、任务 ID 和验收函数需另列。 |
| [原生 Pi B](../integrations/pi/index.ts#L119) 与 [通用 Pi C](../integrations/pi/index.ts#L225) | B 在回复结束后并行执行。C 在 `toolcall_end` 后可提前启动获准的读。最终消息核对后仍要 [等整批结束](../integrations/pi/bridge.ts#L102)。实际值和错误留在 Pi，[Python 只核对票据](../src/streampilot/pi_bridge.py#L42)。 | [Workflow](../eval/pi/workflow-live.ts#L226) 要求首轮四次检查、第二轮作答。[测试](../eval/pi/test/workflow-live.test.ts#L169)要求第二次请求晚于全部工具结束。它能测提前启动，无法验证部分回执驱动决策。 |
| [Pi AsyncTool](../eval/pi/asynctool-live.ts#L97) | 两组都运行原生 Pi 循环。[评测脚本](../eval/pi_asynctool.py#L97)连接上游模拟器，[Runner](../packages/benchmarks/src/streampilot_benchmarks/asynctool/runner.py#L149) 在实验组包装模型。两组均未走通用 Pi C。 | [712 题配对](../reports/pi-full-20261229-resume/README.md)中，延迟组通过 180 → 213，即时组 256 → 239。这里的延迟按下一次有效提交释放，不能换算成真实工具并发收益。 |

### 一个可证伪的异步场景

同时运行 A「定位文件」和 B「运行测试」。只有 A 返回后，模型才知道 C「查定义行」的参数。最终答案需要 B 和 C。这个例子只要求在两次模型请求之间消费新证据，无须向正在解码的模型插入消息。

拆分时记录的默认顺序为 A 完成、等待 B、B 完成、第二轮推理、C 启动。现在执行 `uv run --frozen --no-dev python examples/partial_reads.py`。[示例](../examples/partial_reads.py)使用本地模型回调和内存工具。A 等 B 启动后才返回，B 在 C 完成后才放行。只有 C 的参数与 A 的真实回执吻合，应用才允许读取。实际顺序如下。

```text
m1  提议 A、B       → A 返回 app.py，B 仍在运行
m2  收到 A          → C(path="app.py") 启动并返回 42
m3  收到 A、C       → 等待 B，未重复派发
m4  收到 A、C、B    → 应用验收通过，交付 app.py:42 · passed
```

[调度测试](../tests/test_partial_reads.py)同时覆盖默认整批等待、剩余预算、无新输入时挂起、回执乱序和迟到的重复回调。部分推理可能增加请求次数。这里的 B 只执行一次，第三轮只发出了等待指令。[真实模型的 40 对记录](../reports/partial-reads-live/README.md#额外推理花在哪里)中，仅返回 WAIT 的请求消耗了 31,480 token，相当于净增量的 93.4%。

## 2. 通用层已经做到了什么

| 能力 | 已有保证 | 当前边界 |
|---|---|---|
| [流式派发与回执](../src/streampilot/agent/runtime.py#L245) | 完整提议通过快照授权后即可执行。有并发、队列、超时和预算限制。回执可乱序接纳。 | [Turn.pending](../src/streampilot/agent/protocol.py) 仅表示未结算，可能还有调用尚未授权。[异步预热](../src/streampilot/optimizations/prefill.py#L35)可提前计算前缀，观察回调没有提交新动作的接口。 |
| [进度与去重](../src/streampilot/agent/progress.py#L10) | 同一生成流默认拒绝相同调用。跨轮可按任务、依赖版本、工具和参数去重。 | 任务标识和版本由应用给出。只有应用允许复用、作用域和版本相同的读才能合并。被合并的提议不生成额外回执。 |
| [依赖与完成](../src/streampilot/reads/__init__.py#L138) | 应用可声明先决回执、参数传递和必做步骤。`verify` 可返回 `Incomplete` 要求有限次补做。 | 这些约束校验模型的提议。模型仍要自己提出后续调用。[两步读取实验](../eval/guarded_handoff.py#L24)由用例预先给出依赖。 |
| [用户改口](../src/streampilot/agent/runtime.py#L154) | `amend` 保留已接纳结果作为历史观察，`revise` 清空历史。两者都能抢占推理、撤销旧许可和隔离迟到结果。 | 两者均废弃旧版所有排队及在途读。[物理执行退出前仍占槽位](../src/streampilot/agent/_workers.py#L117)。[演示](../src/streampilot/demo/scenario.py#L48)由脚本模型选择复用已返回的结果，应用重新验收。 |
| [写入和恢复](../src/streampilot/agent/writes.py#L69) | 首版目标可绑定一个封装好的写操作。独占提议、流正常结束、授权后才交付。持久化账本支持回查，不确定时阻止盲重发。 | 回查时暂停推理。已交付的副作用可能保留。普通会话在内存中，轨迹回放不能恢复执行。这里的 `core/Coordinator` 管写入，[agent/runtime.py](../src/streampilot/agent/runtime.py#L66) 管会话。 |

历史上做过部分唤醒。[M6 仓库任务](../reports/m6-full/README.md#2-真实仓库检查与符号查询)中，旧 D 组 48 次行号查询都赶在慢测试结束前启动，但 96 次提前唤醒只产生 48 次这样的重叠，另有 47 次过期完成提议被拦截。[迁移说明](./reproduction.md#历史版本边界)已明确移除该选项。新接口重新定义了在途快照和轨迹格式，旧数据不能直接作为 P1 的实测结果。

## 3. 哪些能力来自 Benchmark

| 位置 | 适配器或实验策略额外做了什么 | 建议归属 |
|---|---|---|
| [AsyncTool v3](../packages/benchmarks/src/streampilot_benchmarks/asynctool/policy.py#L79) | 从题面解析子任务 ID。按固定延迟和提交顺序匹配回执。提示先做哪些任务、如何推进模拟时钟，允许最后一项仍在途时声明完成。 | 时钟和回执格式归模拟器。优先级、提示、提前完成归具名实验策略。Runtime 通过真实调用 ID 匹配乱序回执。 |
| [AsyncTool 防重](../packages/benchmarks/src/streampilot_benchmarks/asynctool/guard.py#L5) | 用 14 个事件工具名、状态互斥组和错误字段判断重复写。拒绝消耗一次模型决策，但不推进模拟时钟。 | 写的主副效果、幂等条件和明确失败由工具契约声明。通用层维护操作身份、授权和回查。 |
| [SWE-Shift](../packages/benchmarks/src/streampilot_benchmarks/swe_shift/agent.py#L27) | [Review](../packages/benchmarks/src/streampilot_benchmarks/swe_shift/review.py#L177) 识别检查、来源、修改和测试，能将模型的完成请求改成状态查询。 | 识别命令和改写动作归专用策略。版本变更后让依赖旧数据的证据失效，值得在通用层独立验证。 |
| [E0/E2 收件箱](../packages/benchmarks/src/streampilot_benchmarks/asynctool/pilot.py#L59) | 预先给出任务图、收件人和消息。实际调用核心 Coordinator。部分组的[自动等待](../packages/benchmarks/src/streampilot_benchmarks/asynctool/extended.py#L218)只覆盖固定计划的单个末尾待回执。 | 保留通用写入保障。模拟投递、推进时钟和预设工作流归评测环境。不能从这里推断 Agent 会自主规划多步写入。 |
| [Async-RBench](../packages/benchmarks/src/streampilot_benchmarks/adapters/async_rbench.py#L25) 和 [IB Shopping](../packages/benchmarks/src/streampilot_benchmarks/ib_shopping/protocol.py#L94) | 前者用脚本模型确认或拒绝交付。后者重放动作前缀，在指定位置注入改口，再给参与者公开视图。 | 用于检查交付协议、环境和评分。两者都不能证明 SDK 会跨目标版本保留在途工作。 |

**有两条边界容易混淆。**

- **通用算法与 SDK 能力。** [EvidencePlan](../packages/benchmarks/src/streampilot_benchmarks/planning/online.py#L27) 已能保留依赖不变的票据。[decide](../packages/benchmarks/src/streampilot_benchmarks/execution/decisions.py#L28) 能区分派发、等待、对账和返回。两者都在评测包中，当前 SDK 的事件循环不调用它们。可复用其测试场景，不宜让 SDK 反向依赖整套规划器。
- **环境约束与策略信息。** AsyncTool 的[调用提取器](../packages/benchmarks/src/streampilot_benchmarks/asynctool/agent.py#L168)会用参考步骤限定可提交的任务和工具，v3 在线策略读取公开题面与历史。前者是两组共享的上游约束。新评测要记录目录来源，参考步骤、未来事件与评分数据都不能作为额外规划输入。

**为什么业务语义必须留在契约中？** 离线把同一条 `{"state":"APPLIED","sent_status":true,"notification_status":false}` 分别交给两个校验器。[收件箱](../packages/benchmarks/src/streampilot_benchmarks/execution/inbox.py#L16)返回主投递成功、通知失败，v3 的 `failed()` 返回真。若直接套用后一条规则，已生效的写入会退出防重历史。[当前实验](../packages/benchmarks/src/streampilot_benchmarks/asynctool/pilot.py#L126)转换过回执。这个反例说明移植风险，未观察到因此发生的重复投递。

## 4. 拆分前的失败记录（ff77a71）

以下记录来自迁移前的离线验证。环境为 Python 3.12.13、uv 0.12.3 和 Node 22.23.3。移除评测目录的实验仅在临时副本中进行。

| 验证项 | 实测 | 判断 |
|---|---|---|
| 默认 SDK 安装 | 从 sdist 构建 wheel，独立环境 `uv pip check` 通过。未装扩展时找不到 `asynctool`、`planning`、`execution.inbox` 等模块。[最小示例](../examples/quickstart.py)输出 `COMPLETED 雪松`。 | 默认运行路径可独立工作。 |
| 源码开发 | 仅保留 SDK 源码、构建输入与锁文件。新构建的 wheel 与完整仓库产物逐字节一致。`uv sync --frozen --no-dev` 成功，`uv sync --locked --no-dev` 报缺少工作区成员。补回 benchmark 包后后者通过。 | 已有锁可用，重新校验锁仍需扩展。 |
| Python 隔离测试 | 独立 wheel 加测试依赖，选取运行时、回放、改口、进度、Pi 桥、写契约和一项重启对账，共 **163 项通过**。另测 [agent_write](../tests/test_agent_write.py#L28)、[agent_replace](../tests/test_agent_replace.py#L13)、[write_core](../tests/test_write_core.py#L10)，三个文件均因顶层导入 `execution.inbox` 无法收集。 | 写入实现可独立运行。核心测试仍混有评测夹具。[故障注入脚本](../eval/write_faults.py#L12)也有同一依赖。 |
| Pi 隔离测试 | 仅复制 `index.ts`、`bridge.ts`、包清单与通用测试，复用已安装 Node 依赖，Python 指向上述独立环境。**30 项通过**。 | 通用 Pi 接入可与同目录的实验入口分开。 |
| 完整工作区 | Python **1,232 项通过、6 项跳过**，另有一条第三方弃用警告。Pi **49 项通过**。 | 与隔离测试有重合，不累加。没有重新请求线上模型。 |

### 当时的源码依赖

当时的 SDK CLI 有三处评测导入，还探测已安装模块。SDK 的开发依赖、可选组和 uv 工作区都引用扩展。两包写入同一 `streampilot.*` 命名空间。评测代码有 17 处导入私有 `_json`、1 处导入私有 `_identity`。原有的五层依赖检查无法识别来自其他发行包的 `execution.inbox`。需要复核这些行时，在 `ff77a71` 上查看相应源文件。

## 5. 依赖边界与实施顺序

下图中箭头表示依赖方向。评测运行器选择受测对象、适配环境和计分方式。SDK 和通用 Pi 不加载评测模块。

```mermaid
flowchart LR
    E["评测运行器"] --> F["题目、环境、模拟时钟"]
    E --> J["独立评分器 / 报告"]
    E --> P["受测对象入口"]
    P --> B["原生 Pi"]
    P --> I["通用 Pi 接入"] --> S["SDK 公开接口"]
    P --> S
    P --> V["可选的专用策略实验"]
```

| 归属 | 可以知道 | 不应承担 |
|---|---|---|
| 通用 Runtime | 调用 ID、版本、执行状态、事件次序、权限结果、预算、完成与写入约束 | 解析题库格式、猜测工具业务含义、按提交次数推进时钟、为某套题选择下一步 |
| 模型与应用 | 公开目标、当前回执、工具契约。模型选择下一步，应用声明授权、依赖版本和可公开验收条件 | 读取隐藏答案或未来事件、从评分器取缺项再喂给模型 |
| Pi 等宿主接入 | 模型流边界、消息配对、快照版本、取消与降级 | 内置实验分组、题目提示、针对某套题的重试和完成规则 |
| Benchmark 环境与评分 | 题目转公开输入、真实或模拟工具、事件注入、独立记账与判分 | 在通用对照中替模型排序、补调用、改写动作。需要这些行为时单列策略组并披露差异 |

### P0 已完成，独立安装和运行

| 边界 | 当前实现 | 验证 |
|---|---|---|
| SDK | [根项目](../pyproject.toml)只发布 `streampilot`。CLI 只提供 `playground`，可选依赖只保留 `web`。 | [全包导入与元数据检查](../tests/test_module_dependencies.py)覆盖类型导入和字面量模块探测。[独立发布检查](../scripts/verify_release.sh)验证最小安装与 Web 资源。 |
| 通用 Pi | [integrations/pi](../integrations/pi/README.md)保留 `runPi`、`withPiSession`、Python 桥和离线演示。[专用入口](../eval/pi/README.md)只向通用接入单向引用。 | [隔离验收](../scripts/verify_isolation.sh)重新执行 `npm ci`，运行类型检查、通用测试和 64 次演示，不复用原仓库的 Python 或 Node 安装。 |
| 写入 | SDK 用 `REPLACE` 及本地测试契约覆盖写入与中断恢复。业务规则由[评测收件箱](../packages/benchmarks/src/streampilot_benchmarks/execution/inbox.py)声明。[历史写入指纹](../src/streampilot/execution/conditional.py#L69)的字段保持不变，防止旧许可获得新含义。 | [独立恢复测试](../tests/test_recovery.py)覆盖三个真实进程中断点。[收件箱测试](../packages/benchmarks/tests/test_inbox_contract.py)另验投递和通知。 |
| 评测 | [独立项目](../packages/benchmarks/pyproject.toml)有自己的环境、锁和 `streampilot_benchmarks` 命名空间。自行维护编解码与[双包源码指纹](../packages/benchmarks/src/streampilot_benchmarks/_identity.py)。 | [反向依赖检查](../packages/benchmarks/tests/test_sdk_boundary.py)禁止评测包、`eval/`、评测测试和共享测试辅助代码静态导入 SDK 私有模块。[双包发布检查](../packages/benchmarks/scripts/verify_release.sh)验证双包安装、五组 E0/E2 配对结果及卸载评测包后的 SDK。 |

[CI](../.github/workflows/offline.yml) 分为两个作业。产品作业只在隔离目录运行。评测作业单独安装扩展与实验入口。安装评测包时，SDK 的 CLI 和模块搜索路径保持不变。新命令为 `streampilot-benchmarks <suite>` 和 `streampilot-benchmarks integration`。需要原始命令、源码摘要或依赖锁时，按[历史版本边界](./reproduction.md#历史版本边界)复核。

本次离线复核使用 Python 3.12.13、uv 0.12.3 和 Node 22.23.3。完整仓库和只保留 SDK 构建输入的副本生成了逐字节相同的 sdist 和 wheel。隔离目录里 SDK 676 项、Pi 33 项通过。评测环境中 Python 576 项、Pi 19 项通过。Python 测试包含 Playwright 1.64.0 和 Chromium，Pi 实验测试包含可选的 Pi Coding Agent 1.10.0。五组配对实验共 708 份记录，复算后的四个输出文件逐组与原件一致。未重新调用线上模型。

后续新增评测时，应分别记录宿主、实际调度模式及降级原因、专用策略、工具契约、时钟和评分器。还需按每套评测验证隐藏答案隔离。固定公开观察和回放，改变隐藏答案，比较模型输入及调度轨迹。P0 的删除验证只证明代码依赖方向和独立运行能力。

### P1 同一修订内的异步读取已通过离线和纯 SDK 真实模型验证

[执行循环](../src/streampilot/agent/runtime.py)复用输入序号和通知队列。当前推理结束后，已到达的多条回执可合并成一次新推理。保留最后一次请求给完整快照。没有可做的工作时，模型可以等待新事件。部分推理只改变发起后续读取的时机，所有读取都要单独授权。

| 验收点 | 已验证行为 |
|---|---|
| [协议输入](../tests/test_partial_protocols.py) | JSONL 和 Native 保留历史，每轮部分推理前在新回执后追加完整的在途调用列表，即使调用 ID 未变。模型按[协议提示](./event-runtime.md#根据部分回执继续推理)决定是否等待。等待无需执行工具。 |
| [重复提议](../tests/test_partial_dispatch.py) | 相同版本按契约合并，版本变化则独立执行。排队期间到达的输入仍能触发推理。 |
| [交付与修订](../tests/test_partial_safety.py) | 部分推理不能直接交付答案、提问或执行写入。改口、替换、取消可抢占模型与读取，迟到结果不能进入新答案。 |
| [离线回放](../tests/test_partial_trace.py) | 启动收集计时器时生成 v3，核验收集状态和到期唤醒源。没有启动计时器时仍使用 v1 或 v2，部分推理校验 `reads.pending`、输入序号、合并目标与交付顺序。 |

[收集窗口](./event-runtime.md#收集相邻回执)由 Runtime 控制。默认 `coalesce_ms=0`。开启部分推理并指定正窗口后，[固定模式](../tests/test_coalesce_window.py)可在每轮部分推理前收集回执。另加 `adaptive_coalesce=True` 时，[自适应模式](../tests/test_adaptive_coalesce.py)让首次部分推理立即启动，后续根据本会话的读取状态和时序最多短等一次。两种模式都不需要任务图、评测标签或模型额外指令。纯 SDK 真实模型实测见[不同固定窗口的对照](../reports/coalesce-live/README.md)和[自适应窗口与多层依赖的对照](../reports/adaptive-live/README.md)。

[新旧协议的 320 场配对实测](../reports/pending-refresh-live/README.md)固定工具读取的 SDK 文件和参数授权，检查模型拿到第三层读取所需信息时能否自行发起调用。

**后续边界。** 当前 `amend` 仍会废弃旧版所有排队及在途读。要跨版本保留工作，需要逐项重验授权与依赖。Pi 需要跨回复保存任务身份，在消息协议允许时接收部分结果。仅修改 Python 的执行循环无法解除 Pi 的整批等待。宿主做不到时应明确记录降级原因。

### 第三阶段，回到原生 Pi 对照

以原生并行 Pi 为基线，分别测「仅提前派发」和「提前派发 + 部分回执后继续决策」。先与原生 Pi 比较提前派发的收益，再保持提前派发不变，测跨轮决策的增量。固定模型、初始公开输入、工具、权限、预算、工作负载和评分方式。后续只允许真实事件及时序带来输入差异，单独记录协议必需的在途状态。

先报正确率、错误完成和重复副作用，再报依赖读取提前启动比例、整题时间、推理调用与 token。即时工具作为开销对照。原版 AsyncTool 若只支持按提交推进模拟时钟，保留其独立策略对照。不要把它的 v3 结果合并进通用 Runtime 的性能表。
