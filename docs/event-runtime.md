# StreamPilot 事件驱动框架

`Agent` 把流式模型、[模型协议](#切换模型协议)、只读工具和完成校验组合成可复用的入口。每次 `start` 启动一个独立的 `Session`。会话使用 `AgentRuntime` 调度推理、读取和用户输入。模型按回执决定后续调用，无需预建任务图。应用可以给单次会话绑定[一次已授权的写入](#单次授权写入)。

[内部结构](#运行时内部结构) · [会话](../src/streampilot/agent/session.py) · [事件循环](../src/streampilot/agent/runtime.py) · [协议类型](../src/streampilot/agent/protocol.py) · [轨迹](../src/streampilot/agent/trace.py) · [只读实测](../reports/m2-agent/README.md) · [改口与写入实测](../reports/m3/README.md)

会话状态保存在内存中。持久化协调器只管理单次授权写入及其对账，见[写入恢复](runtime.md)。

## 先跑通一个例子

使用 Python 3.12。在仓库根目录运行[最小示例](../examples/quickstart.py)。无需 API 密钥，最后一行应为 `COMPLETED 雪松`。

```bash
uv run --frozen --no-dev python examples/quickstart.py
```

常用类型可直接从 `streampilot` 导入。旧版本的配置和回放边界见[迁移说明](reproduction.md#历史版本边界)。

- `read_tool(fn, authorize=...)` 用获准的参数调用 `await fn(**call.arguments)`。用同步的 `authorize(turn, call)` 检查权限和参数。工具说明和参数声明由应用提供，SDK 不从函数名或注解推断它们。需要完整的 `ToolCall` 或去重策略时，直接用 `ReadTool`。
- `Agent(model, tools, verify=...)` 将模型和工具注册在一起。应用的 `verify(turn, answer)` 决定答案是否满足当前目标。模型只提出完成请求。
- `agent.start(goal)` 返回独立的 `Session`。在 `async with` 中读取事件、修改目标和等待结果。运行 `uv run --frozen --no-dev --extra web streampilot playground` 可在浏览器里操作[中途改口示例](../src/streampilot/demo/scenario.py)。

## 根据部分回执继续推理

默认等本批读取都结算后才再次推理。若工具间有依赖，给 `Agent`、`guarded_agent` 或 `AgentRuntime` 传入 `partial_reads=True`，让模型利用先返回的结果。运行[离线示例](../examples/partial_reads.py)即可复核，无需模型服务。

```bash
uv run --frozen --no-dev python examples/partial_reads.py
```

示例中，A 查文件名，B 跑测试，C 用 A 返回的文件名查行号。示例用事件控制 B 的结束时机。若必须等 B 才能启动 C，这个例子会超时。

```mermaid
sequenceDiagram
    participant M as 模型
    participant R as Runtime
    participant A as A 定位
    participant B as B 测试
    participant C as C 查行号
    M->>R: 提议 A、B
    R->>A: m1.t1
    R->>B: m1.t2
    A-->>R: app.py
    R->>M: A 回执，B 在途
    M->>R: 提议 C(path="app.py")
    R->>C: m2.t1
    C-->>R: 42
    R->>M: A、C 回执，B 在途
    M->>R: Wait()
    B-->>R: passed
    R->>M: 全部回执
    M->>R: 提交答案，等待应用验收
```

- **何时推理。** 同一修订最多有一条活跃模型流。读取可以在生成期间返回。当前流结束、队列里已有的事件处理完后，运行时用最新输入序号启动一次推理。成功、拒绝、失败、超时等回执都可触发。没有新输入就挂起，不轮询。部分推理消耗正常请求预算，至少保留一次请求用于完整快照。工具额度用尽时也会等到读取都结算。
- **能看到什么。** `turn.receipts` 是本轮开始前接纳的回执。`turn.pending` 按提议顺序列出尚未结算的 `PendingRead(call_id, call)`，其中可能有仍在排队、尚未授权的调用。按 ID 匹配回执。只有成功回执能满足[声明的依赖](#按声明检查只读调用)。
- **如何更新上下文。** JSONL 和 Native 保留历史记录。每轮部分推理前，先追加新回执，再追加完整的 `pending` 列表，即使列表与上轮相同。以最后一份列表为准。在途读取全部结算后，下一轮追加一次 `{"pending":[]}`。
- **何时等待。** 两种协议都提示模型逐项检查未完成的目标。能用已有信息发起的必要读取应立即提议。只有剩余的必要读取都已在途或依赖在途结果时，才应等待。例如，若上图的任务还需要用 C 返回的行号读取源码，模型应先提议这次读取，无需等 B。由模型判断哪些读取能推进目标，运行时不推断业务依赖。每项读取仍须应用授权。
- **如何等待。** 本地回调用单帧 `Wait()`，JSONL 用 `{"type":"WAIT"}`，Native 用当轮提供的无参数控制函数 `wait_for_results`（重名时自动加编号）。等待不调用工具、不生成回执。若本轮生成期间已有新回执，下一轮仍会处理。
- **什么时候能交付。** 带在途调用的快照只能推进读取。即便最后一个工具在生成期间返回，本轮提出的答案、问题或写入也会失效。必须用完整、新鲜的快照重新提议。改口仍会撤销旧版在途读。跨轮合并须由应用[显式允许复用](#任务进度与跨轮去重)。

部分推理可能增加模型请求数和 token 消耗。等待期间还可选用[异步预热](#异步预热)。运行 `uv run --frozen pytest -q tests/test_partial*.py tests/test_coalesce_window.py tests/test_adaptive*.py` 可以离线检查调度、协议、交付和回放。

### 按在途时间唤醒

`Agent`、`guarded_agent` 和 `AgentRuntime` 都接受布尔选项 `adaptive_wake`，默认 `False`。只在 `partial_reads=True` 时生效，无需设置 `coalesce_ms`。

```python
agent = Agent(model, tools, verify=verify, partial_reads=True, adaptive_wake=True)
```

1. 到达可以部分推理的时刻，取本会话最近最多 8 个成功读取的耗时中位数，乘 1.5。包括刚接纳的回执。没有样本时直接沿用原来的调度。
2. 计算每个在途读取从实际启动起已经运行了多久。只要其中一个达到门槛，就把已收到的结果和当前在途列表交给模型。排队时间不计入。若全部结算，立即用完整结果推理。
3. 同一次等待中门槛不变。读取提前结束时，只移除它自己的计时。没有新回执，计时器不会单独触发推理。用户输入、取消、超时、请求和工具预算的规则保持不变。

例如，最近三次读取用了 60、100、240 ms，门槛为 150 ms。唯一在途的工具已运行 130 ms，最多再等 20 ms。若它在 8 ms 后结束，就直接交付完整结果。若它早已运行 200 ms，立刻启动部分推理。

耗时按工具启动到运行时接纳成功回执计算。拒绝、失败、超时、取消以及复用已有调用都不提供样本。`amend` 保留历史，`revise` 清空历史。不同会话互不共享。策略只看时间和当前状态。它无法判断新结果是否足够推进任务。尤其是首个工具很慢时，门槛也可能让模型错过短暂的并行机会。

若同时设置[收集窗口](#收集相邻回执)，两个条件同时计时，取较晚的时刻。跟踪记录沿用 `idle.start` 里的 `coalesce` 计时源。只看这一字段无法区分策略，复核时请保留配置。

[纯 SDK 实测](../reports/adaptive-wake-live/README.md)比较等整批、立即推理和按在途时间唤醒，分别报告真实测试、慢工具和短暂并行机会的收益。

### 收集相邻回执

多个读取经常在几毫秒内陆续完成时，可给 `Agent`、`guarded_agent` 或 `AgentRuntime` 设置收集窗口。`coalesce_ms` 接受非负、有限的毫秒数，可用小数。`adaptive_coalesce` 只接受布尔值，默认 `False`。两种窗口都需要 `partial_reads=True` 和正的 `coalesce_ms`。默认 `coalesce_ms=0`，仅开启 `partial_reads` 时一旦可以部分推理就立即启动。`partial_reads=False` 时仍等整批结束。以下例子均保持 `adaptive_wake=False`。

```python
agent = Agent(
    model,
    tools,
    verify=verify,
    partial_reads=True,
    coalesce_ms=20,
    adaptive_coalesce=True,
)
```

**固定窗口**（`adaptive_coalesce=False`）从每次准备发起部分推理时开始计时。此时上一轮模型流已结束，通知队列已排空，已有新回执，且仍有待结算的读取。生成期间到达的结果本来就会一起交付，不占用固定窗口。

**自适应窗口**（`adaptive_coalesce=True`）让首次部分推理立即启动。后续只在以下条件同时满足时短等，每个会话最多一次，改口不重置次数。

- 刚结束的是部分推理。该轮开始时在途的读取都在生成期间成功返回，且该轮没有收到错误回执或合并重复读取。
- 只剩一个未完成的读取，它在该轮生成期间已实际启动。排队中的提议不算。
- 从该读取启动时算起，窗口尚未到期，且会在会话截止前到期。

例如，模型收到 A 后立即开始部分推理。若 B 在这轮生成期间返回，模型又发起了 C，生成结束时 C 已运行 13 ms，上例的 20 ms 窗口就只剩 7 ms。若 B 还能用于发起 D，这段等待也可能推迟 D。选配置时可比较后续工具启动时间、总耗时和只输出 `WAIT` 的次数。

两种窗口都在收齐回执后立即推理。窗口到期时仍有读取在途，就用最新快照推理。后到的回执不重置计时器。事件循环繁忙时，实际调度可能稍晚。等待期间继续派发已排队的读取，取消、修改目标、工具超时和会话截止照常生效。计时由运行时负责，无需额外的模型指令。

## 用聊天模型启动会话

下面的例子接入[本地 Qwen4 的长上下文服务](qwen4.md#外部基准的长上下文服务)。启动器是 `scripts/llama-lab.sh serve-benchmark`。服务可由 SSH 转发至本机回环端口。模拟数据只授权查询一个键，完成校验要求模型原样返回该次读取的值。

```python
import asyncio
from functools import partial
from streampilot import Agent, read_tool
from streampilot.agent import dump_trace, replay_trace
from streampilot.agent.local import chat_text


async def lookup(*, key):
    return {"J-7": "雪松"}[key]


def verify(turn, answer):
    if len(turn.receipts) != 1:
        return False
    receipt = turn.receipts[0]
    return receipt.error is None and answer == receipt.value


agent = Agent(
    partial(chat_text, base_url="http://127.0.0.1:18085/v1", context_tokens=65536),
    {
        "lookup": read_tool(
            lookup,
            authorize=lambda turn, call: call.arguments == {"key": "J-7"},
            description="Look up a name by its string key.",
            parameters={
                "type": "object",
                "properties": {"key": {"type": "string"}},
                "required": ["key"],
                "additionalProperties": False,
            },
        )
    },
    verify=verify,
)


async def main():
    async with agent.start("查 J-7 对应的名字，只输出名字。") as session:
        async for event in session.events():
            print(event.seq, event.kind, event.source)
            if event.kind == "question":
                session.cancel()  # 此例无人回答
        result = await session.result()
        print(result.status, result.reason, result.text)
        assert replay_trace(dump_trace(result))[-1].detail == result.reason


asyncio.run(main())
```

- **接入其他模型。** 提供 `model(messages) -> AsyncIterator[str]`，每个片段是解码后的文本。上面的 `chat_text` 处理 SSE，校验模型标识、用量、停止原因和流结束标记。只有完整读完并正常关闭响应后，才会更新传入的 `counts`。默认上下文上限为 8192，示例按实际部署改为 65536。该参数只检查返回用量，不会改变服务器配置。尚未接入原生 `delta.tool_calls`。
- **每轮输入。** 系统消息包含协议、按注册顺序排列的工具声明和可选的受信任 `instructions`。用户消息使用 Append，每行一条 JSON 记录，首行给出 `goal`。只有 `tool.started` 代表工具已开始执行。主写入确认后加入 `write` 并移除可调用的写入声明。上轮草稿不会追加到上下文。
- **应用的责任。** 名称、描述和 `parameters` 提供给模型。运行时检查帧结构和 JSON 边界。应用在 `authorize(turn, call)` 内验证参数、访问权限和前置证据，在 `verify(turn, text)` 内检查当前目标是否满足。工具回执里的 `error` 或 `*_status` 字段留在 `receipt.value` 内，框架不推断其含义。应用要自行处理这些字段。
- **会话隔离。** 在运行中的 asyncio 循环调用 `start`。返回后即可发出控制请求，多个会话各有独立版本、队列、并发限制和预算。同一个 `Agent` 默认共享模型和工具回调。取消一个等待 `session.result()` 的协程不会取消会话。退出 `async with` 会取消尚未结束的会话并等它清理完毕。
- **独立模型状态。** 需要按会话保存状态的模型可继承 `streampilot.agent.SessionModel`，实现同步方法 `for_session()`，返回配置相同、状态独立的新实例。每次 `agent.start(...)` 或单独调用 `agent.adapter()` 时，`Agent` 都会在绑定协议前调用一次该方法。同一会话的多轮推理沿用该实例。[`VllmChat`](../src/streampilot/agent/vllm.py) 通过这个接口为每个会话生成独立的缓存标识，正式推理与预热共用该标识。

## 追加输入

同一目标下，适配器只序列化新增的公开记录，旧行保持不变。每次请求仍发送完整的累计文本。以先查 A、再改查 B 为例，改口后模型看到三行。

```jsonl
{"goal": "查询 A"}
{"receipt": {"call": {"arguments": {"key": "A"}, "name": "lookup"}, "call_id": "m1.t1", "error": null, "value": 42}}
{"amendment": "改查 B"}
```

脚本模型按 `content.split("\n")` 逐行解析。新问答追加 `clarification`，进度变化追加 `progress`，值为 `null` 时清除进度。只有位于末行的 `finish_feedback` 要求本轮补做。用 `revise` 开始新目标会清空整个历史，即使新目标与旧目标同名。单条用户输入、单次工具参数和单个工具返回值各自的 JSON 编码上限为 64 KiB。追加后的整段用户消息上限为 4 MiB，超限会终止推理，不自动截掉历史。模型自身的上下文窗口仍然适用。

## 异步预热

以下工厂函数接收应用已有的只读工具和验收函数。服务须开启自动前缀缓存（APC），并支持 `/tokenize`、`/v1/completions` 和流式聊天。[GB10 启动脚本](../scripts/serve-dflash-gb10.sh)需要显式指定 `serve --apc`。示例中的 2176 是该部署使用的缓存块大小，其他引擎请按实际配置设置。

```python
from streampilot import Agent, VllmChat
from streampilot.optimizations.prefill import AsyncPrefill


def make_prefill_agent(tools, verify):
    model = VllmChat("http://127.0.0.1:18086/v1", model="Qwen/Qwen4-35B-A3B")
    protocol = AsyncPrefill(block_tokens=2176)
    return Agent(model, tools, verify=verify, protocol=protocol), protocol.stats
```

- 省略 `protocol` 即可关闭预热。两种配置都使用相同的 JSONL 正式请求。Native 也使用 Append，当前预热只接入 `VllmChat` 的 JSONL 协议。绑定写入的会话跳过预热。普通模型即使有同名的 `on_read_wait` 属性，也不会触发预热。
- 模型结束本轮输出、已有新回执且仍在等待其他读取时，最多尝试一次。仅成功回执可参与。预热输入及用于对比的探测输入沿用正式请求的 4 MiB 上限，超限时跳过预热。模块用服务端分词器对比两段输入，只提交新增可复用的完整块所在的前缀。请求与正式聊天使用同一会话缓存标识。预热采样的一个 token 直接丢弃，不形成提议或轨迹事件。
- 正式推理无需等待预热。批次结束、改口、替换、取消或会话超时会取消后台工作。已排队但尚未启动的旧版预热不会再发出请求。预热自身的上限是 30 秒。服务异常只影响统计。
- 同一 `AsyncPrefill` 实例的 `stats` 汇总所有绑定的 `completed`、`skipped`、`cancelled`、`failed` 和 `prompt_tokens`。最后一项累计预热完成的前缀长度。实际命中量请查看服务端缓存指标。
- 大回执先到、另一读取较慢时更有机会节省时间。预热会产生额外请求和计算。建议在同一部署上对比只开 APC 和同时开启预热两组的端到端耗时、首 token 延迟、吞吐量和命中量。

## 按声明检查只读调用

应用已知必须做哪些读取时，可使用 [`guarded_agent`](../src/streampilot/reads/__init__.py)。它返回一个普通的 `Agent`，沿用原有会话、调度、授权和预算。原有 `Agent` 接口保持不变。

下面假定应用已经注册了两个 `ReadTool`。第一个工具按接口约定返回 JSON 数组文本，第二个工具的 `items` 字段应接收完整数组。

```python
from streampilot.reads import Step, guarded_agent, json_result


def make_agent(model, fetch, count, verify, job_id):
    scope = {"job_id": job_id}
    return guarded_agent(
        model,
        {"fetch": json_result(fetch, expected="array"), "count": count},
        steps={
            "load": Step("fetch", scope),
            "total": Step("count", scope, after="load", into=("items",)),
        },
        verify=verify,
    )
```

- **完成条件**。每个 `Step` 都要有本次修订中的成功回执。匹配工具名和指定的顶层参数，其余字段由工具声明和授权函数检查。同一工具的多个步骤须用不同字段值区分。声明过步骤的工具只允许匹配这些步骤的调用。默认情况下，漏步就提交答案会得到 `FINISH_REJECTED`。所有步骤完成后，应用的 `verify` 仍须通过。
- **依赖和传值**。`after` 指向先声明的步骤。只有本轮推理开始时已经看到成功回执才能执行后续步骤。同轮猜测和旧版本证据不满足依赖。`into` 指明原样传值的字段路径。直接传值要求来源唯一。多个来源可用[回执编号](#引用完整回执值)指定。字段匹配和原样传值区分布尔、整数、浮点、空白、数组顺序和对象键序。需要转换时省略 `into`，由应用检查转换结果。
- **类型**。工具本身返回数组时直接注册 `fetch`。`json_result` 只用于明确约定为 JSON 文本的工具，只解码一层。非法 JSON、重复键、非有限数或类型不符都会产生 `FAILED`。普通字符串即使看起来像数组也保持原样。
- **参数纠错**。只读工具的 `parameters` 可声明 `type`、`properties`、`required`、布尔型 `additionalProperties`、`items` 和 `enum`。支持类型列表，保留描述、标题、示例和默认值作为元数据。其他关键词在注册时拒绝。未声明必填的字段保持可选。结构错误不会进入授权或执行，下一轮模型输入中的拒绝回执附有 `argument_error`，例如 `{"code":"required","path":["params","items"]}`。若此时用户改口，历史回执仍保留错误详情。模型可按新目标在剩余预算内重提调用。权限拒绝不会暴露授权原因，写入也不会自动重试。

步骤及字段由应用显式提供。框架不解析用户措辞、工具名或回执中的业务状态。改口不会自动改变步骤定义，若流程改变，应用应使用新的声明。参见[读取约束测试](../tests/test_read_contracts.py)。

### 让模型补做缺失步骤

给上例的 `guarded_agent(...)` 加上 `retry_missing=True`。若只有 `load` 完成，模型此时提交答案，运行时会丢弃草稿，在下一次推理的 `finish_feedback.missing` 中给出 `["total"]`。步骤名会公开给模型，请用能让模型辨认的名称。只有本次修订中成功的读取能满足 `Step`。若同时启用去重，声明为必做步骤的工具只在同一修订内去重。旧回执仍可供模型查看，但不会阻止必做步骤重新执行。

验收条件随任务变化时，应用也可以用普通 `Agent` 的 `verify` 返回 `Incomplete`。下面的应用要求两个指定查询都有本次修订的成功回执，再校验答案。

```python
from streampilot.agent import Incomplete


def verify(turn, text):
    seen = {r.call.name for r in turn.receipts if r.error is None}
    missing = tuple(name for name in ("fetch", "count") if name not in seen)
    if missing:
        return Incomplete(missing)
    return check_answer(turn, text)  # 由应用实现，只有 True 允许交付
```

- `Incomplete` 接受非空元组，标签须非空、唯一，整个标签数组的 JSON 编码最多 4096 字节。只传可公开的缺项，避免带入敏感内容。框架不会从问题或工具返回值推断缺项。
- 每个修订版本中，同一组缺项默认只反馈一次。分页等任务可以在创建 Agent 时传入 `limits=Limits(max_retries_per_missing_set=2)`，允许同一组缺项补做两次。设为 `0` 可关闭补做。标签换序不重置计数，超过次数会以 `FINISH_REJECTED` 结束。改口或替换目标会重置计数。所有补做仍受总请求、工具和时间预算限制。
- 只有下一次推理的 `Turn.incomplete` 携带本次反馈。JSONL 和 Native 会保留已发送的 `finish_feedback` 行，只有末行反馈要求补做。`amend` 保留历史，`revise` 清空历史。事件 `finish.incomplete` 仅记录来源，不保存标签或草稿。补做的调用仍须逐次授权。应用返回 `False`、抛出异常或返回其他无效值都会拒绝完成。
- [AsyncTool 补做实验](../reports/asynctool-completion/README.md)展示了最低调用数量检查的局限。已知具体步骤时，优先声明工具、匹配参数和依赖。

### 引用完整回执值

在上面的 `guarded_agent(...)` 调用中加入 `references=True`，模型就可以引用已看到的成功回执。假设当前任务为 `J7`，`fetch` 的回执编号为 `m1.t1`，值为 `["007","19"]`。模型可提交下面这条调用。

```json
{"type":"TOOL_CALL","name":"count","arguments":{"job_id":"J7","items":{"$ref":"m1.t1"}}}
```

运行时只在匹配步骤的 `into` 路径展开一次，取出 `after` 指定的回执值。去重、类型检查、授权、执行及后续模型输入看到的都是 `items: ["007","19"]`。模型也可以直接提交完整数组。JSONL 与 Native 共用这套规则。

- 默认关闭。开启后，只有指定字段的单键对象 `{"$ref":"调用编号"}` 会作为引用解析。若唯一的来源值本身形如 `{"$ref":"#/definitions/User"}`，可直接引用它的回执编号，也可传 `{"$literal":{"$ref":"#/definitions/User"}}`。其他字段、带额外键的对象和回执内容保持原样。
- 引用限当前修订、本轮推理开始时已可见的成功前置读取。存在多个匹配的成功回执时，必须用 `$ref` 指定一条。来源不明确、编号无效、旧回执、同轮猜测或错误来源会终止该次推理，返回 `INFERENCE_FAILED`。引用不能改变步骤的匹配字段。
- 提供完整的 `parameters.properties` 路径时，模型看到的字段声明会增加 `anyOf` 选项。工具原始声明保持不变。引用不支持取子字段、排序或格式转换。需要处理数据时，省略 `into`，由应用检查结果。

## 切换模型协议

`Agent(model, tools, verify=verify)` 默认使用 `JsonlProtocol()`。更换协议时，同时换入与之匹配的模型回调。JSONL 和 Native 共用[追加记录的实现](../src/streampilot/agent/context.py)。运行时接收 `ToolCall`、`Text`、`Finish`，在部分回执的轮次还可接收 `Wait`。

| 协议 | 模型回调 | 可以提前派发读取的时刻 |
| --- | --- | --- |
| [JsonlProtocol](../src/streampilot/agent/jsonl.py) | `model(messages)` 逐段返回字符串 | 读到换行符即可派发。无换行的末行要等流正常关闭 |
| [NativeProtocol](../src/streampilot/agent/native.py) | `model(request)` 逐条返回 Responses 事件字典 | 收到参数完整的 `response.output_item.done`。只出现在最终数组中的调用等流正常关闭 |
| [ProposalProtocol](../src/streampilot/sdk.py) | 可信的本地 `model(turn)` 直接返回结构化提议流 | 收到完整的 `ToolCall` |

`ProposalProtocol()` 把完整的 `Turn` 副本交给本地回调，其中可能包含写入日志标识。请勿将它直接发给模型服务。此协议不构造提示词，显式传入非空 `instructions` 会报错。使用 `guarded_agent` 时，步骤校验、回执引用和授权仍然生效。

下面的工厂函数可复用上例的工具表和 `verify`。`response_events` 只连接本机回环地址的 `/v1/responses`。远端服务可通过已有的 SSH 隧道接入。请按实际部署指定模型名和上下文上限。

```python
from functools import partial
from streampilot import Agent, NativeProtocol
from streampilot.agent.local import response_events


def native_agent(tools, verify, model_name):
    model = partial(
        response_events,
        base_url="http://127.0.0.1:18086/v1",
        model=model_name,
        context_tokens=65536,
    )
    return Agent(model, tools, protocol=NativeProtocol(), verify=verify)
```

- 每轮使用 `instructions`、`input`、`tools` 和 `parallel_tool_calls`。工具按原名声明，名称和参数模式需符合所用服务的要求。模型只看到当前已接纳的状态。服务端的 `call_id` 用于本轮核对，跨轮回执使用 Runtime 分配的 `m1.t1` 等编号。
- 原生协议保留 `ask_user({"text": "…"})` 用于澄清，沿用 `session.reply`。有同名工具时改用 `NativeProtocol(question_tool="clarify")`，或传 `question_tool=None` 禁用澄清。
- 默认用独立的终答消息表示完成。若要显式区分回答和完成意图，可选用 `NativeProtocol(finish_tool="finish")`。模型须单独调用 `finish({"text": "回答内容"})`，正文必须是非空字符串。此模式下纯文字不能结束任务，控制函数不能与读取、写入或澄清重名。应用无需注册同名工具。
- 控制函数不执行外部操作。只有完成项与最终输出一致且流正常结束，适配器才发出 `Text` 和 `Finish`。Runtime 仍检查版本、在途工作、写入确认和 `verify(turn, text)`。正文格式由应用校验，完成意图本身不能证明任务正确。
- [事件解码](../src/streampilot/agent/responses.py)忽略参数片段，核对完成项和 `response.completed.response.output`。参数完成事件如带有函数名或调用 ID，必须与同一输出项一致。完整的空列表且此前没有输出项时，本轮没有提议。仍有在途读取时由 Runtime 等待回执，没有唤醒源时按 `NO_PROGRESS` 结束。断流、调用被改写或身份冲突会使本轮失败。
- 一轮已注册的只读调用或一次显式完成调用前可有一条说明消息（未指定 `phase` 或标记为 `commentary`）。说明不进入回答或下一轮输入，也不触发 `Finish`。每个读取照常授权。单独的 `commentary` 不能结束任务。标记为 `final_answer` 的消息、澄清、写入和调用后的文字仍不能与其他提议混排。
- 已启动的只读操作可能在流失败前执行。写入须等整条流正常结束、授权通过并经协调器交付。最终文本仍需通过 `verify`。`response_events` 还会核对模型名和用量。该接口处理 Responses 事件，Chat Completions 的 `delta.tool_calls` 暂不支持。
- 两种协议都保留工具参数和回执的原始键序。授权函数、执行器和后续模型输入看到的顺序一致。同轮和跨轮的重复调用判断只忽略最外层参数名的顺序，保留嵌套对象键序。
- 在支持相应扩展的本地 vLLM 上做配对实验时，可给 `response_events` 传入 `match_chat_sampling=True`。它沿用 `chat_text` 的温度、种子、输出上限和关闭思考的模板参数。默认关闭。两种接口的消息模板仍有差异，参见[协议对照](../reports/protocol-e1/ordered/README.md)。

自定义协议实现 [ModelProtocol.bind](../src/streampilot/agent/protocol.py)，每个会话绑定一次。绑定时收到模型、独立的工具声明副本、应用指令和可选写入声明，返回 `ModelAdapter`，即 `Turn -> AsyncIterator[Proposal]`。适配器属于受信任的应用代码，可为每次绑定单独创建一个 `AppendContext()`，按推理顺序调用 `context.append(turn)` 生成公开输入，避免暴露写入日志标识。`agent.adapter()` 也可单独用于基线和离线复核。

用虚拟时钟核对 JSONL 和 Native 两种协议的调度行为，见[离线复核](reproduction.md#只用项目依赖复核)。

## 直接接入结构化提议

下面的例子先定位，再用返回的城市查气温。第一次调用时无需知道城市。将 `model` 换成实际推理适配器即可保留相同的工具和校验边界。

```python
import asyncio
from streampilot import Agent, Finish, ProposalProtocol, ReadTool, Text, ToolCall


async def model(turn):
    if not turn.receipts:
        yield ToolCall("locate")
    elif len(turn.receipts) == 1:
        yield ToolCall("temperature", {"city": turn.receipts[0].value})
    else:
        city, temp = (r.value for r in turn.receipts)
        yield Text(f"{city} {temp} °C")
        yield Finish()


async def locate(call):
    return "大阪"


async def temperature(call):
    return {"大阪": 18}[call.arguments["city"]]


def known_city(turn, call):
    return any(
        r.call.name == "locate" and not r.error and call.arguments == {"city": r.value}
        for r in turn.receipts
    )


def verify(turn, answer):
    facts = [(r.call.name, r.value) for r in turn.receipts if not r.error]
    return facts == [("locate", "大阪"), ("temperature", 18)] and answer == "大阪 18 °C"


tools = {
    "locate": ReadTool(locate, lambda turn, call: not call.arguments),
    "temperature": ReadTool(temperature, known_city),
}
agent = Agent(model, tools, protocol=ProposalProtocol(), verify=verify)


async def main():
    async with agent.start("我这里多少度？") as session:
        result = await session.result()
        print(result.status, result.text)


asyncio.run(main())
```

这里的模拟事实已知。实际应用的 `verify` 应检查当前回执和用户要求。一个完整的模型答复不能证明外部操作实际生效。

## 一轮推理能做什么

```mermaid
flowchart LR
    C[用户输入、修订、取消] --> Q[事件队列]
    Q --> R[调度器]
    R -->|有新输入且模型空闲| M[异步推理]
    M -->|完整提议或流结束| Q
    R -->|授权、版本与槽位通过| T[异步读取]
    T -->|成功、失败或超时| Q
    R -->|正常流结束且完成校验通过| F[交付结果]
    R -->|有唤醒源| I[挂起]
    I -->|新事件| Q
    R -->|无进展且无唤醒源| B[明确阻塞]
```

模型可以直接生成 Python 对象，也可以把异步文本流交给 `decode(chunks)`。文本协议使用逐行 JSON。

```jsonl
{"type":"TOOL_CALL","name":"locate","arguments":{}}
```

收到结果后，下一轮可以发出新的读取。以下两行表示最终答复。

```jsonl
{"type":"TEXT","text":"大阪 18 °C"}
{"type":"FINISH"}
```

- **换行封帧。** 最后一行也可由正常 EOS 封帧。拒绝重复字段、无效值、未知类型和超长行。中断的未封帧内容不会交付。已交付的读取保留轨迹。
- **每个调用单独授权。** 每个完整调用获得运行内唯一的 `call_id`。名称须已注册。同步授权函数拿到本轮输入副本和调用参数，只有显式返回 `True` 才能进入工具。未授权、失败、超时分别产生 `DENIED`、`FAILED`、`TIMEOUT`。
- **同轮重复默认阻塞。** 同名且参数相同的提议只有在工具设置 `allow_repeated=True` 后才可同轮重复，每次分别授权并分配 ID。跨轮是否需要刷新由应用说明和工具描述指定。例如轮询时可说明何时再次查询以及何时停止。默认允许跨轮重读，应用可用 `authorize` 拒绝或用 `deduplicate` 去重。
- **每轮使用独立的 `Turn`。** `Turn` 固定本轮的版本、推理编号、输入序号、用户消息、澄清问答和回执。模型生成时仍可派发并行读取。默认等本批结算，启用[部分回执](#根据部分回执继续推理)后可提前开始下一轮。
- **完成前先校验。** 文本先缓冲。`FINISH` 必须是最后一帧。正常 EOS 后，若版本已变、存在未完成的调用或本轮未看到最新回执，旧答案不能发布。只有 `verify(turn, text)` 显式通过才会返回 `COMPLETED`。无新输入、无工作、无有效完成或明确问题时返回 `BLOCKED / NO_PROGRESS`。
- **调度器自动挂起。** 模型运行时调度器挂起记作 `park.start/end`。模型空闲、仍有工具或明确问题时记作 `idle.start/end`。起点记录唤醒源，终点记录原因。两者都用单调时钟。新回执可以结束等待并触发推理。显式启用[异步预热](#异步预热)后，等待读取时可能发送预热请求。

## 在运行中改口

在同一 asyncio 循环使用控制方法。下面演示从应用传入改口消息和澄清回答。模型和工具需要支持对应的城市及日期。

```python
async with agent.start("查大阪天气，只给摄氏温度。") as session:
    async for event in session.events():
        if event.kind == "question":
            session.reply(event.seq, "明天")
        if event.kind == "tool.started" and event.revision == 1:
            session.amend("地点换成京都，查明天。")
    result = await session.result()
```

在实际应用中可由 UI 独立调用控制方法。框架不会根据消息内容自行区分回答、修订、撤销或普通文本。

| 操作 | 行为 |
|---|---|
| `revise(message)` | 用完整的新目标开始，清除旧指令、回执和问答 |
| `amend(message)` | 保留原目标、历次补充、已回答的问题和已收到的回执。模型根据新指令判断哪些信息仍适用 |
| `reply(question_seq, message)` | 回答当前问题。每个问题只能回答一次，过期序号拒收。问答及同版回执追加到下轮输入 |
| `cancel()` | 停止业务交付并返回 `CANCELLED`。外部直接取消运行协程时，清理子任务后重新抛出 `CancelledError` |
| `session.events()` | 从首条事件读到终态，可以中途接入。底层接口为 `runtime.listen()` |

**历史和本轮分开。** `amend` 把已收到的回执放入 `turn.previous_receipts`。JSONL 和 Native 都允许模型参考历史，或为获取最新数据重新读取同一参数。每次新读取都要授权。只有本版回执进入 `turn.receipts` 和 `result.receipts`，参与步骤检查、去重和参数引用。应用的 `verify` 可以自行判断是否采信历史。切换用户、权限范围或独立任务时，请使用 `revise` 或新会话。

**模型输入。** JSONL 和 Native 都在原位置保留回执。最后一条 `amendment` 之前的回执只作历史参考。快速连续的补充可以合并为一次推理。`turn.messages` 按收到的顺序保留目标、补充和回答。澄清记录中的 `after_amendments` 表示回答前已收到的补充条数，省略时为零。

**后台取消。** 两种修订都会立即递增版本、关闭未回答的问题，并取消旧推理和未完成的读取。运行时记录 `inference.discarded` 后即可启动新推理。旧流的迟到帧和异常不能提交调用或答案。工具要等实际退出后才释放并发名额。模型适配器应允许旧流清理和新流启动短暂重叠。会话退出时仍会等待后台任务清理完毕。写入对账沿用原有规则。

模型通过单独的 `Text("要查哪一天？", question=True)` 提出澄清。流正常结束、没有未决读取且输入仍有效时才产生 `question` 事件。澄清文本不经最终答案的 `verify`，UI 应按不可信纯文本展示。不能在前面拼接答案草稿。

## 任务进度与跨轮去重

两个选项相互独立，默认都关闭。应用提供任务 ID 和依赖版本。框架不从用户措辞、工具名或回执内容推断任务。下面的函数接收应用提供的记录表、模型和答案校验器。

```python
from streampilot.agent import AgentRuntime, ReadTool, TaskProgress


def build_runtime(model, records, verify):
    def task_id(call):
        key = call.arguments.get("key")
        return key if isinstance(key, str) else None

    def identity(turn, call):
        key = task_id(call)
        return key, str(records[key]["version"])

    async def lookup(call):
        return records[task_id(call)]

    tool = ReadTool(
        lookup, lambda t, call: task_id(call) in records, deduplicate=identity,
    )
    return AgentRuntime(
        model, {"lookup": tool}, verify=verify,
        progress=lambda turn: TaskProgress(tuple(records), task_id),
    )

```

- `progress(turn)` 可按修订号返回不同清单，返回 `None` 时不展示。若 A 被撤销、B 有可用回执、C 尚未调用，可返回 `TaskProgress(("B", "C"), task_id, cancelled=("A",))`。
- JSONL 和 Native 共享 `progress.revision` 与 `progress.tasks`。任务尚无成功回执时为 `not_started`，有在途调用时为 `in_progress`。已有成功回执时优先显示 `has_receipts`。错误仍在回执列表中。仅应用指定的 `verified` 和 `cancelled` 会覆盖这些状态。进度只展示给模型，最终交付仍须通过 `verify`。
- `deduplicate(turn, call)` 在授权后返回两个非空字符串，依次为任务 ID 和依赖版本。返回 `None` 允许本次执行。使用依赖版本稳定的只读工具。若权限、数据或输入环境有变，应用须更新版本或关闭去重。`allow_repeated=True` 同时关闭同轮重复拦截和跨轮去重。
- 匹配键由任务 ID、依赖版本、工具名和参数组成。比较时只忽略最外层参数名的顺序，保留嵌套对象、数组顺序和参数类型。实际调用仍使用原参数顺序。依赖顶层参数遍历顺序的工具请保持关闭。修订后去重记录清空。失败、被撤销的回执和写入都不能作为成功结果复用。
- 已见成功回执匹配时产生 `tool.duplicate` 和错误码 `DUPLICATE`，原始回执仍可见。重复提议消耗工具预算，不启动工具，不增加成功次数。同一模型流内的重复提议仍按原规则处理。
- 部分推理中，若再次提议了本轮开始时尚未结算的读取，运行时会先独立授权，再比较实际派发时记录的匹配键。相同则记录 `tool.coalesced`，消耗一次提议额度，只保留原调用的真实回执。即使原调用在本轮生成期间失败或超时，模型也会看到原错误，可据此重新决定是否重试。没有显式去重契约或版本不一致时，仍会独立执行获准的读。

## 单次授权写入

应用先在[协调器](runtime.md)登记一次确定的操作，绑定服务、目标、载荷、原值和前置版本。将这次操作传给 `agent.start(..., write=action)` 或 `AgentRuntime(..., write=action)`。每次绑定独占一份新许可，只对原始目标有效。下面的例子只操作临时 SQLite 数据库。

### 通用 JSON 条件更新

用 `store.snapshot(key)` 取得待批准的快照。应用核准后，将这份快照、新值和可信控制事件 ID 交给 [`authorize_replace`](../src/streampilot/execution/conditional.py)。示例使用结构化模型桩。模型只提出空参数调用，无法指定数据库、键、新值或版本。

```python
import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory
from streampilot.agent import AgentRuntime, Finish, Text, ToolCall, WriteTool
from streampilot.core import Coordinator
from streampilot.execution.conditional import authorize_replace
from streampilot.execution.operations import LocalService


async def model(turn):
    if turn.write is None:
        yield ToolCall("commit")
    else:
        yield Text("OK")
        yield Finish()


with (
    TemporaryDirectory() as directory,
    Coordinator(Path(directory) / "journal") as c,
    LocalService(Path(directory) / "store.db") as store,
):
    store.seed("k.λ", {"revision": 17})
    before = store.snapshot("k.λ")
    value = {"error": True, "sent_status": False, "note": ["WAIT", 0, None]}
    run_id = authorize_replace(c, before, value, "approved-1")
    action = WriteTool(
        "commit",
        c,
        run_id,
        service=store,
        handoff=store.send,
        authorize=lambda turn, call: turn.revision == 1,
        description="Apply the approved local update once.",
    )
    runtime = AgentRuntime(model, {}, write=action, verify=lambda t, text: text == "OK")
    result = asyncio.run(runtime.run("执行已批准的更新，成功后回复 OK。"))
    print(result.status, result.write.state, result.write.secondary_failures)
    assert store.read("k.λ")["value"] == value
    assert len(store.commits()) == 1
```

预期输出 `COMPLETED APPLIED ()`。`error`、`sent_status` 和字符串 `WAIT` 都是普通数据。契约由应用登记，运行时通过提交记录和资源快照判断操作效果。即使另一个写入者只更新了版本、原值未变，旧授权也不能覆盖该修改。

### 交付与对账

同一控制事件重放时沿用首次登记的操作。复用事件 ID 却改变已批准的请求会得到 `OPERATION_CONFLICT`。条件更新的操作有效期为 180 秒。会话预算和操作有效期分别检查。

| 时点 | 运行时行为 |
|---|---|
| 模型申请写入 | 仅接受独占一轮、参数为 `{}` 的 `TOOL_CALL`。等整轮正常结束，检查最新输入、无待处理读取、应用授权和许可有效性 |
| 交付 | 直连本地服务会先核对服务身份和契约。协调器将 `POSSIBLE` 持久化后才调用 `handoff`。回执丢失时不自动重发 |
| 对账 | 在线程中查操作账本和当前资源快照，回到协调器核对来源、尝试、版本和内容。只有仍有效的 `APPLIED` 能进入答复阶段 |
| 交付前修订 | 撤销旧许可，修订后只读。新写入需要重新授权并启动新会话 |
| 交付后修订 | 停止旧运行，在剩余时限内对账。正常收尾时返回 `WRITE_SUPERSEDED`。已生效的撤回操作在 `result.write.residual` 留痕 |
| 取消或到期 | 停止等待。查账前可能仍为 `POSSIBLE`，查账中断可能为 `UNKNOWN`。取消不能撤销服务已完成的操作 |

查看 `result.write` 可获得状态及对应的 `operation_id`、`attempt_id`。未交付时它可能为空。遇到 `UNKNOWN`、`ABSENT`、`CONFLICT` 或 `RECHECK`，运行时不会报告完成。如有新的服务回执，可以在原协调器、原操作及有效预算下调用 `await c.reconcile_async(run_id, result.write.operation_id, store, signal_id=receipt_id)`。使用本次回执的真实唯一标识。保留协调器和服务账本才能跨会话继续对账。

普通对账返回 `CHECK_LIMIT` 或 `DEADLINE` 后，受信应用可携带原尝试编号和新的核查信号，执行[只读恢复核查](runtime.md#对账次数耗尽或授权过期)。核查只确认已有交付的结果，原许可保持冻结。

本地服务将 `service_id` 持久化在数据库内。直连错库在交付前返回 `SERVICE_MISMATCH`。自定义交付函数抛异常时可能已提交，仍须对账。若包装读回适配器，`lookup` 返回原始服务回执，`read` 应转发 `store.snapshot(target)`，保留来源。单独的 `store.read(target)` 只返回业务值、键与版本。对账材料缺少或混用来源时，新操作保持未确认。仅旧操作及两份证据均未记录来源时，仍可按旧协议核验其他凭据，无法独立核实服务来源。复制整个数据库也会复制服务身份。

## 导出与回放

```python
from streampilot.agent import dump_trace, replay_trace

for event in replay_trace(dump_trace(result)):
    print(event.at_ns / 1e6, event.revision, event.kind, event.source, event.detail)
```

`dump_trace` 根据实际事件选择格式。普通轨迹为 `streampilot.events.v1`，发生部分推理时为 `streampilot.events.v2`。只要启用过收集窗口或在途时间计时器就使用 `streampilot.events.v3`，包括收齐后没有发起部分推理的情况。此时 `idle.start` 的唤醒源列表含 `coalesce`，计时器到期时 `idle.end` 的原因为 `coalesce`。若计时器不早于会话截止，固定窗口和 `adaptive_wake` 只使用原有的会话截止计时器，`adaptive_coalesce` 跳过这次收集。在没有已启动读取时，排队中的读取启动可唤醒调度循环，`idle.end` 的原因为 `tool.started`。模型仍需等到有新回执且满足调度条件才能推理。

每次部分推理前有一条 `reads.pending`，记录本轮推理 ID 和有序的在途调用 ID。`tool.coalesced` 记录新提议 ID 和原调用 ID。时间从第一条事件算起。保留版本、序号、调用 ID、挂起区间、唤醒原因、对账状态和终态。省略用户内容、工具名称、参数、返回值和模型文本。`replay_trace` 校验基本时序、问答配对、调用生命周期、写入顺序和完成所需的当前推理。它只读事件，不执行工具或恢复会话。轨迹本身不能证明内容真实或外部效果生效。旧版含证据复用或部分唤醒的 v1 轨迹须用[冻结版本](reproduction.md#历史版本边界)复核。

用 `render_agent` 生成[离线对比页](../reports/m3/replay.html)。传入按组名和标签组织的导出数据。页面保留这些标签，请使用可分享的名称。以下片段接在已有 `result` 的示例后。

```python
from streampilot.agent import dump_trace
from streampilot.replay_view import render_agent

html = render_agent({"改口": {"本次运行": dump_trace(result)}})
with open("agent-timeline.html", "x", encoding="utf-8") as page:
    page.write(html)
```

需要核对模型实际输入和返回内容时，用[合成评测归档](../reports/m2-agent/README.md)中的逐轮记录。其内容比事件导出更详细，包含模型输出。

## 运行时内部结构

每个会话只有一个 [`AgentRuntime`](../src/streampilot/agent/runtime.py) 消费通知队列。它决定哪些提议仍有效、何时开始下一轮推理，以及能否发布答案。[`Session`](../src/streampilot/agent/session.py) 把初始化和任务启动一起交给运行时。`Agent.start()` 返回时就可以修订或取消，无需先让出事件循环。

```mermaid
flowchart LR
    S[Session] -->|输入与控制| R[AgentRuntime]
    R <-->|回执与快照| H[History]
    R -->|派发与取消| W[Workers]
    W -->|提议、超时、退出| Q[通知队列]
    Q --> R
    R -->|授权后交付| B[Binding]
    B -->|对账结束| Q
    R --> E[EventLog]
    B --> E
    E -->|推进状态| L[Lifecycle]
    E -->|通知订阅者| S
```

| 要改的行为 | 代码入口与约束 |
|---|---|
| 排队与并发 | 运行时用 `capacity` 限制未分发的提议。[`Workers`](../src/streampilot/agent/_workers.py) 用 `concurrency` 限制实际执行的读取。收到 `WorkerTimeout` 可以记录超时，只有收到 `WorkerExit` 才能复用读取名额。修订后可立即开始新推理。 |
| 下一轮模型看见的内容 | [`History`](../src/streampilot/agent/_history.py) 保存消息和回执，为每轮推理创建快照。模型、授权和校验各自读取独立视图。 |
| 写入资格 | JSONL、Responses 和运行时使用同一套[写入规则](../src/streampilot/agent/_write_policy.py)。运行时根据当前版本和交付记录独立检查每次提议。是否展示工具不构成授权。 |
| 写入和对账 | [`Binding`](../src/streampilot/agent/writes.py) 管理单次许可。修订会撤销许可并保留已启动的对账。取消会停止等待。对账结果始终归属发起写入的版本。 |
| 新增事件 | [`EventLog`](../src/streampilot/agent/_lifecycle.py) 先推进 `Lifecycle`，再追加事件、唤醒订阅者。[回放](../src/streampilot/agent/trace.py) 复用状态转换规则，独立校验事件顺序和写入版本。 |
| 本地模型请求 | Chat、Responses 和 vLLM 预热共用 [HTTP 传输层](../src/streampilot/providers/transport.py)。[流式解码](../src/streampilot/providers/streaming.py) 单独处理 SSE 边界和计量。离线提议和回放无需加载 HTTP 客户端。 |
| 预热输入 | [JSONL 绑定](../src/streampilot/agent/jsonl.py) 从正式历史渲染独立预览，不推进历史。[`VllmChat`](../src/streampilot/agent/vllm.py) 为聊天和预热提供同一会话的缓存参数。 |

### 依赖方向

[协调器](../src/streampilot/core/coordinator.py) 使用 `execution` 的操作契约。条件替换通过 [`WriteRegistrar`](../src/streampilot/execution/conditional.py) 登记授权，只要求调用方提供 `register_write`。`execution` 可以单独导入，无需加载协调器。

修改包间依赖后，运行 `uv run --frozen pytest -q tests/test_module_dependencies.py`。[依赖测试](../tests/test_module_dependencies.py) 检查 SDK 的静态导入和包间依赖方向。

## 实现边界

- 单进程、单 asyncio 事件循环。纯框架只用标准库。模型和工具要支持协作式取消，耗时工作需异步执行。同步阻塞代码会拖延控制和时限检查。
- 默认最多 4 个并发读取、8 个未分发提议、12 次推理、40 次调用提议。单次推理 30 秒，每次读取 15 秒，整个运行 60 秒。通过 `concurrency`、`capacity` 和 `Limits` 调整并发、队列和单次预算。总时限由 `agent.start(..., timeout=...)` 或 `runtime.run(..., timeout=...)` 指定。超时参数须为正的有限整数或浮点数。修订共享同一份预算。
- 推理时限包含输入快照的准备时间。模型按时结束后，已派发的读取仍按各自的时限和会话总时限执行。读取超时只产生一条超时回执，工具退出后才释放并发名额。
- 只注册受信任的回调。`ReadTool` 限于读取和本地计算。框架不会沙箱化 Python 函数。`authorize`、`verify`、`progress`、`task_id`、`deduplicate` 和交付临界区内的 `handoff` 须同步且短暂。将 `async def` 函数传入这些位置时，SDK 在注册对应回调或启动会话时抛出 `TypeError`。普通同步函数也不能返回协程。线程中的对账调用应设物理 I/O 超时，取消等待不能强制中断线程。迟到的线程结果无法自行改写协调器账本。
- 指令、推理、读取和事件保存在内存。写入和对账使用独立的持久化协调器。[核心契约](../src/streampilot/execution/contracts.py)默认只提供 JSON 条件更新 `resource.replaced.v1`。应用可以[显式注册额外契约](runtime.md#扩展写入契约)，仍需提供可核验的服务账本和资源快照。重启时不会自动恢复整个会话。
- 原始 `result.events` 包含工具名和澄清问题，`result.receipts` 包含参数和数据，`result.write` 包含操作和尝试标识。请按应用规则处理敏感内容。
