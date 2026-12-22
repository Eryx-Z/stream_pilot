# StreamPilot 事件驱动框架

`Agent` 把流式模型、[模型协议](#切换模型协议)、只读工具和完成校验组合成可复用的入口。每次 `start` 启动一个独立的 `Session`。会话使用 `AgentRuntime` 调度推理、读取和用户输入。模型按回执决定后续调用，无需预建任务图。应用可显式启用[读取复用](#选择性复用读取)，也可以给单次会话绑定[一次已授权的写入](#单次授权写入)。

[会话](../src/streampilot/agent/session.py) · [事件循环](../src/streampilot/agent/runtime.py) · [协议类型](../src/streampilot/agent/protocol.py) · [轨迹](../src/streampilot/agent/trace.py) · [只读实测](../reports/m2-agent/README.md) · [改口与写入实测](../reports/m3/README.md)

## 先跑通一个例子

使用 Python 3.12。在项目根目录完成 `uv sync --locked` 后运行[最小示例](../examples/quickstart.py)。无需 API 密钥，最后一行应为 `COMPLETED 雪松`。

```bash
uv run --frozen python examples/quickstart.py
```

从 `streampilot` 导入常用类型即可。原有 `streampilot.agent` 的类型和导入路径保留。

- `read_tool(fn, authorize=...)` 用获准的参数调用 `await fn(**call.arguments)`。用同步的 `authorize(turn, call)` 检查权限和参数。工具说明和参数声明由应用提供，SDK 不从函数名或注解推断它们。需要完整的 `ToolCall`、复用或去重策略时，直接用 `ReadTool`。
- `Agent(model, tools, verify=...)` 将模型和工具注册在一起。应用的 `verify(turn, answer)` 决定答案是否满足当前目标。模型只提出完成请求。
- `agent.start(goal)` 返回独立的 `Session`。在 `async with` 中读取事件、修改目标和等待结果。运行 `uv run --frozen streampilot playground` 可在浏览器里操作[中途改口示例](../src/streampilot/demo/scenario.py)。

要观察生成与工具执行的先后关系，再运行下面的旅行查询和图书目录回放。

```bash
uv run --frozen python eval/stream_01.py --timeline
uv run --frozen python eval/agent_02.py --transfer --verify reports/m2-agent/transfer.jsonl --timeline
uv run --frozen pytest -q tests/test_agent*.py tests/test_stream_probe.py
```

`stream_01.py` 用固定的旅行案例演示调度。第一轮模型按行给出航班、天气、酒店三个查询。每行完成后即可启动相应工具。第二轮模型收到已合并的结果，输出答案并提出完成。

用 `--timeline` 查看相对启动时刻的毫秒数。找到第一轮 `m1` 的 `last.delta`，数一下此前有几条 `tool.started`。这能区分工具真正开始执行与仅收到模型提议。离线示例控制了事件顺序，不能据此估算加速比。可用同一条命令加 `--verify reports/p05-idle/stream-01.json` 查看[真实模型轨迹](../reports/p05-idle/README.md)。

要比较不同调度方式，见 [M6 同协议架构评测](../reports/m6/README.md) 和 [eryx 共享推理服务实测](../reports/eryx-32/README.md)。其中 C 保留默认的 `wake_on_partial=False`，D 启用部分回执唤醒。D 可以在慢读取仍在执行时开始下一轮，也可能在没有独立工作时多发请求。A/B 提供独立的传统回合循环作对照。

`agent_02.py` 通过 `Agent` 运行。它用归档的模型输出在本地重新执行模拟工具，逐轮核对输入摘要、调用和终态。加 `--transfer` 选择图书目录组。可在 `amend-zh` 中查看 `user.amendment`、`tool.discarded` 和第二版读取。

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

- **接入其他模型。** 提供 `model(messages) -> AsyncIterator[str]`，每个片段是解码后的文本。上面的 `chat_text` 处理 SSE，正常结束时校验模型标识、用量、停止原因和流结束标记。默认上下文上限为 8192，示例按实际部署改为 65536。该参数只检查返回用量，不会改变服务器配置。尚未接入原生 `delta.tool_calls`。
- **每轮输入。** 系统消息包含协议、按注册顺序排列的工具声明和可选的受信任 `instructions`。用户消息默认是 JSON 快照，包含 `goal`、`amendments`、`clarifications`、`pending`、`receipts`。有通过复核的旧读取时加入 `retained`。主写入确认后加入 `write` 并移除可调用的写入声明。上轮草稿不会追加到上下文。
- **应用的责任。** 名称、描述和 `parameters` 提供给模型。运行时检查帧结构和 JSON 边界。应用在 `authorize(turn, call)` 内验证参数、访问权限和前置证据，在 `verify(turn, text)` 内检查当前目标是否满足。工具回执里的 `error` 或 `*_status` 字段留在 `receipt.value` 内，框架不推断其含义。应用要自行处理这些字段。
- **会话隔离。** 在运行中的 asyncio 循环调用 `start`。返回后即可发出控制请求，多个会话各有独立版本、队列、并发限制和预算。模型与工具回调由同一个 `Agent` 共享，需要自行处理跨会话状态。取消一个等待 `session.result()` 的协程不会取消会话。退出 `async with` 会取消尚未结束的会话并等它清理完毕。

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
- **依赖和传值**。`after` 指向先声明的步骤。只有本轮推理开始时已经看到成功回执才能执行后续步骤。同轮猜测和旧版本证据不满足依赖。`into` 指明原样传值的字段路径，要求来源唯一，区分布尔、整数、浮点、空白及数组顺序，忽略对象键序。需要转换时省略 `into`，由应用检查转换结果。
- **类型**。工具本身返回数组时直接注册 `fetch`。`json_result` 只用于明确约定为 JSON 文本的工具，只解码一层。非法 JSON、重复键、非有限数或类型不符都会产生 `FAILED`。普通字符串即使看起来像数组也保持原样。
- **参数纠错**。只读工具的 `parameters` 可声明 `type`、`properties`、`required`、布尔型 `additionalProperties`、`items` 和 `enum`。支持类型列表，保留描述、标题、示例和默认值作为元数据。其他关键词在注册时拒绝。未声明必填的字段保持可选。结构错误不会进入授权或执行，下一轮模型快照中的拒绝回执附有 `argument_error`，例如 `{"code":"required","path":["params","items"]}`。模型可在剩余预算内重提调用。权限拒绝不会暴露授权原因，写入也不会自动重试。

步骤及字段由应用显式提供。框架不解析用户措辞、工具名或回执中的业务状态。改口不会自动改变步骤定义，若流程改变，应用应使用新的声明。参见[两步读取示例](../eval/guarded_handoff.py)。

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
- 每个修订版本中，同一组缺项只反馈一次。换序不增加重试次数，再次报告相同集合会以 `FINISH_REJECTED` 结束。不同集合仍受原请求、工具和时间预算限制。改口或替换目标会清空反馈。
- 反馈只进入下一次模型输入。事件 `finish.incomplete` 仅记录来源，不保存标签或草稿。补做的调用仍须逐次授权。应用返回 `False`、抛出异常或返回其他无效值都会拒绝完成。
- [AsyncTool 补做实验](../reports/asynctool-completion/README.md)展示了最低调用数量检查的局限。已知具体步骤时，优先声明工具、匹配参数和依赖。

### 引用完整回执值

在上面的 `guarded_agent(...)` 调用中加入 `references=True`，模型就可以引用已看到的成功回执。假设当前任务为 `J7`，`fetch` 的回执编号为 `m1.t1`，值为 `["007","19"]`。模型可提交下面这条调用。

```json
{"type":"TOOL_CALL","name":"count","arguments":{"job_id":"J7","items":{"$ref":"m1.t1"}}}
```

运行时只在匹配步骤的 `into` 路径展开一次，取出 `after` 指定的回执值。去重、类型检查、授权、执行及后续快照看到的都是 `items: ["007","19"]`。模型也可以直接提交完整数组。JSONL 与 Native 共用这套规则。

- 默认关闭。开启后，仅该字段的单键对象 `{"$ref":"调用编号"}` 有特殊意义。其他字段、带额外键的对象和回执内容都按普通数据处理。若该字段本身要接收同形的字面对象，请保持关闭。
- 引用限当前修订、本轮推理开始时已可见的成功前置读取。无效编号、旧回执、同轮猜测或错误来源会终止该次推理，返回 `INFERENCE_FAILED`。前置成功回执不唯一时，原有传值检查仍会拒绝执行。引用不能改变步骤的匹配字段。
- 提供完整的 `parameters.properties` 路径时，模型看到的字段声明会增加 `anyOf` 选项。工具原始声明保持不变。引用不支持取子字段、排序或格式转换。需要处理数据时，省略 `into`，由应用检查结果。

## 切换模型协议

`Agent(model, tools, verify=verify)` 默认使用 `JsonlProtocol()`。更换协议时，同时换入与之匹配的模型回调。JSONL 和 Native 都从[同一份公开快照](../src/streampilot/agent/snapshot.py)构造每轮输入。运行时只接收 `ToolCall`、`Text` 和 `Finish`。

| 协议 | 模型回调 | 可以提前派发读取的时刻 |
| --- | --- | --- |
| [JsonlProtocol](../src/streampilot/agent/jsonl.py) | `model(messages)` 逐段返回字符串 | 读到完整 JSON 行，或流正常结束后读到最后一行 |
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

- 每轮使用 `instructions`、`input`、`tools` 和 `parallel_tool_calls`。工具按原名声明，名称和参数模式需符合所用服务的要求。模型只看到当前已接纳的状态。部分回执通过快照传入，不拼接未完成的原生工具历史。服务端的 `call_id` 用于本轮核对，跨轮回执使用 Runtime 分配的 `m1.t1` 等编号。
- 原生协议保留 `ask_user({"text": "…"})` 用于澄清，沿用 `session.reply`。有同名工具时改用 `NativeProtocol(question_tool="clarify")`，或传 `question_tool=None` 禁用澄清。
- 默认用独立的终答消息表示完成。若要显式区分回答和完成意图，可选用 `NativeProtocol(finish_tool="finish")`。模型须单独调用 `finish({"text": "回答内容"})`，正文必须是非空字符串。此模式下纯文字不能结束任务，控制函数不能与读取、写入或澄清重名。应用无需注册同名工具。
- 控制函数不执行外部操作。只有完成项与最终输出一致且流正常结束，适配器才发出 `Text` 和 `Finish`。Runtime 仍检查版本、在途工作、写入确认和 `verify(turn, text)`。正文格式由应用校验，完成意图本身不能证明任务正确。
- [事件解码](../src/streampilot/agent/responses.py)忽略参数片段，核对完成项和 `response.completed.response.output`。完整的空列表且此前没有输出项时，本轮没有提议。仍有在途读取时由 Runtime 等待回执，没有唤醒源时按 `NO_PROGRESS` 结束。断流、调用被改写或身份冲突会使本轮失败。
- 一轮已注册的只读调用或一次显式完成调用前可有一条说明消息（未指定 `phase` 或标记为 `commentary`）。说明不进入回答或下一轮快照，也不触发 `Finish`。每个读取照常授权。单独的 `commentary` 不能结束任务。标记为 `final_answer` 的消息、澄清、写入和调用后的文字仍不能与其他提议混排。
- 已启动的只读操作可能在流失败前执行。写入须等整条流正常结束、授权通过并经协调器交付。最终文本仍需通过 `verify`。`response_events` 还会核对模型名和用量。该接口处理 Responses 事件，Chat Completions 的 `delta.tool_calls` 暂不支持。
- 两种协议都按模型提交的顺序复制工具参数，授权函数和执行器能看到嵌套对象的原始键序。重复调用判断和模型快照仍会对键排序。若顺序属于回执的数据含义，工具应返回数组等明确有序的结构。
- 在支持相应扩展的本地 vLLM 上做配对实验时，可给 `response_events` 传入 `match_chat_sampling=True`。它沿用 `chat_text` 的温度、种子、输出上限和关闭思考的模板参数。默认关闭。两种接口的消息模板仍有差异，参见[协议对照](../reports/protocol-e1/ordered/README.md)。

自定义协议实现 [ModelProtocol.bind](../src/streampilot/agent/protocol.py)，每个会话绑定一次。绑定时收到模型、独立的工具声明副本、应用指令、复用开关和可选写入声明，返回 `ModelAdapter`，即 `Turn -> AsyncIterator[Proposal]`。适配器属于受信任的应用代码，应通过 `snapshot(turn)` 选择可发给模型的字段，避免暴露写入日志标识。`agent.adapter()` 也可单独用于基线和离线复核。

在项目根目录运行 `uv run --offline --frozen python eval/architecture_fixtures.py --compare-protocols` 可[核对四种调度策略](../reports/m6/README.md#用本机复核)。脚本用虚拟时钟固定模型和工具的返回时刻，结果不能用于估计真实模型速度或准确率。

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
- **同轮重复默认阻塞。** 同名且参数相同的提议只有在工具设置 `allow_repeated=True` 后才可同轮重复，每次分别授权并分配 ID。独立采样可用此选项。跨轮重复由应用判断。若不允许再次读取，请在授权时检查 `turn.pending` 和 `turn.receipts` 中的调用，特别是启用部分唤醒时。
- **每轮使用独立输入快照。** `Turn` 固定本轮的 `revision`、`inference_id`、`input_seq`、用户消息、澄清问答、回执和在途调用。模型生成时，运行时继续处理工具回执。默认等本批调用收齐再请求一次模型。设置 `wake_on_partial=True` 允许部分结果到达后先做判断。每次最多一轮模型推理。
- **保留收尾预算。** 部分回执推理可以提出新读取，但不能直接提交答案、提问或写入。仅剩一次模型请求或工具次数已用尽时，等回执收齐再推理。刚派发的读取先获得执行机会。已完成但回调尚未入队的读取先交付回执，避免同步返回或拒绝多花一轮推理。
- **可选的合并窗口。** `Agent` 和 `AgentRuntime` 都接受 `partial_grace_s`，单位为秒，默认 `0`。仅启用部分唤醒时生效。从第一次可以提前推理时计时，后续回执不延长窗口。全部回执到齐会立即结束合并。改口、取消和全局截止时间照常生效。若到期仍有慢读取，`idle.end` 记录 `partial`。延长窗口可能拖慢真正的依赖链，见[离线对照](../reports/eryx-32/README.md#修复后的离线检查)。
- **完成前先校验。** 文本先缓冲。`FINISH` 必须是最后一帧。正常 EOS 后，若版本已变、存在未完成的调用或本轮未看到最新回执，旧答案不能发布。只有 `verify(turn, text)` 显式通过才会返回 `COMPLETED`。无新输入、无工作、无有效完成或明确问题时返回 `BLOCKED / NO_PROGRESS`。
- **调度器自动挂起。** 模型运行时调度器挂起记作 `park.start/end`。模型空闲、仍有工具或明确问题时记作 `idle.start/end`。起点记录唤醒源，终点记录原因。两者都用单调时钟，不产生额外模型请求。模型没有等待指令。

## 自适应部分唤醒

当慢检查和查询可以并行，而且查询结果能解锁另一次读取时，可以对单次会话使用 [`adaptive_start`](../src/streampilot/scheduling.py)。它接受普通 `Agent` 和 `guarded_agent` 返回的实例。下面将最短等待设为 200 毫秒，与[仓库对照实验](../reports/adaptive/README.md)一致。

```python
from streampilot.agent import Agent
from streampilot.scheduling import adaptive_start

agent = Agent(model, tools, verify=verify, partial_grace_s=0.2)
async with adaptive_start(agent, "运行检查并查询指定符号的定义行") as session:
    result = await session.result()
```

直接使用 `agent.start(...)` 仍遵循原来的 `wake_on_partial` 设置。`adaptive_start` 为本次会话打开部分唤醒，沿用原有模型、权限、并发限制、超时和请求预算。

1. 上轮推理开始后至少有一次读取成功、仍有读取在途、尚有空闲读取槽位且没有排队的读取时，才考虑提前推理。只收到拒绝、失败或超时会继续等待。
2. 等待秒数取 `partial_grace_s`（默认 0）和上轮推理开始至首个工具提议耗时中的较大值。从首次符合条件时计时。等待中收齐回执便立即推理，取消或改口也无需等窗口结束。
3. 只要上次推理看到的在途读取还有一项未返回，就不再提前推理。这能避免反复尝试提交尚不能交付的答案，也可能推迟长依赖链的第三步。仍须为收齐回执保留一次请求。

调度只使用事件时间、调用编号、完成状态和资源余量。它不读用户文本、工具参数或回执值，也不在不同会话间共享估计。首个提议耗时只能近似反映模型响应速度，无法预测在途工具还要运行多久。

## 追加上下文与异步预热

如果短查询占多数，保留默认的 `context_mode="snapshot", async_prefill=False`。如果长文档先到、另一个工具还要运行几秒，可以在等待时预先计算下一轮的部分输入。下面沿用应用提供的 `tools`、`verify` 和 `goal`，在异步函数里调用。

```python
from streampilot import Agent, VllmChat
from streampilot.scheduling import adaptive_start

agent = Agent(
    VllmChat("http://127.0.0.1:18086/v1", block_tokens=2176),
    tools,
    verify=verify,
    context_mode="append",
    async_prefill=True,
    partial_grace_s=0.2,
)
async with adaptive_start(agent, goal) as session:
    result = await session.result()
print(result.status, session.prefill_stats)
```

**仅启用 Append** 时，普通 JSONL 聊天回调也可以使用。第一轮发送完整快照，后面在同一条用户消息末尾逐行追加 JSON。每次仍发送完整消息。新增回执用 `append`，结束的在途调用用 `remove`，进度等字段用 `set` 替换或用 `clear` 清除。替换目标、撤回旧证据、系统指令改变或累计文本超过 4 MiB 时重新从当前快照开始。4 MiB 是序列化限制，应用仍需留意模型的上下文窗口。Native 和 Proposal 协议不支持此选项。

**启用 Async Prefill** 需要 Append 与 `VllmChat`。请先在 vLLM 上启用自动前缀缓存（APC），支持 `/tokenize`、`/v1/completions`、`/v1/chat/completions` 和共用的 `cache_salt`。地址限回环端点或本机 SSH 转发。默认模型为 Qwen4-35B-A3B，上下文为 65,536。根据实际部署传入 `model`、`context_tokens` 和命中对齐长度 `block_tokens`。示例的 2,176 取自本次 GB10 实测。[项目启动脚本](../scripts/serve-dflash-gb10.sh)可用 `serve --apc` 或 `serve-offline --apc` 启用缓存。未启用 APC 时预热仍可能产生额外计算，但无法复用。

- `agent.start` 和 `adaptive_start` 都支持。正式推理和部分唤醒优先。只读会话有新的成功回执且还有读取未结束时，运行时才会尝试预热。存在保留证据、该批有错误回执或会话绑定写入时跳过。
- 服务端对当前预览和带后续占位项的预览分词。只提交共同前缀中能覆盖新完整块的部分。预热请求生成的一个 token 直接丢弃，不产生工具调用、不占正式推理次数。每个会话使用不同的缓存隔离值。
- 下一轮推理、改口或取消会停止客户端预热。预热失败不改变正式流程。`session.prefill_stats` 提供完成、跳过、取消、失败次数、完成预热的输入 token 数与累计耗时。已取消的请求仍可能消耗服务端算力。实际命中和计算量请查看服务端指标，参见[三组 SDK 实测](../reports/sdk-kv/README.md)。

### 在本机过滤短输入

已经有与服务端一致的分词器时，可以把同步计数函数传给 `VllmChat`。例如，应用的 `encode_chat` 返回包含系统消息、聊天模板和生成前缀的 token ID 序列。

```python
model = VllmChat(
    "http://127.0.0.1:18086/v1",
    block_tokens=2176,
    local_token_count=lambda messages: len(encode_chat(messages)),
)
```

把该模型传入上面的 `Agent`。若上一轮有 2,500 个输入 token，已经覆盖一个 2,176 token 块，预览至少要到 4,352 才值得再次请求服务端分词。过滤只影响预热。后续实际使用的 token ID 和可复用边界仍由服务端分词确认。未提供计数函数时直接请求服务端分词。

计数函数须可在工作线程中并发调用，返回正整数。取消等待不会中断已在执行的同步计数。计数异常由预热任务记录，正式推理照常进行。模板不匹配可能错过预热机会。本次 [GB10 并发实验](../reports/sdk-concurrency/README.md)使用本地 Qwen4 分词器，SDK 不要求安装该依赖。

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
| `revise(message)` | 用完整的新目标替换原目标及历次补充指令 |
| `amend(message)` | 保留原目标和已有补充，按顺序追加本次指令。模型自行理解哪些要求仍适用 |
| `reply(question_seq, message)` | 回答当前问题。每个问题只能回答一次，过期序号拒收。问答及同版回执进入下轮快照 |
| `cancel()` | 停止业务交付并返回 `CANCELLED`。外部直接取消运行协程时，清理子任务后重新抛出 `CancelledError` |
| `session.events()` | 从首条事件读到终态，可以中途接入。底层接口为 `runtime.listen()` |

两种修订都立即递增版本并撤销旧版交付资格，清空本版回执、已回答的澄清和未解决问题。只有 `amend` 允许重新核验旧读取。框架取消旧流和读取，物理槽位等旧工具退出后释放。若要保留已澄清的日期等条件，请把它写进新指令。快速连续改口可能合并到同一轮推理，指令按受理顺序保留。

模型通过单独的 `Text("要查哪一天？", question=True)` 提出澄清。流正常结束、没有未决读取且输入仍有效时才产生 `question` 事件。澄清文本不经最终答案的 `verify`，UI 应按不可信纯文本展示。不能在前面拼接答案草稿。

## 选择性复用读取

默认每次修订都会重新读取。只有为工具提供 `reuse(turn, evidence)` 才会产生候选项。下面的离线示例先查一条记录。模型询问输出格式时，应用追加指令。数据版本未变，第二版只需使用已核验的值。

```python
import asyncio
from streampilot.agent import AgentRuntime, Finish, ReadTool, Text, ToolCall


records = {"x": {"version": 1, "name": "雪松"}}


async def lookup(call):
    return records[call.arguments["key"]]


def current(turn, evidence):
    old = evidence.receipt
    return old.value["version"] == records[old.call.arguments["key"]]["version"]


async def model(turn):
    if not turn.receipts and not turn.retained:
        yield ToolCall("lookup", {"key": "x"})
    elif turn.revision == 1:
        yield Text("需要哪些字段？", question=True)
    else:
        record = turn.retained[0].receipt if turn.retained else turn.receipts[0]
        yield Text(record.value["name"])
        yield Finish()


async def main():
    tool = ReadTool(
        lookup, lambda t, call: call.arguments == {"key": "x"}, reuse=current
    )
    runtime = AgentRuntime(
        model,
        {"lookup": tool},
        verify=lambda t, text: t.revision == 2 and text == records["x"]["name"],
    )
    job = asyncio.create_task(runtime.run("查记录 x。"))
    async for event in runtime.listen():
        if event.kind == "question":
            # 取消下一行注释可模拟数据变化，第二版将重新读取。
            # records["x"] = {"version": 2, "name": "红松"}
            runtime.amend("只输出名字。")
    result = await job
    print(result.text, len(result.receipts), len(result.retained))


asyncio.run(main())
```

预期输出 `雪松 0 1`。版本变化时输出 `红松 1 0`。真实模型在仍需读取时自行提出调用。运行时不推测哪些旧参数对应新目标。

- **来源。** 只有修订前已接纳且 `error is None` 的读取才有资格。`Evidence` 保存 `origin_revision` 和原 `receipt`。旧版在途、失败、超时或未授权的调用不参与。`revise` 和未经复核就再次修订的候选不会跨版传递。
- **权限与时效。** 运行时用新版本的指令和澄清重新调用 `authorize` 与 `reuse`，两者都须显式返回 `True`。复核时 `receipts`、`retained` 和 `pending` 为空，避免候选互相授权。请使用受信任的版本、权限或有效期信息。工具名和自然语言相似度不足以证明结果仍有效。
- **交付与失效。** `turn.retained` 和 `result.retained` 单独保存通过复核的证据。应用须显式决定是否允许它们作为后续调用和完成校验的依据。初次拒绝记录为 `evidence.rejected`。已接纳的证据会在推理、读取和完成校验时反复复核。失效后，可能已有其他结果依赖它，当前版本以 `EVIDENCE_INVALIDATED` 阻塞。

## 任务进度与跨轮去重

两个选项相互独立，默认都关闭。应用提供任务 ID 和依赖版本。框架不从用户措辞、工具名或回执内容推断任务。以下示例沿用上面的记录和版本检查。

```python
from streampilot.agent import TaskProgress


def progress(turn):
    def task_id(call):
        key = call.arguments.get("key")
        return key if isinstance(key, str) else None

    return TaskProgress(("x",), task_id)


def identity(turn, call):
    key = call.arguments["key"]
    return key, str(records[key]["version"])


tool = ReadTool(
    lookup, lambda t, call: call.arguments == {"key": "x"},
    reuse=current, deduplicate=identity,
)
runtime = AgentRuntime(
    model, {"lookup": tool}, progress=progress,
    verify=lambda t, text: t.revision == 2 and text == records["x"]["name"],
)
```

- `progress(turn)` 可按修订号返回不同清单，返回 `None` 时不展示。若 A 被撤销、B 有可用回执、C 尚未调用，可返回 `TaskProgress(("B", "C"), task_id, cancelled=("A",))`。任务映射函数须能处理尚未鉴权的在途提议，不相关的调用返回 `None`。
- JSONL 和 Native 共享 `progress.revision` 与 `progress.tasks`。任务尚无成功回执时为 `not_started`，有成功回执时为 `has_receipts`，有在途提议时为 `in_progress`。错误仍在回执列表中。仅应用指定的 `verified` 和 `cancelled` 会覆盖这些状态。进度只展示给模型，最终交付仍须通过 `verify`。
- `deduplicate(turn, call)` 在授权后返回两个非空字符串，依次为任务 ID 和依赖版本。返回 `None` 允许本次执行。使用依赖版本稳定的只读工具。若权限、数据或输入环境有变，应用须更新版本或关闭去重。有意重复采样的工具设置 `allow_repeated=True`。
- 只有模型已见、任务 ID、依赖版本、工具名和参数完全相同的成功回执才能拦截重读。比较时只忽略最外层参数名的顺序，保留嵌套对象、数组顺序和参数类型。实际调用仍使用原参数顺序。依赖顶层参数遍历顺序的工具请保持关闭。跨修订还须通过 `reuse` 复核。尚未返回的调用、失败、被撤销的回执和写入均不参与去重。
- 命中时产生 `tool.duplicate` 和错误码 `DUPLICATE`，原始回执仍可见。重复提议消耗工具预算，不启动工具，不增加成功次数。同一模型流内的重复提议仍按原规则处理。

## 单次授权写入

应用先在[协调器](runtime.md)登记一次确定的操作，绑定服务、目标、载荷、原值和前置版本。将这次操作传给 `agent.start(..., write=action)` 或 `AgentRuntime(..., write=action)`。每次绑定独占一份新许可，只对原始目标有效。下面两个例子都只操作临时 SQLite 数据库。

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

### 模拟收件箱追加

`authorize` 登记向模拟收件箱追加一个摘要的操作。`WriteTool.authorize` 负责在模型提出调用后再检查一次应用权限。示例只要求主操作成功。

```python
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from streampilot.agent import Agent, WriteTool
from streampilot.core import Coordinator
from streampilot.execution.inbox import Inbox, authorize


async def chat(messages):
    snapshot = json.loads(messages[1]["content"])
    if "write" in snapshot:
        yield '{"type":"TEXT","text":"OK"}\n{"type":"FINISH"}'
    else:
        yield '{"type":"TOOL_CALL","name":"commit","arguments":{}}'


async def main():
    with (
        TemporaryDirectory() as directory,
        Coordinator(Path(directory) / "journal") as c,
        Inbox(Path(directory) / "service.db") as box,
    ):
        box.seed("A", [])
        run_id = authorize(c, box, "f" * 64, "trusted-1")
        action = WriteTool(
            "commit",
            c,
            run_id,
            service=box,
            handoff=box.send,
            authorize=lambda turn, call: turn.revision == 1,
            description="Apply the approved local update once.",
        )
        agent = Agent(
            chat,
            {},
            verify=lambda t, text: (
                t.write is not None and t.write.state == "APPLIED" and text == "OK"
            ),
        )
        async with agent.start(
            "执行已批准的更新，主操作成功后只回复 OK。", write=action
        ) as session:
            result = await session.result()
        print(result.status, result.write.state, result.write.secondary_failures)
        assert len(box.commits()) == 1


asyncio.run(main())
```

预期输出 `COMPLETED APPLIED ('notification_status',)`。收件箱已追加摘要，模拟通知未成功。若用户要求通知也成功，应用的 `verify` 必须检查 `secondary_failures`。不能因此重复执行已生效的主操作。

### 交付与对账

同一控制事件重放时沿用首次登记的操作。复用事件 ID 却改变已批准的请求会得到 `OPERATION_CONFLICT`。两种本地契约的操作有效期均为 180 秒。会话预算和操作有效期分别检查。

| 时点 | 运行时行为 |
|---|---|
| 模型申请写入 | 仅接受独占一轮、参数为 `{}` 的 `TOOL_CALL`。等整轮正常结束，检查最新输入、无待处理读取、应用授权和许可有效性 |
| 交付 | 直连本地服务会先核对服务身份和契约。协调器将 `POSSIBLE` 持久化后才调用 `handoff`。回执丢失时不自动重发 |
| 对账 | 在线程中查操作账本和当前资源快照，回到协调器核对来源、尝试、版本和内容。只有仍有效的 `APPLIED` 能进入答复阶段 |
| 交付前修订 | 撤销旧许可，修订后只读。新写入需要重新授权并启动新会话 |
| 交付后修订 | 停止旧运行，在剩余时限内对账。正常收尾时返回 `WRITE_SUPERSEDED`。已生效的撤回操作在 `result.write.residual` 留痕 |
| 取消或到期 | 停止等待。查账前可能仍为 `POSSIBLE`，查账中断可能为 `UNKNOWN`。取消不能撤销服务已完成的操作 |

查看 `result.write` 可获得状态及对应的 `operation_id`、`attempt_id`。未交付时它可能为空。遇到 `UNKNOWN`、`ABSENT`、`CONFLICT` 或 `RECHECK`，运行时不会报告完成。如有新的服务回执，可以在原协调器、原操作及有效预算下调用 `await c.reconcile_async(run_id, result.write.operation_id, box, signal_id=receipt_id)`。使用本次回执的真实唯一标识。保留协调器和服务账本才能跨会话继续对账。

本地服务将 `service_id` 持久化在数据库内。直连错库在交付前返回 `SERVICE_MISMATCH`。自定义交付函数抛异常时可能已提交，仍须对账。若包装读回适配器，`lookup` 返回原始服务回执，`read` 应转发 `store.snapshot(target)`，保留来源。单独的 `store.read(target)` 只返回业务值、键与版本。对账材料缺少或混用来源时，新操作保持未确认。仅旧操作及两份证据均未记录来源时，仍可按旧协议核验其他凭据，无法独立核实服务来源。复制整个数据库也会复制服务身份。

## 只读监控

[Runtime Monitor](../src/streampilot/agent/monitor.py) 是可选的事件订阅者。应用拥有会话，监控只拿到 `session.events()`。默认不会发起任何心跳请求，也不会发出通知。

下面的函数适用于无需用户回答的任务，可直接使用前文的 `agent`。仅传 `agent, goal` 时使用规则。需要比较模型时，传入独立的 `heartbeat` 流式聊天函数，例如 `partial(chat_text, base_url="http://127.0.0.1:18083/v1", model="Qwen/Qwen3.5-2B")`。请为主模型与心跳模型分别分配服务容量。

```python
import asyncio
from streampilot.agent.monitor import watch


async def run_observed(agent, goal, heartbeat=None):
    async with agent.start(goal) as session:
        observer = asyncio.create_task(watch(session.events(), chat=heartbeat))
        try:
            result = await session.result()
            check = await observer
            if check is not None:
                print(check.sample.revision, check.sample.seq, check.status)
            return result
        finally:
            observer.cancel()
            await asyncio.gather(observer, return_exceptions=True)
```

- `watch` 每 250 毫秒采样，只检查首个不确定窗口。每次订阅至多调用一次心跳模型。会话结束、取消、版本变化或相关事件更新使在途判断失效，返回 `None`。服务错误、格式错误或超过 2 秒返回 `UNKNOWN`。模型与工具仍按主任务自己的预算执行。
- `check.sample.rule` 保留同一窗口的规则判断。传入模型时，`check.status` 取模型结果。`SUSPECTED_STALL` 仅供观察，不能证明失败。检查结果不会进入会话轨迹、主模型输入或唤醒队列。需要保存时，应用可单独记录版本、事件序号和状态。
- 主动推理和等待工具时，静默满 2 秒、进入第 5 轮推理，或至少第 4 轮且最近三条读取回执均未成功，任一条件触发检查。规则只对最后一种情况报警。等待用户、写入对账、旧推理退出不触发模型。阈值用于[本次实验](../reports/m4/README.md)。
- 模型只看阶段、静默毫秒数、推理轮数、在途数和最近八条读取状态。它看不到问题原文、工具名、参数、返回值和调用标识。正常遍历和反复读取同一条记录可能产生完全相同的摘要。当前建议仅用于观察，不建议据此自动取消或重试。
- 离线分析使用 `RuntimeMonitor.observe(event)` 和 `sample(at_ns)`。对 `replay_trace` 的结果使用相对时间，先处理采样时刻及以前的事件。实时事件使用 `time.monotonic_ns()`。同一监控器只接收一个会话的完整有序事件流。

## 导出与回放

```python
from streampilot.agent import dump_trace, replay_trace

for event in replay_trace(dump_trace(result)):
    print(event.at_ns / 1e6, event.revision, event.kind, event.source, event.detail)
```

`dump_trace` 将运行产生的事件导出为 `streampilot.events.v1`，时间从第一条事件算起。保留版本、序号、调用 ID、挂起区间、唤醒原因、复用决策、对账状态和终态。省略用户内容、工具名称、参数、返回值和模型文本。`replay_trace` 校验基本时序、问答配对、调用生命周期、跨版证据来源、写入顺序和完成所需的当前推理。它只读事件，不执行工具或恢复会话。轨迹本身不能证明内容真实或外部效果生效。

用 `render_agent` 生成[离线对比页](../reports/m3/replay.html)。传入按组名和标签组织的导出数据。页面保留这些标签，请使用可分享的名称。以下片段接在已有 `result` 的示例后。

```python
from streampilot.agent import dump_trace
from streampilot.replay_view import render_agent

html = render_agent({"改口": {"本次运行": dump_trace(result)}})
with open("agent-timeline.html", "x", encoding="utf-8") as page:
    page.write(html)
```

需要核对模型实际输入和返回内容时，用[合成评测归档](../reports/m2-agent/README.md)中的逐轮记录。其内容比事件导出更详细，包含模型输出。

## 实现边界

- 单进程、单 asyncio 事件循环。纯框架只用标准库。模型和工具要支持协作式取消，耗时工作需异步执行。同步阻塞代码会拖延控制和时限检查。
- 默认最多 4 个并发读取、8 个未分发提议、12 次推理、40 次调用提议。单次推理 30 秒，读取 15 秒，整个运行 60 秒。通过 `concurrency`、`capacity` 和 `Limits` 调整并发、队列和单次预算。总时限由 `agent.start(..., timeout=...)` 或 `runtime.run(..., timeout=...)` 指定。修订共享同一份预算。超时会先交付一次逻辑结果，物理任务退出才释放槽位。
- 只注册受信任的回调。`ReadTool` 限于读取和本地计算。框架不会沙箱化 Python 函数。`authorize`、`reuse`、`verify` 和交付临界区内的 `handoff` 须同步且短暂。线程中的对账调用应设物理 I/O 超时，取消等待不能强制中断线程。迟到的线程结果无法自行改写协调器账本。
- 指令、推理、读取和事件保存在内存。写入和对账使用独立的持久化协调器。[本地契约](../src/streampilot/execution/contracts.py)仅包括 JSON 条件更新 `resource.replaced.v1` 和模拟收件箱 `inbox.sent.v1`。尚不支持自动恢复整个会话或任意外部写入。
- 原始 `result.events` 包含工具名和澄清问题，`result.receipts` 和 `result.retained` 包含参数和数据，`result.write` 包含操作和尝试标识。请按应用规则处理敏感内容。
