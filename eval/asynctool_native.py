"""Native Chat Completions transport shared by both AsyncTool conditions.

Only public messages cross this boundary. AsyncTool still owns dispatch,
the simulated clock and scoring. StreamPilot, if enabled, runs upstream of
this adapter. No repair, tool-specific argument conversion or text fallback.
"""

import json
import re
import time
from hashlib import sha256
from http.client import HTTPConnection

from streampilot_benchmarks.asynctool.agent import DONE, OPTIONS, OutputLimit, _unique

from streampilot.providers.endpoints import QWEN4

GENERATION = {
    **{
        k: v for k, v in OPTIONS.items() if k not in ("response_format", "cache_prompt")
    },
    "tool_choice": "required",
    "parallel_tool_calls": False,
}
FINISH = {
    "type": "function",
    "function": {
        "name": "finish",
        "description": "Signal completion of all tasks. Only supply the content field.",
        "parameters": {
            "type": "object",
            "properties": {"content": {"type": "string", "enum": [DONE["content"]]}},
            "required": ["content"],
            "additionalProperties": False,
        },
    },
}
TYPES = {"int": "integer", "float": "number", "dict": "object"}


def encode(obj):
    return json.dumps(
        obj, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    ).encode()


def field(schema):
    """Normalize type spellings in the two published catalog formats."""
    obj = dict(schema)
    if "type" in obj:
        types = obj["type"]
        if isinstance(types, list):
            obj["type"] = [TYPES.get(t, t) for t in types]
        else:
            obj["type"] = TYPES.get(types, types)
        if obj.pop("nullable", False):
            kinds = obj["type"] if isinstance(obj["type"], list) else [obj["type"]]
            obj["type"] = list(dict.fromkeys([*kinds, "null"]))
    for key in ("items", "additionalProperties"):
        if isinstance(obj.get(key), dict):
            obj[key] = field(obj[key])
    if "properties" in obj:
        obj["properties"] = {k: field(v) for k, v in obj["properties"].items()}
    return obj


def functions(docs, ids):
    by_name = {}
    for doc in docs:
        name = doc["name"]
        if name == "finish" or by_name.setdefault(name, doc) != doc:
            raise ValueError("conflicting public function schemas")
    if not by_name or not ids or len(set(ids)) != len(ids):
        raise ValueError("missing catalog or invalid task IDs")
    result = []
    for name, doc in by_name.items():
        params = doc["parameters"]
        props = params.get("properties", params)
        required = params.get(
            "required", [k for k, v in props.items() if "default" not in v]
        )
        if "task_id" in props or not set(required) <= set(props):
            raise ValueError("unrepresentable tool schema")
        schema = {
            "type": "object",
            "properties": {
                "task_id": {
                    "type": "string",
                    "description": "ID of the task for this call.",
                    "enum": ids,
                },
                **{k: field(v) for k, v in props.items()},
            },
            "required": ["task_id", *required],
            "additionalProperties": False,
        }
        description = (
            doc["description"] + "\nReturns " + encode(doc["response"]).decode()
        )
        result.append(
            {
                "type": "function",
                "function": {
                    "name": name,
                    "description": description,
                    "parameters": schema,
                },
            }
        )
    return [*result, FINISH]


def extract(reply):
    """Keep a malformed turn invalid. Only a single native finish call can close."""
    (choice,) = reply["choices"]
    usage = reply["usage"]
    reason = choice["finish_reason"]
    if (
        reply["model"] != QWEN4
        or reason not in ("tool_calls", "stop", "length")
        or any(
            type(usage[k]) is not int or usage[k] < 0
            for k in ("prompt_tokens", "completion_tokens")
        )
        or usage["completion_tokens"] > GENERATION["max_tokens"]
        or usage["total_tokens"] != usage["prompt_tokens"] + usage["completion_tokens"]
    ):
        raise ValueError("invalid model response or usage")
    if reason == "length":
        if usage["completion_tokens"] != GENERATION["max_tokens"]:
            raise ValueError("unexpected truncation")
        return OutputLimit(encode(choice["message"]).decode())
    try:
        (call,) = choice["message"]["tool_calls"]
        if (
            call["type"] != "function"
            or not isinstance(call["id"], str)
            or not call["id"]
        ):
            return "{}"
        fn = call["function"]
        args = json.loads(fn["arguments"], object_pairs_hook=_unique)
        if fn["name"] == "finish":
            return encode(DONE).decode() if args == DONE else "{}"
        if not isinstance(args, dict):
            return "{}"
        action = {"id": args.pop("task_id"), "func_name": fn["name"], "params": args}
        return encode(action).decode()
    except (KeyError, TypeError, ValueError):
        return "{}"


def wire(messages, history):
    """Pair each action with its own *batch* of simulator events, including waits."""
    system, _, docs = messages[0]["content"].partition("can invoke.\n")
    intro, sep, _ = system.partition("If you decide to invoke a function")
    if not sep or not docs:
        raise ValueError("unexpected upstream prompt")
    ids = re.findall(r"\{id:'(\w+)',question:'", messages[1]["content"])
    tools = functions(json.loads(docs), ids)
    prompt = intro.strip() + (
        "\nCall exactly one function per round. For task tools, supply the task's id as task_id. "
        "Each tool message contains the events available at that round, which may include "
        "a wait for the current call and a result from an earlier call. "
        "When you believe all tasks have been completed, call finish with content='ALL COMPLETED'."
    )
    chat = [{"role": "system", "content": prompt}]
    for index in range(1, len(messages), 2):
        content = messages[index]["content"]
        if index == 1:
            events, marker, instruction = content, "", ""
        else:
            # Receipts are serialized on one line. Raw line breaks delimit the
            # policy's optional instructions, which must stay outside tool data.
            events, marker, instruction = content.partition("\n\n[StreamPilot] ")
            action = messages[index - 1]["content"]
            recorded = history[(index - 3) // 2]
            if recorded["action"] != action:
                raise ValueError("native calls do not match the dispatched history")
            assistant = recorded["assistant"]
            chat.append(assistant)
            chat.append(
                {
                    "role": "tool",
                    "tool_call_id": assistant["tool_calls"][0]["id"],
                    "content": events,
                }
            )
        if index == 1 or marker:
            text = content if index == 1 else marker.strip("\n") + instruction
            # Translate only v3's exact output-format instructions.
            if index == len(messages) - 1:
                question, start, note = text.partition("[StreamPilot] ")
                note = note.replace(
                    'Reply with one JSON call or {"content":"ALL COMPLETED"}',
                    "Invoke one function or call finish with content='ALL COMPLETED'",
                )
                note = note.replace(
                    'reply {"content":"ALL COMPLETED"}',
                    "call finish with content='ALL COMPLETED'",
                )
                text = question + start + note
            chat.append({"role": "user", "content": text})
    return {"model": QWEN4, "messages": chat, "tools": tools, **GENERATION}


def request(body):
    conn = HTTPConnection("127.0.0.1", 18086, timeout=120)
    try:
        conn.request(
            "POST", "/v1/chat/completions", body, {"Content-Type": "application/json"}
        )
        result = conn.getresponse()
        raw = result.read(262145)
        if result.status != 200:
            raise RuntimeError(f"vLLM HTTP {result.status}: {raw[:300]!r}")
        if len(raw) > 262144:
            raise ValueError("oversized response")
        return json.loads(raw, object_pairs_hook=_unique)
    finally:
        conn.close()


class Native:
    def __init__(self, replay=None):
        self.replay = replay
        self.turns = []
        self.history = []
        self.error = None

    def inference(self, messages):
        try:
            return self.step(messages)
        except Exception as error:
            self.error = error
            raise

    def step(self, messages):
        # A vetoed proposal is absent from the next upstream conversation.
        dispatched = len(messages) // 2 - 1
        self.history = self.history[:dispatched]
        body = encode(wire(messages, self.history))
        fingerprint = sha256(body).hexdigest()
        if self.replay is None:
            start = time.monotonic()
            reply = request(body)
            seconds = time.monotonic() - start
            record = {"request_sha256": fingerprint, "reply": reply, "seconds": seconds}
        else:
            record = self.replay[len(self.turns)]
            if record["request_sha256"] != fingerprint:
                raise ValueError(
                    f"native request changed on turn {len(self.turns) + 1}"
                )
            reply, seconds = record["reply"], record["seconds"]
        self.turns.append(record)
        action = extract(reply)
        msg = reply["choices"][0]["message"]
        assistant = {k: msg[k] for k in ("role", "content", "tool_calls") if k in msg}
        self.history.append({"action": action, "assistant": assistant})
        return {
            "response": action,
            "input_tokens": reply["usage"]["prompt_tokens"],
            "output_tokens": reply["usage"]["completion_tokens"],
            "latency": seconds,
        }
