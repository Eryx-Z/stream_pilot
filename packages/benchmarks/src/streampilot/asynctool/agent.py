"""Local chat inference and explicitly separate offline controls."""

import ast
import json
import keyword
import re
from dataclasses import dataclass
from http.client import HTTPConnection
from itertools import zip_longest
from time import monotonic
from urllib.parse import urlsplit

from streampilot.providers import endpoints

MODELS = (endpoints.QWEN4, endpoints.SMALL, endpoints.LEGACY_9B)
OPTIONS = {
    "temperature": 0,
    "seed": 20261218,
    "max_tokens": 1024,
    "cache_prompt": False,
    "stream": False,
    "chat_template_kwargs": {"enable_thinking": False},
    "response_format": {"type": "json_object"},
}
DONE = {"content": "ALL COMPLETED"}


class GuardLimit(str):
    """A rejected proposal used the last available decision. Never dispatch it."""


class GuardStalled(str):
    """Repeated vetoes without progress. Preserve the proposal, never dispatch it."""


class OutputLimit(str):
    """Preserve text for audit, but never dispatch a length-limited response."""


@dataclass(frozen=True)
class Local:
    model: str
    base_url: str
    timeout: int

    def __post_init__(self):
        endpoints.loopback(self.base_url)
        if self.model not in MODELS or self.timeout < 1:
            raise ValueError("未知的本地模型或超时设置无效")

    def inference(self, messages: list[dict]) -> dict:
        url = urlsplit(self.base_url)
        connection = HTTPConnection(url.hostname, url.port, timeout=self.timeout)
        payload = json.dumps({"model": self.model, "messages": messages, **OPTIONS})
        start = monotonic()
        try:
            connection.request(
                "POST",
                "/v1/chat/completions",
                payload.encode(),
                {"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            if response.status != 200:
                raise RuntimeError(f"模型服务返回 HTTP {response.status}")
            body = response.read(65537)
            if len(body) > 65536:
                raise ValueError("模型响应超出上限")
            data = json.loads(body)
        finally:
            connection.close()

        (choice,) = data["choices"]
        reply = choice["message"]["content"]
        usage = data["usage"]
        limited = (
            choice["finish_reason"] == "length"
            and usage["completion_tokens"] == OPTIONS["max_tokens"]
        )
        if (
            data["model"] != self.model
            or (choice["finish_reason"] != "stop" and not limited)
            or not isinstance(reply, str)
            or (not limited and not reply.strip())
            or usage["completion_tokens"] > OPTIONS["max_tokens"]
            or any(
                type(usage[k]) is not int or usage[k] < 0
                for k in ("prompt_tokens", "completion_tokens")
            )
        ):
            raise ValueError("模型、返回内容或用量不符合约定")
        return {
            "response": OutputLimit(reply) if limited else reply,
            "input_tokens": usage["prompt_tokens"],
            "output_tokens": usage["completion_tokens"],
            "latency": monotonic() - start,
        }


def _identifier(value: str) -> bool:
    return (
        isinstance(value, str)
        and bool(re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_]*", value))
        and not keyword.iskeyword(value)
    )


def _validate(action: dict) -> None:
    if not isinstance(action, dict) or set(action) != {"id", "func_name", "params"}:
        raise ValueError("工具调用字段无效")
    name, params = action["func_name"], action["params"]
    # The pinned integer_list_to_string writes to the host when given file_path.
    if (
        not isinstance(action["id"], str)
        or not _identifier(name)
        or not isinstance(params, dict)
        or not all(map(_identifier, params))
        or (name == "integer_list_to_string" and "file_path" in params)
    ):
        raise ValueError("拒绝工具调用")
    json.dumps(params, allow_nan=False)


def reference_steps(task: dict) -> list[dict]:
    """Validate even the references. The stock scorer executes them again."""
    steps = []
    for text in task["ground_truth"]:
        node = ast.parse(text.strip(), mode="eval").body
        if (
            not isinstance(node, ast.Call)
            or not isinstance(node.func, ast.Name)
            or node.args
        ):
            raise ValueError("参考轨迹中有无效调用")
        action = {
            "id": task["id"],
            "func_name": node.func.id,
            "params": {arg.arg: ast.literal_eval(arg.value) for arg in node.keywords},
        }
        _validate(action)
        steps.append(action)
    return steps


class Offline:
    def __init__(self, steps: list[list[dict]]):
        self.actions = (step for row in zip_longest(*steps) for step in row if step)

    def inference(self, messages: list[dict]) -> dict:
        return {
            "response": next(self.actions, DONE),
            "input_tokens": 0,
            "output_tokens": 0,
            "latency": 0,
        }


def _unique(pairs: list[tuple]) -> dict:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("重复的 JSON 字段")
    return result


class Calls:
    """Adapt validated JSON to stock ExtractManager's call and marker format."""

    def __init__(self, manager, steps: list[list[dict]]):
        self.manager = manager
        self.mark2func = manager.mark2func
        self.mark2id = manager.mark2id
        self.ids = {step["id"] for task in steps for step in task}
        # Match the stock runner's filtered function list across subtasks.
        self.tools = {step["func_name"] for task in steps for step in task}
        self.stop = "turn_limit"

    def input_extract(self, reply):
        if isinstance(reply, GuardStalled):
            self.stop = "guard_stalled"
            return None
        if isinstance(reply, GuardLimit):
            self.stop = "guard_limit"
            return None
        if isinstance(reply, OutputLimit):
            self.stop = "output_limit"
            return None
        try:
            action = (
                json.loads(reply, object_pairs_hook=_unique)
                if isinstance(reply, str)
                else reply
            )
            if action == DONE:
                self.stop = "all_completed"
                return None
            _validate(action)
            if action["id"] not in self.ids or action["func_name"] not in self.tools:
                raise ValueError("未知任务或工具")
        except ValueError:
            self.stop = "invalid_action"
            return None

        # Upstream interpolates strings into double quotes without escaping.
        # Give it a dict so no Python parser ever sees raw model output.
        params = {
            k: json.dumps(v, ensure_ascii=False)[1:-1] if isinstance(v, str) else v
            for k, v in action["params"].items()
        }
        extracted = self.manager.input_extract({**action, "params": params})
        if not extracted or not extracted.functions:
            raise RuntimeError("AsyncTool 未识别已验证的工具调用")
        return extracted
