"""Reconstructible, public provider declarations. Never open a file or connection."""

import platform
import re
from copy import deepcopy
from dataclasses import asdict
from datetime import date
from decimal import Decimal
from enum import Enum

from streampilot.core.journal import digest

from . import prompts
from .billing import Rates, amount, usd

LOCAL = "llama.cpp"
ROUTED = "llama.cpp-route"
LOCAL_SLOTS = (1, 4, 5, 6, 8)
API = "openai-responses"
MOCK = "mock-responses"
OPENAI = "https://api.openai.com/v1"
LEGACY_9B = "Qwen/Qwen3.5-9B"
SMALL = "Qwen/Qwen3.5-2B"
QWEN4 = "Qwen/Qwen4-35B-A3B"
MAIN = QWEN4
_PORTS = {LEGACY_9B: 18082, SMALL: 18083, QWEN4: 18084}
_QWEN4_SHARDS = (
    (
        "Qwen4-35B-A3B-Q4_K_M-00001-of-00003.gguf",
        "3541f3a49fa532033534566924d059f408365636fb0bb7e43743e3a1868e972c",
    ),
    (
        "Qwen4-35B-A3B-Q4_K_M-00002-of-00003.gguf",
        "5adee87dac6970b651dae0221d822f8ffbe99f3dbd49b9f654c750ae091a0634",
    ),
    (
        "Qwen4-35B-A3B-Q4_K_M-00003-of-00003.gguf",
        "70d8ede707bb6c36bdd91c3d728b76378e61a991177cdcc7b65bee70dde5f5e7",
    ),
)
_WEIGHTS = {
    LEGACY_9B: (
        "3885219b6810b007914f3a7950a8d1b469d598a5",
        "03b74727a860a56338e042c4420bb3f04b2fec5734175f4cb9fa853daf52b7e8",
    ),
    SMALL: (
        "f6d5376be1edb4d416d56da11e5397a961aca8ae",
        "aaf42c8b7c3cab2bf3d69c355048d4a0ee9973d48f16c731c0520ee914699223",
    ),
}
_BUILDS = {
    "x86_64": (
        "RTX 4060 Laptop",
        "12.8",
        "ac14777ad9b2a6c0ce716f14866042e13c4bc3b3f5b188df2f09057c150274ff",
    ),
    "aarch64": (
        "GB10",
        "13.0",
        "bd122b7c9983b1cdc1f12d44b8dfe20778ba3a7f78b4410ecb1ef62657ef6e99",
    ),
}


def loopback(base: str) -> str:
    if (
        not isinstance(base, str)
        or not (
            match := re.fullmatch(
                r"http://(?:127\.0\.0\.1|\[::1\]):([1-9][0-9]{0,4})/v1", base
            )
        )
        or int(match[1]) > 65535
    ):
        raise ValueError(
            "模型端点须使用本机回环地址、有效端口及 /v1，不可带凭据或查询参数"
        )
    return base


def default_endpoint(model: str) -> str:
    if model not in _PORTS:
        raise ValueError("本地模型未登记")
    return f"http://127.0.0.1:{_PORTS[model]}/v1"


class SlotDefault(Enum):
    """Distinguish an omitted width from an invalid explicit value such as None."""

    MODEL = "model"


def local(
    model: str,
    endpoint_hash: str,
    tokens: int,
    arch: str | None = None,
    *,
    parallel: int | SlotDefault = SlotDefault.MODEL,
) -> dict:
    if parallel is SlotDefault.MODEL:
        parallel = 6 if model == QWEN4 else 1
    slots = (1, 4, 6, 8) if model == QWEN4 else LOCAL_SLOTS
    if type(parallel) is not int or parallel not in slots:
        raise ValueError("本地模型并发数可选 " + "、".join(map(str, slots)))
    if type(tokens) is not int or not 1 <= tokens < 8192:
        raise ValueError("本地输出上限须为 1–8191 的整数")
    if arch is None:
        arch = platform.machine()
        if arch not in _BUILDS or platform.system() != "Linux":
            arch = "unspecified"
    if model == QWEN4:
        # Only the original ARM lab can declare Qwen4 for measurement.
        if arch != "aarch64":
            arch = "unspecified"
        elif endpoint_hash != digest(default_endpoint(model)):
            raise ValueError("Qwen4 实测配置须使用登记的本机端点")
        revision = "3491e7cd686ae33d406931faf76db98fc6cb9c06"
        weights = {
            "weights_repo": "ggml-org/Qwen4-35B-A3B-GGUF",
            "weight_shards": [
                {"file": filename, "sha256": checksum}
                for filename, checksum in _QWEN4_SHARDS
            ],
        }
    else:
        revision, checksum = _WEIGHTS[model]
        weights = {"weights_sha256": checksum}
    gpu, cuda, server = _BUILDS[arch] if arch != "unspecified" else (None, None, None)
    # Qwen3.5 single-slot declarations must stay byte-compatible with old archives.
    batching = {}
    if parallel > 1 or model == QWEN4:
        batching = {
            "total_context": 8192 * parallel,
            "scheduling": "fifo-refill-v1",
            "continuous_batching": True,
            "threads": 6,
            "batch_size": 1024,
            "ubatch_size": 512,
            "speculation": False,
        }
    return {
        "provider": LOCAL,
        "model": model,
        "revision": revision,
        "endpoint_hash": endpoint_hash,
        "transport": "chat-completions-sse",
        "max_output_tokens": tokens,
        "sampling": {"temperature": 0, "seed": 20261218},
        "price_version": "local-zero",
        "max_paid_usd": 0,
        "declared_lab": {
            "arch": arch,
            "gpu": gpu,
            "cuda": cuda,
            "server_sha256": server,
            **weights,
            "quantization": "Q4_K_M",
            "engine": "b13432",
            "commit": "34100709e7d87e4131c0ba1a641a486540993a85",
            "context": 8192,
            "slots": parallel,
            "thinking": False,
            "cache_prompt": False,
            **batching,
        },
        **prompts.identity(),
    }


def routed(small: dict, main: dict) -> dict:
    """Pin both local contracts, including their separate immutable weight identities."""
    for child, model in ((small, SMALL), (main, QWEN4)):
        if not isinstance(child, dict) or (
            child.get("provider") != LOCAL or child.get("model") != model
        ):
            raise ValueError("H3 只支持本地 Qwen3.5-2B 和 Qwen4-35B-A3B")
        validate(child)
    if small["prompt_version"] != main["prompt_version"]:
        raise ValueError("H3 的两个模型须共用提示版本")
    slots = small["declared_lab"]["slots"]
    if any(p["declared_lab"]["arch"] == "aarch64" for p in (small, main)) and (
        slots != 6
        or not all(
            p["declared_lab"]["arch"] == "aarch64"
            and p["endpoint_hash"] == digest(default_endpoint(p["model"]))
            for p in (small, main)
        )
    ):
        raise ValueError("H3 实测须同时使用登记的 GB10 六槽本机端点")
    if (
        slots not in (1, 6)
        or slots != main["declared_lab"]["slots"]
        or any(p["max_output_tokens"] != 1024 for p in (small, main))
    ):
        raise ValueError("H3 须共享 6 槽或使用单槽模拟，输出上限 1024")
    return {
        "provider": ROUTED,
        "model": "H3",
        "revision": "single-display-edit-v1",
        "small": deepcopy(small),
        "main": deepcopy(main),
        "declared_lab": {"slots": slots, "scheduling": "fifo-refill-v1"},
        "transport": "routed-chat-completions-sse",
        "sampling": deepcopy(main["sampling"]),
        "price_version": "local-zero",
        "max_paid_usd": 0,
        "max_output_tokens": 1024,
        **prompts.identity(main["prompt_version"]),
    }


def responses(
    provider: str,
    endpoint: str,
    tokens: int,
    rates: Rates | None,
    task: str,
    suite: str,
    ledger: str | None,
    rpm: int,
) -> dict:
    if provider not in (API, MOCK) or (provider == API) != (endpoint == digest(OPENAI)):
        raise ValueError("未登记的 Responses 目标")
    if type(tokens) is not int or not 16 <= tokens <= 128_000:
        raise ValueError("Responses 输出上限须为 16–128000 的整数")
    if type(rpm) is not int or not 1 <= rpm <= 60_000:
        raise ValueError("每分钟请求上限须为 1–60000 的整数")
    if ledger is not None and not re.fullmatch("[a-f0-9]{64}", ledger):
        raise ValueError("账本标识须为 SHA-256")
    if rates is not None and not isinstance(rates, Rates):
        raise ValueError("须显式冻结三项令牌单价")
    if rates and provider == API:
        try:
            if date.fromisoformat(rates.version).isoformat() != rates.version:
                raise ValueError
        except ValueError:
            raise ValueError("真实单价版本须为核对日 YYYY-MM-DD") from None
    return {
        "provider": provider,
        "model": "gpt-6.1-terra",
        "revision": "gpt-6.1-terra",
        "transport": "responses-json",
        "endpoint_hash": endpoint,
        "max_output_tokens": tokens,
        "sampling": {"reasoning": {"effort": "low"}},
        "unsupported": ["temperature", "seed", "first_token_ns"],
        "price_version": rates.version if rates else "unknown",
        "rates": asdict(rates) if rates else None,
        "max_request_usd": usd(rates.ceiling(tokens)) if rates else None,
        "max_paid_usd": amount(task),
        "suite_max_paid_usd": amount(suite),
        "ledger_hash": ledger,
        "requests_per_minute": rpm,
        **prompts.identity(),
    }


def validate(profile: dict) -> None:
    """Rebuild the closed public contract, using the original host declaration."""
    try:
        if profile["provider"] == ROUTED:
            if digest(profile) != digest(routed(profile["small"], profile["main"])):
                raise ValueError
            return
        endpoint = profile["endpoint_hash"]
        if not re.fullmatch("[0-9a-f]{64}", endpoint):
            raise ValueError
        if profile["provider"] == LOCAL:
            arch = profile["declared_lab"]["arch"]
            if not isinstance(arch, str):
                raise ValueError
            expected = local(
                profile["model"],
                endpoint,
                profile["max_output_tokens"],
                arch,
                parallel=profile["declared_lab"]["slots"],
            )
        else:
            expected = responses(
                profile["provider"],
                endpoint,
                profile["max_output_tokens"],
                Rates(**profile["rates"]) if profile["rates"] else None,
                profile["max_paid_usd"],
                profile["suite_max_paid_usd"],
                profile["ledger_hash"],
                profile["requests_per_minute"],
            )
        # Reconstruct the pinned prompt and schema, including older archives.
        expected.update(prompts.identity(profile["prompt_version"]))
        if digest(profile) != digest(expected):
            raise ValueError
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ValueError("模型配置、提示版本或传输参数未登记") from None


def measured(profile: dict) -> bool:
    try:
        validate(profile)
    except ValueError:
        return False
    if profile["provider"] == ROUTED:
        return (
            profile["declared_lab"]["slots"] == 6
            and profile["small"]["declared_lab"]["arch"] == "aarch64"
            and measured(profile["small"])
            and measured(profile["main"])
        )
    if profile["provider"] != LOCAL:
        return (
            profile["provider"] == API
            and profile["rates"] is not None
            and bool(profile["ledger_hash"])
            and min(Decimal(profile[k]) for k in ("max_paid_usd", "suite_max_paid_usd"))
            >= Decimal(profile["max_request_usd"])
        )
    return profile["declared_lab"]["arch"] in _BUILDS and profile[
        "endpoint_hash"
    ] == digest(default_endpoint(profile["model"]))
