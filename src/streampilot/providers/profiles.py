"""Reconstructible, public provider declarations. Never open a file or connection."""

import platform
import re
from dataclasses import asdict
from datetime import date
from decimal import Decimal

from streampilot.core.journal import digest

from . import prompts
from .billing import Rates, amount, usd

LOCAL = "llama.cpp"
LOCAL_SLOTS = (1, 4, 5, 6, 8)
API = "openai-responses"
MOCK = "mock-responses"
OPENAI = "https://api.openai.com/v1"
MAIN = "Qwen/Qwen3.5-9B"
SMALL = "Qwen/Qwen3.5-2B"
_WEIGHTS = {
    MAIN: (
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
    return "http://127.0.0.1:" + ("18083" if model == SMALL else "18082") + "/v1"


def local(
    model: str,
    endpoint_hash: str,
    tokens: int,
    arch: str | None = None,
    *,
    parallel: int = 1,
) -> dict:
    if type(parallel) is not int or parallel not in LOCAL_SLOTS:
        raise ValueError("本地模型并发数须为 1、4、5、6 或 8")
    if type(tokens) is not int or not 1 <= tokens < 8192:
        raise ValueError("本地输出上限须为 1–8191 的整数")
    if arch is None:
        arch = platform.machine()
        if arch not in _BUILDS or platform.system() != "Linux":
            arch = "unspecified"
    revision, weights = _WEIGHTS[model]
    gpu, cuda, server = _BUILDS[arch] if arch != "unspecified" else (None, None, None)
    # Keep single-slot declarations byte-compatible with existing archives.
    batching = {}
    if parallel > 1:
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
            "weights_sha256": weights,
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
        if digest(profile) != digest(expected):
            raise ValueError
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ValueError("模型配置、提示版本或传输参数未登记") from None


def measured(profile: dict) -> bool:
    try:
        validate(profile)
    except ValueError:
        return False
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
