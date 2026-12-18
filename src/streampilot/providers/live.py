"""Lazy planners. Construction, manifest validation and offline replay never connect."""

import asyncio
import re
import time
from collections.abc import Callable
from copy import deepcopy
from decimal import Decimal
from hashlib import sha256
from pathlib import Path

from streampilot.core.journal import digest, uid
from streampilot.execution.semantic import ProviderError, Telemetry

from . import profiles, prompts, transport, validation
from .billing import Ledger, Rates, acquire, check_price, cleanup
from .spec import PinnedFactory, Provider


class _Planner:
    def __init__(
        self,
        profile: dict,
        base: str,
        ledger: Ledger | None = None,
        key_loader: Callable[[], str] | None = None,
    ):
        self.profile_id = digest(profile)
        self.provider = profile["provider"]
        self.model = profile["model"]
        self._profile = profile
        self._base = base
        self._scope = uid()
        self._ledger = ledger
        self._key_loader = key_loader

    async def _responses(
        self, body: dict, telemetry: Telemetry, deadline: asyncio.Timeout
    ) -> str:
        profile = self._profile
        limits = [
            Decimal(profile[name]) for name in ("max_paid_usd", "suite_max_paid_usd")
        ]
        if not min(limits):
            raise ProviderError("BUDGET_EXHAUSTED")
        if not profile["rates"]:
            raise ProviderError("PRICE_UNKNOWN")
        if min(limits) < Decimal(profile["max_request_usd"]):
            raise ProviderError("BUDGET_EXHAUSTED")
        ledger = self._ledger
        if not ledger:
            raise ProviderError("REQUEST_DENIED")
        key = None
        if self.provider == profiles.API:
            check_price(profile)
            try:
                key = self._key_loader() if self._key_loader else None
            except Exception:  # noqa: BLE001 - redact even third-party credential errors
                raise ProviderError("REQUEST_DENIED") from None
            if not isinstance(key, str) or not re.fullmatch(
                r"[a-zA-Z0-9_\-.]{1,512}", key
            ):
                raise ProviderError("REQUEST_DENIED")
        telemetry.authorize_send()
        if telemetry.billing_scope is None:
            telemetry.billing_scope = self._scope
        scope = telemetry.billing_scope
        wire = digest(body)
        body_hash = sha256(prompts.serialize(body)).hexdigest()
        permit = await acquire(
            lambda stopped: ledger.reserve(scope, wire, body_hash, stopped),
            ledger.cancel,
            deadline=deadline,
        )
        try:
            telemetry.usage(
                reservation_id=permit.id, reserved_usd=profile["max_request_usd"]
            )
            return await transport.post(
                self._base,
                profile,
                body,
                telemetry,
                api_key=key,
                permit=permit,
                deadline=deadline,
            )
        except BaseException:
            # Includes cancellation and preflight errors. If HTTP took ownership
            # the original permit has already been invalidated by the ledger.
            await cleanup(lambda: ledger.cancel(permit), deadline=deadline)
            raise

    async def propose(
        self, snapshot: dict, revisions: list[dict], budget: dict
    ) -> dict:
        return await self.propose_with_telemetry(
            snapshot, revisions, budget, telemetry=Telemetry(time.monotonic_ns)
        )

    async def propose_with_telemetry(
        self,
        snapshot: dict,
        revisions: list[dict],
        budget: dict,
        *,
        telemetry: Telemetry,
    ) -> dict:
        profile = self._profile
        telemetry.queued_ns = telemetry.clock()
        telemetry.usage(
            model_id=self.model,
            revision=profile["revision"],
            price_version=profile["price_version"],
            wire_sends=0,
            cost_usd="0",
        )
        limit = budget.get("max_requests")
        remaining = budget.get("remaining_requests", limit)
        retry = budget.get("retry_index")
        if (
            type(limit) is not int
            or type(remaining) is not int
            or not 0 < remaining <= limit
            or type(retry) is not int
            or not 0 <= retry <= min(2, limit - 1)
        ):
            raise ProviderError("BUDGET_EXHAUSTED")
        body = prompts.body(profile, snapshot, revisions, budget)
        try:
            async with asyncio.timeout(budget["timeout_s"]) as deadline:
                if self.provider == profiles.LOCAL:
                    raw = await transport.post(self._base, profile, body, telemetry)
                else:
                    raw = await self._responses(body, telemetry, deadline)
        except TimeoutError:
            raise ProviderError("MODEL_TIMEOUT") from None
        return validation.proposal(raw, snapshot)


def local_provider(
    *,
    small: bool = False,
    qwen4: bool = False,
    legacy_9b: bool = False,
    base_url: str | None = None,
    max_output_tokens: int = 1024,
    parallel: int | profiles.SlotDefault = profiles.SlotDefault.MODEL,
) -> Provider:
    """Use the local main planner unless one registered model is selected."""
    flags = (small, qwen4, legacy_9b)
    if any(type(flag) is not bool for flag in flags):
        raise ValueError("本机模型规格须用布尔值选择")
    if sum(flags) > 1:
        raise ValueError("只能选择一个本机模型")
    model = profiles.MAIN
    if small:
        model = profiles.SMALL
    elif legacy_9b:
        model = profiles.LEGACY_9B
    elif qwen4:
        model = profiles.QWEN4
    base = (
        profiles.default_endpoint(model)
        if base_url is None
        else profiles.loopback(base_url)
    )
    arch = None if base_url is None else "unspecified"
    profile = profiles.local(
        model, digest(base), max_output_tokens, arch, parallel=parallel
    )
    factory = PinnedFactory(digest(profile), lambda: _Planner(deepcopy(profile), base))
    return Provider(deepcopy(profile), factory)


def responses_provider(
    *,
    base_url: str | None = None,
    rates: Rates | None = None,
    max_paid_usd: str = "0",
    suite_max_paid_usd: str = "0",
    ledger: Path | None = None,
    max_output_tokens: int = 1024,
    requests_per_minute: int = 60,
    key_loader: Callable[[], str] | None = None,
) -> Provider:
    """A base URL is exclusively for credential-free loopback simulations."""
    remote = base_url is None
    if not remote and key_loader is not None:
        raise ValueError("本机模拟服务禁止使用凭据")
    base = profiles.OPENAI if remote else profiles.loopback(base_url)
    path = Path(ledger).absolute() if ledger is not None else None
    profile = profiles.responses(
        profiles.API if remote else profiles.MOCK,
        digest(base),
        max_output_tokens,
        rates,
        max_paid_usd,
        suite_max_paid_usd,
        digest(str(path)) if path else None,
        requests_per_minute,
    )
    accounting = Ledger(path, profile) if path else None
    return Provider(
        deepcopy(profile), lambda: _Planner(profile, base, accounting, key_loader)
    )
