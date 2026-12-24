"""H3. One public, fully matched display edit may start on the smaller model."""

import re
import time
from copy import deepcopy

from streampilot.core.journal import digest
from streampilot.execution.semantic import (
    _REOBSERVE,
    InvalidOutput,
    ProviderError,
    Telemetry,
)
from streampilot.planning.catalog import Catalog
from streampilot.planning.goals import goal

from . import profiles
from .live import _Planner
from .spec import PinnedFactory, Provider

_METRICS = {
    "营收": "revenue",
    "营业收入": "revenue",
    "毛利率": "gross_margin",
    "营收同比": "revenue_yoy",
    "营业收入同比": "revenue_yoy",
}
_YEAR = re.compile(
    r"(?:(?:明细)?(?:仅|只)(?:展示|显示|保留|列出|留|看)"
    r"|(?P<label>(?:展示|显示|明细)(?:年份|年|财年)(?:改为|改成|设为|设置为|调整为))"
    r"|(?P<add>再展示|多展示|额外展示|增加展示))"
    r"\s*(?P<fy>[1-9][0-9]{3})\s*(?P<unit>财年|年)?(?:的?明细)?"
)
_METRIC = re.compile(
    r"(?:(?P<add>新增|增加|加上|添加|补充|加|再显示|也显示)"
    r"|删除|取消展示|不再展示|不再显示|移除|去掉|隐藏)\s*(?P<name>\w+)"
    r"|(?P<remove>\w+?)\s*(?:去掉|移除|删除|隐藏)"
)


def _edit(text: str, catalog: Catalog, entities: dict) -> dict | None:
    # Match the *whole* sentence and every possible registered name. An extra
    # clause or two possible subjects cannot be resolved by model confidence.
    matches = []
    for alias, company in catalog.names.items():
        match = re.fullmatch(
            r"(?:(?:请|麻烦)\s*)?(?:(?:给|为|把|将)\s*)?"
            + re.escape(alias)
            + r"\s*(?:的\s*)?(.+)",
            text.strip().removesuffix("。").casefold(),
        )
        if match:
            matches.append((company, match[1]))
    if len(matches) != 1 or matches[0][0] not in entities:
        return None
    company, body = matches[0]
    detail = entities[company]
    years = detail["display_years"]
    metrics = detail["metrics"]
    if year := _YEAR.fullmatch(body):
        if not (year["label"] or year["unit"]):
            return None
        fy = int(year["fy"])
        target = sorted([*years, fy]) if year["add"] else [fy]
        if target == years or len(set(target)) != len(target):
            return None
        years = target
        change = {"op": "set_years", "entity": company, "years": years}
    elif metric := _METRIC.fullmatch(body):
        name = _METRICS.get(metric["name"] or metric["remove"])
        add = bool(metric["add"])
        if not name or (name in metrics) == add or not add and len(metrics) == 1:
            return None
        if add:
            metrics = [*metrics, name]
        change = {
            "op": "add_metric" if add else "remove_metric",
            "entity": company,
            "metric": name,
        }
    else:
        return None
    required = set(years)
    if "revenue_yoy" in metrics:
        required.update(y - 1 for y in years)
    return change if required <= catalog.years[company] else None


def _intent(snapshot: dict, revisions: list[dict]) -> tuple[dict | None, str]:
    try:
        if (
            snapshot.keys()
            != {
                "schema_version",
                "plan_version",
                "accepted_rev",
                "applied_rev",
                "goal",
                "unit",
                "as_of",
                "catalog",
                "aliases",
                "strategy",
                "validation_errors",
            }
            or not isinstance(snapshot["catalog"], list)
            or any(
                row.keys() != {"id", "company", "fy", "version"}
                for row in snapshot["catalog"]
            )
        ):
            return None, "INVALID_CONTEXT"
        if snapshot["strategy"] != "patch":
            return None, "NON_PATCH"
        if snapshot["validation_errors"] != []:
            return None, "RETRY"
        if (
            not snapshot["goal"]
            or not snapshot["plan_version"]
            or not snapshot["applied_rev"]
        ):
            return None, "INITIAL"
        if (
            not isinstance(revisions, list)
            or len(revisions) != 1
            or revisions[0].keys() != {"revision", "text"}
        ):
            return None, "REVISION_WINDOW"
        revision = revisions[0]
        versions = [
            snapshot[k] for k in ("accepted_rev", "applied_rev", "plan_version")
        ]
        if (
            type(snapshot["schema_version"]) is not int
            or snapshot["schema_version"] != 1
            or any(
                type(n) is not int or n <= 0 for n in (*versions, revision["revision"])
            )
            or snapshot["accepted_rev"] != snapshot["applied_rev"] + 1
            or revision["revision"] != snapshot["accepted_rev"]
            or not isinstance(revision["text"], str)
            or len(revision["text"]) > 128
        ):
            return None, "REVISION_WINDOW"
        catalog = Catalog(
            {
                "reports": snapshot["catalog"],
                "unit": snapshot["unit"],
                "as_of": snapshot["as_of"],
            },
            grants={},
        )
        current = goal(snapshot["goal"], catalog, "$.goal")
        if snapshot["aliases"] != catalog.names or digest(current) != digest(
            snapshot["goal"]
        ):
            return None, "INVALID_CONTEXT"
        if change := _edit(revision["text"], catalog, current["entities"]):
            reason = (
                "DISPLAY_YEAR" if change["op"] == "set_years" else change["op"].upper()
            )
            return change, reason
        return None, "UNVERIFIED_EDIT"
    except (KeyError, TypeError, ValueError, AttributeError, IndexError):
        return None, "INVALID_CONTEXT"


def choose(snapshot: dict, revisions: list[dict]) -> tuple[str, str]:
    change, reason = _intent(snapshot, revisions)
    return ("small" if change else "main"), reason


def approve(snapshot: dict, revisions: list[dict], proposal: dict) -> tuple[bool, str]:
    """An exact typed envelope binds the sole operation and excludes extra fields."""
    change, reason = _intent(snapshot, revisions)
    if not change:
        return False, reason
    expected = {
        "proposals": [
            {
                "schema_version": 1,
                "base_plan_version": snapshot["plan_version"],
                "through_rev": snapshot["accepted_rev"],
                "strategy": "patch",
                "changes": [change],
            }
        ]
    }
    try:
        if digest(expected) == digest(proposal):
            return True, "EXACT_EDIT"
        if proposal["proposals"][0].get("strategy") == "clarify":
            return False, "SMALL_CLARIFY"
    except (
        KeyError,
        TypeError,
        IndexError,
        ValueError,
        AttributeError,
        RecursionError,
    ):
        pass
    return False, "SMALL_MISMATCH"


def recoverable(code: str, *, transport: bool) -> bool:
    """The coordinator separately checks authority, deadline and remaining attempts."""
    if not transport:
        return code not in _REOBSERVE
    return code in {
        "MODEL_TIMEOUT",
        "MODEL_REFUSAL",
        "INCOMPLETE_RESPONSE",
        "OUTPUT_LIMIT",
        "PROVIDER_ERROR",
        "MODEL_UNAVAILABLE",
        "USAGE_MISSING",
        "RATE_LIMIT",
    }


def assignment(snapshot: dict, revisions: list[dict], index: int) -> dict:
    """The correction slot is either an upgrade or a main-model repair."""
    first = {**snapshot, "validation_errors": []} if index else snapshot
    target, reason = choose(first, revisions)
    upgrade = index == 1 and target == "small"
    if index:
        target = "main"
        reason = "FULL_FALLBACK" if index == 2 else "UPGRADE" if upgrade else "REPAIR"
    return {
        "route": target,
        "route_reason": reason,
        "upgrade": upgrade,
        "model": profiles.SMALL if target == "small" else profiles.QWEN4,
        "provider": profiles.LOCAL,
    }


class _Router:
    provider = profiles.ROUTED
    model = "H3"
    routed = True

    def __init__(self, profile: dict, factories: dict[str, PinnedFactory]):
        self.profile_id = digest(profile)
        self._planners: dict[str, _Planner] = {}
        for name, factory in factories.items():
            planner = factory()
            if type(planner) is not _Planner or planner.profile_id != digest(
                profile[name]
            ):
                raise ProviderError("PROFILE_MISMATCH")
            self._planners[name] = planner

    async def propose(
        self, snapshot: dict, revisions: list[dict], budget: dict
    ) -> dict | InvalidOutput:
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
    ) -> dict | InvalidOutput:
        target = assignment(snapshot, revisions, budget["retry_index"])["route"]
        reply = await self._planners[target].propose_with_telemetry(
            snapshot, revisions, budget, telemetry=telemetry
        )
        if target == "small":
            ok, reason = approve(snapshot, revisions, reply)
            if not ok:
                return InvalidOutput(reason, "$.proposals", structured=True)
        return reply


def routed_provider(small: Provider, main: Provider) -> Provider:
    """Compose immutable local declarations without constructing either planner."""
    factories = {}
    for name, child in (("small", small), ("main", main)):
        if (
            not isinstance(child, Provider)
            or not isinstance(child.factory, PinnedFactory)
            or child.profile_id != digest(child.profile)
        ):
            raise ValueError("H3 必须使用已登记且与本地适配器一致的模型配置")
        factories[name] = child.factory
    profile = profiles.routed(small.profile, main.profile)
    factory = PinnedFactory(digest(profile), lambda: _Router(profile, factories))
    return Provider(deepcopy(profile), factory)
