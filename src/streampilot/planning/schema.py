"""A closed wire subset of the direct §5.1 proposals, suitable for model grammars."""

from .catalog import UNITS
from .goals import METRICS
from .proposals import OPS, PAYLOADS


def _object(**properties: dict) -> dict:
    return {
        "type": "object",
        "properties": properties,
        "additionalProperties": False,
        "required": list(properties),
    }


def _enum(*items: str) -> dict:
    return {"type": "string", "enum": list(items)}


def _array(items: dict) -> dict:
    return {"type": "array", "items": items}


def proposal_schema(strategy: str | None = None) -> dict:
    """Return a fresh strict object schema. The compiler still validates all semantics."""
    if strategy not in (None, "replace", "patch"):
        raise ValueError("策略只能是 replace 或 patch")
    symbol = {"type": "string"}
    integer = {"type": "integer"}
    units = _enum(*UNITS)
    metric = _enum(*METRICS)
    years = _array(integer)
    summary = _object(
        metric=_enum("mean_revenue"),
        members={"type": ["array", "null"], "items": symbol},
        fy={"type": ["integer", "null"]},
    )
    goal = _object(
        entities=_array(
            _object(entity=symbol, display_years=years, metrics=_array(metric))
        ),
        summary=summary,
        unit=units,
    )
    fields = {
        "entity": symbol,
        "from": symbol,
        "to": symbol,
        "years": years,
        "metric": metric,
        "metrics": _array(metric),
        "inherit": _array(_enum("display_years", "metrics")),
        "summary": summary,
        "unit": units,
    }
    operations = [
        _object(op=_enum(op), **{key: fields[key] for key in names})
        for op, names in OPS.items()
    ]
    payloads = {
        "goal": goal,
        "changes": _array({"anyOf": operations}),
        "question": {"type": "string"},
    }
    variants = [
        _object(
            schema_version={"type": "integer", "enum": [1]},
            base_plan_version=integer,
            through_rev=integer,
            strategy=_enum(kind),
            **{key: payloads[key]},
        )
        for kind, key in PAYLOADS.items()
        if strategy is None or kind in (strategy, "clarify")
    ]
    return _object(proposals=_array({"anyOf": variants}))
