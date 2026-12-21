"""Structural checks for the supported subset of public read declarations."""

from collections.abc import Callable

from streampilot.agent.protocol import JSON, freeze

type Check = Callable[[JSON, tuple], dict | None]
_TYPES = {
    "object": (dict,),
    "array": (list,),
    "string": (str,),
    "integer": (int,),
    "number": (int, float),
    "boolean": (bool,),
    "null": (type(None),),
}
_KEYS = {
    "type",
    "enum",
    "required",
    "properties",
    "items",
    "additionalProperties",
    "description",
    "title",
    "examples",
    "default",
}


def compile_check(schema: dict) -> Check:
    """Compile once. Reject unsupported keywords instead of silently dropping rules."""
    if not isinstance(schema, dict) or schema.keys() - _KEYS:
        raise ValueError("unsupported read schema")
    kinds = schema.get("type", list(_TYPES))
    if isinstance(kinds, str):
        kinds = [kinds]
    if (
        not isinstance(kinds, list)
        or not kinds
        or any(not isinstance(k, str) or k not in _TYPES for k in kinds)
    ):
        raise ValueError("invalid read type")
    accepted = tuple(t for kind in kinds for t in _TYPES[kind])
    props = schema.get("properties", {})
    required = schema.get("required", [])
    extra = schema.get("additionalProperties", True)
    if (
        not isinstance(props, dict)
        or not isinstance(required, list)
        or any(not isinstance(k, str) for k in required)
        or type(extra) is not bool
    ):
        raise ValueError("invalid read object declaration")
    fields = {k: compile_check(v) for k, v in props.items()}
    item = compile_check(schema["items"]) if "items" in schema else None
    choices = None
    if "enum" in schema:
        if not isinstance(schema["enum"], list) or not schema["enum"]:
            raise ValueError("invalid read enum")
        choices = {freeze(v) for v in schema["enum"]}

    def check(value, path=()):
        if type(value) not in accepted:
            return {"code": "type", "path": list(path), "expected": kinds}
        if choices is not None and freeze(value) not in choices:
            return {"code": "enum", "path": list(path)}
        if isinstance(value, dict):
            for key in required:
                if key not in value:
                    return {"code": "required", "path": [*path, key]}
            for key, child in value.items():
                if key in fields:
                    if error := fields[key](child, (*path, key)):
                        return error
                elif not extra:
                    return {"code": "additionalProperties", "path": list(path)}
        if item and isinstance(value, list):
            for i, child in enumerate(value):
                if error := item(child, (*path, i)):
                    return error
        return None

    return check
