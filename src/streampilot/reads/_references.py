"""Expand an explicit read reference once, before dispatch and authorization."""

from streampilot.agent.protocol import Receipt, ToolCall, checked, detach


def _marker_schema(key, schema):
    return {
        "type": "object",
        "properties": {key: schema},
        "required": [key],
        "additionalProperties": False,
    }


def _marker(value, key):
    return isinstance(value, dict) and value.keys() == {key}


class References:
    hint = (
        '\nFor an exact copy into a field allowing "$ref", prefer '
        '{"$ref":"m1.t1"} in place of the value. Use the actual call_id '
        "of the successful prerequisite in the current receipts. "
        "If several match, an explicit reference is required. "
        'Use {"$literal":{"$ref":"..."}} for a literal $ref object. '
        "Never use a reference for a transformation."
    )

    def __init__(self, steps):
        self.links = []
        for step in steps.values():
            if step.into:
                if step.into[0] in step.match:
                    raise ValueError("reference destination overlaps a selector")
                self.links.append((step, steps[step.after]))
        self.sources = {source.tool for _, source in self.links}

    def declare(self, tools):
        # Only the detached proposal catalog accepts a marker. The application
        # schema, authorization callback and executor see ordinary JSON values.
        schemas = {t["name"]: t["parameters"] for t in tools}
        # Disjoint selectors can share a schema. Wrap children before their
        # parents so adding anyOf never hides a path we still need to visit.
        paths = {(s.tool, s.into) for s, _ in self.links}
        for name, path in sorted(paths, key=lambda pair: (-len(pair[1]), pair)):
            node = schemas[name]
            for key in path:
                node = node.get("properties", {}).get(key) if node else None
            if node is not None:
                literal = node.copy()
                node.clear()
                node["anyOf"] = [
                    literal,
                    _marker_schema("$ref", {"type": "string"}),
                    _marker_schema("$literal", _marker_schema("$ref", {})),
                ]

    async def stream(self, generate, turn):
        # The model already owns a private turn. Isolate only the successful
        # sources that may be referenced, leaving historical receipts alone.
        sources = tuple(
            Receipt(r.call_id, checked(r.call), detach(r.value, sort_keys=False))
            for r in turn.receipts
            if r.error is None and r.call.name in self.sources
        )
        stream = generate(turn)
        try:
            async for frame in stream:
                if type(frame) is ToolCall:
                    frame = self.expand(checked(frame), sources)
                yield frame
        finally:
            if hasattr(stream, "aclose"):
                await stream.aclose()

    def expand(self, call, receipts):
        for dest, source in self.links:
            if not dest.matches(call):
                continue
            parent = call.arguments
            for key in dest.into[:-1]:
                if not isinstance(parent, dict):
                    return call
                parent = parent.get(key)
            key = dest.into[-1]
            if not isinstance(parent, dict) or key not in parent:
                return call
            value = parent[key]
            matches = [r for r in receipts if source.matches(r.call)]
            if _marker(value, "$ref"):
                for receipt in matches:
                    if receipt.call_id == value["$ref"]:
                        parent[key] = receipt.value
                        return call
                raise ValueError("unavailable prerequisite reference")
            if len(matches) > 1:
                raise ValueError("ambiguous prerequisite reference")
            # A source that itself contains a $literal wrapper must pass unchanged.
            if (
                matches
                and _marker(matches[0].value, "$ref")
                and _marker(value, "$literal")
            ):
                parent[key] = value["$literal"]
            return call
        return call
