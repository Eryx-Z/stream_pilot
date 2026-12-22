"""Expand an explicit read reference once, before dispatch and authorization."""

from copy import deepcopy

from streampilot.agent.protocol import ToolCall, checked


class References:
    hint = (
        '\nFor an exact copy into a field allowing "$ref", prefer '
        '{"$ref":"m1.t1"} in place of the value. Use the actual call_id '
        "of the successful prerequisite in the current receipts. "
        "Never use a reference for a transformation."
    )

    def __init__(self, protocol, steps):
        self.protocol = protocol
        self.supports_append = getattr(protocol, "supports_append", False)
        self.links = []
        for step in steps.values():
            if step.into:
                if step.into[0] in step.match:
                    raise ValueError("reference destination overlaps a selector")
                self.links.append((step, steps[step.after]))

    def bind(self, model, tools, *, instructions, reuse, write):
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
                    {
                        "type": "object",
                        "properties": {"$ref": {"type": "string"}},
                        "required": ["$ref"],
                        "additionalProperties": False,
                    },
                ]
        generate = self.protocol.bind(
            model,
            tools,
            reuse=reuse,
            write=write,
            instructions=instructions,
        )

        async def run(turn):
            stream = generate(deepcopy(turn))
            try:
                async for frame in stream:
                    if type(frame) is ToolCall:
                        frame = self.expand(checked(frame), turn.receipts)
                    yield frame
            finally:
                if hasattr(stream, "aclose"):
                    await stream.aclose()

        return run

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
            value = parent.get(key) if isinstance(parent, dict) else None
            if not isinstance(value, dict) or value.keys() != {"$ref"}:
                return call
            for receipt in receipts:
                if (
                    receipt.call_id == value["$ref"]
                    and receipt.error is None
                    and source.matches(receipt.call)
                ):
                    parent[key] = receipt.value
                    return call
            raise ValueError("unavailable prerequisite reference")
        return call
