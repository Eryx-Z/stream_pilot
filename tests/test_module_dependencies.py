"""Check import direction without loading optional adapters or running user code."""

import ast
from importlib.util import resolve_name
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1] / "src" / "streampilot"
# Each package can import its own modules and shared helpers such as _json.
DEPENDENCIES = {
    "execution": set(),
    "core": {"execution"},
    "providers": set(),
    "agent": {"execution", "providers"},
    "optimizations": {"agent", "providers"},
}
ORCHESTRATORS = {"runtime", "session", "AgentRuntime", "Session", "Agent"}


def _imports(node, package):
    if isinstance(node, ast.Import):
        for name in node.names:
            yield node.lineno, name.name
    elif isinstance(node, ast.ImportFrom):
        base = resolve_name("." * node.level + (node.module or ""), package)
        for name in node.names:
            yield node.lineno, f"{base}.{name.name}"
    else:
        children = ast.iter_child_nodes(node)
        if isinstance(node, ast.If) and ast.unparse(node.test) in (
            "TYPE_CHECKING",
            "typing.TYPE_CHECKING",
        ):
            children = node.orelse
        for child in children:
            yield from _imports(child, package)


def _allowed(source, name):
    root, _, rest = name.partition(".")
    if root != "streampilot":
        return True
    layer = source.parts[0]
    target, _, member = rest.partition(".")
    if target != layer and target not in DEPENDENCIES[layer]:
        return target.startswith("_")
    if target != "agent":
        return True
    module = member.partition(".")[0]
    # Optional adapters request previews from the protocol that owns the prompt.
    if layer == "optimizations" and (module == "context" or module.startswith("_")):
        return False
    # Session starts the runtime. Lower-level code must not import either.
    return (
        source.as_posix() in {"agent/__init__.py", "agent/session.py"}
        or module not in ORCHESTRATORS
    )


@pytest.mark.parametrize("layer", DEPENDENCIES)
def test_runtime_import_direction(layer):
    errors = []
    for path in sorted((ROOT / layer).rglob("*.py")):
        source = path.relative_to(ROOT)
        package = ".".join(("streampilot", *source.parent.parts))
        tree = ast.parse(path.read_bytes(), filename=str(path))
        for line, name in _imports(tree, package):
            if not _allowed(source, name):
                errors.append(f"{source}:{line} imports {name}")
    assert not errors, "\n".join(errors)
