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


def _imports(node, package, *, include_types=False):
    if isinstance(node, ast.Import):
        for name in node.names:
            yield node.lineno, name.name
    elif isinstance(node, ast.ImportFrom):
        base = resolve_name("." * node.level + (node.module or ""), package)
        for name in node.names:
            yield node.lineno, f"{base}.{name.name}"
    else:
        children = ast.iter_child_nodes(node)
        if (
            not include_types
            and isinstance(node, ast.If)
            and ast.unparse(node.test)
            in (
                "TYPE_CHECKING",
                "typing.TYPE_CHECKING",
            )
        ):
            children = node.orelse
        for child in children:
            yield from _imports(child, package, include_types=include_types)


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


# Older distributions shared the SDK's namespace, even within execution/.
EXPERIMENT_MODULES = {
    "streampilot_benchmarks",
    "eval",
    "reports",
    "packages.benchmarks",
    "streampilot._identity",
    "streampilot.adapters",
    "streampilot.asynctool",
    "streampilot.benchmarks",
    "streampilot.contrast",
    "streampilot.evaluation",
    "streampilot.execution.decisions",
    "streampilot.execution.inbox",
    "streampilot.ib_shopping",
    "streampilot.planning",
    "streampilot.swe_shift",
}


def test_sdk_has_no_experiment_imports_or_probes():
    errors = []
    for path in sorted(ROOT.rglob("*.py")):
        source = path.relative_to(ROOT)
        package = ".".join(("streampilot", *source.parent.parts))
        tree = ast.parse(path.read_bytes(), filename=str(path))
        names = list(_imports(tree, package, include_types=True))
        # Also catch literal module names in import_module, find_spec and python -m.
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and node.args:
                func = ast.unparse(node.func).split(".")[-1]
                if func in {"import_module", "find_spec", "__import__"}:
                    arg = node.args[0]
                    if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                        names.append((node.lineno, resolve_name(arg.value, package)))
            if isinstance(node, (ast.List, ast.Tuple)):
                for flag, arg in zip(node.elts, node.elts[1:]):
                    if (
                        isinstance(flag, ast.Constant)
                        and flag.value == "-m"
                        and isinstance(arg, ast.Constant)
                        and isinstance(arg.value, str)
                    ):
                        names.append((arg.lineno, arg.value))
        for line, name in names:
            if name in EXPERIMENT_MODULES or name.startswith(
                tuple(module + "." for module in EXPERIMENT_MODULES)
            ):
                errors.append(f"{source}:{line} references {name}")
    assert not errors, "\n".join(errors)


def test_sdk_metadata_does_not_require_the_experiment_checkout():
    project = ROOT.parents[1]
    for name in ("pyproject.toml", "uv.lock"):
        assert "benchmark" not in (project / name).read_text().lower()
    assert "extend_path" not in (ROOT / "__init__.py").read_text()
