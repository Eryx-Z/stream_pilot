"""Both the installed adapters and the checkout runners use public SDK imports."""

import ast
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[3]


def _import_names(node):
    if isinstance(node, ast.Import):
        for alias in node.names:
            yield alias.name
    elif isinstance(node, ast.ImportFrom) and not node.level:
        for alias in node.names:
            yield f"{node.module}.{alias.name}"


@pytest.mark.parametrize(
    "folder",
    ["packages/benchmarks/src", "eval", "packages/benchmarks/tests", "tests/support"],
)
def test_no_private_sdk_imports(folder):
    errors = []
    for path in sorted((REPO / folder).rglob("*.py")):
        tree = ast.parse(path.read_bytes(), filename=str(path))
        for node in ast.walk(tree):
            for name in _import_names(node):
                if name.startswith("streampilot.") and "._" in name:
                    errors.append(
                        f"{path.relative_to(REPO)}:{node.lineno} imports {name}"
                    )
    assert not errors, "\n".join(errors)
