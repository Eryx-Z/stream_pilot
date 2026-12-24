"""Build a portable, read-only view of independently checked observations."""

from collections.abc import Mapping
from importlib.util import find_spec
from pathlib import Path
from pkgutil import extend_path

from ._html import page

__path__ = extend_path(__path__, __name__)
__all__ = ["render_agent"]

if find_spec(f"{__name__}.projection") is not None:
    from ._reports import load_runs, render, render_delivery, write
    from .projection import project

    __all__ += ["load_runs", "project", "render", "render_delivery", "write"]


def render_agent(groups: Mapping[str, Mapping[str, str | bytes]]) -> str:
    """Compare named dump_trace recordings. No tools, prompts or model are required."""
    from .agent import project_group

    runs = [project_group(name, group) for name, group in groups.items()]
    return page(Path(__file__).parent, runs, "agent.html", ("agent.css", "agent.js"))
