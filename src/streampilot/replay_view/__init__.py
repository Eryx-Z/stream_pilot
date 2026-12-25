"""Build a portable, read-only view of independently checked observations."""

from collections.abc import Mapping
from pathlib import Path

from ._html import page

__all__ = ["render_agent"]


def render_agent(groups: Mapping[str, Mapping[str, str | bytes]]) -> str:
    """Compare named dump_trace recordings. No tools, prompts or model are required."""
    from .agent import project_group

    runs = [project_group(name, group) for name, group in groups.items()]
    return page(Path(__file__).parent, runs, "agent.html", ("agent.css", "agent.js"))
