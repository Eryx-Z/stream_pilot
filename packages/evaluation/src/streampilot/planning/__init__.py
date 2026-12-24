"""Synthetic financial report planning."""

from pkgutil import extend_path

__path__ = extend_path(__path__, __name__)

from .catalog import observation
from .compiler import compile_plan
from .goals import normalize_goal
from .graph import read_eligible, validate_graph
from .proposals import Clarification
from .schema import proposal_schema
from .validation import ProposalError, parse_proposal

__all__ = [
    "Clarification",
    "ProposalError",
    "compile_plan",
    "normalize_goal",
    "observation",
    "parse_proposal",
    "proposal_schema",
    "read_eligible",
    "validate_graph",
]
