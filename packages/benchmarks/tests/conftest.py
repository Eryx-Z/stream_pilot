"""Use the SDK's shared model doubles when exercising the optional integrations."""

import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[3] / "tests"))

from support.clock import advance_loop

__all__ = ["advance_loop"]
