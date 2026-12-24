"""Local concurrency options shared by the CLI and provider profiles."""

from enum import Enum

LOCAL_SLOTS = (1, 4, 5, 6, 8)


class SlotDefault(Enum):
    """Distinguish an omitted width from an invalid explicit value such as None."""

    MODEL = "model"
