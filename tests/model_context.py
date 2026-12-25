"""Read the user message as the scripted model sees it."""

import json


def records(content: str) -> list[dict]:
    lines = [json.loads(line) for line in content.split("\n")]
    assert all(isinstance(line, dict) and len(line) == 1 for line in lines)
    assert "goal" in lines[0]
    return lines


def receipts(content: str) -> list[dict]:
    return [line["receipt"] for line in records(content) if "receipt" in line]
