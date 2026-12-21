"""Guard the paired experiment against accepting a model's finish claim alone."""

from pathlib import Path


async def test_references_replay_from_the_goal(monkeypatch):
    root = Path(__file__).resolve().parents[1]
    monkeypatch.chdir(root)
    monkeypatch.syspath_prepend(str(root / "eval"))
    from reference_report import audit

    await audit()
