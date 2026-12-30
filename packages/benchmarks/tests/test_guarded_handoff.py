from pathlib import Path


async def test_archived_novel_calls(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "eval"))
    from guarded_handoff import audit

    assert await audit() == {
        "FINISH_REJECTED": 5,
        "INFERENCE_FAILED": 1,
        "VERIFIED": 186,
        "field_errors": 8,
        "original_recoveries": 5,
        "live_recovery_attempt_1": 6,
        "live_recovery_attempt_2": 1,
    }
