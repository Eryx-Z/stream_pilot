"""Guard the paired experiment against accepting a model's finish claim alone."""

import json
from pathlib import Path

import pytest
from support.model_context import receipts


@pytest.mark.parametrize("arm", ["base", "guard", "ref"])
async def test_references_replay_from_the_goal(monkeypatch, arm):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "eval"))
    import reference_study as study
    from reference_report import replay

    case = study.cases()["HC1_1"]
    job = [1, 0, case.problem.name, arm]

    async def scripted(messages, *, counts, **kwargs):
        counts.update(input_tokens=21, output_tokens=7, total_tokens=28)
        step = len(receipts(messages[1]["content"]))
        if step == 2:
            yield '{"type":"TEXT","text":"ALL COMPLETED"}\n{"type":"FINISH"}'
            return
        doc = case.problem.docs[step]
        (field,) = doc["parameters"]
        # The base arm makes an incorrect preview and still declares completion.
        value = {"base": [], "guard": case.expected, "ref": {"$ref": "m1.t1"}}[arm]
        args = {
            "task_id": case.problem.name,
            "params": {field: case.key if step == 0 else value},
        }
        yield json.dumps({"type": "TOOL_CALL", "name": doc["name"], "arguments": args})

    monkeypatch.setattr(study, "chat_text", scripted)
    row = await study.record(case, job)
    assert row["reason"] == "VERIFIED"
    score = await replay(case, job, row)
    assert score["success"] == int(arm != "base")
    assert score["false_finish"] == int(arm == "base")
    assert score["references"] == int(arm == "ref")
    row["turns"][1]["input"] = "changed"
    with pytest.raises(ValueError, match="model input"):
        await replay(case, job, row)
