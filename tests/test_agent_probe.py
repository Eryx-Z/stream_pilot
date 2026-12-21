"""A probe score requires the exact answer and independent evidence of calls."""

import json
from pathlib import Path

import pytest


@pytest.fixture
def probe(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import agent_02

    return agent_02


@pytest.mark.parametrize("answer,passes", [("18", True), ("not 18", False)])
async def test_probe_does_not_switch_prompts_or_reward_a_negated_value(
    probe, answer, passes
):
    messages = []

    async def chat(request):
        messages.append(request)
        if len(messages) == 1:
            yield '{"type":"TOOL_CALL","name":"read_λ","arguments":{"probe":"P-71"}}'
        else:
            yield json.dumps({"type": "TEXT", "text": answer}) + '\n{"type":"FINISH"}'

    result = await probe.run(probe.CASES[0], chat)
    assert (result.status == "COMPLETED") == passes
    assert messages[0][0] == messages[1][0]
    assert "18" not in messages[0][0]["content"]
    assert json.loads(messages[1][1]["content"])["receipts"][0]["value"] == 18


async def test_changed_names_and_out_of_order_dependent_read(probe):
    case = next(c for c in probe.CASES if c.name == "chain-ja")
    for names in (probe.DEFAULT, probe.RENAMED):
        for reverse in (False, True):
            frames = [
                (names["resolve"], "station", "Nori"),
                (names["read_λ"], "probe", "P-83"),
            ]
            if reverse:
                frames.reverse()
            turns = iter(frames)

            async def chat(messages, turns=turns):
                if frame := next(turns, None):
                    name, key, value = frame
                    yield json.dumps(
                        {"type": "TOOL_CALL", "name": name, "arguments": {key: value}}
                    )
                else:
                    yield '{"type":"TEXT","text":"62"}\n{"type":"FINISH"}'

            result = await probe.run(case, chat, names)
            if reverse:
                assert result.status == "BLOCKED"
                assert result.receipts[0].error == "DENIED"
            else:
                assert result.text == "62" and len(result.receipts) == 2


async def test_replay_checks_calls_prompt_and_verified_finish(probe):
    from copy import deepcopy

    async def text(messages, *, counts, **kwargs):
        counts.update(input_tokens=20, output_tokens=7, total_tokens=27)
        if json.loads(messages[1]["content"])["receipts"]:
            yield '{"type":"TEXT","text":"18"}\n{"type":"FINISH"}'
        else:
            yield '{"type":"TOOL_CALL","name":"read_λ","arguments":{"probe":"P-71"}}'

    row = await probe.record(probe.CASES[0], probe.DEFAULT, text)
    assert await probe.check(probe.CASES[0], probe.DEFAULT, row)
    for target, changes in (
        ("usage", {"cached_tokens": -1}),
        ("usage", {"reasoning_tokens": 8}),
        ("usage", {"cached_tokens": True}),
        ("options", {"temperature": False}),
        ("options", {"stream": 1}),
    ):
        broken = deepcopy(row)
        params = (
            broken["options"] if target == "options" else broken["turns"][0]["usage"]
        )
        params.update(changes)
        with pytest.raises(ValueError):
            await probe.check(probe.CASES[0], probe.DEFAULT, broken)
    for field in ("input", "output", "answer", "timeline", "usage", "call"):
        broken = deepcopy(row)
        match field:
            case "input":
                broken["turns"][1]["input"] = "another"
            case "output":
                broken["turns"][0]["output"] = broken["turns"][0]["output"].replace(
                    "P-71", "P-04"
                )
            case "answer":
                broken["answer"] = "wrong"
            case "timeline":
                broken["trace"]["events"].pop()
            case "call":
                next(
                    e
                    for e in broken["trace"]["events"]
                    if e["kind"] == "tool.completed"
                )["kind"] = "tool.failed"
            case "usage":
                broken["turns"][0]["usage"]["total_tokens"] += 1
        with pytest.raises(ValueError):
            await probe.check(probe.CASES[0], probe.DEFAULT, broken)


@pytest.mark.parametrize("name", ["amend-en", "clarify-fr"])
async def test_doing_the_right_read_at_the_wrong_stage_fails(probe, name):
    case = next(c for c in probe.CASES if c.name == name)
    frames = iter(
        (
            '{"type":"TOOL_CALL","name":"read_λ","arguments":{"probe":"P-04"}}',
            '{"type":"TEXT","text":"ID?","question":true}'
            if case.reply
            else '{"type":"TOOL_CALL","name":"read_λ","arguments":{"probe":"P-04"}}',
            json.dumps({"type": "TEXT", "text": case.answer}) + '\n{"type":"FINISH"}',
        )
    )

    async def model(messages):
        yield next(frames)

    result = await probe.run(case, model)
    assert result.text is None


async def test_interrupted_half_frame_stays_unsealed_in_replay(probe):
    import asyncio

    case = next(c for c in probe.CASES if c.name == "amend-en")

    async def text(messages, *, counts, **_):
        context = json.loads(messages[1]["content"])
        if not context["amendments"]:
            yield '{"type":"TOOL_CALL","name":"read_λ","arguments":{"probe":"P-71"}}\n{"type"'
            await asyncio.Event().wait()
        counts.update(input_tokens=20, output_tokens=7, total_tokens=27)
        if context["receipts"]:
            yield '{"type":"TEXT","text":"37!"}\n{"type":"FINISH"}'
        else:
            yield '{"type":"TOOL_CALL","name":"read_λ","arguments":{"probe":"P-04"}}'

    async with asyncio.timeout(2):
        row = await probe.record(case, probe.DEFAULT, text)
        assert row["answer"] == "37!"
        assert await probe.check(case, probe.DEFAULT, row)


async def test_bad_model_frame_is_a_reproducible_failed_case(probe):
    import asyncio

    async def invalid(messages, **kwargs):
        yield '{"type":"WAIT"}\n'
        await asyncio.Event().wait()

    async with asyncio.timeout(2):
        row = await probe.record(probe.CASES[0], probe.DEFAULT, invalid)
        assert row["trace"]["events"][-1]["detail"] == "INFERENCE_FAILED"
        assert not await probe.check(probe.CASES[0], probe.DEFAULT, row)
        row["turns"].clear()
        with pytest.raises(ValueError):
            await probe.check(probe.CASES[0], probe.DEFAULT, row)


async def test_independent_catalog_has_no_station_tools_or_special_prompt(probe):
    prompts = []

    async def model(messages):
        prompts.append(messages[0]["content"])
        yield '{"type":"TEXT","text":"unverified"}\n{"type":"FINISH"}'

    for case, names in (
        (probe.CASES[0], probe.DEFAULT),
        (probe.BOOKS[0], probe.LIBRARY),
    ):
        assert (await probe.run(case, model, names)).status == "BLOCKED"
    header, sensors = prompts[0].split("\nTools\n")
    other, catalog = prompts[1].split("\nTools\n")
    assert header == other
    assert {tool["name"] for tool in json.loads(sensors)} == set(probe.DEFAULT)
    assert {tool["name"] for tool in json.loads(catalog)} == set(probe.LIBRARY)
    assert not set(probe.LIBRARY) & set(probe.DEFAULT)
    assert all(
        case.goal not in catalog and case.answer not in catalog for case in probe.BOOKS
    )


@pytest.mark.parametrize("dataset", ["development", "agent-02", "transfer"])
async def test_saved_requests_match_their_prompts_and_server_counts(probe, dataset):
    from verify_paired import check_timings

    root = Path(__file__).resolve().parents[1] / "reports" / "m2-agent"
    rows = [
        probe.load_object(line)
        for line in (root / f"{dataset}.jsonl").read_bytes().splitlines()
    ]
    requests = [turn["usage"] for row in rows for turn in row["turns"]]
    check_timings(root / f"{dataset}-timing.log.gz", requests)
    if dataset == "development":
        # Early development captured snapshots, before the replay format was fixed.
        systems = probe.load_object((root / "development-prompts.json").read_bytes())
        assert len(requests) == 38 and len(rows) == 18
        for row in rows:
            for turn in row["turns"]:
                assert turn["input"] == probe.fingerprint(
                    [
                        {"role": "system", "content": systems[row["group"]]},
                        {"role": "user", "content": turn["snapshot"]},
                    ]
                )
        return
    if dataset == "transfer":
        cases, catalogs = probe.BOOKS, (probe.LIBRARY, probe.ALIASES)
    else:
        cases, catalogs = probe.CASES, (probe.DEFAULT, probe.RENAMED)
    assignments = [(case, names) for names in catalogs for case in cases]
    failed = []
    for (case, names), row in zip(assignments, rows, strict=True):
        if not await probe.check(case, names, row):
            failed.append((case.name, names, row["trace"]["events"][-1]["detail"]))
    assert failed == (
        []
        if dataset == "transfer"
        else [("clarify-fr", probe.DEFAULT, "FINISH_REJECTED")]
    )
