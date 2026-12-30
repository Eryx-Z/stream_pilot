"""Protocol extension controls. No external model or benchmark required."""

import json
from types import SimpleNamespace

import pytest

from streampilot_benchmarks.asynctool.agent import Calls, GuardLimit, OutputLimit
from streampilot_benchmarks.asynctool.policy import StreamPilot
from streampilot_benchmarks.asynctool.wait import WAIT, WaitPolicy

WRITE = '{"id":"a","func_name":"comment","params":{}}'
PENDING = '{"role":"tool","content":"waiting"}'


def start(**kwargs):
    events = [
        {"role": "system", "content": "Tools"},
        {
            "role": "user",
            "content": "{id:'a',question:'Comment'}{id:'b',question:'Read'}",
        },
    ]
    pilot = WaitPolicy(**kwargs)
    pilot.request(events)
    return pilot, events


def advance(pilot, events, reply, feedback):
    events.extend(
        [{"role": "assistant", "content": reply}, {"role": "user", "content": feedback}]
    )
    return pilot.request(events)[-1]["content"]


def receipt(value="{}", task="a"):
    return json.dumps(
        {"role": "tool", "id": task, "function name": "comment()", "response": value}
    )


@pytest.mark.parametrize("recover", [True, False])
@pytest.mark.parametrize("error", [True, False])
def test_wait_does_not_submit_or_lose_the_pending_write(recover, error):
    p, chat = start(recover=recover)
    assert p.submit(WRITE) == WRITE
    hint = advance(p, chat, WRITE, PENDING)
    assert "WAIT" in hint and "Prefer unfinished" not in hint
    assert p.submit(WRITE if recover else WAIT) == WAIT
    assert p.turns[-1]["wait"] == ("recovered" if recover else "requested")
    assert p.plan.pending == {"call:1"}
    hint = advance(p, chat, WAIT, receipt('{"error":"failed"}' if error else "{}"))
    assert not p.plan.pending and p.plan.bound == {"call:1"} and len(p.steps) == 1
    assert "WAIT" not in hint
    assert p.submit(WRITE) == (WRITE if error else None)


def test_control_and_invalid_wait_cannot_advance_time():
    p, chat = start(recommend=True)
    assert "Prefer unfinished" in p.turns[-1]["guidance"]
    assert p.submit(WAIT) == WAIT and "wait" not in p.turns[-1]
    advance(p, chat, WRITE, PENDING)
    for text in [
        OutputLimit(WAIT),
        '{"content":"WAIT","content":"WAIT"}',
        '{"content":"WAIT","params":{}}',
    ]:
        assert p.submit(text) is text and "wait" not in p.turns[-1]
    assert p.submit(WRITE) is None
    assert p.turns[-1]["guard"]["reason"] == "pending_write"
    assert p.request(chat)[-1]["content"].count("WAIT") >= 1
    assert p.submit(WAIT) == WAIT
    with pytest.raises(ValueError):
        advance(p, chat, WAIT, receipt(task="b"))


def test_wait_cannot_reset_budget_or_swallow_an_unrelated_receipt():
    p, chat = start(max_turns=2, recover=True)
    advance(p, chat, WRITE, PENDING)
    assert p.submit(WRITE) == WAIT
    with pytest.raises(ValueError, match="上限"):
        advance(p, chat, WAIT, receipt())
    p, chat = start(max_turns=2)
    advance(p, chat, WRITE, PENDING)
    assert isinstance(p.submit(WRITE), GuardLimit)
    p, chat = start()
    advance(p, chat, WRITE, PENDING)
    p.submit(WAIT)
    with pytest.raises(ValueError):
        advance(p, chat, WAIT, PENDING)


def test_official_protocol_unchanged():
    pilot = StreamPilot(None)
    _, chat = start()
    pilot.request(chat)
    assert "Only the next valid call" in advance(pilot, chat, WRITE, PENDING)
    assert pilot.submit(WRITE) is None


def test_wait_without_pending_is_invalid_in_stock_extractor():
    p, _ = start(recover=True)
    calls = Calls(SimpleNamespace(mark2func={}, mark2id={}), [])
    assert calls.input_extract(p.submit(WAIT)) is None
    assert calls.stop == "invalid_action"


def test_wait_after_independent_call_binds_only_its_receipt():
    p, chat = start(recover=True)
    read = '{"id":"b","func_name":"lookup","params":{}}'
    advance(p, chat, p.submit(WRITE), PENDING)
    advance(p, chat, p.submit(read), PENDING + "," + receipt())
    assert p.plan.pending == {"call:2"} and p.plan.bound == {"call:1"}
    # A prior completed write must not be used to wait for an unrelated call.
    assert p.submit(WRITE) is None
    assert p.turns[-1]["guard"]["reason"] == "repeated_write"
    p.request(chat)
    assert p.submit(WAIT) == WAIT
    advance(p, chat, WAIT, receipt(task="b").replace("comment()", "lookup()"))
    assert p.plan.bound == {"call:1", "call:2"} and not p.tickets
    # A new invocation gets the next call number. WAIT has no ticket.
    assert p.submit(read) == read
    advance(p, chat, read, PENDING)
    assert p.plan.pending == {"call:3"}
    assert p.submit(read) == read and "wait" not in p.turns[-1]


def test_reused_prefix_stops_at_first_veto(monkeypatch):
    from pathlib import Path

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "eval"))
    from verify_wait import check_prefix

    proposal = {
        "request": "sha256",
        "response": WRITE,
        "input_tokens": 11,
        "output_tokens": 3,
    }
    facts = {"trace": [proposal, {**proposal, "blocked": "pending_write"}, proposal]}
    item = {
        "replayed": 2,
        "trace": [proposal, {**proposal, "wait": "recovered"}, {"latency": 1}],
    }
    check_prefix(item, facts)
    with pytest.raises(ValueError):
        check_prefix({**item, "replayed": 3}, facts)
    with pytest.raises(ValueError):
        check_prefix(item, None)
    item["trace"][1]["response"] = WAIT
    with pytest.raises(ValueError):
        check_prefix(item, facts)


def test_wait_audit_separates_pending_only_from_new_receipt_and_veto(monkeypatch):
    from pathlib import Path

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "eval"))
    from verify_wait import counters

    read = '{"id":"b","func_name":"lookup","params":{}}'
    result = receipt(task="b").replace("comment()", "lookup()")
    item = {
        "row": {"id": "a#b", "calls": 4, "repeat_events": 1, "stop": "all_completed"},
        "trace": [
            {"call": 1, "response": read, "feedback": PENDING},
            {"wait": "requested", "feedback": result},
            {"call": 2, "response": read, "feedback": PENDING},
            {"call": 3, "response": read, "feedback": PENDING + "," + result},
            {"wait": "requested", "feedback": result},
            {"call": 4, "response": WRITE, "feedback": PENDING},
            {"blocked": "pending_write", "event": True, "response": WRITE},
            {"wait": "requested", "feedback": receipt()},
            {"response": '{"content":"ALL COMPLETED"}'},
        ],
    }
    report = counters(item)
    assert report["pending_decisions"] == 5
    assert report["waits_after_pending_only"] == 1
    assert report["waits_after_receipt"] == 1
    assert report["waits_after_veto"] == 1
