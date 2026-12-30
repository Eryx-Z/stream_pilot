"""Prefix invariants for the model-facing transcript."""

import gc
import weakref
from dataclasses import replace

import pytest
from support.model_context import records

from streampilot.agent import Clarification, Incomplete, Receipt, ToolCall, Turn
from streampilot.agent.context import AppendContext, join_records


def test_append_releases_receipt_values_after_serialization():
    class Payload(list):
        pass

    context = AppendContext()
    payload = Payload([42])
    reference = weakref.ref(payload)
    receipt = Receipt("m1.t1", ToolCall("lookup"), payload)
    text = context.append(Turn(1, "m2", 2, ("goal",), (receipt,), ()))
    del receipt, payload
    gc.collect()
    assert reference() is None
    assert records(text)[-1]["receipt"]["value"] == [42]


def test_join_records_counts_utf8_bytes_and_newlines(monkeypatch):
    from streampilot.agent import context

    monkeypatch.setattr(context, "_LIMIT", 4)
    assert join_records(iter(["Ω", "x"])) == "Ω\nx"
    with pytest.raises(ValueError):
        join_records(["Ω", "Ω"])


def test_accepted_receipts_survive_coalesced_edits_once_in_order():
    context = AppendContext()
    goal = '查找\n{"receipt": "user data"}\u2028'
    initial = Turn(1, "m1", 1, (goal,), (), ())
    first = context.append(initial)
    a = Receipt("m1.t1", ToolCall("a"), 1)
    b = Receipt("m2.t1", ToolCall("b"), 2)
    second = context.append(replace(initial, receipts=(a,)))
    # b was accepted before the next inference could start.
    edited = replace(
        initial, revision=3, previous_receipts=(a, b), amendments=("X", "Y")
    )
    third = context.append(edited)
    assert second.startswith(first + "\n") and third.startswith(second + "\n")
    goal_line, r1, r2, x, y = records(third)
    assert goal_line == {"goal": goal}
    assert [r["receipt"]["value"] for r in (r1, r2)] == [1, 2]
    assert (x, y) == ({"amendment": "X"}, {"amendment": "Y"})
    assert context.append(edited) == third
    # A replacement can use identical wording and be amended before inference.
    assert records(context.append(replace(initial, revision=5, amendments=("Z",)))) == [
        {"goal": goal},
        {"amendment": "Z"},
    ]


def test_clarification_order_progress_and_feedback_do_not_rewrite_prior_lines():
    context = AppendContext()
    turn = Turn(1, "m1", 1, ("goal",), (), (), progress={"fetch": "missing"})
    first = context.append(turn)
    replied = replace(
        turn,
        revision=3,
        amendments=("A", "B"),
        clarifications=(Clarification(3, "q", "a", 1),),
        incomplete=Incomplete(("fetch",)),
    )
    second = context.append(replied)
    assert second.startswith(first + "\n")
    assert [next(iter(line)) for line in records(second)] == [
        "goal",
        "progress",
        "amendment",
        "clarification",
        "amendment",
        "progress",
        "finish_feedback",
    ]
    third = context.append(replace(replied, incomplete=None, progress=None))
    assert third.startswith(second + "\n")
    assert records(third)[-1] == {"progress": None}


def test_oversized_append_cannot_partially_commit_history(monkeypatch):
    from streampilot.agent import context

    monkeypatch.setattr(context, "_LIMIT", 160)
    history = AppendContext()
    turn = Turn(1, "m1", 1, ("Ω" * 50,), (), ())
    first = history.append(turn)
    with pytest.raises(ValueError):
        history.append(replace(turn, revision=2, amendments=("X" * 50,)))
    assert records(history.append(replace(turn, revision=2, amendments=("Z",)))) == [
        *records(first),
        {"amendment": "Z"},
    ]
