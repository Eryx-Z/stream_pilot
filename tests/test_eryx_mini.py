import csv
import gzip
import json
from pathlib import Path

import pytest


@pytest.fixture
def mini(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import eryx_mini

    return eryx_mini


def test_overlap_needs_a_running_read_from_a_different_turn(mini):
    def add(source, start, stop=None):
        events.append({"kind": "tool.started", "source": source})
        calls.append(
            {"start": start} if stop is None else {"start": start, "stop": stop}
        )

    events, calls = [], []
    row = {"trace": {"events": events}, "calls": calls}
    add("m1.t1", 1, 10)
    add("m1.t2", 2, 5)
    assert mini.overlapping_turns(row) == 0
    add("m2.t1", 4, 7)
    add("m2.t2", 6, 8)
    assert mini.overlapping_turns(row) == 1
    add("m3.t1", 10)
    add("m4.t1", 11, 12)
    assert mini.overlapping_turns(row) == 1


def test_seed_diagnosis_requires_a_visible_receipt_and_exact_next_call(mini):
    from eryx_seed_check import forwarded

    events = [
        {"kind": "tool.started", "source": "m1.t1", "seq": 1},
        {"kind": "tool.completed", "source": "m1.t1", "seq": 2},
        {"kind": "inference.started", "source": "m2", "seq": 3},
        {"kind": "tool.started", "source": "m2.t1", "seq": 5},
    ]
    row = {
        "trace": {"events": events},
        "calls": [
            {"task": "t", "text": "read()", "value": "fresh"},
            {"task": "t", "text": 'use(x="fresh")'},
        ],
    }
    args = row, "t", 0, "read()", "fresh"
    assert forwarded(*args, 'use(x="fresh")')
    assert not forwarded(*args, 'use(x="old")')
    events[1]["seq"] = 4
    assert not forwarded(*args, 'use(x="fresh")')


def test_empty_deadline_and_grace_timer_in_their_actual_arms(mini, tmp_path):
    def save(reason):
        row = {
            "index": 17,
            "names": {"profile": "skew", "policy": "D"},
            "turns": [{"output": "", "eos": False}],
            "trace": {
                "events": [
                    {"kind": "idle.start", "detail": "m1.t1,partial"},
                    {"kind": "idle.end", "detail": "partial"},
                    {"kind": "run.blocked", "detail": reason},
                ]
            },
            "calls": [],
        }
        with gzip.open(tmp_path / "trials.jsonl.gz", "wt") as f:
            print(json.dumps(row), file=f)

    save("DEADLINE")
    result = mini.behavior(tmp_path, 200)
    assert result["empty_deadline_indices"] == [17]
    assert result["D"]["skew"]["timer_wakes"] == 1
    with pytest.raises(ValueError, match="timer"):
        mini.behavior(tmp_path, 0)
    save("INFERENCE_FAILED")
    with pytest.raises(ValueError, match="transport"):
        mini.behavior(tmp_path, 200)


def test_cross_round_pairs_keep_failures_controls_and_first_inputs(mini, tmp_path):
    def write(label, *, changed=False):
        path = tmp_path / label
        path.mkdir(exist_ok=True)
        with (
            (path / "sessions.csv").open("w") as f,
            gzip.open(path / "trials.jsonl.gz", "wt") as out,
        ):
            table = csv.writer(f)
            table.writerow(
                [
                    "profile",
                    "policy",
                    "case",
                    "cost_ns",
                    "elapsed_ns",
                    "strict",
                    "requests",
                ]
            )
            for profile in mini.PROFILES:
                for policy in mini.POLICIES:
                    for i in range(20):
                        lost = policy == "D" and label == "g200" and i == 0
                        cost = (60 if lost else 20) * 10**9
                        table.writerow(
                            [
                                profile,
                                policy,
                                i,
                                cost,
                                20 * 10**9,
                                int(not lost),
                                2 + lost,
                            ]
                        )
                        row = {
                            "names": {"profile": profile, "policy": policy},
                            "case": str(i),
                            "turns": [
                                {
                                    "input": str(i) if not changed else "x",
                                    "output": str(lost),
                                }
                            ],
                        }
                        print(json.dumps(row), file=out)

    write("g0")
    write("g200")
    results = mini.matched(tmp_path)
    for group in results.values():
        assert group["B"]["mean_saved_s"] == 0
        assert group["D"]["mean_saved_s"] == -2
        assert group["D"]["losses"] == group["D"]["extra_requests"] == 1
        assert group["D"]["first_outputs_differ"] == 1
    write("g200", changed=True)
    with pytest.raises(ValueError, match="first inputs"):
        mini.matched(tmp_path)
