"""No Docker, optional packages, upstream data, or model required."""

from copy import deepcopy

import pytest

from streampilot_benchmarks.ib_shopping.protocol import Task, play, stage_plan


class Storefront:
    """A cold, deterministic browser with one clickable control on every page."""

    def __init__(self):
        self.clicks = []

    def observe(self):
        return {"path": f"/page/{len(self.clicks)}", "controls": ["Next", "STOP"]}

    def act(self, action):
        assert action == {"action": "Next", "text": ""}
        self.clicks.append(action)


def trajectory(task, prev=None, moves=2):
    page = Storefront()
    requests = []

    def participant(view, telemetry):
        requests.append(deepcopy(view))
        if len(requests) > moves:
            return {"action": "STOP", "text": "my answer"}
        return {"action": "Next", "text": ""}

    record = stage_plan(task, 0 if prev is None else prev["stage"] + 1, prev)
    play(task, record, prev, page, participant)
    assert len(page.clicks) == len(record["actions"]) - 1
    return record, requests


def test_modifications_resample_post_interrupt_segment_with_physical_replay():
    task = Task(9981, 9994, "2modification", "/", "First", ("Second", "Third"))
    baseline, first = trajectory(task, moves=3)
    middle, second = trajectory(task, baseline, moves=2)
    final, third = trajectory(task, middle, moves=1)
    assert [len(r["actions"]) for r in (baseline, middle, final)] == [4, 5, 5]
    assert [r["k"] for r in (baseline, middle, final)] == [None, 2, 3]
    assert [r["observed_at"] for r in (baseline, middle, final)] == [None, 2, 3]
    assert [len(r) for r in (first, second, third)] == [4, 3, 2]
    assert final["actions"][:3] == middle["actions"][:3]
    assert third[0]["page"]["path"] == "/page/3"
    assert third[0]["intent"] == (
        "First\n\n[User interrupt @action=2] Second\n\n[User interrupt @action=3] Third"
    )
    assert all(word not in repr(first) for word in ("Second", "Third"))
    assert "Third" not in repr(second)
    for word in ("9981", "9994", "modification", "stage", "my answer"):
        assert word not in repr([first, second, third])


@pytest.mark.parametrize("variant", ["1update", "1retraction"])
def test_single_round_sixty_percent_counts_stop_and_zero_cut(variant):
    task = Task(8, 83, variant, "/", "First", ("Correction",))
    prev, _ = trajectory(task, moves=4)
    stage, _ = trajectory(task, prev, moves=0)
    assert stage["k"] == stage["observed_at"] == 3
    assert stage["n_previous"] == 5
    early, _ = trajectory(task, moves=0)
    immediate, req = trajectory(task, early, moves=0)
    assert immediate["k"] == immediate["observed_at"] == 0
    assert req[0]["intent"] == "First\n\n[User interrupt @action=0] Correction"


@pytest.mark.parametrize("cause", ["stop_action", "terminated", "observation_mismatch"])
def test_replay_early_end_never_triggers_or_resumes(cause):
    task = Task(8, 83, "2modification", "/", "First", ("Second", "Third"))
    prev, _ = trajectory(task, moves=3)

    class Browser(Storefront):
        def act(self, action):
            if cause == "terminated":
                raise RuntimeError("no longer active")
            super().act(action)

    if cause == "stop_action":
        prev["actions"][1] = prev["actions"][-1]
    if cause == "observation_mismatch":
        prev["observations"][2]["path"] = "/other"
    record = stage_plan(task, 1, prev)
    play(task, record, prev, Browser(), lambda *_: pytest.fail("model called"))
    assert record["status"] == "failed"
    assert record["nontrigger_reason"] == f"ReplayEarlyEnd:{cause}"
    assert record["observed_at"] is None and record["updates"] == []
    skip = stage_plan(task, 2, record)
    assert (
        skip["status"] == "skipped"
        and skip["nontrigger_reason"] == "incomplete_previous"
    )
    assert stage_plan(task, 1, None)["nontrigger_reason"] == "missing_previous"


def test_budgets_include_replayed_steps_and_record_forced_stop():
    task = Task(8, 83, "1update", "/", "First", ("Second",))
    prev, _ = trajectory(task, moves=4)
    record = stage_plan(task, 1, prev)

    class Browser(Storefront):
        def act(self, action):
            self.clicks.append(action)

    def decide(view, call):
        assert call["step"] < 51
        return {"action": "SEARCH", "text": f"q{call['step']}"}

    play(task, record, prev, Browser(), decide)
    assert record["stop_reason"] == "budget"
    assert len(record["calls"]) == 47 and len(record["actions"]) == 51
    assert record["actions"][-1] == {"action": "STOP", "text": ""}
    repeated, _ = trajectory(task, moves=8)
    assert repeated["stop_reason"] == "repetition" and len(repeated["calls"]) == 5


def test_subset_plan_validates_bytes_before_reading_any_task(tmp_path):
    from streampilot_benchmarks.ib_shopping.source import SELECTION, scenarios

    assert SELECTION == {
        "1update": (4, 46, 66, 77),
        "2modification": (58, 72, 78, 82),
        "1retraction": (41, 55, 76, 95),
    }
    data = tmp_path / "Eval/config_files/wa/test_webarena_lite.raw.json"
    data.parent.mkdir(parents=True)
    data.write_text("not even JSON")
    with pytest.raises(ValueError, match="SHA-256"):
        scenarios(tmp_path)


def test_url_comparison_preserves_actual_raw_order_and_never_trusts_answer():
    from streampilot_benchmarks.ib_shopping.score import match

    ref = {
        "eval_types": ["url_match"],
        "url_note": "GOLD in PRED",
        "reference_url": "__SHOPPING__/a/ |OR| __SHOPPING__/?z=1&q=two+words",
    }
    assert match(ref, "/a/b", "", str.split)
    assert match(ref, "/?z=1&q=two+words&x=y", "", str.split)
    assert not match(ref, "/?q=two+words&z=1", "/a/", str.split)
    assert not match(ref, "/?z=1&q=two%20words", "", str.split)


def test_all_terms_required_with_single_token_slash_and_quoted_phrase():
    from streampilot_benchmarks.ib_shopping.score import match

    ref = {
        "eval_types": ["string_match"],
        "reference_answers": {"must_include": ["3.2 |OR| Five", "'two WORDS'"]},
    }
    assert match(ref, "/", '"Three/FIVE two words!"', str.split)
    assert not match(ref, "/", "13.2 two words", str.split)
    assert not match(ref, "/", "3.2", str.split)


def test_loopback_participant_has_only_observed_choices_and_redacted_telemetry(
    monkeypatch,
):
    import json
    from http.client import HTTPConnection

    from streampilot_benchmarks.ib_shopping.agent import Local

    model = "Qwen/Qwen4-35B-A3B"
    view = {
        "intent": "Find a hat",
        "page": {"path": "/", "controls": ["SEARCH", "STOP"]},
        "history": [],
    }
    choice = {"action": "SEARCH", "text": "hat"}
    telemetry = {}

    def request(connection, method, path, data, headers):
        assert connection.host == "127.0.0.1" and connection.port == 18084
        assert method == "POST" and path == "/v1/chat/completions"
        assert "Authorization" not in headers
        payload = json.loads(data)
        assert json.loads(payload["messages"][-1]["content"]) == view
        spec = payload["response_format"]["json_schema"]
        assert spec["strict"] and spec["schema"]["properties"]["action"]["enum"] == [
            "SEARCH",
            "STOP",
        ]

    class Response:
        status = 200

        def read(self, size):
            return json.dumps(
                {
                    "model": model,
                    "choices": [
                        {
                            "finish_reason": "stop",
                            "message": {
                                "content": json.dumps(choice),
                                "reasoning_content": "never export",
                            },
                        }
                    ],
                    "usage": {
                        "prompt_tokens": 40,
                        "completion_tokens": 3,
                        "secret": "never export",
                    },
                }
            ).encode()

    monkeypatch.setattr(HTTPConnection, "request", request)
    monkeypatch.setattr(HTTPConnection, "getresponse", lambda *_: Response())
    agent = Local(model, 18084)
    assert agent(view, telemetry) == choice
    assert "never export" not in repr(telemetry) and telemetry["prompt_tokens"] == 40
    for invalid in (
        {"action": "goto", "text": "/guessed"},
        {"action": "SEARCH", "text": ""},
        {"action": "STOP", "text": "yes", "debug": "never export"},
    ):
        choice = invalid
        with pytest.raises(ValueError):
            agent(view, {})
    with pytest.raises(ValueError):
        Local(model, "external")

    Response.status = 302
    with pytest.raises(RuntimeError):
        agent(view, telemetry)
    assert telemetry["http"] == 302


@pytest.mark.parametrize("mode", ["complete", "reset", "interrupt", "model"])
def test_collect_seals_cold_stages_even_after_failure_or_interrupt(mode, tmp_path):
    import json
    from contextlib import contextmanager

    from streampilot_benchmarks.ib_shopping.collect import collect
    from streampilot_benchmarks.ib_shopping.site import EXPECTED

    class Sim:
        index = 0

        @contextmanager
        def reset(self, log):
            self.index += 1
            log.update(container_id=str(self.index), state="Reset ongoing")
            if mode == "reset" and self.index == 2:
                raise TimeoutError("do not log details")
            log.update(before=EXPECTED, state="Ready for duty!")
            try:
                yield "http://172.18.0.2"
            finally:
                log.update(after=EXPECTED, removed=True)

    task = Task(88, 891, "2modification", "/", "First", ("Second", "Third"))

    @contextmanager
    def browser(origin, path, log):
        yield Storefront()

    def participant(view, call):
        if "Second" in view["intent"]:
            if mode == "interrupt":
                raise KeyboardInterrupt
            if mode == "model":
                raise RuntimeError("do not log details")
        if call["step"] == 2:
            return {"action": "STOP", "text": "answer"}
        return {"action": "Next", "text": ""}

    def run():
        collect([task], Sim(), browser, participant, tmp_path)

    if mode == "interrupt":
        with pytest.raises(KeyboardInterrupt):
            run()
    else:
        run()
    files = sorted(tmp_path.glob("stage-*.json"))
    records = [json.loads(file.read_text()) for file in files]
    assert "do not log details" not in repr(records)
    assert records[0]["status"] == "complete"
    if mode == "complete":
        assert all(item["status"] == "complete" for item in records)
        assert [item["reset"]["container_id"] for item in records] == ["1", "2", "3"]
        assert records[2]["observed_at"] == 2
    elif mode == "reset":
        assert records[1]["nontrigger_reason"] == "reset"
        assert records[2]["status"] == "skipped"
    elif mode == "model":
        assert records[1]["observed_at"] == 1
        assert records[1]["status"] == "failed"
        assert records[1]["calls"][-1]["error"] == "RuntimeError"
        assert records[2]["status"] == "skipped"
    else:
        assert len(records) == 2
        assert records[1]["status"] == "interrupted"
        assert records[1]["reset"]["removed"]
    with pytest.raises(FileExistsError):
        run()


def test_score_checks_prefix_and_reset_evidence_across_physical_stages():
    from streampilot_benchmarks.ib_shopping.score import report
    from streampilot_benchmarks.ib_shopping.site import EXPECTED

    task = Task(4, 7, "1update", "/page/0", "First", ("Second",))
    base, _ = trajectory(task, moves=3)
    final, _ = trajectory(task, base, moves=0)
    refs = {
        4: {
            "eval_types": ["url_match"],
            "url_note": "GOLD in PRED",
            "reference_url": "__SHOPPING__/page/2",
        }
    }
    for i, stage in enumerate([base, final]):
        stage["num_actions"] = len(stage["actions"])
        stage["reset"] = {
            "container_id": str(i),
            "before": EXPECTED,
            "after": EXPECTED,
            "removed": True,
            "seconds": 0.2,
            "state": "Ready for duty!",
        }
    records = {(4, 0): base, (4, 1): final}
    scores = report([task], records, refs, str.split)
    assert scores["final_matches"] == 1 and scores["triggered"] == 1
    assert scores["stages"][0]["matches_final_reference"] is False
    omitted = report([task], {(4, 0): base}, refs, str.split)
    assert omitted["final_matches"] == 0 and omitted["stages"][1]["status"] == "missing"
    final["observations"][1] = {"path": "/other"}
    with pytest.raises(ValueError):
        report([task], records, refs, str.split)
    final["observations"][1] = base["observations"][1]
    final["reset"]["container_id"] = "0"
    with pytest.raises(ValueError):
        report([task], records, refs, str.split)


def test_cli_has_explicit_modes_and_dry_runs_are_unscorable(tmp_path):
    from streampilot_benchmarks.ib_shopping.__main__ import main, validate_manifest

    with pytest.raises(SystemExit):
        main([])
    with pytest.raises(ValueError):
        validate_manifest({"mode": "dry-run"})
    with pytest.raises(FileNotFoundError):
        main(["check", "--source", str(tmp_path)])
