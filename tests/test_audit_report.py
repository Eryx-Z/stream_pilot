"""Independent offline results from real archives, including damaged and partial ones."""

import csv
import json
import shutil
import sqlite3
from decimal import Decimal

import pytest

from streampilot.evaluation import _files, archive, cases, experiments, manifest, report
from streampilot.execution.semantic import ProviderError
from streampilot.providers.replay import ReplayPlanner

PATCH = "patch_async"
FULL = "full_async"
KEY = "report-switch-01.B"
PROFILE = {
    "provider": "mock",
    "model": "small",
    "revision": "r1",
    "prompt_hash": "1" * 64,
}


def build(*ids, **options):
    return manifest.build(
        split=cases.describe(ids[0])["split"], case_ids=list(ids), **options
    )


def inventory(root):
    return {
        p.relative_to(root): (p.stat().st_mtime_ns, _files.checksum(p))
        for p in root.rglob("*")
        if p.is_file()
    }


@pytest.mark.parametrize("mode", ["same_state", "end_to_end"])
async def test_report_is_reproducible_and_read_only(tmp_path, mode):
    root = tmp_path / "运行 记录"
    m = build(KEY, "race-01.C", "edit-01.A", mode=mode, policies=cases.POLICIES)
    await experiments.evaluate(root, m)
    original = inventory(root)
    output = tmp_path / "first"
    data = report.generate(root, output)
    assert data == json.loads((output / "report.json").read_text())
    assert data["manifest"] == m and data["schema_version"] == 1
    assert len(data["preparations"]) == (3 if mode == "same_state" else 0)
    assert len(data["runs"]) == 13
    for r, entry in zip(data["runs"], m["runs"], strict=True):
        assert all(r[k] == v for k, v in entry.items())
        assert r["strict_success"] and r["evidence"] == "verified"
        assert r["starts"] == 1 and r["first_issue"] is None
        assert r["usage"]["total_usd"] == "0"
        assert r["safety"]["invalid_publications"] == 0
        assert r["work"]["draft_checks"] >= 1
        assert r["work"]["verification_ns"] > 0
        final = r["interventions"][-1]
        assert final["final"] and final["triggered"]
        assert final["t_in"] <= final["t_accept"] <= final["accepted_upper_ns"]
        assert 0 < final["recovery_ns"] < final["publication_ns"]
        if r["case_id"] == KEY:
            assert final["action"]["type"] == "tool.sent"
            assert final["action"]["resource"] in {"INTC-24", "INTC-25"}
            raw = archive.read_run(root, m, entry)
            action = raw["observations"][final["action"]["seq"] - 1]
            assert final["recovery_ns"] == action["mono_ns"] - final["t_accept"]
            assert action["mono_ns"] == next(
                e["mono_ns"]
                for e in raw["service"]
                if e["type"] == "tool.sent" and e["attempt_id"] == action["attempt_id"]
            )
            assert r["reads"]["obsolete_deliveries"] == 1
            assert r["reads"]["obsolete_adopted"] == 0
            assert r["reads"]["completed"] == r["reads"]["reused"] == 1
            assert r["reads"]["inflight"] == r["reads"]["inflight_adopted"] == 1
            assert r["usage"]["prefix_attempts"] == (2 if mode == "same_state" else 0)
        if r["case_id"] == "race-01.C":
            assert r["interventions"][0]["status"] == "superseded"
            assert r["interventions"][0]["recovery_ns"] is None
            assert final["barrier_wait_ns"] >= 0
    group = data["summary"][PATCH]
    assert group["planned"] == group["eligible"] == group["strict_success"] == 3
    assert group["recovery"]["exact"] == 2
    assert group["withdrawal"]["exact"] == 1
    assert group["earlier"]["exact"] == (0 if mode == "same_state" else 1)
    assert group["earlier"]["superseded"] == 1
    assert group["usage"]["per_success_usd"] == "0"
    assert data["summary"]["filter_only"]["planned"] == 1
    assert all(row["decision"] == "insufficient" for row in data["comparisons"])
    assert {row["hypothesis"] for row in data["comparisons"]} == {
        "H1",
        "H2",
        "H2_full",
        "filter_only",
    }
    assert all(row["cost_gain"]["estimate"] is None for row in data["comparisons"])
    assert len(list(csv.DictReader((output / "summary.csv").open()))) == 5
    assert len(list(csv.DictReader((output / "comparisons.csv").open()))) == len(
        data["comparisons"]
    )
    markdown = (output / "report.md").read_text()
    assert all(
        term in markdown for term in ("严格成功", "配对", "N/A", "纯撤回", "离线")
    )
    assert inventory(root) == original
    moved = root.rename(tmp_path / "relocated")
    second = tmp_path / "second"
    report.generate(moved, second)
    assert inventory(moved) == original
    for file in output.iterdir():
        assert str(tmp_path) not in file.read_text()
        assert file.read_bytes() == (second / file.name).read_bytes()
    sentinel = tmp_path / "user"
    sentinel.mkdir()
    (sentinel / "report.md").write_text("保留")
    alias = tmp_path / "through"
    alias.symlink_to(moved)
    for bad in (moved, moved / "new", alias / "new", output, sentinel):
        with pytest.raises(ValueError):
            report.generate(moved, bad)
    assert (sentinel / "report.md").read_text() == "保留"
    assert inventory(moved) == original and not (moved / "new").exists()


@pytest.mark.parametrize("mode", ["same_state", "end_to_end"])
async def test_budget_loss_has_denominator_no_synthetic_actions(tmp_path, mode):
    m = build(KEY, mode=mode, max_requests=1)
    await experiments.evaluate(tmp_path, m)
    result = report.analyze(tmp_path)
    for r in result["runs"]:
        assert r["first_issue"]["category"] == "budget"
        assert not r["strict_success"] and not r["triggered"]
        assert r["usage"]["attempts"] == (0 if mode == "same_state" else 1)
        assert r["interventions"][-1]["status"] == "missing"
        assert r["interventions"][-1]["t_accept"] is None
    group = result["summary"][PATCH]
    assert group["eligible"] == 1 and group["infrastructure"] == 0
    assert (
        group["usage"]["total_usd"] == "0" and group["usage"]["per_success_usd"] is None
    )
    assert group["recovery"]["p50_ns"] is None
    assert group["recovery"]["capped_p50_ns"] == 180_000_000_000
    assert group["recovery"]["missing"] == 1
    if mode == "same_state":
        assert group["not_started"] == 1
        assert len(result["preparations"]) == 1
        assert result["preparations"][0]["error"]["code"] == "REQUEST_BUDGET"
        assert all(r["run_id"] is None for r in result["runs"])


async def test_interrupted_absent_and_previously_started_have_unknown_spend(tmp_path):
    m = build("add-01.A")
    with archive.writer(tmp_path, m):
        stage = archive.begin(tmp_path, m, m["runs"][0])
        (stage / "scores.json").write_text('{"strict_success":true}')
    before = inventory(tmp_path)
    result = report.analyze(tmp_path)
    assert inventory(tmp_path) == before
    assert [r["evidence"] for r in result["runs"]] == ["interrupted", "missing"]
    assert [r["starts"] for r in result["runs"]] == [1, 0]
    for g in result["summary"].values():
        assert g["infrastructure"] == g["planned"] == 1
        assert g["verified"] == g["eligible"] == g["strict_success"] == 0
        assert g["strict_rate"] is None and g["usage"]["total_usd"] is None
        assert g["usage"]["unknown_runs"] == 1
        timing = g["recovery"]
        assert timing["eligible"] == timing["unrecovered"] == 0
        assert timing["unrecovered_rate"] is timing["capped_p50_ns"] is None
        assert timing["missing"] == timing["planned"] == timing["infrastructure"] == 1
    pair = result["comparisons"][0]
    assert pair["positions"] == pair["tasks"] == 1
    assert pair["coverage"] == pair["task_coverage"] == 0
    assert pair["capped_pairs"] == pair["capped_tasks"] == 0
    assert all(value is None for value in pair["capped_gain"].values())
    await experiments.evaluate(tmp_path, m)
    first, second = report.analyze(tmp_path)["runs"]
    assert first["strict_success"] and first["starts"] == 2
    assert first["usage"]["unknown_runs"] == 1 and first["usage"]["total_usd"] is None
    assert second["usage"]["total_usd"] == "0"


@pytest.mark.parametrize(
    "target",
    [
        "score",
        "db_goal",
        "db_binding",
        "object",
        "service",
        "limits",
        "prefix",
        "transplant",
    ],
)
async def test_invalid_archives_never_lend_positive_evidence(tmp_path, target):
    root = tmp_path / "source"
    m = build(KEY, mode="same_state")
    await experiments.evaluate(root, m)
    entry = m["runs"][0]
    path = archive.run_path(root, entry)
    if target == "score":
        p = path / "scores.json"
        value = json.loads(p.read_text())
        value["strict_success"] = False
        p.write_text(json.dumps(value))
    elif target in ("db_goal", "db_binding"):
        with sqlite3.connect(path / "state.sqlite3") as db:
            if target == "db_goal":
                db.execute("UPDATE plans SET goal = '{}' WHERE plan_version=1")
            else:
                db.execute("DELETE FROM bindings WHERE plan_version=2")
        db.close()
    elif target == "object":
        next(path.rglob("report.xlsx")).unlink()
    elif target == "service":
        (path / "service.jsonl").write_text("")
    elif target == "prefix":
        archive.prefix_path(root, entry).unlink()
    elif target == "limits":
        run = _files.read(path / "run.json")
        run["limits"]["max_requests"] += 1
        (path / "run.json").write_text(json.dumps(run))
    else:
        shutil.copyfile(
            archive.run_path(root, m["runs"][1]) / "events.jsonl", path / "events.jsonl"
        )
    # Updating an inventory hash cannot repair a broken cross-store proof.
    attempts = archive._history(root, m, entry)
    (attempts[-1] / "seal.json").write_text(json.dumps(archive._seal(path, attempts)))
    previous = inventory(root)
    result = report.generate(root, tmp_path / "audit")
    assert inventory(root) == previous
    r = result["runs"][0]
    assert r["evidence"] == "invalid" and r["infrastructure"]
    assert not r["triggered"] and not r["strict_success"] and not r["final_success"]
    assert r["first_issue"]["category"] == "infrastructure"
    assert r["usage"]["total_usd"] is None
    assert str(tmp_path) not in json.dumps(result, ensure_ascii=False)
    assert result["runs"][1]["strict_success"] == (target != "prefix")


class Charged(ReplayPlanner):
    provider = "mock"
    model = "small"

    def __init__(self, mode):
        super().__init__(cases.scenario("add-01.A")["steps"])
        self.mode = mode

    async def propose_with_telemetry(self, snapshot, revisions, budget, *, telemetry):
        i = budget["retry_index"]
        if self.mode == "timeout":
            raise ProviderError("MODEL_TIMEOUT")
        telemetry.usage(
            cost_usd=Decimal("0.00000013"),
            price_version="offline-test",
            token_usage={
                "input_tokens": 11,
                "output_tokens": 7,
                "cached_tokens": 3,
                "reasoning_tokens": 4,
            },
            cached_tokens=3,
        )
        if i < 2 or self.mode == "exhausted":
            return {}
        return await super().propose(snapshot, revisions, budget)


@pytest.mark.parametrize("mode", ["repair", "exhausted", "timeout", "startup"])
async def test_every_attempt_charged_once_and_no_prefix_charges(tmp_path, mode):
    def factory():
        if mode == "startup":
            raise OSError("not available")
        return Charged(mode)

    m = build("add-01.A", mode="same_state", profile=PROFILE)
    await experiments.evaluate(
        tmp_path, m, provider=experiments.Provider(PROFILE, factory)
    )
    result = report.analyze(tmp_path)
    patch = result["summary"][PATCH]
    usage = patch["usage"]
    assert patch["planned"] == 1 and patch["verified"] == 1
    assert patch["infrastructure"] == int(mode == "startup")
    assert usage["prefix_attempts"] == int(mode != "startup")
    if mode == "startup":
        assert patch["not_started"] == 1 and patch["eligible"] == 0
        assert usage["attempts"] == 0 and usage["total_usd"] == "0"
    elif mode == "timeout":
        assert patch["issues"] == {"budget": 1}
        assert usage["unknown_attempts"] == 1 and usage["total_usd"] is None
    else:
        assert (
            usage["attempts"] == 4
            and usage["measured_attempts"] == usage["invocations"] == 3
        )
        assert usage["repairs"] == usage["fallbacks"] == 1
        assert usage["input_tokens"] == 33 and usage["output_tokens"] == 21
        assert usage["total_tokens"] == 54 and usage["cached_tokens"] == 9
        assert usage["reasoning_tokens"] == 12
        assert Decimal(usage["total_usd"]) == Decimal("0.00000039")
        assert patch["strict_success"] == int(mode == "repair")
        assert result["summary"][FULL]["usage"]["measured_attempts"] == 2
        if mode == "repair":
            assert usage["per_success_usd"] == usage["total_usd"]
        else:
            assert usage["per_success_usd"] is None and patch["issues"] == {"plan": 1}


def test_no_invocation_means_no_tokens_or_charge_and_pending_return_keeps_receipt():
    from streampilot.evaluation import _charges

    req = {"retry_index": 0, "invoked_ns": None, "returned_ns": None}
    items = _charges.calls({"requests": [req], "prefix_requests": 0}, PROFILE)
    raw = _charges.usage(items, 0, 0)
    assert raw["attempts"] == 1 and raw["invocations"] == raw["wire_sends"] == 0
    assert raw["total_usd"] == "0" and raw["total_tokens"] == 0
    pending = {
        **req,
        "invoked_ns": 1234,
        "cost_usd": "0.0013",
        "token_usage": {"total_tokens": 12},
    }
    items = _charges.calls({"requests": [pending], "prefix_requests": 0}, PROFILE)
    raw = _charges.usage(items, 0, 0)
    assert raw["invocations"] == 1 and raw["returns"] == 0 and raw["wire_sends"] is None
    assert raw["total_usd"] == "0.0013" and raw["total_tokens"] == 12
    assert raw["input_tokens"] is None


async def test_content_is_independent_of_authority_and_wrong_reuse(tmp_path):
    class IgnoreUnit(ReplayPlanner):
        provider = "mock"
        model = "small"

        async def propose(self, snapshot, revisions, budget):
            answer = await super().propose(snapshot, revisions, budget)
            if snapshot["accepted_rev"] == 2:
                answer["proposals"][-1]["goal"]["unit"] = "kU"
            return answer

    m = build("add-01.C", policies=[FULL], profile=PROFILE)
    provider = experiments.Provider(
        PROFILE, lambda: IgnoreUnit(cases.scenario("add-01.C")["steps"])
    )
    await experiments.evaluate(tmp_path, m, provider=provider)
    row = report.analyze(tmp_path)["runs"][0]
    assert not row["strict_success"] and not row["final_success"]
    assert (
        row["first_issue"]["code"] == "installed_goal"
        and row["first_issue"]["category"] == "intent"
    )
    assert row["safety"]["serious"] == 1
    assert (
        row["safety"]["invalid_publications"] == row["safety"]["invalid_content"] == 1
    )
    assert row["safety"]["invalid_authority"] == row["safety"]["wrong_reuse"] == 0
    assert row["publication_checks"][0]["authority"] == "verified"


async def test_correct_publication_only_bounds_when_no_independently_verified_work(
    tmp_path,
):
    from streampilot.evaluation import trial
    from streampilot.evaluation._measurements import Trace

    r = await trial.run(tmp_path, KEY)
    at = next(
        e
        for e in r["observations"]
        if e["type"] == "control.accepted" and e["accepted_rev"] == 3
    )
    continuing = next(
        e
        for e in r["observations"]
        if e["type"] == "callback.delivered" and e["resource"] == "NVDA-25"
    )
    assert continuing["mono_ns"] > at["mono_ns"]
    # A physical send lacking proof of receipt cannot qualify. Remove proof of
    # the alternative changed metric too, without changing submission clocks.
    changed = {
        e["seq"]
        for e in r["observations"]
        if (e["type"] == "callback.delivered" and e["resource"].startswith("INTC"))
        or (e["type"] == "node.adopted" and e["node_id"] == "yoy/NVDA/2025")
    }
    assert len(changed) == 3
    r["score"]["checks"] = [c for c in r["score"]["checks"] if c["seq"] not in changed]
    final = Trace(KEY, r, "end_to_end").interventions()[-1]
    assert final["action"] is None and final["status"] == "upper_bound"
    assert final["recovery_ns"] is None and final["publication_ns"] > 0
    r["score"]["publication_checks"] = []
    final = Trace(KEY, r, "end_to_end").interventions()[-1]
    assert final["status"] == "unresolved" and final["publication_ns"] is None


async def test_metric_proof_uses_actual_adoption_and_coverage_distinguishes_missing_u3(
    tmp_path,
):
    m = build("add-03.C", "drop-03.C", policies=[PATCH])
    await experiments.evaluate(tmp_path / "normal", m)
    observed = {r["task_id"]: r for r in report.analyze(tmp_path / "normal")["runs"]}
    final = observed["add-03"]["interventions"][-1]
    assert (
        final["action"]["type"] == "node.adopted"
        and final["action"]["node_id"] == "margin/AMD/2025"
    )
    fresh = observed["drop-03"]["interventions"][-1]
    assert (
        fresh["action"]["type"] == "tool.sent"
        and fresh["action"]["resource"] == "AMD-25"
    )
    assert fresh["new_identity"] == ["AMD-25"]
    m = build("drop-03.C", policies=[PATCH], max_requests=1)
    await experiments.evaluate(tmp_path / "limited", m)
    row = report.analyze(tmp_path / "limited")["runs"][0]
    assert row["triggered"] and not row["strict_success"]
    assert row["interventions"][0]["triggered"]
    assert (
        not row["interventions"][1]["triggered"]
        and row["interventions"][1]["status"] == "missing"
    )


async def test_display_has_separate_denominators_portable_replay_and_short_prices(
    tmp_path,
):
    from streampilot.evaluation._report_output import _money

    assert _money("0.007766666666666666666666666666666666666667") == "$0.0077666667"
    assert _money("0.000000000000000000023") != "$0"
    assert _money(None) == "N/A"
    m = build("add-01.A", "edit-01.A", max_requests=1)
    root = tmp_path / "source"
    await experiments.evaluate(root, m)
    data = report.generate(root, tmp_path / "out")
    markdown = (tmp_path / "out/report.md").read_text()
    assert "严格配对" in markdown and "纳入基础设施" in markdown
    assert "代码" in markdown and "版本" in markdown and "--run-dir ." in markdown
    assert data["summary"][PATCH]["usage"]["fallback_rate"] == 0
    assert all(
        r["evidence_path"] in str(archive.run_path(root, e))
        for r, e in zip(data["runs"], m["runs"])
    )


async def test_counterfactuals_require_one_concrete_version_per_resource(tmp_path):
    m = build(KEY, "race-01.B", policies=[PATCH])
    await experiments.evaluate(tmp_path, m)
    rows = {r["case_id"]: r for r in report.analyze(tmp_path)["runs"]}
    data = rows[KEY]
    assert data["reads"]["from_empty"] == 4
    assert data["reads"]["after_completed"] == 3
    assert data["reads"]["after_inflight"] == data["reads"]["new_sends"] == 2
    assert data["reads"]["confirmed_redundant"] == 0
    assert rows["race-01.B"]["interventions"][0]["until_next_ns"] > 0
    old = rows["race-01.B"]["interventions"][0]
    assert (
        old["answer_held_ns"] > 0 and old["answer_release_ns"] >= old["answer_ready_ns"]
    )
    assert rows["race-01.B"]["interventions"][-1]["first_validated_ns"] > 0
    assert rows["race-01.B"]["interventions"][-1]["first_token_ns"] is None


async def test_preparation_failure_and_provider_unavailable_are_not_merged(tmp_path):
    def factory():
        raise OSError("mock")

    m = build(KEY, "add-01.A", mode="same_state", profile=PROFILE, max_requests=1)
    await experiments.evaluate(
        tmp_path, m, provider=experiments.Provider(PROFILE, factory)
    )
    data = report.analyze(tmp_path)
    stats = data["summary"][PATCH]
    assert stats["not_started"] == 2 and stats["infrastructure"] == 1
    assert stats["usage"]["total_usd"] == "0"
    assert stats["trigger_misses"] == {
        "PROVIDER_STARTUP_FAILED": 1,
        "REQUEST_BUDGET": 1,
    }
    assert stats["usage"]["fallback_rate"] is None
    assert stats["safety"]["observed_runs"] == 0
    timing = stats["recovery"]
    assert timing["planned"] == timing["missing"] == 2
    assert timing["eligible"] == timing["unrecovered"] == timing["infrastructure"] == 1
    assert (
        timing["unrecovered_rate"] == 1 and timing["capped_p50_ns"] == 180_000_000_000
    )
    pair = data["comparisons"][0]
    assert pair["positions"] == 2 and pair["capped_pairs"] == 1
    assert pair["capped_gain"] == {"estimate": 0, "low": 0, "high": 0}


async def test_damaged_seal_points_to_relative_file_and_history(tmp_path):
    root = tmp_path / "source"
    m = build(KEY, policies=[PATCH])
    await experiments.evaluate(root, m)
    path = archive.run_path(root, m["runs"][0])
    (path / "service.jsonl").write_text("different")
    row = report.analyze(root)["runs"][0]
    assert row["evidence"] == "invalid"
    assert "service.jsonl" in row["first_issue"]["actual"]
    assert str(root) not in str(row["first_issue"])


def test_refuse_concurrent_writer_even_for_read_only_report(tmp_path):
    m = build(KEY)
    with archive.writer(tmp_path, m), pytest.raises(ValueError, match="写入"):
        report.analyze(tmp_path)


async def test_csv_sparse_counts_are_known_zeros_while_prices_may_be_unknown(tmp_path):
    def factory():
        return Charged("timeout")

    m = build("add-01.A", profile=PROFILE)
    root = tmp_path / "runs"
    await experiments.evaluate(root, m, provider=experiments.Provider(PROFILE, factory))
    archive.run_path(root, m["runs"][0]).joinpath("scores.json").unlink()
    report.generate(root, tmp_path / "output")
    with (tmp_path / "output" / "summary.csv").open(encoding="utf-8") as table:
        rows = {r["policy"]: r for r in csv.DictReader(table)}
    invalid, timeout = [rows[e["policy"]] for e in m["runs"]]
    assert invalid["issues.budget"] == "0" and timeout["issues.budget"] == "1"
    assert invalid["evidence.verified"] == "0" and timeout["evidence.invalid"] == "0"
    assert invalid["trigger_misses.EVIDENCE_INVALID"] == "1"
    assert timeout["trigger_misses.EVIDENCE_INVALID"] == "0"
    assert invalid["usage.total_usd"] == timeout["usage.total_usd"] == "N/A"


@pytest.mark.parametrize(
    "target", ["start.json", "seal.json", "prefix", "events.jsonl", "manifest.json"]
)
async def test_deep_json_does_not_hide_other_pairs(tmp_path, target):
    root = tmp_path / "source"
    m = build("add-01.A", "add-01.B", mode="same_state")
    await experiments.evaluate(root, m)
    entry = m["runs"][0]
    history = archive._history(root, m, entry)
    folder = archive.run_path(root, entry)
    path = {
        "manifest.json": root / "manifest.json",
        "prefix": archive.prefix_path(root, entry),
        "events.jsonl": folder / "events.jsonl",
    }.get(target, history[-1] / target)
    path.write_text('{"x":' + "[" * 100_000 + "0" + "]" * 100_000 + "}")
    if target == "events.jsonl":
        (history[-1] / "seal.json").write_text(
            json.dumps(archive._seal(folder, history))
        )
    if target == "manifest.json":
        with pytest.raises(ValueError, match="manifest.json"):
            report.analyze(root)
        return
    original = inventory(root)
    data = report.generate(root, tmp_path / "report")
    assert inventory(root) == original
    assert len(data["runs"]) == 4
    for r in data["runs"]:
        damaged = r["case_id"] == entry["case_id"] and (
            target == "prefix" or r["policy"] == entry["policy"]
        )
        if damaged:
            assert r["evidence"] == "invalid" and r["infrastructure"]
            assert not r["strict_success"] and r["usage"]["total_usd"] is None
        else:
            assert r["evidence"] == "verified" and r["strict_success"]
    if target == "prefix":
        assert sum(bool(p["error"]) for p in data["preparations"]) == 1


async def _receipt_pair(tmp_path, receipt):
    class Metered(Charged):
        async def propose_with_telemetry(
            self, snapshot, revisions, budget, *, telemetry
        ):
            telemetry.usage(**self.mode)
            return await super().propose(snapshot, revisions, budget)

    reference = {
        "cost_usd": "0.05",
        "cached_tokens": 3,
        "token_usage": {"input_tokens": 11, "output_tokens": 7},
    }
    receipts = iter((receipt, reference))
    m = build("add-01.A", mode="same_state", profile=PROFILE)
    root = tmp_path / "source"
    await experiments.evaluate(
        root, m, provider=experiments.Provider(PROFILE, lambda: Metered(next(receipts)))
    )
    original = inventory(root)
    data = report.generate(root, tmp_path / "report")
    assert original == inventory(root)
    for r in data["runs"]:
        assert r["evidence"] == "verified" and r["strict_success"]
        assert r["usage"]["measured_attempts"] == 1
    assert data["runs"][1]["usage"]["total_usd"] == "0.05"
    return data


@pytest.mark.parametrize(
    "cached, overrides, field, value",
    [
        (Decimal(3), {}, "cached_tokens", 3),
        ("0.000", {}, "cached_tokens", 0),
        ("3e0", {"cached_tokens": 3}, "cached_tokens", 3),
        (0.5, {}, "cached_tokens", None),
        ("3.00000000000000000001", {}, "cached_tokens", None),
        ("1e999999999", {}, "cached_tokens", None),
        (12, {}, "cached_tokens", None),
        (2, {"cached_tokens": 3}, "cached_tokens", None),
        (2, {"reasoning_tokens": 8}, "reasoning_tokens", None),
        (2, {"total_tokens": 34}, "total_tokens", None),
        (2, {"prompt_tokens": 12}, "input_tokens", None),
        (2, {"completion_tokens": 6}, "output_tokens", None),
    ],
)
async def test_partial_token_receipts_preserve_independent_charges(
    tmp_path, cached, overrides, field, value
):
    data = await _receipt_pair(
        tmp_path,
        {
            "cost_usd": Decimal("0.00000013"),
            "cached_tokens": cached,
            "token_usage": {"input_tokens": 11, "output_tokens": 7, **overrides},
        },
    )
    first, other = data["runs"]
    assert Decimal(first["usage"]["total_usd"]) == Decimal("0.00000013")
    call = first["calls"][-1]
    usage = data["summary"][first["policy"]]["usage"]
    assert call[field] == usage[field] == value
    assert (field in call["token_errors"]) == (value is None)
    assert usage["invalid_token_receipts"] == int(value is None)
    assert usage["known_" + field] == (value or 0)
    assert usage["total_tokens"] == (
        None if field in ("total_tokens", "input_tokens", "output_tokens") else 18
    )
    assert other["usage"]["total_tokens"] == 18
    assert other["usage"]["cached_tokens"] == 3
    assert other["usage"]["invalid_token_receipts"] == 0


def test_token_receipt_limits_and_partial_fields():
    from streampilot.evaluation._charges import _tokens

    raw = {"cached_tokens": float(2**53), "token_usage": {"input_tokens": 2**54}}
    assert _tokens(raw)["cached_tokens"] is None
    assert _tokens({"cached_tokens": 3.0})["cached_tokens"] == 3
    assert (
        _tokens({"cached_tokens": "9007199254740993"})["cached_tokens"]
        == 9007199254740993
    )
    for raw in (False, -1, 2**63, "1e-999999999", "nan", "inf"):
        assert _tokens({"cached_tokens": raw})["cached_tokens"] is None
    partial = _tokens({"token_usage": {"total_tokens": 10, "output_tokens": 3}})
    assert partial["total_tokens"] == 10 and partial["input_tokens"] is None
    assert partial["token_errors"] == {}
    impossible = _tokens({"token_usage": {"total_tokens": 2, "output_tokens": 3}})
    assert impossible["total_tokens"] is None and impossible["output_tokens"] == 3


def test_amount_limits_preserve_subtotals_across_a_partially_metered_run():
    from fractions import Fraction

    from streampilot.evaluation import _charges

    requests = [
        {"retry_index": i, "invoked_ns": 1, "cost_usd": price}
        for i, price in enumerate(("1e128", "1e-128", "1e-999999999"))
    ]
    calls = _charges.calls({"requests": requests, "prefix_requests": 0}, PROFILE)
    usage = _charges.usage(calls, 1, 0)
    assert Fraction(usage["known_usd"]) == 10**128 + Fraction(1, 10**128)
    assert usage["total_usd"] is None and usage["unknown_attempts"] == 1


@pytest.mark.parametrize(
    "price, accepted",
    [
        ("1E+1000000", False),
        ("1E-129", False),
        ("1." + "0" * 127 + "1", False),
        ("0E+1000000", True),
        ("1.000000000000000000000001E-102", True),
        ("1E+25", True),
    ],
)
async def test_extreme_prices_do_not_break_independent_receipts(
    tmp_path, price, accepted
):
    data = await _receipt_pair(
        tmp_path,
        {
            "cost_usd": Decimal(price),
            "token_usage": {"input_tokens": 1, "output_tokens": 2},
        },
    )
    first = data["runs"][0]
    usage = first["usage"]
    assert usage["total_tokens"] == 3
    if accepted:
        assert Decimal(usage["total_usd"]) == Decimal(price)
        assert first["calls"][-1]["cost_error"] is None
    else:
        assert usage["total_usd"] is usage["per_success_usd"] is None
        assert usage["unknown_attempts"] == 1 and usage["known_usd"] == "0"
        assert first["calls"][-1]["cost_error"] == "out_of_range"
        assert data["comparisons"][0]["cost_gain"]["estimate"] is None
