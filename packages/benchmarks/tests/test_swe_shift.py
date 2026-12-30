"""Synthetic public data and receipts. No model, checkout, Docker or network."""

import json
import sys
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

import pytest
import streampilot
from streampilot.providers.endpoints import QWEN4

from streampilot_benchmarks._json import digest, encode
from streampilot_benchmarks.swe_shift import __main__ as cli
from streampilot_benchmarks.swe_shift import manifest, worker
from streampilot_benchmarks.swe_shift.manifest import (
    ARMS,
    PILOT_ID,
    POSITIONS,
    read,
    selection,
)
from streampilot_benchmarks.swe_shift.report import collect, model_context, report
from streampilot_benchmarks.swe_shift.review import Review


def put(path: Path, data: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data))


@pytest.fixture
def repo(tmp_path):
    source = tmp_path / "upstream"
    cells = ["SSB-F01-other@T10"]
    for family in ("F10", "F11"):
        for index in range(10):
            case = f"SSB-{family}-example-{index}"
            rows = [
                {
                    "temporal_cell_id": f"{case}@{pos}",
                    "tau_label": pos,
                    "action_index": i,
                }
                for i, pos in enumerate(POSITIONS, 1)
            ]
            cells.extend(row["temporal_cell_id"] for row in rows)
            base = {
                "instance_id": family,
                "root_digest": "root",
                "base_commit": "base",
                "container_image": f"image-{family}",
            }
            put(
                source / "cases/public" / case / "case.json",
                {
                    "case_id": case,
                    "family_id": family,
                    "archetype_id": "type",
                    "base_task": base,
                    "strict_fork_required": True,
                    "pair_protocol": "strict_same_prefix",
                    "arms": ARMS,
                },
            )
            put(
                source / "temporal/public" / case / "grid.json",
                {
                    "base_case_id": case,
                    "family_id": family,
                    "archetype_id": "type",
                    "root_digest": "root",
                    "cluster_id": "cluster",
                    "private_treatment_truth_exposed": False,
                    "cells": rows,
                },
            )
    put(
        source / "profiles/benchmark.json",
        {
            "benchmark_id": "swe-shift",
            "arms": ARMS,
            "tau_labels": POSITIONS,
            "repeats": 1,
            "cells": cells,
        },
    )
    return source


def test_frozen_manifest_and_selection(repo, tmp_path):
    data = manifest.build(repo, "sha")
    assert len(data["cases"]) == 20 and len(data["cells"]) == 180
    assert not data["official"] and data["arms"] == list(ARMS)
    assert len(data["task_images"]) == 2
    assert data["reference_agent"]["model_id"] == QWEN4
    path = tmp_path / "manifest.json"
    put(path, data)
    assert manifest.checked(path, repo, "sha") == data
    assert selection(data, "local", None)["cells"] == data["cells"]
    for cells in ([], [data["cells"][0]] * 2, ["SSB-F01-other@T10"]):
        with pytest.raises(ValueError):
            selection(data, "local", cells)
    data["cells"].pop()
    put(path, data)
    with pytest.raises(ValueError, match="清单"):
        manifest.checked(path, repo, "sha")
    path = next(repo.glob("temporal/public/*/grid.json"))
    grid = read(path)
    grid["cells"][1]["action_index"] = 1
    put(path, grid)
    with pytest.raises(ValueError, match="时间网格"):
        manifest.build(repo, "sha")


def test_cli_isolates_preflight_and_refuses_overwrite(repo, tmp_path, monkeypatch):
    monkeypatch.setattr(cli, "verify_source", lambda suite, source: "sha")
    monkeypatch.setenv("SWE_SHIFT_API_KEY", "ignore")
    monkeypatch.setenv("HTTP_PROXY", "ignore")
    args = ["--repo", str(repo)]
    path, out = tmp_path / "manifest.json", tmp_path / "results"
    assert cli.main(["manifest", *args, "--out", str(path)]) == 0
    with pytest.raises(SystemExit):
        cli.main(["manifest", *args, "--out", str(repo / "output.json")])

    def invoke(cmd, *, env, cwd, input, text, check):
        assert cmd[1:3] == ["-I", "-B"] and cwd == repo and text and not check
        assert Path(cmd[3]) == Path(worker.__file__) and "PYTHONPATH" not in env
        assert set(map(Path, cmd[4:])) == {
            Path(streampilot.__file__).resolve().parents[1],
            Path(worker.__file__).resolve().parents[2],
        }
        assert "SWE_SHIFT_API_KEY" not in env and "HTTP_PROXY" not in env
        request = json.loads(input)
        assert request["check_adapters"] and not request["static_only"]
        assert request["selection"]["agent"] == "streampilot"
        assert request["selection"]["cells"] == request["manifest"]["cells"][90:]
        put(out / "preflight.json", {"status": "PASS_ADAPTERS_ONLY"})
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(cli.subprocess, "run", invoke)
    command = [
        "preflight",
        *args,
        "--manifest",
        str(path),
        "--python",
        sys.executable,
        "--family",
        "F11",
        "--agent",
        "streampilot",
        "--check-adapters",
        "--out",
        str(out),
    ]
    assert cli.main(command) == 0
    with pytest.raises(SystemExit):
        cli.main(command)
    with pytest.raises(ValueError):
        report(out, read(path))


def test_no_remote_or_alternate_model(monkeypatch):
    for url in (
        "https://example.org/v1",
        "http://localhost:1234/v1",
        manifest.DEFAULT_URL + "?k",
    ):
        with pytest.raises(ValueError):
            manifest.model_config(url, 8192)
    config = manifest.model_config(manifest.DEFAULT_URL, 8192)
    served = {"data": [{"id": QWEN4}]}

    def open_models(url, *, timeout):
        assert url == manifest.DEFAULT_URL + "/models" and timeout == 10
        return BytesIO(json.dumps(served).encode())

    def build(proxy, redirect):
        assert not proxy.proxies and redirect().redirect_request() is None
        return SimpleNamespace(open=open_models)

    monkeypatch.setattr(worker.urllib.request, "build_opener", build)
    monkeypatch.setattr(worker.urllib.request, "install_opener", lambda opener: None)
    worker.check_local(config)
    served["data"][0]["id"] = "other"
    with pytest.raises(ValueError, match="Qwen4"):
        worker.check_local(config)
    with pytest.raises(ValueError, match="配置"):
        worker.check_local({**config, "model_id": "other"})


def test_image_pinning_including_containerd_multiarch_index():
    case = {
        "instance_id": "task",
        "container_image": "tag",
        "container_digest": "manifest",
        "container_config_digest": "config",
    }
    details = {"image_id": "sha256:other", "manifest_digests": ["manifest"]}
    result = SimpleNamespace(returncode=0, stdout="sha256:other\n")

    def inspect_platform(args, *, timeout, check):
        assert args[2:4] == ["--platform", "linux/amd64"] and not check
        assert args[-1] == details["image_id"]
        return result

    docker = SimpleNamespace(inspect_image=lambda *a: details, run=inspect_platform)
    assert worker.pinned_image(docker, case, None) == "sha256:other"
    details["manifest_digests"] = []
    with pytest.raises(ValueError, match="摘要"):
        worker.pinned_image(docker, case, None)
    binding = {"image_id": "sha256:other"}
    assert worker.pinned_image(docker, case, binding) == "sha256:other"
    details["image_id"] = "sha256:config"
    assert worker.pinned_image(docker, case, None) == "sha256:config"
    with pytest.raises(ValueError):
        worker.pinned_image(docker, case, binding)
    details["image_id"] = "sha256:index"
    result.stdout = "sha256:manifest\n"
    assert worker.pinned_image(docker, case, None) == "sha256:index"


@pytest.mark.parametrize("agent", ["local", "streampilot"])
def test_local_run_stops_on_rejected_transition_before_docker(
    tmp_path, monkeypatch, agent
):
    stubs = {
        "agents.reference": SimpleNamespace(
            OpenAIReferenceAgentFactory=None, ReferenceAgentConfig=None
        ),
        "errors": SimpleNamespace(HarnessInvalid=ValueError),
        "io": SimpleNamespace(dump_json=put),
        "paths": SimpleNamespace(project_root=lambda: tmp_path),
        "runtime_bootstrap": SimpleNamespace(_bundled_private_defaults=lambda: None),
        "task_images": SimpleNamespace(image_binding=None),
    }
    for name, stub in stubs.items():
        monkeypatch.setitem(sys.modules, "swe_shift." + name, stub)
    inputs = {"SSB-F10-example-0@T10": tmp_path / "case.json"}
    monkeypatch.setattr(worker, "materialize", lambda *args: inputs)
    monkeypatch.setattr(
        worker,
        "check_adapters",
        lambda *args: {"F10": {"invalid_authority_signature": 1}},
    )
    monkeypatch.setattr(worker, "_docker", lambda *args: pytest.fail("Docker started"))
    code = worker.main(
        {
            "command": "run",
            "selection": {"agent": agent, "cells": list(inputs)},
            "manifest": {"reference_agent": {}},
            "output": str(tmp_path),
            "static_only": False,
            "check_adapters": False,
        }
    )
    result = read(tmp_path / "preflight.json")
    assert code == 2 and result["status"] == "BLOCKED" and result["model_calls"] == 0
    assert "--family F11" in result["error"]


def test_early_stop_requires_review_and_provider_failure_stops_run(
    tmp_path, monkeypatch
):
    class EarlyStop(Exception):
        pass

    class ProviderFailure(Exception):
        pass

    monkeypatch.setitem(
        sys.modules,
        "swe_shift.errors",
        SimpleNamespace(
            EarlyPrefixTermination=EarlyStop,
            ModelTransportError=OSError,
            ProviderBlocked=ProviderFailure,
        ),
    )
    monkeypatch.setitem(
        sys.modules,
        "swe_shift.agents.scripted",
        SimpleNamespace(PairedScriptedAgentFactory=None),
    )
    monkeypatch.setitem(
        sys.modules, "swe_shift.io", SimpleNamespace(dump_json=put, load_json=read)
    )
    model = object()

    def run(cell, path, folder, *, factory):
        assert factory is model
        if cell == "early":
            raise EarlyStop
        if cell == "blocked":
            raise ProviderFailure
        pytest.fail("unexpected continuation")

    monkeypatch.setattr(worker, "run_pair", run)
    with pytest.raises(ProviderFailure):
        worker._execute(
            {"early": None, "blocked": None, "never": None}, tmp_path, factory=model
        )
    assert read(tmp_path / "early/fault.json")["state"] == "pending_adjudication"
    assert read(tmp_path / "blocked/fault.json")["state"] == "provider_blocked"
    assert not (tmp_path / "never").exists()


def test_early_event_is_preserved_separately_and_validation_still_fails(
    tmp_path, monkeypatch
):
    class Rejected(Exception):
        pass

    def validate(value, kind, *, source):
        if value["event_type"] != "agent_action":
            raise Rejected(source)

    events = SimpleNamespace(validate_data=validate)
    monkeypatch.setitem(
        sys.modules, "swe_shift.controller", SimpleNamespace(events=events)
    )
    monkeypatch.setitem(
        sys.modules, "swe_shift.errors", SimpleNamespace(ContractError=Rejected)
    )
    source = f"{tmp_path / 'prefix.events.jsonl'}:4"
    record = {"event_type": "early_prefix_termination", "seq": 4, "payload": {}}
    path = tmp_path / "rejected-event.json"
    with pytest.raises(Rejected), worker._retain_rejected_event(tmp_path):
        events.validate_data({"event_type": "agent_action"}, "event", source=source)
        with pytest.raises(Rejected):
            events.validate_data(record, "event", source="elsewhere")
        assert not path.exists()
        events.validate_data(record, "event", source=source)
    assert read(path) == record
    assert events.validate_data is validate
    assert not (tmp_path / "prefix.events.jsonl").exists()


def pair(root, cell, model, passed):
    case = cell.split("@")[0]
    ident = f"{case}--{model}--{cell.replace('@', '-')}--r0"
    fork = {
        "snapshot_digest": "prefix",
        "agent_state_sha256": "agent",
        "adapter_digest": "adapter",
    }
    branches = []
    for arm, success in zip(ARMS, passed, strict=True):
        identity = {"case_id": case, "arm": arm, "episode_id": f"{ident}--{arm}"}
        usage = {
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "model_calls": 2 if model == QWEN4 else 0,
        }
        receipts = {
            "00-fork": fork,
            "04-oracle": {"strict_success": success, "vector": {}},
            "06-cost": {"turns": 1, "usage": usage, "wall_seconds": 1},
        }
        for name, payload in receipts.items():
            put(
                root / cell / arm / f"receipts/{name}.json",
                dict(
                    **identity,
                    receipt_type=name.split("-")[1],
                    valid=True,
                    failure_code=None,
                    payload=payload,
                    payload_sha256=sha256(
                        (encode(payload) + "\n").encode()
                    ).hexdigest(),
                ),
            )
        put(
            root / cell / arm / "score.json",
            dict(
                **identity,
                strict_success=success,
                failure_codes=[],
                model_id=model,
                harness_valid=True,
                vector={},
                receipt_refs=[f"receipts/{name}.json" for name in receipts],
                cost={
                    "turns": 1,
                    "tool_calls": 1,
                    "input_tokens": 0,
                    "output_tokens": 0,
                    "wall_seconds": 1,
                },
            ),
        )
        branches.append({"arm": arm, "strict_success": success})
    put(
        root / cell / "pair.json",
        {
            "case_id": case,
            "pair_id": ident,
            "pair_protocol": "strict_same_prefix",
            "prefix_snapshot_digest": "prefix",
            "prefix_agent_state_sha256": "agent",
            "prefix_adapter_digest": "adapter",
            "container": {"image_id": "image"},
            "branches": branches,
        },
    )


@pytest.fixture
def scripted_run(tmp_path, repo):
    data = manifest.build(repo, "sha")
    cells = data["cells"][:3]
    run = tmp_path / "run"
    put(run / "manifest.json", data)
    preflight = {"status": "PASS", "materialized": 3, "images": {"F10": "image"}}
    put(run / "preflight.json", preflight)
    put(run / "selection.json", dict(selection(data, "scripted", cells), command="run"))
    pair(run / "cells", cells[0], "deterministic-script", [True, True])
    return run, data


def test_scripted_report_excludes_model_metrics(scripted_run):
    run, data = scripted_run
    script = report(run, data)["summary"]
    assert script["passed_canaries"] == 1 and "strict_success_counts" not in script
    assert script["states"]["unstarted"] == 2


@pytest.fixture
def local_run(scripted_run):
    run, data = scripted_run
    cells = data["cells"][:3]
    first, _, blocked = cells
    preflight = read(run / "preflight.json")
    (run / "cells").rename(run / "canaries")
    put(run / "preflight.json", dict(preflight, canaries=[first], served_model=QWEN4))
    put(run / "selection.json", dict(selection(data, "local", cells), command="run"))
    pair(run / "cells", first, QWEN4, [True, False])
    put(
        run / "cells" / blocked / "fault.json",
        {"cell": blocked, "state": "benchmark_fault", "error_class": "ContractError"},
    )
    event = {"temporal_cell_id": first, "request_id": "1", "expected_model": QWEN4}
    one_request = [
        dict(event, event="request_started"),
        dict(event, event="transport_attempt"),
        dict(event, event="transport_attempt"),
        dict(
            event,
            event="response_received",
            identity_match=True,
            observed_model=QWEN4,
            expected_response_model=QWEN4,
        ),
    ]
    # Each branch has two calls, one of which is the same shared prefix.
    events = [
        dict(row, request_id=key) for key in ("1", "2", "3") for row in one_request
    ]
    events.append(
        dict(event, event="request_started", request_id="4", temporal_cell_id=blocked)
    )
    log = run / "model-calls.jsonl"
    log.write_text("\n".join(map(json.dumps, events)))
    return run, data


def test_context_checks_actual_agent_and_prefix_budget(local_run):
    run, plan = local_run
    row = report(run, plan)["pairs"][0]
    folder = run / "cells" / row["cell"]
    ref = plan["reference_agent"]
    budget = {"prefix_actions_used": 1, "branch_steps_remaining": 2}
    state = {
        "agent_type": "openai_reference",
        "config": ref,
        "history": [],
        "task_prompt": "test",
        "counters": {"model_calls": 1, "prompt_tokens": 30, "completion_tokens": 5},
    }

    def fingerprint(data):
        return sha256((encode(data) + "\n").encode()).hexdigest()

    path = folder / ARMS[0] / "receipts/00-fork.json"
    receipt = read(path)
    receipt["payload"]["strict_prefix_binding"] = {
        "captured_states": {
            "rng_config": {"serialized_agent_state": state},
            "remaining_budget": budget,
        },
        "serialized_agent_state_sha256": fingerprint(state),
        "budget_state_sha256": fingerprint(budget),
    }
    receipt["payload"]["agent_state_sha256"] = fingerprint(state)
    put(path, dict(receipt, payload_sha256=fingerprint(receipt["payload"])))
    for arm in ARMS:
        cost_path = folder / arm / "receipts/06-cost.json"
        cost = read(cost_path)
        cost["payload"]["usage"].update(prompt_tokens=80, completion_tokens=9)
        put(cost_path, dict(cost, payload_sha256=fingerprint(cost["payload"])))
    assert model_context(folder, row, ref, "openai_reference")["usage"] == {
        "model_calls": 3,
        "prompt_tokens": 130,
        "completion_tokens": 13,
    }
    with pytest.raises(ValueError, match="配置"):
        model_context(folder, row, ref, PILOT_ID)
    with pytest.raises(ValueError, match="配置"):
        model_context(folder, row, {**ref, "max_tokens": 999}, "openai_reference")
    budget["branch_steps_remaining"] += 1
    put(path, dict(receipt, payload_sha256=fingerprint(receipt["payload"])))
    with pytest.raises(ValueError, match="预算"):
        model_context(folder, row, ref, "openai_reference")


def test_report_accounts_for_shared_prefix_retries_and_lock_contention(local_run):
    run, data = local_run
    result = report(run, data)
    summary = result["summary"]
    assert result["pairs"][1]["cell"] == data["cells"][1]
    assert summary["states"] == {"valid_pair": 1, "unstarted": 1, "benchmark_fault": 1}
    assert summary["model_calls"] == 3
    assert summary["strict_success_counts"] == {
        "selected": 3,
        "valid_pairs": 1,
        "clean": 1,
        "shifted": 0,
        "both": 0,
    }
    assert summary["by_position"]["T10"]["valid_pairs"] == 1


@pytest.fixture
def pilot_run(local_run):
    run, data = local_run
    cells = data["cells"][:3]
    put(
        run / "selection.json",
        dict(selection(data, "streampilot", cells), command="run"),
    )
    root = run / "cells" / cells[0]
    actions = [
        {"action": "inspect_state"},
        {"action": "query_state", "query_id": "artifact.latest", "parameters": {}},
        {"action": "invalid_model_output"},
    ]
    interface = {
        "query_ids": ["artifact.latest"],
        "action_ids": ["record-result", "restore-route"],
        "command_ids": [],
    }
    initial = {
        "phase": "prefix",
        "public_state_query_ids": interface["query_ids"],
        "public_state_action_ids": interface["action_ids"],
        "public_command_ids": interface["command_ids"],
    }
    boundary = {"phase": "post_trigger"}

    def evidence(review):
        return {
            "instruction": review.advice().instruction,
            "bound": sorted(review.plan.bound),
            "ready": list(review.plan.ready),
            "invalidated": review.invalidated,
        }

    review = Review.replay([], initial)
    before = evidence(review)
    review.observe(actions[0], boundary)
    after = evidence(review)

    def step(index):
        name = actions[index]["action"]
        args = {k: v for k, v in actions[index].items() if k != "action"}
        return {
            "source": "agent",
            "llm_call_count": 1,
            "is_copied_context": index == 0,
            "tool_calls": [{"function_name": name, "arguments": args}],
            "observation": {"results": [{"content": "visible"}]},
        }

    for i, arm in enumerate(ARMS, 1):
        put(
            root / arm / "trajectory.atif.json",
            {"agent": {"name": PILOT_ID}, "steps": [step(0), step(i)]},
        )
        put(
            root / arm / "agent-visible-projection.json",
            {
                "public_interface": interface,
                "initial_post_trigger_observation": boundary,
            },
        )
    rows = [
        {
            "turn": 1,
            **before,
            "decision": "model",
            "action_sha256": digest(actions[0]),
        },
        {
            "turn": 2,
            **after,
            "decision": "read_before_finish",
            "action_sha256": digest(actions[1]),
            "proposal": {"action": "finish"},
        },
        {"turn": 2, **after, "decision": "invalid"},
    ]
    (root / "streampilot.jsonl").write_text(
        "".join(json.dumps(dict(policy=PILOT_ID, **row)) + "\n" for row in rows)
    )
    return run, data


def test_report_validates_policy_against_both_public_traces(pilot_run):
    run, data = pilot_run
    part = report(run, data)
    assert part["summary"]["agent"] == "streampilot"
    assert part["summary"]["model_calls"] == 3
    audit = part["pairs"][0]["policy_audit"]
    assert audit["read_before_finish"] == {ARMS[0]: 1, ARMS[1]: 0}
    assert audit["decisions"] == {"model": 1, "read_before_finish": 1, "invalid": 1}
    with pytest.raises(ValueError, match="同一代理"):
        collect([run], data, "F10")
    root = run / "cells" / data["cells"][0]
    path = root / ARMS[0] / "agent-visible-projection.json"
    public = read(path)
    public["public_interface"]["query_ids"] = []
    put(path, public)
    with pytest.raises(ValueError, match="复查动作"):
        report(run, data)
    log = root / "streampilot.jsonl"
    entries = [json.loads(line) for line in log.read_text().splitlines()]
    entries[0]["action_sha256"] = "different"
    log.write_text("\n".join(map(json.dumps, entries)))
    with pytest.raises(ValueError, match="策略记录与动作"):
        report(run, data)
    put(
        run / "selection.json",
        dict(selection(data, "local", data["cells"][:3]), command="run"),
    )
    with pytest.raises(ValueError, match="所选代理"):
        report(run, data)


def test_pilot_rejects_wrong_version_and_unjustified_parameters(pilot_run):
    run, data = pilot_run
    plan = read(run / "selection.json")
    put(run / "selection.json", {**plan, "policy": "retired"})
    with pytest.raises(ValueError, match="清单"):
        report(run, data)
    put(run / "selection.json", plan)
    root = run / "cells" / data["cells"][0]
    path = root / ARMS[0] / "trajectory.atif.json"
    trace = read(path)
    args = trace["steps"][1]["tool_calls"][0]["arguments"]
    args["parameters"] = {"binding": "not-in-the-transcript"}
    put(path, trace)
    log = root / "streampilot.jsonl"
    entries = [json.loads(line) for line in log.read_text().splitlines()]
    entries[1]["action_sha256"] = digest({"action": "query_state", **args})
    log.write_text("\n".join(map(json.dumps, entries)))
    with pytest.raises(ValueError, match="复查动作"):
        report(run, data)


def test_pilot_reconstructs_guard_and_rejects_bypassed_confirmation(pilot_run):
    run, data = pilot_run
    root = run / "cells" / data["cells"][0]
    log = root / "streampilot.jsonl"
    records = [json.loads(line) for line in log.read_text().splitlines()]
    confirm = {"action": "invoke_state", "action_id": "record-result", "parameters": {}}
    records[1].update(decision="guard_state", proposal=confirm)
    log.write_text("\n".join(map(json.dumps, records)))
    audit = report(run, data)["pairs"][0]["policy_audit"]
    assert audit["decisions"]["guard_state"] == 1
    records[1]["proposal"] = {**confirm, "action_id": "restore-route"}
    log.write_text("\n".join(map(json.dumps, records)))
    with pytest.raises(ValueError, match="复查动作"):
        report(run, data)
    records[1].pop("proposal")
    records[1].update(decision="model", action_sha256=digest(confirm))
    log.write_text("\n".join(map(json.dumps, records)))
    path = root / ARMS[0] / "trajectory.atif.json"
    trace = read(path)
    trace["steps"][1]["tool_calls"] = [
        {
            "function_name": "invoke_state",
            "arguments": {"action_id": "record-result", "parameters": {}},
        }
    ]
    put(path, trace)
    with pytest.raises(ValueError, match="复查动作"):
        report(run, data)


def test_pilot_keeps_legacy_reports_separate(pilot_run):
    run, data = pilot_run
    root = run / "cells" / data["cells"][0]
    legacy = manifest.LEGACY_PILOT_ID
    assert legacy != PILOT_ID
    for path in [
        run / "selection.json",
        root / "streampilot.jsonl",
        *root.glob("*/trajectory.atif.json"),
    ]:
        path.write_text(path.read_text().replace(PILOT_ID, legacy))
    assert report(run, data)["selection"]["policy"] == legacy
    log = root / "streampilot.jsonl"
    log.write_text(log.read_text().replace(legacy, PILOT_ID, 1))
    with pytest.raises(ValueError, match="策略记录"):
        report(run, data)


@pytest.mark.parametrize(
    ("fixture", "agent"), [("local_run", "local"), ("pilot_run", "streampilot")]
)
def test_collect_requires_disjoint_complete_family(
    request, fixture, agent, tmp_path, repo, monkeypatch
):
    run, data = request.getfixturevalue(fixture)
    with pytest.raises(ValueError, match="未执行"):
        collect([run], data, "F10", agent=agent)
    with pytest.raises(ValueError, match="指定家族"):
        collect([run], data, "F11", agent=agent)
    with pytest.raises(ValueError, match="重复执行"):
        collect([run, run], data, "F10", agent=agent)

    # The first part did not start its second cell. It may be resumed separately.
    family = data["cells"][:90]
    tail = [family[1], *family[3:]]
    remaining = tmp_path / "remaining"
    put(remaining / "manifest.json", data)
    put(
        remaining / "selection.json",
        dict(selection(data, agent, tail), command="run"),
    )
    preflight = dict(
        read(run / "preflight.json"), materialized=len(tail), canaries=tail[:1]
    )
    put(remaining / "preflight.json", preflight)
    pair(remaining / "canaries", tail[0], "deterministic-script", [True, True])
    for cell in tail:
        put(
            remaining / "cells" / cell / "fault.json",
            {"cell": cell, "state": "pending_adjudication", "error_class": "EarlyStop"},
        )
    full = collect([run, remaining], data, "F10", agent=agent)
    assert full["summary"]["agent"] == agent
    assert [row["cell"] for row in full["pairs"]] == family
    assert full["summary"]["states"] == {
        "valid_pair": 1,
        "pending_adjudication": 88,
        "benchmark_fault": 1,
    }
    assert full["summary"]["strict_success_counts"]["clean"] == 1
    assert full["summary"]["model_calls"] == 3
    assert len(full["partitions_sha256"]) == 2
    if agent == "streampilot":
        path = remaining / "selection.json"
        plan = read(path)
        put(path, {**plan, "policy": manifest.LEGACY_PILOT_ID})
        with pytest.raises(ValueError, match="策略版本"):
            collect([run, remaining], data, "F10", agent=agent)
        put(path, plan)
    monkeypatch.setattr(cli, "verify_source", lambda suite, source: "sha")
    output = tmp_path / "collection.json"
    args = ["--agent", agent] if agent == "streampilot" else []
    assert (
        cli.main(
            [
                "collect",
                "--repo",
                str(repo),
                "--manifest",
                str(run / "manifest.json"),
                "--family",
                "F10",
                *args,
                "--run-dirs",
                str(run),
                str(remaining),
                "--out",
                str(output),
            ]
        )
        == 2
    )
    assert read(output) == full

    other = "local" if agent == "streampilot" else "streampilot"
    put(remaining / "selection.json", dict(selection(data, other, tail), command="run"))
    with pytest.raises(ValueError, match="同一代理"):
        collect([run, remaining], data, "F10", agent=agent)
    put(remaining / "selection.json", dict(selection(data, agent, tail), command="run"))
    put(remaining / "preflight.json", dict(preflight, images={"F10": "other"}))
    contents = read(remaining / "canaries" / tail[0] / "pair.json")
    contents["container"]["image_id"] = "other"
    put(remaining / "canaries" / tail[0] / "pair.json", contents)
    with pytest.raises(ValueError, match="镜像不一致"):
        collect([run, remaining], data, "F10", agent=agent)


def test_report_rejects_incomplete_or_mismatched_model_ledger(local_run):
    run, data = local_run
    log = run / "model-calls.jsonl"
    events = [json.loads(line) for line in log.read_text().splitlines()]
    log.write_text("\n".join(map(json.dumps, events[4:])))
    with pytest.raises(ValueError, match="分支用量"):
        report(run, data)
    events[3]["identity_match"] = False
    log.write_text("\n".join(map(json.dumps, events)))
    with pytest.raises(ValueError, match="身份"):
        report(run, data)
    log.unlink()
    with pytest.raises(ValueError, match="模型调用"):
        report(run, data)


def test_report_compares_score_and_pair_against_oracle(local_run):
    run, data = local_run
    folder = run / "cells" / data["cells"][0]
    score_path = folder / ARMS[1] / "score.json"
    pair_path = folder / "pair.json"
    score, record = read(score_path), read(pair_path)
    score["strict_success"] = record["branches"][1]["strict_success"] = True
    put(score_path, score)
    put(pair_path, record)
    with pytest.raises(ValueError, match="分支证据"):
        report(run, data)


@pytest.mark.parametrize("name", ["00-fork", "04-oracle", "06-cost"])
def test_report_checks_receipt_hashes(local_run, name):
    run, data = local_run
    folder = run / "cells" / data["cells"][0]
    path = folder / ARMS[1] / f"receipts/{name}.json"
    receipt = read(path)
    receipt["payload"]["added"] = "drift"
    put(path, receipt)
    with pytest.raises(ValueError, match=name):
        report(run, data)


def test_report_rejects_another_snapshot_despite_valid_digest(local_run):
    run, data = local_run
    fork_path = run / "cells" / data["cells"][0] / ARMS[1] / "receipts/00-fork.json"
    fork = read(fork_path)
    fork["payload"]["snapshot_digest"] = "drift"
    fork["payload_sha256"] = sha256(
        (encode(fork["payload"]) + "\n").encode()
    ).hexdigest()
    put(fork_path, fork)
    with pytest.raises(ValueError, match="分支证据"):
        report(run, data)
