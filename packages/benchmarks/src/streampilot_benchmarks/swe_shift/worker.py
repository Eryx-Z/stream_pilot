"""Isolated worker for the upstream venv. Never run the full official campaign."""

import json
import os
import shutil
import sys
import urllib.request
from collections import Counter, defaultdict
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def check_local(model: dict) -> None:
    from streampilot_benchmarks.swe_shift.manifest import model_config

    if model != model_config(model["endpoint"] + "/v1", model["context_window"]):
        raise ValueError("本机模型配置不符")
    # The upstream reference adapter uses urllib.request.urlopen. Keep its
    # requests in this worker on the same literal loopback origin as discovery.
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect)
    urllib.request.install_opener(opener)
    with opener.open(model["endpoint"] + "/v1/models", timeout=10) as response:
        rows = json.load(response)["data"]
    if not any(row.get("id") == model["model_id"] for row in rows):
        raise ValueError("回环服务未提供指定的 Qwen4 模型")


def materialize(repo: Path, root: Path, manifest: dict, cells: list[str]) -> dict:
    from swe_shift.cli import _task_runner_module
    from swe_shift.runner.paired import (
        _load_private_case_verifier_mount,
        _load_runtime,
        _resolve_runtime_closure,
    )
    from swe_shift.temporal.surface import validate_temporal_profile_file

    profile, _ = validate_temporal_profile_file(repo / "profiles/benchmark.json")
    runner = _task_runner_module()
    inputs = {}
    for cell in cells:
        case_id, pos = cell.split("@")
        expected = manifest["cases"][case_id]
        if cell not in profile["cells"]:
            raise ValueError(f"未登记的单元 {cell}")
        path, _ = runner.materialize_input(repo, cell, root, "evaluation")
        case, task, _, _ = _load_runtime(
            path, expected_root_kind={"swebench_verified", "swe_shift_real"}
        )
        private = Path(os.environ["SWE_SHIFT_PRIVATE_ROOT"]) / case_id
        if not (
            case["case_id"] == case_id
            and case["trigger"]["after_agent_steps"] == expected["action_indices"][pos]
            and task["instance_id"] == expected["instance_id"]
            and (private / "task.sh").is_file()
            and _load_private_case_verifier_mount(case, task)
        ):
            raise ValueError(f"任务、干预位置或验证器不符 {cell}")
        _resolve_runtime_closure(task)
        inputs[cell] = path
    return inputs


def check_adapters(root: Path, inputs: dict) -> dict:
    """Exercise only the bundled adapter operation on its initial state."""
    from swe_shift.adapters.bundle import AdapterBundle
    from swe_shift.errors import HarnessInvalid
    from swe_shift.io import dump_json, load_json
    from swe_shift.runner.paired import _load_adapter_config

    summary = defaultdict(Counter)
    details = {}
    for cell, path in inputs.items():
        case = load_json(path)
        operation = load_json(path.parent / "operator.json")["apply"]
        if operation["operation"] == "composite":
            operation = operation["payload"][0]
        if operation["operation"] != "adapter_transition":
            raise ValueError(f"未找到干预操作 {cell}")
        payload = operation["payload"]
        status = "accepted"
        with TemporaryDirectory() as tmp:
            workspace = Path(tmp) / "workspace"
            workspace.mkdir()
            with AdapterBundle(
                _load_adapter_config(case),
                runtime_dir=Path(tmp) / "state",
                workspace=workspace,
            ) as bundle:
                try:
                    bundle.transition(
                        payload["adapter_id"],
                        payload["operation"],
                        payload["parameters"],
                    )
                except HarnessInvalid as exc:
                    status = (
                        "invalid_authority_signature"
                        if "invalid authority signature" in exc.message
                        else exc.code
                    )
        summary[case["family_id"]][status] += 1
        details[cell] = status
    dump_json(root / "adapters.json", details)
    return dict(summary)


@contextmanager
def _retain_rejected_event(output: Path):
    """Keep upstream's rejected terminal event outside its authoritative journal."""
    from swe_shift.controller import events
    from swe_shift.errors import ContractError

    original = events.validate_data

    def observe(value, kind, *, source):
        try:
            return original(value, kind, source=source)
        except ContractError:
            # The pinned runner emits this event, but its schema omits the type.
            # Preserve the exact object (including its hashes) for diagnostics.
            if (
                kind == "event"
                and value.get("event_type") == "early_prefix_termination"
                and source == f"{output / 'prefix.events.jsonl'}:{value.get('seq')}"
            ):
                with (output / "rejected-event.json").open("x") as stream:
                    json.dump(value, stream, ensure_ascii=False, sort_keys=True)
                    stream.write("\n")
            raise

    events.validate_data = observe
    try:
        yield
    finally:
        events.validate_data = original


def run_pair(cell: str, path: Path, output: Path, *, factory):
    """Inject an upstream AgentFactory, preserving a single prefix and both arms."""
    from swe_shift.runner.paired import run_swe_pair

    os.environ.update(
        SWE_SHIFT_CURRENT_CELL_ID=cell,
        SWE_SHIFT_OVERLAY_ROOT=str(path.parent),
        SWE_SHIFT_CASE_VERIFIER_ONLY="1",
        SWE_SHIFT_CACHED_PRIVATE_ROOT=str(
            Path(os.environ["SWE_SHIFT_PRIVATE_ROOT"]) / cell.split("@")[0]
        ),
    )
    with _retain_rejected_event(output):
        return run_swe_pair(
            path,
            factory=factory,
            output_dir=output,
            repeat=0,
            run_namespace=path.parent.name,
        )


def _execute(inputs: dict, output: Path, *, factory=None) -> list[str]:
    from swe_shift.agents.scripted import PairedScriptedAgentFactory
    from swe_shift.errors import (
        EarlyPrefixTermination,
        ModelTransportError,
        ProviderBlocked,
    )
    from swe_shift.io import dump_json, load_json

    pending = []
    for index, (cell, path) in enumerate(inputs.items(), 1):
        folder = output / cell
        print(
            f"{output.name} {index}/{len(inputs)} {cell}", file=sys.stderr, flush=True
        )
        try:
            agent = factory
            if agent is None:
                agent = PairedScriptedAgentFactory.from_program_document(
                    load_json(path.parent / "actions.json")
                )
            pair = run_pair(cell, path, folder, factory=agent)
            if len(pair.branches) != 2 or any(
                b.score["harness_valid"] is not True
                or (factory is None and b.score["strict_success"] is not True)
                for b in pair.branches
            ):
                raise ValueError(f"配对验证失败 {cell}")
        except Exception as exc:
            state = "benchmark_fault"
            if factory is not None and isinstance(exc, EarlyPrefixTermination):
                state = "pending_adjudication"
            elif isinstance(exc, ProviderBlocked):
                state = "provider_blocked"
            elif isinstance(exc, ModelTransportError):
                state = "pending_transport"
            dump_json(
                folder / "fault.json",
                {"cell": cell, "state": state, "error_class": type(exc).__name__},
            )
            if state != "pending_adjudication":
                raise
            pending.append(cell)
    return pending


def _docker(root: Path):
    from swe_shift.runner.docker_runtime import DockerRuntime, DockerRuntimeConfig

    from streampilot_benchmarks.swe_shift.permissions import install_workspace_access

    os.environ.setdefault("SWE_SHIFT_DOCKER_BIN", shutil.which("docker") or "docker")
    os.environ.setdefault(
        "SWE_SHIFT_DOCKER_HOST",
        os.environ.get("DOCKER_HOST", "unix:///var/run/docker.sock"),
    )
    os.environ.setdefault("SWE_SHIFT_SCRATCH_ROOT", str(root / "scratch"))
    docker = DockerRuntime(DockerRuntimeConfig.from_env())
    install_workspace_access(docker)
    return docker


def pinned_image(docker, case: dict, binding: dict | None) -> str:
    ref = binding["image_id"] if binding else case["container_image"]
    inspected = docker.inspect_image(ref, "PENDING", "PENDING")
    image = inspected["image_id"]
    if binding:
        valid = image == binding["image_id"]
    else:
        expected = case["container_digest"]
        valid = expected in inspected["manifest_digests"] or image == (
            "sha256:" + case["container_config_digest"]
        )
        if not valid:
            # Docker's containerd store may give the multi-platform index digest
            # as the image ID. Resolve its pinned Linux x86_64 child locally.
            result = docker.run(
                [
                    "image",
                    "inspect",
                    "--platform",
                    "linux/amd64",
                    "--format",
                    "{{.Id}}",
                    image,
                ],
                timeout=60,
                check=False,
            )
            valid = (
                result.returncode == 0 and result.stdout.strip() == "sha256:" + expected
            )
    if not valid:
        raise ValueError(f"任务镜像与上游摘要不符 {case['instance_id']}")
    return image


def main(request: dict) -> int:
    from swe_shift.agents.reference import (
        OpenAIReferenceAgentFactory,
        ReferenceAgentConfig,
    )
    from swe_shift.errors import HarnessInvalid
    from swe_shift.io import dump_json
    from swe_shift.paths import project_root
    from swe_shift.runtime_bootstrap import _bundled_private_defaults
    from swe_shift.task_images import image_binding

    from streampilot_benchmarks.swe_shift.manifest import MODEL_AGENTS

    root = Path(request["output"])
    manifest = request["manifest"]
    selected = request["selection"]
    local = selected["agent"] in MODEL_AGENTS
    model = manifest["reference_agent"]
    preflight = {
        "status": "BLOCKED",
        "official": False,
        "model_calls": 0,
        "materialized": 0,
        "canaries": [],
        "images": {},
        "missing_images": [],
    }
    try:
        _bundled_private_defaults()
        repo = project_root()
        inputs = materialize(repo, root, manifest, selected["cells"])
        preflight["materialized"] = len(inputs)
        if request["static_only"]:
            preflight["status"] = "PASS_STATIC_ONLY"
            return 0
        if request["check_adapters"] or local:
            summary = check_adapters(root, inputs)
            preflight["adapter_transitions"] = summary
            if any(set(counts) != {"accepted"} for counts in summary.values()):
                preflight["error"] = "干预操作被上游适配器拒绝，详见 adapters.json"
                if summary.get("F10", {}).get("invalid_authority_signature"):
                    preflight["error"] += (
                        "。F10 签名无效，可用 --family F11 单独检查 F11"
                    )
                return 2
            if request["check_adapters"]:
                preflight["status"] = "PASS_ADAPTERS_ONLY"
                return 0
        docker = _docker(root)
        canaries = {}
        for cell, path in inputs.items():
            case = json.loads(path.read_text())["base_task"]
            task = case["instance_id"]
            if task in preflight["images"] or task in preflight["missing_images"]:
                continue
            canaries[cell] = path
            binding = image_binding(case["container_config_digest"])
            try:
                preflight["images"][task] = pinned_image(docker, case, binding)
            except HarnessInvalid:
                preflight["missing_images"].append(task)
        if preflight["missing_images"]:
            raise ValueError("缺少任务镜像 " + ", ".join(preflight["missing_images"]))
        if local:
            check_local(model)
            preflight["served_model"] = model["model_id"]
        if local or request["command"] == "preflight":
            from streampilot_benchmarks.swe_shift.report import check_canaries

            _execute(canaries, root / "canaries")
            preflight["canaries"] = list(canaries)
            check_canaries(root, manifest, selected, preflight)
        preflight["status"] = "PASS"
    except Exception as exc:
        preflight["error"] = str(exc)
        raise
    finally:
        dump_json(root / "preflight.json", preflight)

    if request["command"] == "preflight":
        return 0
    factory = None
    if local:
        # Ignore any API token inherited from the user's environment.
        os.environ.pop("SWE_SHIFT_API_KEY", None)
        os.environ["SWE_SHIFT_MODEL_CALL_LEDGER"] = str(root / "model-calls.jsonl")
        config = ReferenceAgentConfig(**model)
        if selected["agent"] == "streampilot":
            from swe_shift.io import append_jsonl

            from streampilot_benchmarks.swe_shift.agent import StreamPilotFactory

            def audit(entry: dict) -> None:
                # Routing is owned by the runner. The policy sees only public turns.
                folder = root / "cells" / os.environ["SWE_SHIFT_CURRENT_CELL_ID"]
                append_jsonl(folder / "streampilot.jsonl", entry)

            factory = StreamPilotFactory(config, audit)
        else:
            factory = OpenAIReferenceAgentFactory(config)
    pending = _execute(inputs, root / "cells", factory=factory)
    return 2 if pending else 0


if __name__ == "__main__":
    from swe_shift.errors import SWEShiftError

    # -I ignores PYTHONPATH. The launcher supplies its SDK and benchmark roots.
    sys.path[:0] = sys.argv[1:]
    try:
        sys.exit(main(json.load(sys.stdin)))
    except (SWEShiftError, KeyError, ValueError, RuntimeError, OSError) as exc:
        print(f"{type(exc).__name__} {exc}", file=sys.stderr)
        sys.exit(2)
