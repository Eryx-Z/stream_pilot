"""Offline SWE-bench Verified grading worker. Run in a separate swebench==5.0.2 venv.

Only this process sees the official test scripts. Each prediction gets a fresh,
network-disabled container. Never mount host files or pull missing images here.
"""

import argparse
import json
import tarfile
from contextlib import closing
from hashlib import sha256
from importlib.metadata import version
from io import BytesIO
from pathlib import Path

from streampilot_benchmarks._json import digest, load_object

from .dataset import load

HARNESS = "5.0.2"
# The evaluation images already contain a testbed. Isolated pip builds
# otherwise try to fetch the build backend from PyPI, masking test failures.
PIP_ENV = {"PIP_NO_INDEX": "1", "PIP_NO_BUILD_ISOLATION": "0"}


def _jobs(data: Path, predictions: Path):
    # Verify the full release, including the scripts and exact image names.
    rows = {task["instance_id"]: task for task in load(data)}
    seen = set()
    for line in predictions.read_text().splitlines():
        pred = load_object(line)
        key = pred["instance_id"]
        mode = pred.get("mode", pred.get("model_name_or_path"))
        if mode not in ("A", "B", "C") or (key, mode) in seen or key not in rows:
            raise ValueError(f"unknown or duplicate prediction: {key!r} {mode!r}")
        seen.add((key, mode))
        patch = pred["model_patch"]
        if patch is not None and not isinstance(patch, str):
            raise TypeError("model_patch must be a string or null")
        yield rows[key], {"instance_id": key, "mode": mode, "model_patch": patch or ""}


def _copy(container, src: Path, dest: Path):
    # A host file may be mode 0600 and owned by a different uid. Keep the
    # host copy private. The sandbox has no DAC_OVERRIDE capability.
    archive = BytesIO()
    data = src.read_bytes()
    with tarfile.open(fileobj=archive, mode="w") as tar:
        info = tarfile.TarInfo(dest.name)
        info.size = len(data)
        tar.addfile(info, BytesIO(data))
    container.put_archive(str(dest.parent), archive.getvalue())


def _apply(container, path: Path) -> bool:
    from swebench.harness.constants import CONTAINER_PATCH_FILE
    from swebench.harness.run_evaluation import GIT_APPLY_CMDS

    _copy(container, path, Path(CONTAINER_PATCH_FILE))
    with path.with_suffix(".log").open("wb") as log:
        for i, command in enumerate(GIT_APPLY_CMDS):
            if i:
                container.exec_run(
                    ["/bin/bash", "-c", "git checkout -- . ; git clean -fd"]
                )
            result = container.exec_run(f"{command} {CONTAINER_PATCH_FILE}")
            log.write(result.output)
            if result.exit_code == 0:
                return True
        check = container.exec_run(
            f"git apply --check --reverse {CONTAINER_PATCH_FILE}"
        )
        return check.exit_code == 0


def _evaluate(
    client,
    task: dict,
    pred: dict,
    folder: Path,
    timeout: int,
    *,
    environment=None,
    prepare=None,
) -> dict:
    """Run a fresh evaluation. Optional fixtures are only for separate controls."""
    from swebench.harness.docker_utils import exec_run_with_timeout
    from swebench.harness.grading import get_eval_report
    from swebench.harness.utils import make_test_spec

    spec = make_test_spec(task)
    image = client.images.get(spec.image)
    result = {"image_id": image.id, "resolved": None}
    container = client.containers.create(
        image=image.id,
        command="sleep infinity",
        working_dir="/testbed",
        environment={**PIP_ENV, **(environment or {})},
        network_mode="none",
        cap_drop=["ALL"],
        security_opt=["no-new-privileges:true"],
        mem_limit="3g",
        nano_cpus=2_000_000_000,
        pids_limit=384,
    )
    try:
        container.start()
        if prepare is not None:
            prepare(container)
        patch = folder / "patch.diff"
        patch.write_text(pred["model_patch"])
        # A negative control can evaluate the unmodified checkout. grade()
        # scores empty model submissions as failures without calling this worker.
        if pred["model_patch"] and not _apply(container, patch):
            return dict(result, status="apply_failed", resolved=False)
        script = folder / "eval.sh"
        script.write_text(spec.eval_script)
        _copy(container, script, Path("/eval.sh"))
        output, timed_out, seconds = exec_run_with_timeout(
            container, "/bin/bash /eval.sh", timeout
        )
        log = folder / "test_output.txt"
        log.write_text(output)
        result["test_seconds"] = round(seconds, 3)
        if timed_out:
            return dict(result, status="timeout")
    finally:
        container.remove(force=True, v=True)

    report = get_eval_report(spec, pred, str(log), include_tests_status=True)
    (folder / "report.json").write_text(json.dumps(report, indent=2))
    entry = report[spec.instance_id]
    if entry["infra_failure"]:
        return dict(
            result, status="infra_failure", reason=entry["infra_failure_reason"]
        )
    if "tests_status" not in entry:
        # A patch can break test collection. Respect the harness verdict
        # unless it specifically flags an environmental failure above.
        return dict(
            result,
            status="unparsed",
            resolved=entry["resolved"],
            reason=entry.get("infra_failure_reason"),
        )
    resolved = entry["resolved"]
    return dict(
        result, status="resolved" if resolved else "unresolved", resolved=resolved
    )


def _run(task: dict, pred: dict, folder: Path, timeout: int) -> dict:
    import docker

    if version("swebench") != HARNESS:
        raise RuntimeError(f"requires swebench=={HARNESS}")
    folder.mkdir(parents=True, exist_ok=True)
    try:
        with closing(docker.from_env(timeout=timeout + 30)) as client:
            return _evaluate(client, task, pred, folder, timeout)
    except docker.errors.DockerException as exc:
        return {"status": "docker_error", "resolved": None, "reason": str(exc)}


def grade(data: Path, predictions: Path, out: Path, timeout: int = 300) -> list[dict]:
    """Resume a growing predictions JSONL without reusing scores for changed inputs."""
    jobs = list(_jobs(data, predictions))
    out.mkdir(exist_ok=True, parents=True)
    summary = out / "grades.jsonl"
    grades = {}
    if summary.exists():
        for line in summary.read_text().splitlines():
            item = load_object(line)
            grades[item["instance_id"], item["mode"]] = item
        if grades.keys() - {(p["instance_id"], p["mode"]) for _, p in jobs}:
            raise ValueError("predictions were removed, use a new --out")

    for task, pred in jobs:
        key = pred["instance_id"], pred["mode"]
        row = {
            "instance_id": key[0],
            "mode": key[1],
            "harness": HARNESS,
            "pip": PIP_ENV,
        }
        row["patch_sha256"] = sha256(pred["model_patch"].encode()).hexdigest()
        row["task_sha256"] = digest(task)
        if key in grades:
            if any(grades[key].get(k) != v for k, v in row.items()):
                raise ValueError(f"grading inputs changed for {key}, use a new --out")
            if grades[key]["resolved"] is not None:
                continue
        if not pred["model_patch"].strip():
            row.update(status="empty_patch", resolved=False)
        else:
            row.update(_run(task, pred, out / key[1] / key[0], timeout))
        grades[key] = row
        tmp = summary.with_suffix(".tmp")
        tmp.write_text("".join(json.dumps(g) + "\n" for g in grades.values()))
        tmp.replace(summary)
        print(*key, row["status"], flush=True)
    return list(grades.values())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--predictions", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--timeout", type=int, default=300)
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("--timeout must be positive")
    grades = grade(**vars(args))
    if any(g["resolved"] is None for g in grades):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
