"""The sampler must not depend on network, Docker, PyArrow or a model."""

import json
from hashlib import sha256

import pytest

from streampilot_benchmarks.swe_verified import dataset


def task(index):
    return {
        "instance_id": f"a__b-{index}",
        "repo": "a/b",
        "version": "2.3",
        "base_commit": "a" * 40,
        "problem_statement": "Describe the issue",
        "image": f"swebench/sweb.eval.x86_64.a_1776_b-{index}:latest",
    }


def test_seeded_selection_is_order_independent_and_projects_only_public_fields():
    rows = [dict(task(i), patch="gold", eval_script="private") for i in range(6)]
    assert dataset.sample(rows, 3) == [task(i) for i in (1, 4, 3)]
    assert dataset.sample(rows[::-1], 3) == dataset.sample(rows, 3)
    assert dataset.sample(rows, 3, seed=1) == [task(i) for i in (0, 4, 5)]
    for bad in (0, -1, 7):
        with pytest.raises(ValueError):
            dataset.sample(rows, bad)


@pytest.mark.parametrize(
    "change",
    [
        {"instance_id": "../a__b-1"},
        {"image": "example.com/other:latest"},
        {"image": task(2)["image"]},
        {"repo": "other/repo"},
        {"version": "x"},
        {"base_commit": "HEAD"},
        {"problem_statement": ""},
        {"test_patch": "hidden"},
        {"hints_text": "hidden"},
    ],
)
def test_runner_rejects_malformed_or_private_input(tmp_path, change):
    path = tmp_path / "manifest"
    path.write_text(json.dumps(task(1) | change))
    with pytest.raises(ValueError):
        dataset.load_sample(path)


def test_empty_and_duplicate_tasks_are_rejected(tmp_path):
    path = tmp_path / "manifest"
    for count in (0, 2):
        path.write_text((json.dumps(task(1)) + "\n") * count)
        with pytest.raises(ValueError):
            dataset.load_sample(path)


def test_offline_cli_pins_private_data_and_refuses_overwrite(tmp_path, monkeypatch):
    rows = [dict(task(i), eval_script="private") for i in range(500)]
    rows.sort(key=lambda row: row["instance_id"])
    checksum = sha256(dataset._jsonl(rows)).hexdigest()
    monkeypatch.setattr(dataset, "DATA_SHA256", checksum)
    source = tmp_path / "data.jsonl"
    source.write_text("".join(json.dumps(row) + "\n" for row in rows[::-1]))
    manifest = tmp_path / "sample.jsonl"
    args = ["--data", str(source), "--sample", str(manifest)]
    dataset.main(args)
    public = dataset.load_sample(manifest)
    assert len(public) == 20
    assert public == dataset.sample(rows)
    with pytest.raises(FileExistsError):
        dataset.main(args)
    source.write_text(source.read_text().replace("private", "tampered", 1))
    with pytest.raises(ValueError):
        dataset.load(source)
