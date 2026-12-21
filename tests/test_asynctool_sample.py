"""The development draw must feed the normal runner without any model calls."""

import json
from collections import Counter
from hashlib import sha256

import pytest

from streampilot import benchmarks, cli
from streampilot.asynctool.__main__ import load_tasks


@pytest.fixture
def draw(tmp_path, monkeypatch):
    source = tmp_path / "upstream"
    pool = source / benchmarks.SOURCES["asynctool"][2]
    pool.parent.mkdir(parents=True)
    tasks = []
    for count, n, mixed in [
        (120, 2, False),
        (132, 2, True),
        (240, 3, False),
        (220, 3, True),
    ]:
        for _ in range(count):
            tasks.append(
                {
                    "id": str(len(tasks)),
                    "question": "原题",
                    "raw_data": [
                        {"involved_classes": [str(i if mixed else 0)]} for i in range(n)
                    ],
                }
            )
    pool.write_text(json.dumps(tasks))
    monkeypatch.setattr(benchmarks, "verify_source", lambda suite, path: "verified")

    def run(name, seed=20261219, *args):
        out = tmp_path / name
        return cli.main(
            [
                "benchmarks",
                "asynctool",
                "sample",
                "--source",
                str(source),
                "--out",
                str(out),
                "--seed",
                str(seed),
                *args,
            ]
        )

    return run


def test_development_draw_preserves_complete_tasks_and_proportions(tmp_path, draw):
    assert draw("dev") == 0
    raw = (tmp_path / "dev/tasks.json").read_bytes()
    tasks = load_tasks(tmp_path / "upstream", raw, None)
    counts = Counter(
        (len(t["raw_data"]), len({s["involved_classes"][0] for s in t["raw_data"]}))
        for t in tasks
    )
    assert counts == {(2, 1): 16, (2, 2): 18, (3, 1): 32, (3, 3): 30}
    manifest = json.loads((tmp_path / "dev/manifest.json").read_bytes())
    assert manifest["source"] == "verified"
    assert manifest["seed"] == 20261219
    assert manifest["input_sha256"] == sha256(raw).hexdigest()
    assert manifest["task_ids"] == [t["id"] for t in tasks]
    assert manifest["task_count"] == len(set(manifest["task_ids"])) == 96
    assert [
        (s["subtasks"], s["cross_domain"], s["population"], s["selected"])
        for s in manifest["strata"]
    ] == [
        (2, False, 120, 16),
        (2, True, 132, 18),
        (3, False, 240, 32),
        (3, True, 220, 30),
    ]


def test_seed_reproduces_order_and_new_round_cannot_replace_it(tmp_path, draw):
    assert draw("first") == draw("repeat") == draw("next", 20261220) == 0
    assert draw("first", 20261220) == 2
    for name in ("manifest.json", "tasks.json"):
        assert (tmp_path / "first" / name).read_bytes() == (
            tmp_path / "repeat" / name
        ).read_bytes()
    ids = [
        set(json.loads((tmp_path / name / "manifest.json").read_bytes())["task_ids"])
        for name in ("first", "next")
    ]
    assert ids[0] != ids[1]


def test_draw_size_boundaries(tmp_path, draw):
    for size in (0, -1, 713):
        assert draw("invalid", 0, "--size", str(size)) == 2
        assert not (tmp_path / "invalid").exists()
    for size in (1, 712):
        assert draw(str(size), 0, "--size", str(size)) == 0
        raw = (tmp_path / str(size) / "tasks.json").read_bytes()
        assert len(load_tasks(tmp_path / "upstream", raw, None)) == size


def test_source_must_be_verified_and_remain_clean(tmp_path, draw, monkeypatch):
    assert draw("upstream/dev") == 2
    assert not (tmp_path / "upstream/dev").exists()

    def reject(suite, path):
        raise ValueError("wrong revision")

    monkeypatch.setattr(benchmarks, "verify_source", reject)
    assert draw("unverified") == 2
    assert not (tmp_path / "unverified").exists()
