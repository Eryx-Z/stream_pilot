from pathlib import Path

import streampilot

import streampilot_benchmarks
from streampilot_benchmarks._identity import code_identity


def test_code_identity_tracks_each_distribution(tmp_path, monkeypatch):
    def install(package, directory):
        root = directory / package.__name__
        root.mkdir(parents=True)
        module = root / "__init__.py"
        module.touch()
        monkeypatch.setattr(package, "__file__", str(module))
        return root

    sdk = install(streampilot, tmp_path / "site-packages")
    addon = install(streampilot_benchmarks, tmp_path / "extra")
    base = code_identity()
    assert base["origin"] == "installed"
    (addon / "cli.py").touch()
    split = code_identity()
    assert split["sha256"] != base["sha256"]
    assert split["components"]["streampilot"] == base["components"]["streampilot"]

    (sdk / "cli.py").touch()
    both = code_identity()
    assert both["sha256"] != split["sha256"]
    key = "streampilot_benchmarks"
    assert both["components"][key] == split["components"][key]

    moved = addon.rename(sdk.parent / addon.name)
    monkeypatch.setattr(streampilot_benchmarks, "__file__", str(moved / "__init__.py"))
    assert code_identity() == both


def test_checkout_tracks_both_locks(tmp_path: Path, monkeypatch):
    for package, project in (
        (streampilot, tmp_path),
        (streampilot_benchmarks, tmp_path / "addon"),
    ):
        root = project / "src" / package.__name__
        root.mkdir(parents=True)
        monkeypatch.setattr(package, "__file__", str(root / "__init__.py"))
        (project / "pyproject.toml").write_text('[project]\nversion = "1"')
    before = code_identity()
    for lock in (tmp_path / "uv.lock", tmp_path / "addon/uv.lock"):
        lock.touch()
        after = code_identity()
        assert before["config_sha256"] != after["config_sha256"]
        assert before["sha256"] == after["sha256"]
        before = after
