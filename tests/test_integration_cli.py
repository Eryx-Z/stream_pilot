import json
from hashlib import sha256
from pathlib import Path

from streampilot.cli import main

CONFIG = Path(__file__).resolve().parents[1] / "configs/integration.toml"


def demo(root, config=CONFIG):
    return main(
        [
            "integration",
            "demo",
            "--case",
            "delivery-switch-01",
            "--config",
            str(config),
            "--out",
            str(root),
        ]
    )


def test_config_rejected_before_creating_output(tmp_path):
    bad = tmp_path / "bad.toml"
    bad.write_text(CONFIG.read_text().replace("max_resends = 1", "max_resends = 2"))
    assert demo(tmp_path / "out", bad) == 2
    assert not (tmp_path / "out").exists()


def test_delivery_replay_sealed_workbook_and_no_overwrite(tmp_path):
    root = tmp_path / "delivery"
    assert demo(root) == 0
    summary = json.loads((root / "verdict.json").read_bytes())
    assert summary["passed"] and len(summary["cases"]) == 4
    source = sha256((root / "report.xlsx").read_bytes()).hexdigest()
    page = (root / "replay.html").read_text()
    assert source in page and "report.xlsx" in page and "<!--records-->" not in page
    for case in summary["cases"]:
        record = json.loads((root / case / "record.json").read_bytes())
        assert record["workbook"] == source
    assert demo(root) == 2


def test_p0_verify_does_not_inherit_test_filters(tmp_path, monkeypatch):
    monkeypatch.setenv("PYTEST_ADDOPTS", "-k test_t08_t09_serial_barriers")
    root = tmp_path / "check"
    assert (
        main(
            [
                "integration",
                "verify",
                "--suite",
                "p0",
                "--config",
                str(CONFIG),
                "--out",
                str(root),
            ]
        )
        == 0
    )
    suite = json.loads((root / "verdict.json").read_bytes())["suite"]
    assert any(row["test"].startswith("test_t21_") for row in suite["checks"])
    assert any(row["test"].startswith("test_t20_") for row in suite["checks"])


def test_p0_verify_rejects_a_missing_parameter_variant(tmp_path, monkeypatch):
    from streampilot import integration

    real_run = integration.subprocess.run

    def filtered(command, **kwargs):
        if "--junitxml" in command:
            command = [
                *command,
                "--deselect=tests/test_experiments.py::test_t03_trial_and_independent_binding[True]",
            ]
        return real_run(command, **kwargs)

    monkeypatch.setattr(integration.subprocess, "run", filtered)
    suite, code = integration._verify(tmp_path)
    assert code == 2 and suite["status"] == "incomplete"
    assert suite["missing"] == [
        "tests/test_experiments.py::test_t03_trial_and_independent_binding[True]"
    ]
