import pytest

import streampilot
from streampilot._identity import code_identity


def test_code_identity_tracks_installed_extensions_by_logical_path(
    tmp_path, monkeypatch
):
    sdk = tmp_path / "site-packages" / "streampilot"
    sdk.mkdir(parents=True)
    (sdk / "__init__.py").touch()
    addon = tmp_path / "extra" / "streampilot"
    addon.mkdir(parents=True)
    (addon / "benchmarks.py").touch()
    monkeypatch.setattr(streampilot, "__path__", [str(sdk)])
    base = code_identity()
    assert base["origin"] == "installed"
    monkeypatch.setattr(streampilot, "__path__", [str(sdk), str(addon)])
    split = code_identity()
    assert split["sha256"] != base["sha256"]
    (sdk / "benchmarks.py").touch()
    with pytest.raises(ValueError, match="benchmarks.py"):
        code_identity()
    monkeypatch.setattr(streampilot, "__path__", [str(sdk)])
    assert code_identity() == split
