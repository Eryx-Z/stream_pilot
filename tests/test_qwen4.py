"""Default local planner through the public CLI, HTTP stream and offline archive."""

import asyncio
import json
import socket
import subprocess
from copy import deepcopy
from hashlib import sha256
from pathlib import Path

import pytest
from test_api import BASE, START, server
from test_providers import DEV, chat, dev_answer, direct_args, packet, service

from streampilot import cli
from streampilot.core.journal import digest
from streampilot.evaluation import manifest, report
from streampilot.execution.semantic import ProviderError
from streampilot.providers import profiles, prompts, transport
from streampilot.providers.live import local_provider

MODEL = "Qwen/Qwen4-35B-A3B"
BASE_URL = "http://127.0.0.1:18084/v1"
SERVER_SHA = "bd122b7c9983b1cdc1f12d44b8dfe20778ba3a7f78b4410ecb1ef62657ef6e99"
SHARDS = {
    "Qwen4-35B-A3B-Q4_K_M-00001-of-00003.gguf": "3541f3a49fa532033534566924d059f408365636fb0bb7e43743e3a1868e972c",
    "Qwen4-35B-A3B-Q4_K_M-00002-of-00003.gguf": "5adee87dac6970b651dae0221d822f8ffbe99f3dbd49b9f654c750ae091a0634",
    "Qwen4-35B-A3B-Q4_K_M-00003-of-00003.gguf": "70d8ede707bb6c36bdd91c3d728b76378e61a991177cdcc7b65bee70dde5f5e7",
}
SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "llama-lab.sh"


@pytest.fixture
def arm(monkeypatch):
    monkeypatch.setattr(profiles.platform, "machine", lambda: "aarch64")
    monkeypatch.setattr(profiles.platform, "system", lambda: "Linux")


def test_main_local_presets_match_the_six_slot_lab(arm):
    expected = local_provider(qwen4=True, parallel=6).profile
    for p in (
        local_provider(),
        local_provider(qwen4=True),
        cli.provider("local"),
        cli.provider("qwen4-35b"),
    ):
        assert p.profile == expected
        assert p.factory().model == MODEL == profiles.MAIN
        assert p.profile_id == digest(expected)
    for name, model in (("qwen-9b", profiles.LEGACY_9B), ("qwen-2b", profiles.SMALL)):
        assert cli.provider(name).profile == cli.provider(name, parallel=1).profile
        assert cli.provider(name).factory().model == model
    for profile in (manifest.fixture_profile(), cli.provider("responses").profile):
        assert manifest.build(profile=profile)["execution"]["workers"] == 1


def test_without_provider_demo_uses_offline_fixture(tmp_path, monkeypatch):
    async def forbidden(*args, **kwargs):
        pytest.fail("default demo attempted HTTP")

    monkeypatch.setattr(transport, "post", forbidden)
    root = tmp_path / "demo"
    assert cli.main(["demo", "--out", str(root)]) == 0
    assert (
        manifest.load(root / "manifest.json")["profile"] == manifest.fixture_profile()
    )


@pytest.mark.parametrize(
    "status, error", [(401, "REQUEST_DENIED"), (200, "MODEL_MISMATCH")]
)
async def test_local_fails_closed_without_switching_models(status, error, monkeypatch):
    async def answer(writer, body):
        if status == 200:
            for frame in chat({**body, "model": profiles.LEGACY_9B}):
                await packet(writer, frame)

    async with service(answer, status=status) as (url, seen):

        def endpoint(model):
            assert model == MODEL
            return url

        monkeypatch.setattr(profiles, "default_endpoint", endpoint)
        with pytest.raises(ProviderError, match=error):
            await cli.provider("local").factory().propose(*direct_args())
        ((_, headers, body),) = seen
        assert body["model"] == MODEL and "authorization" not in headers


@pytest.mark.parametrize("alias", ["local", "qwen4-35b"])
async def test_arm_default_cli_freezes_and_runs_the_same_lab(
    alias, arm, tmp_path, monkeypatch
):
    async def answer(writer, body):
        for frame in chat(body, dev_answer(body)):
            await packet(writer, frame)

    path, root = tmp_path / "dev.json", tmp_path / "runs"
    async with service(answer) as (url, seen):
        monkeypatch.setattr(profiles, "default_endpoint", lambda model: url)
        options = ["--provider", alias]
        make = ["manifest", *options, "--cases", DEV, "--out", str(path)]
        assert await asyncio.to_thread(cli.main, make) == 0
        m = manifest.load(path)
        assert not seen and report.is_live_profile(m["profile"])
        assert m["execution"]["workers"] == m["profile"]["declared_lab"]["slots"] == 6
        run = ["evaluate", *options, "--manifest", str(path), "--out", str(root)]
        assert await asyncio.to_thread(cli.main, run) == 0
        assert len(seen) == 6
        for _, headers, body in seen:
            assert "authorization" not in headers and body["model"] == MODEL


@pytest.mark.parametrize("slots", (1, 4, 6, 8))
def test_registered_lab_round_trip(arm, tmp_path, monkeypatch, slots):
    path = tmp_path / "manifest.json"
    args = ["--provider", "qwen4-35b", "--parallel", str(slots)]
    assert cli.main(["manifest", *args, "--out", str(path)]) == 0
    m = manifest.load(path)
    profile = m["profile"]
    assert profile == local_provider(qwen4=True, parallel=slots).profile
    assert profile["model"] == MODEL
    assert profile["endpoint_hash"] == digest(BASE_URL)
    assert profile["revision"] == "3491e7cd686ae33d406931faf76db98fc6cb9c06"
    assert profile["max_paid_usd"] == 0 and profile["max_output_tokens"] == 1024
    assert profile["sampling"] == {"temperature": 0, "seed": 20261218}
    assert m["execution"]["workers"] == slots and report.is_live_profile(profile)
    assert profile["declared_lab"] == {
        "arch": "aarch64",
        "gpu": "GB10",
        "cuda": "13.0",
        "server_sha256": SERVER_SHA,
        "weights_repo": "ggml-org/Qwen4-35B-A3B-GGUF",
        "weight_shards": [{"file": f, "sha256": h} for f, h in SHARDS.items()],
        "quantization": "Q4_K_M",
        "engine": "b13432",
        "commit": "34100709e7d87e4131c0ba1a641a486540993a85",
        "context": 8192,
        "slots": slots,
        "thinking": False,
        "cache_prompt": False,
        "total_context": slots * 8192,
        "continuous_batching": True,
        "scheduling": "fifo-refill-v1",
        "threads": 6,
        "batch_size": 1024,
        "ubatch_size": 512,
        "speculation": False,
    }
    monkeypatch.setattr(profiles.platform, "machine", lambda: "x86_64")
    assert manifest.load(path, analysis=True) == m
    assert not report.is_live_profile(cli.provider("qwen4-35b").profile)


def test_explicit_loopback_is_always_diagnostic_and_cannot_relabel_weights(arm):
    for base in (BASE_URL, "http://[::1]:3333/v1"):
        p = cli.provider("qwen4-35b", base_url=base).profile
        profiles.validate(p)
        assert not report.is_live_profile(p)
        assert p["declared_lab"]["arch"] == "unspecified"
    provider = local_provider(qwen4=True)
    profile = provider.profile
    lab = profile["declared_lab"]
    original = deepcopy(lab["weight_shards"])
    lab["weight_shards"][1]["sha256"] = original[0]["sha256"]
    assert provider.factory().profile_id != digest(profile)
    assert (
        local_provider(qwen4=True).profile["declared_lab"]["weight_shards"] == original
    )
    for change in (
        {},
        {"weight_shards": original[::-1]},
        {"weight_shards": original[:2]},
        {"weight_shards": original, "arch": "x86_64", "gpu": "RTX 4060 Laptop"},
        {"weight_shards": original, "speculation": True},
        {"weight_shards": original, "batch_size": 512},
        {"weight_shards": original, "server_sha256": "0" * 64},
    ):
        bad = {**profile, "declared_lab": {**lab, **change}}
        assert not report.is_live_profile(bad)
        with pytest.raises(ValueError):
            manifest.build(profile=bad)
    clean = local_provider(qwen4=True).profile
    for change in (
        {"model": "Qwen/other"},
        {"endpoint_hash": "0" * 64},
        {"revision": "main"},
    ):
        with pytest.raises(ValueError):
            profiles.validate({**clean, **change})


def test_explicit_legacy_defaults_and_five_slots_keep_the_same_bytes(arm):
    assert cli.provider("fixture-replay") is None
    # Ordered profile bytes from af237d7, including the old single-slot declarations.
    for small, width, expected in (
        (False, 1, "8b44cd7d79867a244e521d227ee326b2e5f51315561a0c161ece7830196651fc"),
        (True, 1, "231f5273e1e3bebf2815bf7056793d5b1edec17b17a04fbd7b2d7d9a0663879f"),
        (False, 5, "a2c34d131413e20e9e5261c10834dc24a4292b659a5daf95207d5513e1c538ac"),
        (True, 5, "ac11ce89929535b6dafa97de4c94b0e67719b2c220ab37442b0c2a468fb93423"),
    ):
        current = local_provider(
            small=small, legacy_9b=not small, parallel=width
        ).profile
        old = {**current, **prompts.identity("financial-report-v2")}
        profiles.validate(old)
        assert sha256(prompts.serialize(old)).hexdigest() == expected
        assert (
            cli.provider("qwen-2b" if small else "qwen-9b", parallel=width).profile
            == current
        )


def test_v5_guidance_preserves_public_input_and_exact_v2_wire_receipts():
    current = local_provider().profile
    assert current["prompt_version"] == "financial-report-v5"
    version4 = prompts.identity("financial-report-v4")
    assert (
        version4["prompt_hash"]
        == "a4f6cf869dd0627b2344005367400b637aa36db87842af38a3603316b41c150c"
    )
    profiles.validate({**current, **version4})
    original = prompts.identity("financial-report-v3")
    assert (
        original["prompt_hash"]
        == "c534e7cbd78b2ae958a5603d81078215dac6e6c6d4d17644714ddcb2b820ff56"
    )
    profiles.validate({**current, **original})
    archived = {**current, **prompts.identity("financial-report-v2")}
    assert archived["schema_hash"] == current["schema_hash"]
    assert archived["prompt_hash"] != current["prompt_hash"]
    for strategy, expected in (
        ("patch", "026bab43bb8e3d69ea148363af45e90f161028609d92c74d2d8294573ffd1b7d"),
        ("replace", "a15f6ba8625bc65f16ec6319d329c0f239ed2738bd2b824d8cc688d145925391"),
    ):
        snapshot, revisions, budget = direct_args()
        snapshot["strategy"] = strategy
        old = prompts.body(archived, snapshot, revisions, budget)
        assert sha256(prompts.serialize(old)).hexdigest() == expected
        live = prompts.body(current, snapshot, revisions, budget)
        assert old["messages"][1] == live["messages"][1]
        guidance = live["messages"][0]["content"]
        assert "fy=null" in guidance and "SUMMARY_MEMBERS" in guidance
        assert "各公司" in guidance and "members=null" in guidance
        assert "千 U" in guidance and "kU" in guidance and "UNIT_MISMATCH" in guidance
        assert "REFRESH_SCOPE" in guidance and ("changes=[]" in guidance) == (
            strategy == "patch"
        )
    for changed in (
        {"prompt_hash": current["prompt_hash"]},
        {"prompt_version": "financial-report-v6"},
    ):
        with pytest.raises(ValueError):
            profiles.validate({**archived, **changed})


def test_routed_archives_require_one_consistent_prompt_version():
    current = local_provider(small=True, parallel=6).profile
    legacy = prompts.identity("financial-report-v2")
    main = {**local_provider().profile, **legacy}
    routed = profiles.routed({**current, **legacy}, main)
    assert routed["prompt_version"] == "financial-report-v2"
    profiles.validate(routed)
    with pytest.raises(ValueError):
        profiles.routed(current, main)
    with pytest.raises(ValueError):
        profiles.validate({**routed, **prompts.identity()})


@pytest.mark.parametrize("alias", ["local", "qwen4-35b"])
def test_main_rejects_invalid_combinations_before_use(tmp_path, alias):
    assert (
        local_provider(qwen4=True, max_output_tokens=8191).profile["max_output_tokens"]
        == 8191
    )
    for opts in (
        {"small": True, "qwen4": True},
        {"qwen4": 1},
        {"qwen4": "false"},
        {"legacy_9b": 1},
        {"legacy_9b": None},
        {"small": 0},
        {"legacy_9b": True, "small": True},
        {"legacy_9b": True, "qwen4": True},
    ):
        with pytest.raises(ValueError):
            local_provider(**opts)
    for opts in (
        {"base_url": "http://localhost:18084/v1"},
        {"base_url": "https://example.org/v1"},
        {"allow_paid": True},
        {"ledger": tmp_path / "book"},
        {"responses_config": tmp_path / "prices.toml"},
        {"max_output_tokens": 0},
        {"max_output_tokens": 8192},
        {"parallel": 5},
        {"parallel": None},
        {"parallel": True},
        {"parallel": 6.0},
    ):
        with pytest.raises(ValueError):
            cli.provider(alias, **opts)
    with pytest.raises(ValueError):
        cli.provider("qwen4")
    assert (
        cli.main(
            [
                "manifest",
                "--provider",
                alias,
                "--parallel",
                "5",
                "--out",
                str(tmp_path / "forbidden.json"),
            ]
        )
        == 2
    )
    assert not list(tmp_path.iterdir())


def test_serve_sends_identical_bytes_except_model(tmp_path):
    requests = []
    with socket.socket() as model:
        model.bind(("127.0.0.1", 0))
        model.settimeout(10)
        model.listen()
        url = f"http://127.0.0.1:{model.getsockname()[1]}/v1"
        for alias in ("qwen-9b", "qwen4-35b", "local"):
            with server(
                tmp_path / alias, "--provider", alias, "--base-url", url
            ) as http:
                response = http.post(BASE, json=START)
                assert response.status_code == 201
                peer, _ = model.accept()
                peer.settimeout(5)
                with peer, peer.makefile("rb") as stream:
                    assert stream.readline().startswith(b"POST /v1/chat/completions ")
                    headers = dict(
                        line.lower().strip().split(b": ", 1)
                        for line in iter(stream.readline, b"\r\n")
                    )
                    assert b"authorization" not in headers
                    requests.append(stream.read(int(headers[b"content-length"])))
                    path = f"{BASE}/{response.json()['run_id']}/commands"
                    stop = {"kind": "stop", "client_event_id": "end"}
                    assert http.post(path, json=stop).json()["status"] == "STOPPED"
    old, candidate, default = requests
    assert default == candidate
    assert json.loads(candidate)["model"] == MODEL
    assert old.replace(b"Qwen/Qwen3.5-9B", MODEL.encode(), 1) == candidate


@pytest.mark.parametrize(("alias", "slots"), [("local", 6), ("qwen4-35b", 1)])
async def test_demo_evaluate_and_offline_replay(
    tmp_path, monkeypatch, capsys, alias, slots
):
    async def answer(writer, body):
        for frame in chat(body, dev_answer(body)):
            await packet(writer, frame)

    demo, root, path = tmp_path / "demo", tmp_path / "study", tmp_path / "plan.json"
    async with service(answer) as (url, seen):
        opts = ["--provider", alias, "--base-url", url]
        width = [] if slots == 6 else ["--parallel", str(slots)]
        assert (
            await asyncio.to_thread(
                cli.main, ["demo", *opts, *width, "--out", str(demo)]
            )
            == 0
        )
        assert len(seen) == 3 and "严格验收 通过" in capsys.readouterr().out
        create = [
            "manifest",
            *opts,
            *width,
            "--cases",
            DEV,
            "--out",
            str(path),
        ]
        assert await asyncio.to_thread(cli.main, create) == 0
        run = ["evaluate", *opts, "--manifest", str(path), "--out", str(root)]
        assert await asyncio.to_thread(cli.main, [*run, "--parallel", "4"]) == 2
        assert len(seen) == 3 and not root.exists()
        assert await asyncio.to_thread(cli.main, [*run, *width]) == 0
        assert len(seen) == 9
        assert all(body["model"] == MODEL for _, _, body in seen)

    async def forbidden(*args, **kwargs):
        pytest.fail("offline replay attempted HTTP")

    monkeypatch.setattr(transport, "post", forbidden)
    for archive in (demo, root):
        archived = manifest.load(archive / "manifest.json")
        assert archived["execution"]["workers"] == slots
        assert archived["profile"]["declared_lab"]["slots"] == slots
        assert not report.analyze(archive)["live"]
        replay = [
            "replay",
            "--run-dir",
            str(archive),
            "--case",
            DEV,
            "--policy",
            "patch_async",
        ]
        assert await asyncio.to_thread(cli.main, replay) == 0
        assert "重放一致" in capsys.readouterr().out


def launch(root, *args, machine="aarch64", action="serve-qwen4"):
    # Substitute digests for tiny fixtures. The real sha256sum still checks each file.
    simulate = """
    uname() { if [[ "$1" == -m ]]; then echo "$MACHINE"; else echo Linux; fi; }
    sha256sum() { sed -f fixture-digests | command sha256sum "$@"; }
    source "$0" "$@"
    """
    return subprocess.run(
        ["bash", "-c", simulate, SCRIPT, action, *args],
        check=False,
        env={
            "MACHINE": machine,
            "STREAMPILOT_LAB": str(root),
            "FAKE_KEY": "not-for-server",
        },
        capture_output=True,
        timeout=3,
        text=True,
    )


@pytest.fixture
def lab(tmp_path):
    root = tmp_path / "lab"
    for folder in (
        "runtime/llama",
        "models",
        "tmp",
        "cache/home",
        "cache/CUDA",
        "cache/huggingface",
    ):
        (root / folder).mkdir(parents=True)
    stub = root / "runtime/llama/llama-server"
    stub.write_text(
        '#!/bin/bash\n[[ -z "$FAKE_KEY" ]] || exit 9\nprintf "%s\\n" "$@" >args\n'
    )
    stub.chmod(0o700)
    signatures = {SERVER_SHA: stub}
    for filename, signature in SHARDS.items():
        shard = root / "models" / filename
        shard.write_text(filename)
        signatures[signature] = shard
    (root / "fixture-digests").write_text(
        "".join(
            f"s/^{expected}/{sha256(file.read_bytes()).hexdigest()}/\n"
            for expected, file in signatures.items()
        )
    )
    return root


@pytest.mark.parametrize("action", ["serve", "serve-qwen4"])
@pytest.mark.parametrize("slots", (1, 4, 6, 8))
def test_launcher_only_needs_the_pinned_arm_server_and_three_shards(lab, slots, action):
    args = [] if slots == 6 else ["--parallel", str(slots)]
    result = launch(lab, *args, action=action)
    assert result.returncode == 0, result.stderr
    argv = (lab / "args").read_text().splitlines()
    for option, value in {
        "--model": lab / "models" / next(iter(SHARDS)),
        "--alias": MODEL,
        "--host": "127.0.0.1",
        "--port": 18084,
        "--parallel": slots,
        "--ctx-size": slots * 8192,
        "--threads": 6,
        "--batch-size": 1024,
        "--ubatch-size": 512,
        "--temp": 0,
        "--seed": 20261218,
        "--reasoning": "off",
        "--cache-ram": 0,
    }.items():
        assert argv.count(option) == 1 and argv[argv.index(option) + 1] == str(value)
    assert {"--offline", "--cont-batching", "--no-cache-prompt"} <= set(argv)
    assert not any("mtp" in arg or arg.startswith("--spec") for arg in argv)


def test_launcher_rejects_wrong_platform_slots_and_links_before_start(lab):
    for action in ("serve", "serve-qwen4"):
        result = launch(lab, machine="x86_64", action=action)
        assert result.returncode == 2 and "GB10" in result.stderr
        for value in ("5", "0", "6 --host 0.0.0.0"):
            result = launch(lab, "--parallel", value, action=action)
            assert result.returncode == 2 and "并发" in result.stderr
    shard = lab / "models" / next(iter(SHARDS))
    moved = shard.rename(lab.parent / "outside")
    assert launch(lab).returncode == 2 and not shard.exists()
    shard.symlink_to(moved)
    assert launch(lab).returncode == 2
    assert not (lab / "args").exists()


def test_launcher_rejects_a_link_in_the_library_search_path(lab):
    (lab / "runtime/cuda").symlink_to(lab.parent, target_is_directory=True)
    assert launch(lab).returncode == 2
    assert not (lab / "args").exists()


def test_legacy_verify_and_serve_do_not_require_qwen4(lab):
    (lab / "models").rename(lab / "unused")
    (lab / "models").mkdir()
    with (lab / "fixture-digests").open("a") as mapping:
        for small in (False, True):
            profile = local_provider(small=small, legacy_9b=not small).profile
            name = profile["model"].split("/")[1]
            file = lab / "models" / f"{name}-Q4_K_M.gguf"
            file.write_text(name)
            expected = profile["declared_lab"]["weights_sha256"]
            mapping.write(f"s/^{expected}/{sha256(file.read_bytes()).hexdigest()}/\n")
    assert launch(lab, action="verify").returncode == 0
    assert not (lab / "args").exists()
    assert launch(lab, action="serve").returncode == 2
    assert not (lab / "args").exists()
    for action, port in (("serve-9b", "18082"), ("serve-small", "18083")):
        assert launch(lab, action=action).returncode == 0
        argv = (lab / "args").read_text().splitlines()
        assert argv[argv.index("--port") + 1] == port
        assert argv[argv.index("--batch-size") + 1] == "512"
        assert argv[argv.index("--ubatch-size") + 1] == "256"
        assert "--cont-batching" not in argv
        assert argv[argv.index("--parallel") + 1] == "1"
        assert launch(lab, "--parallel", "5", action=action).returncode == 0
        argv = (lab / "args").read_text().splitlines()
        assert argv[argv.index("--parallel") + 1] == "5"


@pytest.mark.parametrize(
    "path", ["runtime/llama/llama-server", *(f"models/{f}" for f in SHARDS)]
)
def test_launcher_checks_every_digest(lab, path):
    (lab / path).write_bytes(b"bad")
    result = launch(lab)
    assert result.returncode != 0 and f"{path}: FAILED" in result.stdout
    assert not (lab / "args").exists()


def test_benchmarks_use_a_separate_loopback_server_and_long_context(lab):
    action = "serve-benchmark"
    assert launch(lab, action=action, machine="x86_64").returncode == 2
    assert launch(lab, "--parallel", "4", action=action).returncode == 2
    assert not (lab / "args").exists()
    result = launch(lab, action=action)
    assert result.returncode == 0, result.stderr
    argv = (lab / "args").read_text().splitlines()
    for option, value in {
        "--alias": MODEL,
        "--host": "127.0.0.1",
        "--port": 18085,
        "--parallel": 2,
        "--ctx-size": 131072,
        "--reasoning": "off",
    }.items():
        assert argv.count(option) == 1 and argv[argv.index(option) + 1] == str(value)
    assert {"--offline", "--cache-prompt", "--no-context-shift"} <= set(argv)
