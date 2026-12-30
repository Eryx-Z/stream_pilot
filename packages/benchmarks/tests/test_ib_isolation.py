"""Only a synthetic Docker API. Never start services in the ordinary suite."""

import json
from contextlib import ExitStack
from copy import deepcopy

import pytest

from streampilot_benchmarks.ib_shopping.site import IMAGE, LABEL, Lab


class Engine:
    """Small Docker boundary used to exercise failure paths without a daemon."""

    nid, cid = "a" * 64, "b" * 64

    def __init__(self):
        self.commands = []
        self.host = {
            "Privileged": False,
            "PidMode": "",
            "PortBindings": {},
            "Binds": None,
            "NanoCpus": 2_000_000_000,
            "Memory": 3500 << 20,
            "MemorySwap": 3500 << 20,
            "PidsLimit": 512,
            "SecurityOpt": ["no-new-privileges"],
        }

    def __call__(self, *args):
        self.commands.append(args)
        if args[:2] == ("network", "create"):
            assert "--internal" in args
            self.name = args[-1]
            self.label = {LABEL: args[args.index("--label") + 1].split("=")[1]}
            self.net = {
                "Id": self.nid,
                "Name": self.name,
                "Internal": True,
                "Labels": self.label,
                "Containers": {},
            }
            return self.nid
        if args[:2] == ("network", "inspect"):
            assert args[-1] == self.nid
            return json.dumps([self.net])
        if args[0] == "create":
            assert "--pull=never" in args and args[-1] == IMAGE
            assert args[args.index("--network") + 1] == self.name
            assert not any(
                arg.startswith(("--publish", "--mount", "-v", "-p")) for arg in args
            )
            self.container = {
                "Id": self.cid,
                "Name": "/" + args[args.index("--name") + 1],
                "Image": IMAGE,
                "Labels": deepcopy(self.label),
                "HostConfig": dict(self.host, NetworkMode=self.name),
                "Mounts": [],
                "Networks": {
                    self.name: {"NetworkID": self.nid, "IPAddress": "172.22.0.2"}
                },
            }
            return self.cid
        if args[0] == "inspect":
            assert args[-1] == self.cid
            return json.dumps(self.container)
        if args[0] == "start":
            self.net["Containers"][self.cid] = {}
            return self.cid
        if args[0] == "rm":
            self.net["Containers"] = {}
        if args[0] == "exec":
            raise TimeoutError("simulated cold-start failure")
        return ""


def test_failed_cold_start_removes_only_new_container_then_network():
    engine = Engine()
    with pytest.raises(TimeoutError), Lab(engine) as lab, lab.reset({}):
        pytest.fail("not ready")
    assert engine.commands[-1] == ("network", "rm", engine.nid)
    assert [cmd for cmd in engine.commands if cmd[0] == "rm"] == [
        ("rm", "-f", engine.cid)
    ]


@pytest.mark.parametrize("field", ["Labels", "Id", "Image", "Name"])
def test_cleanup_refuses_foreign_identity(field):
    engine = Engine()
    stack = ExitStack()
    lab = stack.enter_context(Lab(engine))
    stack.enter_context(lab.cold_container())
    engine.container[field] = {} if field == "Labels" else "another"
    with pytest.raises(RuntimeError):
        stack.close()
    assert not any("rm" in cmd for cmd in engine.commands)


@pytest.mark.parametrize(
    "bad_setting",
    [
        {"Privileged": True},
        {"PortBindings": {"80/tcp": []}},
        {"Memory": 0},
        {"PidsLimit": -1},
    ],
)
def test_refuse_unsafe_host_settings_before_start(bad_setting):
    engine = Engine()
    engine.host.update(bad_setting)
    with pytest.raises(RuntimeError), Lab(engine) as lab, lab.cold_container():
        pytest.fail("unsafe")
    assert not any("start" in cmd for cmd in engine.commands)
    assert engine.commands[-1] == ("network", "rm", engine.nid)


def test_only_one_origin_and_an_explicit_login_post():
    from streampilot_benchmarks.ib_shopping.browser import allowed, clean

    origin = "http://172.18.0.2"
    for url in (
        origin + ".evil/",
        origin + ":9000/",
        origin + "@example.org/",
        "http://127.0.0.1/",
        "https://example.org",
        "file:///tmp/test",
    ):
        assert not allowed(origin, url, "GET", False)
    assert allowed(origin, origin + "/search/?q=thing", "GET", False)
    assert allowed(origin, origin + "/customer/account/loginPost/", "POST", True)
    assert not allowed(origin, origin + "/customer/account/loginPost/", "POST", False)
    for method in ("POST", "PATCH", "DELETE"):
        assert not allowed(origin, origin + "/wishlist/index/add/", method, True)
    assert "@" not in clean("Or email me person@example.org")
    assert "234" not in clean("Phone +1 234 555 0100")


def test_only_qwen4_is_supported():
    from streampilot_benchmarks.ib_shopping.agent import Local

    with pytest.raises(ValueError):
        Local("Qwen/Qwen3.5-9B", 18082)


def test_guard_aborts_offsite_redirect_before_any_follow():
    from types import SimpleNamespace

    from streampilot_benchmarks.ib_shopping.browser import guard

    origin = "http://172.18.0.2"
    request = SimpleNamespace(url=origin + "/", method="GET")
    followed = []
    blocked = []

    def fetch(max_redirects, timeout):
        assert max_redirects == 0
        return SimpleNamespace(
            status=302, headers={"location": "//evil.test/"}, dispose=lambda: None
        )

    route = SimpleNamespace(
        request=request,
        fetch=fetch,
        abort=lambda: blocked.append(True),
        fulfill=lambda **kw: followed.append(True),
    )
    log = {"blocked": 0}
    guard(route, origin, False, log)
    assert blocked and not followed and log["blocked"] == 1


@pytest.mark.parametrize("failure", ["fetch", "fulfill", "dispose"])
def test_guard_propagates_real_request_failures(failure):
    from types import SimpleNamespace

    from streampilot_benchmarks.ib_shopping.browser import guard

    origin = "http://172.18.0.2"
    seen = []

    def check(phase):
        seen.append(phase)
        if phase == failure:
            raise RuntimeError(phase)

    def fetch(**kwargs):
        check("fetch")
        return SimpleNamespace(headers={}, dispose=lambda: check("dispose"))

    route = SimpleNamespace(
        request=SimpleNamespace(url=origin + "/", method="GET"),
        fetch=fetch,
        fulfill=lambda **kw: check("fulfill"),
    )
    with pytest.raises(RuntimeError, match=failure):
        guard(route, origin, False, {"blocked": 0})
    assert seen == (
        ["fetch"] if failure == "fetch" else ["fetch", "fulfill", "dispose"]
    )
