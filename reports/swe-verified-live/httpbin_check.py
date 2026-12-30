"""Supplemental offline check of the Requests issue using its HTTPBIN_URL fixture."""

import argparse
import json
import tarfile
from contextlib import closing
from hashlib import sha256
from importlib.metadata import version
from io import BytesIO
from pathlib import Path

import docker
from streampilot_benchmarks.swe_verified.dataset import load
from streampilot_benchmarks.swe_verified.grader import HARNESS, _evaluate

KEY = "psf__requests-1766"
PYTHON = ["/opt/miniconda3/bin/python", "-IS", "-c"]
SERVER = """
import sys
sys.path.insert(0, '/tmp/httpbin-site')
from httpbin import app
app.run(host='127.0.0.1', port=PORT, ssl_context=TLS)
"""
READY = """
import ssl, time, urllib.request
ctx = ssl.create_default_context(cafile='localhost.pem')
for url in ['http://localhost/get','https://localhost/get']:
    for i in range(50):
        try:
            assert urllib.request.urlopen(url, context=ctx, timeout=1).status == 200
            break
        except OSError:
            if i == 49:
                raise
            time.sleep(.1)
"""


def archive(site):
    def owner(info):
        if not (info.isfile() or info.isdir()):
            raise ValueError(f"Unexpected member {info.name}")
        info.uid = info.gid = 0
        info.uname = info.gname = "root"
        return info

    result = BytesIO()
    with tarfile.open(fileobj=result, mode="w") as stream:
        stream.add(site, arcname="httpbin-site", filter=owner)
    return result.getvalue()


def setup(container, site):
    def run(*cmd):
        result = container.exec_run(list(cmd), workdir="/tmp")
        if result.exit_code:
            raise RuntimeError(result.output.decode(errors="replace"))

    container.put_archive("/tmp", site)
    # This vintage Requests uses a vendored trust store for Session.send().
    # The test switches URL schemes without changing the hostname.
    run(
        "/opt/miniconda3/bin/openssl",
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "1",
        "-subj",
        "/CN=localhost",
        "-addext",
        "subjectAltName=DNS:localhost",
        "-keyout",
        "key.pem",
        "-out",
        "localhost.pem",
    )
    run("bash", "-c", "cat localhost.pem >> /testbed/requests/cacert.pem")
    for port, tls in [(80, None), (443, ("localhost.pem", "key.pem"))]:
        src = f"PORT={port}\nTLS={tls!r}\n" + SERVER
        container.exec_run([*PYTHON, src], workdir="/tmp", detach=True)
    run(*PYTHON, READY)


def check(root):
    assert version("swebench") == HARNESS
    task = next(r for r in load(root / "data.jsonl") if r["instance_id"] == KEY)
    patches = {"base": "", "reference": task["patch"]}
    for m in "ABC":
        attempt = json.loads((root / "live/attempts" / f"{KEY}.{m}.json").read_text())
        patches[m] = attempt["model_patch"]
        assert patches[m]
    site = archive(root / "httpbin-site")
    results = {}
    out = root / "httpbin"
    with closing(docker.from_env(timeout=330)) as client:
        for label, patch in patches.items():
            dest = out / label
            dest.mkdir(exist_ok=True, parents=True)
            pred = {"instance_id": KEY, "mode": label, "model_patch": patch}
            row = _evaluate(
                client,
                task,
                pred,
                dest,
                300,
                environment={"HTTPBIN_URL": "http://localhost/"},
                prepare=lambda c: setup(c, site),
            )
            results[label] = {**row, "patch_sha256": sha256(patch.encode()).hexdigest()}
            print(KEY, label, row["status"], flush=True)
            if label in ("base", "reference"):
                assert row["resolved"] is (label == "reference")
            assert row["status"] in ("resolved", "unresolved")
    (out / "check.json").write_text(json.dumps({KEY: results}, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    check(parser.parse_args().root)
