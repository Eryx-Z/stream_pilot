"""Sample one existing vLLM engine around a benchmark command on this machine."""

import argparse
import http.client
import json
import subprocess
import time
from pathlib import Path

METRICS = {
    "num_requests_running",
    "num_requests_waiting",
    "kv_cache_usage_perc",
    "num_preemptions_total",
    "prompt_tokens_total",
    "generation_tokens_total",
    "prefix_cache_queries_total",
    "prefix_cache_hits_total",
}


def get(endpoint):
    conn = http.client.HTTPConnection("127.0.0.1", 18086, timeout=3)
    try:
        conn.request("GET", endpoint)
        response = conn.getresponse()
        if response.status != 200:
            raise ValueError(response.status)
        return response.read().decode()
    finally:
        conn.close()


def parse_metrics(text):
    values = {}
    for line in text.splitlines():
        if not line.startswith("vllm:"):
            continue
        name = line.partition("{")[0].removeprefix("vllm:").split()[0]
        if name in METRICS:
            if name in values:
                raise ValueError(f"multiple series for {name}")
            values[name] = float(line.split()[-1])
        elif name == "request_success_total":
            # Includes aborted requests. This is not a task success metric.
            values["requests"] = values.get("requests", 0) + int(
                float(line.split()[-1])
            )
    return values


def sample():
    now = time.time()
    values = parse_metrics(get("/metrics"))
    if not METRICS <= values.keys() or "requests" not in values:
        raise ValueError("missing vLLM counters")
    return {"t": now, **values}


def collect(path, command):
    with path.open("x", buffering=1) as f:
        header = {
            "model": json.loads(get("/v1/models")),
            "version": json.loads(get("/version")),
        }
        print(json.dumps(header), file=f)
        print(json.dumps(sample()), file=f)
        with subprocess.Popen(command) as process:
            while True:
                try:
                    process.wait(timeout=0.5)
                except subprocess.TimeoutExpired:
                    pass
                try:
                    point = sample()
                except (OSError, http.client.HTTPException, ValueError) as exc:
                    point = {"t": time.time(), "unavailable": type(exc).__name__}
                print(json.dumps(point), file=f)
                if process.poll() is not None:
                    return process.returncode


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if not args.command:
        parser.error("supply the benchmark command")
    raise SystemExit(collect(args.out, args.command))
