"""Paired live Pi runs on the pinned public BFCL V4 long-context split."""

import argparse
import hashlib
import json
import keyword
import subprocess
from concurrent.futures import ProcessPoolExecutor, as_completed
from importlib.metadata import version
from pathlib import Path
from time import sleep

import bfcl_eval
from bfcl_eval.constants.executable_backend_config import (
    MULTI_TURN_FUNC_DOC_FILE_MAPPING,
)
from bfcl_eval.eval_checker.multi_turn_eval.multi_turn_checker import multi_turn_checker
from bfcl_eval.eval_checker.multi_turn_eval.multi_turn_utils import (
    execute_multi_turn_func_call,
)

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(bfcl_eval.__file__).parent / "data"
FILE = "BFCL_v4_multi_turn_long_context.json"
SEED = "streampilot-bfcl-pilot-01"
DOMAINS = ["GorillaFileSystem", "VehicleControlAPI", "TradingBot", "TravelAPI"]
READS = {
    "pwd",
    "ls",
    "cat",
    "find",
    "wc",
    "grep",
    "du",
    "tail",
    "diff",
    "get_current_time",
    "get_stock_info",
    "get_symbol_by_name",
    "get_order_details",
    "get_account_info",
    "trading_get_login_status",
    "get_watchlist",
    "get_order_history",
    "get_available_stocks",
    "travel_get_login_status",
    "get_budget_fiscal_year",
    "get_credit_card_balance",
    "retrieve_invoice",
    "get_booking_history",
    "list_all_airports",
    "get_nearest_airport_by_city",
    "get_all_credit_cards",
    "displayCarStatus",
    "estimate_drive_feasibility_by_mileage",
    "liter_to_gallon",
    "gallon_to_liter",
    "estimate_distance",
    "get_zipcode_based_on_city",
}


def records(path, sha):
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != sha:
        raise ValueError(f"Unexpected BFCL file {path}")
    return {r["id"]: r for r in map(json.loads, data.splitlines())}


def dataset():
    if version("bfcl-eval") != "2026.3.23":
        raise ValueError("Expected bfcl-eval==2026.3.23")
    tasks = records(
        DATA / FILE, "78c3268c5cc8e97c0f4ec6c811b3b9a2bba14323b1830b7a874b06d822749324"
    )
    refs = records(
        DATA / "possible_answer" / FILE,
        "e82aa0e839c39d23c64a05834f7ae024d7c9738ec21738ecee78dc876e3d0d18",
    )
    buckets = {d: [] for d in DOMAINS}
    for key in sorted(
        tasks, key=lambda k: hashlib.sha256(f"{SEED}:{k}".encode()).digest()
    ):
        (domain,) = set(DOMAINS).intersection(tasks[key]["involved_classes"])
        buckets[domain].append(key)
    return [
        (tasks[k], refs[k]["ground_truth"])
        for row in zip(*buckets.values(), strict=True)
        for k in row
    ]


def schema(obj):
    if isinstance(obj, list):
        return [schema(v) for v in obj]
    if not isinstance(obj, dict):
        return obj
    return {
        k: {"dict": "object", "float": "number"}.get(v, v)
        if k == "type" and isinstance(v, str)
        else schema(v)
        for k, v in obj.items()
    }


def catalog(task):
    tools = {}
    for name in task["involved_classes"]:
        path = DATA / "multi_turn_func_doc" / MULTI_TURN_FUNC_DOC_FILE_MAPPING[name]
        for doc in map(json.loads, path.read_bytes().splitlines()):
            fn = doc["name"]
            if fn in tools or not fn.isidentifier() or fn.startswith("_"):
                raise ValueError(fn)
            tools[fn] = {
                "name": fn,
                "description": doc["description"],
                "parameters": schema(doc["parameters"]),
            }
    return tools


def invoke(methods, name, args):
    # Never interpolate raw model syntax into the BFCL checker. Arguments come from JSON.
    if (
        name not in methods
        or not isinstance(args, dict)
        or any(
            not k.isascii() or not k.isidentifier() or keyword.iskeyword(k)
            for k in args
        )
    ):
        raise ValueError("Invalid BFCL call")
    call = name + "(" + ", ".join(f"{k}={v!r}" for k, v in args.items()) + ")"
    try:
        value = methods[name](**args)
        if isinstance(value, dict):
            try:
                return call, json.dumps(value)
            except TypeError:
                pass
        return call, str(value)
    except Exception as exc:  # noqa: BLE001 - BFCL returns tool exceptions as text.
        return call, f"Error during execution: {exc}"


def trial(task, truth, arm):
    tools = catalog(task)
    _, instances = execute_multi_turn_func_call(
        [],
        task["initial_config"],
        task["involved_classes"],
        "live",
        task["id"],
        long_context=True,
    )
    methods = {
        fn: getattr(obj, fn)
        for obj in instances.values()
        for fn in tools
        if hasattr(obj, fn)
    }
    if methods.keys() != tools.keys():
        raise ValueError(tools.keys() - methods.keys())
    questions = [msg["content"] for (msg,) in task["question"]]
    job = {
        "arm": arm,
        "questions": questions,
        "tools": list(tools.values()),
        "reads": sorted(READS & tools.keys()),
    }
    trace = [{} for _ in questions]
    early = calls = scheduled = 0
    with subprocess.Popen(
        ["node", "integrations/pi/bench/bfcl.mjs"],
        cwd=ROOT,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as proc:

        def send(item):
            print(json.dumps(item), file=proc.stdin, flush=True)

        send(job)
        for line in proc.stdout:
            event = json.loads(line)
            if event.get("done"):
                break
            name = event["name"]
            if event["scheduled"]:
                scheduled += 1
            if event["early"] or event["scheduled"]:
                if name not in READS or arm != "C":
                    raise ValueError("Untrusted early call")
                early += int(event["early"])
            call, text = invoke(methods, name, event["args"])
            trace[event["turn"]].setdefault(event["step"], []).append(call)
            calls += 1
            send({"id": event["id"], "text": text})
        else:
            raise RuntimeError("Pi terminated before returning a result")
        proc.stdin.close()
        if proc.wait(timeout=10):
            raise RuntimeError("Pi exited with an error")
    if event["requests"][0]["cached"]:
        raise ValueError("Cache isolation failed")
    result = multi_turn_checker(
        [list(t.values()) for t in trace],
        truth,
        task,
        "multi_turn_long_context",
        "score",
    )
    return dict(
        id=task["id"],
        arm=arm,
        calls=calls,
        early=early,
        scheduled=scheduled,
        passed=result["valid"] and not event.get("failure"),
        error=result.get("error_type"),
        **event,
    )


def pair(i, task, truth):
    # Each arm gets a fresh interpreter, including BFCL's mutable module-level state.
    arms = "CB" if (i % 4 + i // 4) % 2 else "BC"
    with ProcessPoolExecutor(max_workers=1, max_tasks_per_child=1) as worker:
        for attempt in range(3):
            try:
                rows = []
                for arm in arms:
                    row = worker.submit(trial, task, truth, arm).result()
                    if row.get("failure") in {"aborted", "error"}:
                        raise RuntimeError("Provider failed")
                    rows.append(row)
                return rows
            except RuntimeError:
                if attempt == 2:
                    raise
                print("Retrying pair", task["id"], attempt + 1, flush=True)
                sleep(5 * (attempt + 1))


def main():
    from prefill_probe import boundary, config

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--start", type=int, default=0)
    parser.add_argument("--stop", type=int, default=24)
    parser.add_argument("--clients", type=int, default=1)
    parser.add_argument("--completed", type=Path, action="append", default=[])
    args = parser.parse_args()
    completed = set()
    for folder in args.completed:
        for line in (folder / "pairs.jsonl").read_text().splitlines():
            a, b = json.loads(line)
            if a["id"] != b["id"] or {a["arm"], b["arm"]} != {"B", "C"}:
                parser.error("Invalid pair in resume log")
            completed.add(a["id"])
    tasks = dataset()
    if not 0 <= args.start < args.stop <= len(tasks):
        parser.error("Invalid range")
    before = {"config": config(True), "boundary": boundary(), "clients": args.clients}
    args.out.mkdir(parents=True, exist_ok=False)
    (args.out / "before.json").write_text(json.dumps(before, indent=2))
    with (
        (args.out / "pairs.jsonl").open("x") as log,
        ProcessPoolExecutor(args.clients) as pool,
    ):
        jobs = {
            pool.submit(pair, i, *tasks[i]): tasks[i][0]["id"]
            for i in range(args.start, args.stop)
            if tasks[i][0]["id"] not in completed
        }
        failed = []
        for n, job in enumerate(as_completed(jobs), 1):
            try:
                rows = job.result()
            except Exception as exc:  # noqa: BLE001 - retain other pairs before surfacing worker failure.
                failed.append(jobs[job])
                print("Unfinished pair", jobs[job], str(exc)[:180], flush=True)
                continue
            print(json.dumps(rows), file=log, flush=True)
            print(
                n,
                rows[0]["id"],
                [
                    (
                        r["arm"],
                        r["ms"],
                        r["passed"],
                        r["calls"],
                        r["early"],
                        len(r["warm"]),
                        r.get("failure"),
                    )
                    for r in rows
                ],
                flush=True,
            )
    (args.out / "after.json").write_text(json.dumps(boundary(), indent=2))
    if failed:
        raise RuntimeError(f"Use --completed to resume missing pairs: {failed}")


if __name__ == "__main__":
    main()
