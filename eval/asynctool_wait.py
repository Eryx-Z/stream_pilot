"""Isolated AsyncTool delay=1 experiment. Never publish as a stock benchmark run."""

import argparse
import json
import os
import random
from copy import deepcopy
from pathlib import Path

from guard_outcomes import inspect_subtask, upstream
from replay_guard import SOURCE
from streampilot_benchmarks._json import digest
from streampilot_benchmarks.asynctool.__main__ import load_tasks, write
from streampilot_benchmarks.asynctool.agent import (
    OPTIONS,
    Calls,
    Local,
    OutputLimit,
    reference_steps,
)
from streampilot_benchmarks.asynctool.clock import Clock
from streampilot_benchmarks.asynctool.guard import _EVENTS
from streampilot_benchmarks.asynctool.policy import StreamPilot
from streampilot_benchmarks.asynctool.runner import summarize
from streampilot_benchmarks.asynctool.wait import WaitPolicy

from streampilot.providers.endpoints import QWEN4

ARMS = ("v3", "wait", "unordered", "facts", "recover")


def setup(query):
    from executerPool import ExecuterPool
    from extractManager import ExtractManager
    from runner import (
        QUERY_PROMPT,
        SINGLE_FUNCTION_SYSTEM_PROMPT_WITHOUT_FUNC_DOC,
        get_func_content,
    )

    pool = ExecuterPool()
    docs = []
    steps = []
    for part in query["raw_data"]:
        (name,) = part["involved_classes"]
        pool.add_executer(
            part["id"], name, deepcopy((part["initial_config"] or {}).get(name, {}))
        )
        docs.extend(get_func_content(part["ground_truth"], name, func_filter=True))
        steps.append(reference_steps(part))
    system = SINGLE_FUNCTION_SYSTEM_PROMPT_WITHOUT_FUNC_DOC.format(
        function_list=json.dumps(docs, ensure_ascii=False)
    )
    messages = [
        {"role": "system", "content": system},
        {"role": "user", "content": QUERY_PROMPT.format(tasks_list=query["question"])},
    ]
    return pool, Calls(ExtractManager(), steps), messages


def run(query, arm, infer, checks):
    from evalResult import EvalResult

    random.seed(query["id"])
    pool, calls, messages = setup(query)
    policy = (
        StreamPilot(None)
        if arm == "v3"
        else WaitPolicy(recommend=arm == "wait", recover=arm == "recover")
    )
    clock = Clock(pool, arm in ("facts", "recover"))
    trace = []
    actions = []
    stop = "turn_limit"
    for n in range(policy.max_turns):
        request = policy.request(messages)
        result = infer(n, request)
        raw = result["response"]
        proposal = policy.submit(raw)
        state = policy.turns[-1]
        turn = {**result, "request": digest(request)}
        trace.append(turn)
        if "guard" in state or state.get("wait") == "recovered":
            turn["blocked"] = state.get("guard", {}).get("reason", "pending_write")
            turn["event"] = json.loads(raw)["func_name"] in _EVENTS
        if proposal is None:
            continue
        if "wait" in state:
            turn["wait"] = state["wait"]
            feedback = clock.tick()
        else:
            parsed = calls.input_extract(proposal)
            if not parsed:
                stop = calls.stop
                break
            (sent,) = parsed.functions
            actions.append(json.loads(raw))
            turn["call"] = len(actions)
            feedback = clock.tick(sent)
        turn["feedback"] = feedback
        messages.extend(
            [
                {"role": "assistant", "content": proposal},
                {"role": "user", "content": feedback},
            ]
        )
    grouped = {}
    for call in clock.sent:
        grouped.setdefault(call.id, []).append(call.func)
    extracted = [{k: v} for k, v in grouped.items()]
    valid = {
        "raw_data": deepcopy(query["raw_data"]),
        "valid_data": {"current_model_response_extract": extracted},
    }
    acc, process = EvalResult().compute_acc([{"id": query["id"], "valid": valid}])
    scores = summarize(
        [query], [{"acc": acc, "process_list": process}], {query["id"]: {}}
    )["tasks"][0]
    extra = damage = 0
    for raw_task, score in zip(query["raw_data"], process[0]["sub_task"], strict=True):
        key = raw_task["id"]
        outcome = inspect_subtask(
            checks,
            raw_task,
            score,
            [a for a in actions if a["id"] == key],
            grouped.get(key, []),
        )
        extra += outcome.extra
        damage += outcome.damaged
    row = {
        k: scores[k] for k in ("id", "acc_final", "subtasks_passed", "subtask_count")
    }
    row.update(
        stop=stop,
        turns=len(trace),
        calls=len(actions),
        post_success_calls=extra,
        damaged=damage,
        blocked=sum("blocked" in t for t in trace),
        repeat_events=sum(t.get("event", False) for t in trace),
        waits=sum(t.get("wait") == "requested" for t in trace),
        recovered=sum(t.get("wait") == "recovered" for t in trace),
        **{k: sum(t[k] for t in trace) for k in ("input_tokens", "output_tokens")},
    )
    return {"row": row, "trace": trace}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--arm", choices=ARMS, required=True)
    parser.add_argument("--base-url", default="http://127.0.0.1:18085/v1")
    parser.add_argument(
        "--prefix",
        type=Path,
        help="Reuse identical requests through the first automatic wait, recover arm only",
    )
    args = parser.parse_args()
    os.environ["PYTHON_DOTENV_DISABLED"] = "1"
    checks = upstream()
    tasks = load_tasks(SOURCE, args.input.read_bytes(), None)
    settings = {
        "protocol": "asynctool-wait-experiment",
        "arm": args.arm,
        "input": digest(tasks),
        "model": QWEN4,
        "generation": OPTIONS,
        "delay": 1,
        "max_turns": 26,
    }
    model = Local(QWEN4, args.base_url, 120)
    if args.prefix and (
        args.arm != "recover"
        or json.loads((args.prefix / "config.json").read_bytes())
        != {**settings, "arm": "facts"}
    ):
        raise ValueError("prefix must come from corresponding facts run")
    args.out.mkdir(mode=0o700, parents=True, exist_ok=False)
    write(args.out / "config.json", settings)
    for index, task in enumerate(tasks):
        name = f"{index:03}.json"
        prefix = []
        saved = None
        if args.prefix:
            saved = json.loads((args.prefix / name).read_bytes())
            if saved["row"]["id"] != task["id"]:
                raise ValueError("mismatched prefix")
            for t in saved["trace"]:
                prefix.append(t)
                if t.get("blocked") == "pending_write":
                    break

        def infer(n, messages, prefix=prefix, saved=saved):
            if n >= len(prefix):
                return model.inference(messages)
            record = prefix[n]
            if digest(messages) != record["request"]:
                raise ValueError("request drift")
            response = record["response"]
            if n == len(saved["trace"]) - 1 and saved["row"]["stop"] == "output_limit":
                response = OutputLimit(response)
            return {
                "response": response,
                "input_tokens": record["input_tokens"],
                "output_tokens": record["output_tokens"],
            }

        item = run(task, args.arm, infer, checks)
        item["replayed"] = len(prefix)
        write(args.out / name, item)
        print(index + 1, json.dumps(item["row"]), flush=True)


if __name__ == "__main__":
    main()
