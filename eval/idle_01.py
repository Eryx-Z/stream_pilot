"""Replay concurrent model/tool jobs, an edit, a stalled graph and a deadline."""

import argparse
import asyncio
import json
from dataclasses import asdict
from pathlib import Path
from time import monotonic_ns

from streampilot.asynctool.agent import OPTIONS, Local, OutputLimit, _unique
from streampilot.core.journal import digest
from streampilot.execution.progress_session import ProgressSession
from streampilot.planning.progress import Receipt
from streampilot.planning.requirements import Goal, StepSpec, derive_requirements
from streampilot.providers.profiles import QWEN4

QUESTIONS = {1: "Where is my parcel?", 2: "Why was I charged twice?"}
LABELS = {1: "shipping", 2: "billing"}
DIRECTORY = {"shipping": "S-04", "billing": "B-17"}


def messages(question):
    return [
        {
            "role": "system",
            "content": 'Classify the support request. Return only {"category":"shipping"} or {"category":"billing"}.',
        },
        {"role": "user", "content": question},
    ]


def plan(revision, name):
    steps = {
        "category": StepSpec(
            "M",
            "classify",
            ("valid",),
            required_values=("category",),
            selectors=("/question",),
            params=(("question", QUESTIONS[revision]),),
        ),
        "directory": StepSpec(
            "T", "directory", ("valid",), required_values=tuple(DIRECTORY)
        ),
        "route": StepSpec(
            "J",
            "route",
            ("valid",),
            deps=("category", "directory"),
            required_values=("queue",),
        ),
    }
    goal = {"stall": "unknown", "deadline": "directory"}.get(name, "route")
    return derive_requirements(Goal(revision, (goal,)), steps, set())


def validate(node, generation, value):
    if node == "M":
        if isinstance(value, OutputLimit):
            raise ValueError("truncated answer")
        value = json.loads(value, object_pairs_hook=_unique)
        expected = {"category": LABELS[generation]}
    elif node == "T":
        expected = DIRECTORY
    else:
        expected = {"queue": DIRECTORY[LABELS[generation]]}
    if value != expected:
        raise ValueError("unverified answer")
    return tuple(expected.items())


async def scenario(name, provider):
    session = ProgressSession(plan(1, name), model_actions={"classify"}, slots=1)
    begun, read, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    loop = asyncio.get_running_loop()
    origin = monotonic_ns()
    jobs = {}
    edits = []

    def now():
        return monotonic_ns() - origin

    async def classify(job, row):
        question = dict(job.spec.params)["question"]
        chat = messages(question)
        row.update(question=question, request=digest(chat))
        if provider is None:
            row["request_start_ns"] = now()
            begun.set()
            await release.wait()
            row["request_end_ns"] = now()
            return json.dumps({"category": LABELS[job.ticket.generation]})

        def infer():
            start = now()
            loop.call_soon_threadsafe(begun.set)
            output = provider.inference(chat)
            return start, now(), output

        start, end, output = await asyncio.to_thread(infer)
        row.update(
            request_start_ns=start,
            request_end_ns=end,
            input_tokens=output["input_tokens"],
            output_tokens=output["output_tokens"],
        )
        # The barrier can delay delivery but never modifies the recorded HTTP interval.
        await release.wait()
        return output["response"]

    async def worker(job):
        ticket = job.ticket
        row = jobs[ticket] = {
            "id": ticket.attempt_id,
            "node": ticket.node_id,
            "worker": job.worker,
            "generation": ticket.generation,
            "inputs": list(ticket.inputs),
            "start_ns": now(),
            "receipt": None,
            "cancelled": False,
        }
        try:
            if ticket.node_id == "M":
                raw = await classify(job, row)
            elif ticket.node_id == "T":
                if name == "deadline":
                    await asyncio.Event().wait()
                await begun.wait()
                row["read_ns"] = now()
                raw = dict(DIRECTORY)
            else:
                category, directory = (dict(r.values) for r in job.inputs)
                raw = {"queue": directory[category["category"]]}
            row["raw"] = raw
            return raw
        except asyncio.CancelledError:
            row["cancelled"] = True
            raise
        finally:
            row["end_ns"] = now()

    def verify(job, raw):
        ticket = job.ticket
        values = validate(ticket.node_id, ticket.generation, raw)
        receipt = Receipt(ticket, (("valid", True),), values)
        jobs[ticket]["receipt"] = receipt.ref
        if ticket.node_id == "T":
            # Queue control after the receipt wakes the owner. No timer guesses.
            loop.call_soon(read.set)
        return receipt

    async def control():
        await read.wait()
        if not session.idle or len(session.receipts) != 1:
            raise ValueError("model was not the only remaining dependency")
        if name == "revision":
            edits.append({"kind": "revision", "at_ns": now()})
            session.revise(2, ("/question",))
            await asyncio.sleep(0)  # let the event loop observe the dispatch freeze
            edits.append({"kind": "plan_installed", "at_ns": now()})
            if not session.install(plan(2, name)):
                raise ValueError("plan rejected")
        release.set()

    async with asyncio.timeout(135):
        async with asyncio.TaskGroup() as group:
            if name in ("overlap", "revision"):
                controller = group.create_task(control())
            result = await session.run_async(
                model=worker,
                tool=worker,
                verify=verify,
                timeout=0.1 if name == "deadline" else 130,
            )
            if name in ("overlap", "revision") and not controller.done():
                controller.cancel()
    return {
        "name": name,
        "elapsed_ns": now(),
        "result": result.kind,
        "reason": result.reason,
        "jobs": list(jobs.values()),
        "controls": edits,
        "idle": [
            dict(asdict(i), start_ns=i.start_ns - origin, end_ns=i.end_ns - origin)
            for i in session.idle_spans
        ],
        "receipts": [r.ref for r in session.receipts],
    }


async def run_demo(provider=None):
    return {
        "version": 1,
        "provider": QWEN4 if provider else "fixture",
        "options": OPTIONS if provider else None,
        "cases": [
            await scenario(name, provider)
            for name in ("overlap", "revision", "stall", "deadline")
        ],
    }


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def audit(record):
    """Independently reconstruct evidence identities and the final dependency join."""
    from streampilot.planning.progress import Ticket

    require(
        record["version"] == 1 and record["provider"] in ("fixture", QWEN4),
        "unknown fixture",
    )
    expected = {
        "overlap": ("RETURN", "verified", "MTJ"),
        "revision": ("RETURN", "verified", "MTMJ"),
        "stall": ("BLOCK", "unresolved requirement", ""),
        "deadline": ("BLOCK", "deadline", "T"),
    }
    for case, name in zip(record["cases"], expected, strict=True):
        jobs, spans = case["jobs"], case["idle"]
        need = (case["result"], case["reason"], "".join(r["node"] for r in jobs))
        require(
            case["name"] == name and need == expected[name],
            "unexpected jobs or terminal decision",
        )
        ids = {r["id"]: r["worker"] for r in jobs}
        require(len(ids) == len(jobs), "duplicate job")
        last_end = 0
        for span in spans:
            require(
                last_end <= span["start_ns"] <= span["end_ns"] <= case["elapsed_ns"]
                and span["sources"],
                "unfounded idle",
            )
            last_end = span["end_ns"]
            for source in span["sources"]:
                kind, key = source.split(":", 1)
                require(
                    source == "install:2" or ids.get(key) == kind, "unknown wake source"
                )
            if attempt := span["attempt_id"]:
                require(
                    attempt in ids and f"{ids[attempt]}:{attempt}" in span["sources"],
                    "wake outside registered sources",
                )
        require(bool(spans) == bool(jobs), "missing idle or fictitious wait")
        for r in jobs:
            require(
                0 <= r["start_ns"] <= r["end_ns"] <= case["elapsed_ns"], "bad job times"
            )
            if name == "deadline":
                require(
                    r["cancelled"]
                    and not r["receipt"]
                    and spans[-1]["wake"] == "deadline",
                    "late acceptance",
                )
                continue
            require(not r["cancelled"], "unexpected cancellation")
            ticket = Ticket(r["node"], r["generation"], r["id"], tuple(r["inputs"]))
            if r["node"] == "M":
                require(
                    r["question"] == QUESTIONS[r["generation"]]
                    and r["request"] == digest(messages(r["question"])),
                    "changed input",
                )
                require(
                    r["start_ns"]
                    <= r["request_start_ns"]
                    <= r["request_end_ns"]
                    <= r["end_ns"],
                    "bad inference time",
                )
            if name == "revision" and r is jobs[0]:
                require(r["receipt"] is None, "old reply entered the verifier")
                continue
            ref = Receipt(
                ticket,
                (("valid", True),),
                validate(r["node"], r["generation"], r["raw"]),
            ).ref
            require(r["receipt"] == ref, "unverified evidence")
        require(
            set(case["receipts"]) == {r["receipt"] for r in jobs if r["receipt"]},
            "wrong visible results",
        )
        if case["result"] == "RETURN":
            first, read, final, join = (
                jobs[0],
                jobs[1],
                jobs[-2] if len(jobs) == 4 else jobs[0],
                jobs[-1],
            )
            require(
                first["request_start_ns"]
                <= read["read_ns"]
                <= read["end_ns"]
                <= first["request_end_ns"],
                "no provider overlap",
            )
            require(
                join["inputs"] == [final["receipt"], read["receipt"]]
                and join["start_ns"] >= final["end_ns"],
                "stale join",
            )
            require(
                join["generation"] == final["generation"] == 1 + (name == "revision"),
                "wrong generation",
            )
            if name == "revision":
                edit, install = case["controls"]
                require(
                    read["end_ns"]
                    <= edit["at_ns"]
                    <= install["at_ns"]
                    <= first["request_end_ns"]
                    <= final["start_ns"],
                    "edit missed the in-flight request",
                )
                require(
                    {"revision", "plan_installed", "quarantined"}
                    <= {s["wake"] for s in spans},
                    "incomplete revision trace",
                )


def render(record):
    audit(record)
    data = json.dumps(record, ensure_ascii=False, allow_nan=False).replace(
        "<", "\\u003c"
    )
    return (
        Path(__file__)
        .with_suffix(".html")
        .read_text(encoding="utf-8")
        .replace("__TRACE__", data)
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path)
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--live", action="store_true", help="use the forwarded Qwen4 endpoint"
    )
    group.add_argument("--verify", type=Path, help="verify an existing trace offline")
    args = parser.parse_args()
    if args.verify:
        record = json.loads(args.verify.read_bytes(), object_pairs_hook=_unique)
    else:
        if not args.out or args.out.exists():
            parser.error("supply a new directory with --out")
        service = Local(QWEN4, "http://127.0.0.1:18085/v1", 60) if args.live else None
        record = asyncio.run(run_demo(service))
    audit(record)
    if args.out:
        args.out.mkdir(parents=True)
        (args.out / "trace.json").write_text(
            json.dumps(record, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
        )
        (args.out / "replay.html").write_text(render(record), encoding="utf-8")
    for case in record["cases"]:
        print(
            case["name"],
            case["result"],
            case["reason"],
            len(case["idle"]),
            "idle spans",
        )
