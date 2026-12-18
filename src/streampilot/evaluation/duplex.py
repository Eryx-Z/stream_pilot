"""H5 development driver for asynchronous replanning during streamed output."""

import argparse
import asyncio
from pathlib import Path

from streampilot.core import Coordinator, CoordinatorError
from streampilot.core.journal import encode
from streampilot.execution.semantic import Telemetry
from streampilot.providers import profiles
from streampilot.providers.live import local_provider
from streampilot.providers.replay import ReplayPlanner
from streampilot.runtime import Runtime

from . import cases, driver, manifest, oracle
from ._files import put
from ._intervention import Intervention
from ._measurements import Trace
from ._requests import check_requests

_CASE = "report-switch-01.B"
_ASSIGNMENTS = {"early": 0, "late": 1_000_000_000, "stop": 0}
_FIXTURE_TAIL_S = 1.25
_TIMEOUT_S = 180


class _Fixture(ReplayPlanner):
    """Two scripted fragments. Their timing does not depend on the driver."""

    provider = model = "fixture-stream"

    async def propose_with_telemetry(self, snapshot, revisions, budget, *, telemetry):
        text = encode(await self.propose(snapshot, revisions, budget))
        telemetry.usage(wire_sends=0)
        first, tail = text[:1], text[1:]
        if first:
            telemetry.first_token()
        if snapshot["accepted_rev"] == 2 and _FIXTURE_TAIL_S:
            # Simulate a provider that cannot retract an already submitted reply.
            loop = asyncio.get_running_loop()
            due = loop.time() + _FIXTURE_TAIL_S
            try:
                await asyncio.sleep(_FIXTURE_TAIL_S)
            except asyncio.CancelledError:
                await asyncio.sleep(max(0, due - loop.time()))
        telemetry.stream_finished_ns = telemetry.clock()
        return first + tail


class _Probe:
    """Observe the first U2 content callback without holding the provider."""

    def __init__(self, planner):
        self.planner = planner
        self.provider, self.model = planner.provider, planner.model
        self.profile_id = planner.profile_id
        self.ready = asyncio.Event()
        self.task: asyncio.Task | None = None
        self.stream: Telemetry | None = None
        self.sent_ns = self.cancel_ns = None
        self.cancel_requested = False

    async def propose_with_telemetry(self, snapshot, revisions, budget, *, telemetry):
        if snapshot["accepted_rev"] == 2:
            record = telemetry.on_token

            def first(at):
                record(at)
                if self.stream is None:
                    self.stream = telemetry
                    self.task = asyncio.current_task()
                    self.ready.set()

            telemetry.on_token = first
        return await self.planner.propose_with_telemetry(
            snapshot, revisions, budget, telemetry=telemetry
        )

    async def interrupt(self, exp: driver._Experiment, name: str) -> None:
        # A failed or empty stream must not leave the driver waiting for text.
        terminal = asyncio.create_task(exp.rt.wait(exp.run))
        terminal.add_done_callback(lambda _: self.ready.set())
        try:
            await self.ready.wait()
            if self.stream is None:
                raise driver._Missing("NO_U2_CONTENT")
            first = self.stream.fields["first_token_ns"]
            due = first + _ASSIGNMENTS[name]
            while (remaining := due - exp.rt.clock()) > 0:
                await asyncio.sleep(remaining / 1e9)
            self.sent_ns = exp.rt.clock()
            if name == "stop":
                receipt = await exp.rt.submit(
                    exp.run, {"kind": "stop", "client_event_id": "stop"}
                )
                exp.schedule.append({"type": "stop", **receipt})
            else:
                await exp.message(3)
            # Commit control first. Only cancel the old provider task, never the
            # runtime's validation and rejection of a late answer.
            if self.stream.stream_finished_ns is None and not self.task.done():
                self.cancel_ns = exp.rt.clock()
                self.cancel_requested = self.task.cancel()
        finally:
            terminal.cancel()

    def window(self, result: dict, name: str) -> dict:
        events = result["events"]
        first = next(
            (
                e
                for e in events
                if e["type"] == "model.first_token" and e["through_rev"] == 2
            ),
            {},
        )
        call = next(
            (q for q in result["requests"] if q["call_id"] == first.get("call_id")), {}
        )
        control = next(
            (
                e
                for e in events
                if e["type"] == "control.accepted"
                and e["client_event_id"] == ("stop" if name == "stop" else "m3")
            ),
            {},
        )
        start = first.get("first_token_ns")
        due = start + _ASSIGNMENTS[name] if first else None
        finish = self.stream.stream_finished_ns if self.stream else None
        end = finish or call.get("returned_ns") or call.get("completed_ns")
        miss = None
        if not first:
            miss = (
                "NO_U2_CONTENT"
                if any(q["through_rev"] == 2 for q in result["requests"])
                else "NO_U2_REQUEST"
            )
        elif end and self.sent_ns and end <= self.sent_ns:
            miss = "U2_ENDED"
        elif not control or not self.sent_ns:
            miss = "CONTROL_NOT_ACCEPTED"
        elif not (
            end
            and first["seq"] < control["seq"]
            and due <= self.sent_ns <= control["t_in"] <= control["t_accept"] < end
        ):
            miss = "OUTSIDE_WINDOW"
        stale = bool(control and first) and any(
            e["type"] == "plan.rejected"
            and e["reason"] == "STALE_PLAN"
            and e["seq"] > control["seq"]
            and e["through_rev"] == 2
            and e["request_id"] == first["request_id"]
            for e in events
        )
        return {
            "hit": miss is None,
            "miss": miss,
            "request_id": first.get("request_id"),
            "call_id": first.get("call_id"),
            "first_token_ns": start,
            "due_ns": due,
            "submitted_ns": self.sent_ns,
            "t_in": control.get("t_in"),
            "t_accept": control.get("t_accept"),
            "t_accept_upper": control.get("t_accept_upper"),
            "stream_finished_ns": finish,
            "returned_ns": call.get("returned_ns"),
            "cancel_ns": self.cancel_ns,
            "cancel_requested": self.cancel_requested,
            "stale": stale,
        }


class _DuringGeneration(Intervention):
    """Keep the trial's business audits, replacing its tool-specific injection."""

    def boundary(self):
        window = self.run["window"]
        self.triggered = window["hit"]
        self.check(
            self.first("control.accepted", accepted_rev=3),
            "during_u2",
            self.triggered,
            "U3 在 U2 首段正文后且生成结束前受理",
            True,
            window,
        )

    def faults(self):
        self.check(
            self.first("plan.rejected", through_rev=2),
            "stale_u2",
            self.run["window"]["stale"],
            "过时的 U2 请求须以 STALE_PLAN 拒绝",
            True,
            self.run["window"]["stale"],
        )
        self.check(
            {},
            "settled",
            not self.run["missing"] and self.run["state"]["status"] == "SUCCEEDED",
            "改口后须在预算内完成并回收旧请求",
            "SUCCEEDED",
            [self.run["state"]["status"], self.run["missing"]],
        )


async def _drive(path: Path, data: dict, name: str, provider) -> dict:
    replay = None if provider else _Fixture()
    probe = _Probe(provider.factory() if provider else replay)
    script = cases.deliveries(_CASE) if provider else cases.scenario(_CASE)
    barriers = driver.Barriers()
    u1 = barriers.hold("plan.installed", through_rev=1)
    async with Runtime(
        path, data, planner=probe, checkpoint=barriers, max_wall_s=_TIMEOUT_S
    ) as rt:
        exp = driver._Experiment(rt, barriers, script, replay)
        drained = False
        try:
            async with asyncio.timeout(_TIMEOUT_S) as exp.timer:
                await exp.message(1, "patch_async")
                await exp.require(u1)
                await exp.message(2)
                exp.release(u1)
                await probe.interrupt(exp, name)
                await rt.wait(exp.run)
                await rt.drain(exp.run)
                drained = True
        except (TimeoutError, driver._Missing, CoordinatorError) as exc:
            if isinstance(exc, CoordinatorError) and exc.code != "TERMINAL":
                raise
            timeout = isinstance(exc, TimeoutError)
            state = await rt.snapshot(exp.run)
            if state["status"] in {"RUNNING", "REPLANNING"}:
                rt.core.fail(state, "RUN_TIMEOUT" if timeout else "MISSING_TRIGGER")
            reason = exc.code if isinstance(exc, CoordinatorError) else str(exc)
            exp.missing.append({"reason": "TIMEOUT" if timeout else reason})
        finally:
            u1.release(cleanup=True)
            rt.sessions[exp.run].planning.driver_timer = None
        result = await exp.collect("end_to_end", drained=drained)
        result["window"] = probe.window(result, name)
    return result


def _stop_checks(path: Path, audit: Intervention, score: dict) -> dict:
    result = audit.run
    state, window = result["state"], result["window"]
    with Coordinator(path) as core:
        reopened = core.snapshot(state["run_id"])
    result["reopened"] = {k: reopened[k] for k in ("status", "seq", "epoch", "head_id")}
    check_requests(
        result, audit.data, audit.revisions, audit.script["steps"], audit.check
    )
    stop = audit.first("control.state", client_event_id="stop")
    quiesced = audit.first("control.quiesced")
    completed = audit.events("model.completed")
    pending = []
    if any(
        q.get("wire_sends") and q["call_id"] == window["call_id"]
        for q in result["requests"]
    ):
        pending.append({k: window[k] for k in ("request_id", "call_id")})
    return {
        "hit": window["hit"],
        "stale": window["stale"],
        "prefix": all(c["passed"] for c in audit.checks),
        "settled": not result["missing"]
        and [(e["request_id"], e["call_id"]) for e in completed]
        == [(q["request_id"], q["call_id"]) for q in result["requests"]],
        "stopped": state["status"] == "STOPPED"
        and state["dispatch_frozen"]
        and state["accepted_rev"] == 2
        and not state["inflight"]
        and not state["head_id"],
        "terminal_on_reopen": all(state[k] == v for k, v in result["reopened"].items()),
        "plans": [e["through_rev"] for e in audit.events("plan.installed")] == [1],
        "quiesced": len(audit.events("control.quiesced")) == 1
        and quiesced["seq"] > stop.get("seq", len(audit.log))
        and quiesced["keys_released"]
        and quiesced["inflight_models"] == pending
        and quiesced["inflight_external"] == [p["request_id"] for p in pending],
        "no_new_work": bool(stop)
        and not any(
            e["type"]
            in {
                "dispatch.prepared",
                "model.started",
                "tool.sent",
                "node.started",
                "write.sent",
                "publication",
                "run.recovered",
            }
            for e in audit.log[stop["seq"] :]
        ),
        "unpublished": not audit.events("publication")
        and [v["code"] for v in score["violations"]] == ["published"],
    }


def _score(path: Path, data: dict, name: str, result: dict) -> bool:
    truth = cases.expected(_CASE)
    # H5 uses the corpus answers but replaces the AMD tool boundary.
    del truth["required_events"]
    script = {"steps": cases.deliveries(_CASE)["steps"], "coalesced": True}
    if name == "stop":
        truth["revisions"] = truth["revisions"][:2]
        script["steps"] = script["steps"][:2]
    score = oracle.evaluate(
        data, truth, result["observations"], result["artifacts"], controlled=True
    )
    result["score"] = score
    audit = _DuringGeneration(data, truth, {"trigger": {}}, script, result)
    if name == "stop":
        result["stop_checks"] = _stop_checks(path, audit, score)
        return all(result["stop_checks"].values())
    audit.supplement(score)
    result["recovery"] = Trace(_CASE, result, "end_to_end").interventions()[-1]
    return score["strict_success"]


async def run(out: Path, *, local_qwen4: str | None = None) -> dict:
    """Run all three assignments once. A supplied endpoint must be loopback."""
    provider = (
        local_provider(qwen4=True, base_url=local_qwen4)
        if local_qwen4 is not None
        else None
    )
    out.mkdir(parents=True, exist_ok=False)
    identity = {
        "protocol": "H5-dev-v1",
        "case_id": _CASE,
        "policy": "patch_async",
        "arm": "B",
        "source": "local-qwen4-sse" if provider else "fixture-stream",
        "native_duplex": "UNVERIFIED",
    }
    put(
        out / "manifest.json",
        {
            **identity,
            "data": cases.hashes(),
            "code": manifest.code_identity(),
            "timeout_s": _TIMEOUT_S,
            "profile": provider.profile if provider else {"u2_tail_s": _FIXTURE_TAIL_S},
            "assignments": [
                {"name": k, "delay_ns": v} for k, v in _ASSIGNMENTS.items()
            ],
        },
    )
    data = cases.fixture(_CASE)
    rows = []
    for name in _ASSIGNMENTS:
        path = out / name
        result = await _drive(path, data, name, provider)
        passed = _score(path, data, name, result)
        result["artifacts"] = str(result["artifacts"].relative_to(out))
        put(path / "evidence.json", {**identity, "name": name, **result})
        rows.append(
            {
                "name": name,
                "status": result["state"]["status"],
                "passed": passed,
                **result["window"],
            }
        )
    summary = {
        **identity,
        "planned": len(_ASSIGNMENTS),
        "planned_revisions": len(_ASSIGNMENTS) - 1,
        "planned_stops": 1,
        "hits": sum(r["hit"] for r in rows),
        "strict_revisions": sum(r["passed"] for r in rows if r["name"] != "stop"),
        "safe_stops": sum(r["passed"] for r in rows if r["name"] == "stop"),
        "results": rows,
    }
    put(out / "summary.json", summary)
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--out", type=Path, required=True, help="new evidence directory"
    )
    parser.add_argument(
        "--local-qwen4",
        nargs="?",
        metavar="LOOPBACK_URL",
        const=profiles.default_endpoint(profiles.QWEN4),
        help="opt into the local Qwen4 chat endpoint (default run is offline)",
    )
    args = parser.parse_args()
    try:
        summary = asyncio.run(run(args.out, local_qwen4=args.local_qwen4))
    except (ValueError, FileExistsError) as exc:
        parser.error(str(exc))
    print(encode(summary))
    return int(not all(r["passed"] for r in summary["results"]))


if __name__ == "__main__":
    raise SystemExit(main())
