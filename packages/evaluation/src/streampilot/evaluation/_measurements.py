"""Locate changed work in independent observations, never in a proposed plan."""

from collections import defaultdict
from decimal import localcontext

from . import cases
from ._answers import derive
from ._computed import _targets


def _metric(path: str) -> str:
    if path == "summary/mean_revenue":
        return "mean_latest"
    key, metric = path.rsplit("/", 1)
    tool = {"revenue": "revenue", "revenue_yoy": "yoy", "gross_margin": "margin"}[
        metric
    ]
    return f"{tool}/{key}"


def _ref(row: dict) -> dict:
    return {
        k: row[k]
        for k in (
            "type",
            "seq",
            "event_seq",
            "mono_ns",
            "node_id",
            "resource",
            "version",
            "attempt_id",
            "plan_version",
            "artifact_digest",
            "head_id",
        )
        if k in row
    }


class Trace:
    """A verified archive and its freshly computed, observation-indexed checks."""

    def __init__(self, key: str, run: dict | None, mode: str):
        data = cases.fixture(key)
        self.mode = mode
        self.case = cases.describe(key)
        self.revisions = cases.expected(key)["revisions"]
        self.final = len(self.revisions)
        self.boundary = self.case["trigger"]["through_rev"] + 1
        self.run = run or {}
        self.score = self.run.get("score", {})
        self.events = self.run.get("observations", [])
        with localcontext(prec=40):
            self.answers = {i: derive(data, r) for i, r in enumerate(self.revisions, 1)}
        reports = {
            (r["id"], r["version"]): r
            for snap in (data, *self.revisions)
            for r in snap.get("reports", ())
        }
        self.targets = {i: _targets(data, a, reports) for i, a in self.answers.items()}
        self.index = defaultdict(list)
        self.checks = defaultdict(dict)
        self.by_attempt = defaultdict(dict)
        self.rev = {}
        rev = 0
        for e in self.events:
            kind = e["type"]
            self.index[kind].append(e)
            if kind == "control.accepted":
                rev = e["accepted_rev"]
            self.rev[e["seq"]] = rev
            if "attempt_id" in e:
                self.by_attempt[e["attempt_id"]].setdefault(kind, e)
        for c in self.score.get("checks", []):
            checks = self.checks[c["seq"]]
            checks[c["code"]] = checks.get(c["code"], True) and c["passed"]
        self.controls = {e["accepted_rev"]: e for e in self.index["control.accepted"]}
        self.plans = {e["through_rev"]: e for e in self.index["plan.installed"]}
        self.ready = {e["action_id"]: e for e in self.index["action.ready"]}
        self.valid_sends = {
            e["attempt_id"]
            for e in self.index["tool.sent"]
            if self.passed(
                e,
                "service_receipt",
                "read_permit",
                "permit_epoch",
                "installed",
                "source_version",
            )
        }
        self.delivered = {a for a in self.valid_sends if self._delivered(a)}

    def passed(self, event: dict, *codes: str) -> bool:
        return bool(event and all(self.checks[event["seq"]].get(k) for k in codes))

    def _delivered(self, attempt: str) -> bool:
        rows = self.by_attempt[attempt]
        return all(
            self.passed(rows.get(k, {}), "service_receipt", "verified_identity")
            for k in ("tool.verified", "callback.delivered")
        ) and self.passed(rows.get("result.received", {}), "callback_identity")

    def _withdrawal(self, rev: int, window: list[dict], gate: dict) -> dict | None:
        plan = self.plans.get(rev, {})
        if not self.passed(
            plan,
            "installed_goal",
            "plan_epoch",
            "plan",
            "read_set",
            "compute_dependencies",
        ):
            return None
        active = next(
            (
                e
                for e in window
                if e["type"] == "sources.active"
                and e["plan_version"] == plan["plan_version"]
            ),
            None,
        )
        if not active or not self.passed(
            active, "active_bindings", "active_sources", "active_plan", "verified"
        ):
            return None
        if any(not v for v in self.checks[plan["seq"]].values()):
            return None
        if any(
            c["seq"] <= active["seq"] and c["seq"] >= plan["seq"]
            for c in self.score["violations"]
        ):
            return None
        effect = _ref(active)
        if gate:
            if gate["cleanup"] or gate["passed_ns"] is None:
                return None
            denial = next(
                (
                    e
                    for e in window
                    if e["type"] == "publication.denied"
                    and e["reason"] == "STALE_EPOCH"
                ),
                None,
            )
            if not denial:
                return None
            effect["denial_seq"] = denial["seq"]
            effect["mono_ns"] = max(
                active["mono_ns"], denial["mono_ns"], gate["passed_ns"]
            )
        return effect

    def _action(self, rev: int, window: list[dict], gate: dict) -> dict | None:
        advance = self.revisions[rev - 1]["advance"]
        if advance.get("withdrawal"):
            return self._withdrawal(rev, window, gate)
        metrics = {_metric(k) for k in advance.get("metrics", [])}
        if advance.get("draft_notes") or advance.get("draft_rows"):
            metrics.add("render")
        reads = advance.get("reads", {})
        plan = self.plans.get(rev, {})
        if not self.passed(plan, "plan_epoch", "plan"):
            return None
        if advance.get("new_identity") and not self.passed(plan, "new_identity"):
            return None
        for e in window:
            if (
                e.get("plan_version") != plan["plan_version"]
                or e.get("epoch") != plan["epoch"]
            ):
                continue
            if (
                e["type"] == "tool.sent"
                and not e.get("background")
                and reads.get(e["resource"]) == e["version"]
                and e["attempt_id"] in self.delivered
            ):
                proof = self.by_attempt[e["attempt_id"]]
                return {
                    **_ref(e),
                    "verified_seq": proof["tool.verified"]["seq"],
                    "delivered_seq": proof["callback.delivered"]["seq"],
                }
            if e["type"] == "node.adopted" and e["node_id"] in metrics:
                # compute_adoption compares all source versions, values/reasons,
                # the production attempt and the active downstream input hashes.
                ready = self.ready.get(e["action_id"], {})
                if self.passed(ready, "compute_inputs") and self.passed(
                    e, "compute_adoption"
                ):
                    return _ref(e)
        return None

    def _phases(self, rev: int, start: int, following: dict | None) -> dict:
        # A late validation still belongs to the superseded request, never to
        # the next revision. Keep its full timestamps in the call ledger.
        end = following["t_accept"] if following else None
        calls = [q for q in self.run["requests"] if q["through_rev"] == rev]

        def first(key: str) -> int | None:
            return min(
                (
                    q[key] - start
                    for q in calls
                    if q.get(key) is not None and (end is None or q[key] < end)
                ),
                default=None,
            )

        held = next(
            (
                b
                for b in self.run["barriers"]
                if b["event"] == "planner.completed"
                and b["hold"]
                and b["match"]["through_rev"] == rev
            ),
            {},
        )
        ready = held.get("arrived_ns")
        release = held.get("released_ns") if not held.get("cleanup") else None
        return {
            "first_token_ns": first("first_token_ns"),
            "first_structured_ns": first("structured_ns"),
            "first_validated_ns": first("validated_ns"),
            "until_next_ns": end - start if end is not None else None,
            "answer_ready_ns": ready,
            "answer_release_ns": release,
            "answer_held_ns": release - ready
            if ready is not None and release is not None
            else None,
        }

    def _interval(self, rev: int) -> dict:
        advance = self.revisions[rev - 1]["advance"]
        before, after = self.answers[rev - 1], self.answers[rev]
        same = before == after and not advance.get("new_identity")
        kind = (
            "withdrawal"
            if advance.get("withdrawal")
            else ("unchanged" if same else "change")
        )
        shared = bool(before.versions.items() & after.versions.items()) and not same
        control = self.controls.get(rev)
        following = self.controls.get(rev + 1)
        measured = not (self.mode == "same_state" and rev < self.boundary)
        triggered = bool(self.score.get("triggered")) if rev == self.boundary else True
        triggered = bool(
            control and triggered and self.passed(control, "message", "control")
        )
        start = control["t_accept"] if control else None
        entry = {
            "revision": rev,
            "final": rev == self.final,
            "kind": kind,
            "shared": shared,
            "measured": measured,
            "clock_id": control["clock_id"] if control else None,
            "control_seq": control["seq"] if control else None,
            "triggered": triggered,
            "status": "missing" if measured else "prefix",
            "t_in": control["t_in"] if control else None,
            "t_accept": start,
            "accepted_upper_ns": control["t_accept_upper"] if control else None,
            "uncertainty_ns": control["t_accept_upper"] - start if control else None,
            "registration_ns": start - control["t_in"] if control else None,
            "recovery_ns": None,
            "publication_ns": None,
            "action": None,
            "publication": None,
            "barrier_wait_ns": None,
            "installed_ns": None,
            "previous_sources": before.versions,
            "required_sources": after.versions,
            "added_sources": dict(after.versions.items() - before.versions.items()),
            "removed_sources": dict(before.versions.items() - after.versions.items()),
            "new_identity": advance.get("new_identity", []),
        }
        if not control or not measured or not triggered:
            return entry
        entry.update(self._phases(rev, start, following))
        window = self.events[
            control["seq"] : following["seq"] - 1 if following else None
        ]
        plan = self.plans.get(rev)
        if plan:
            entry["installed_ns"] = plan["mono_ns"] - start
        gate = next(
            (
                b
                for b in self.run["barriers"]
                if b["event"] == "plan.installed"
                and b["hold"]
                and b["match"]["through_rev"] == rev
            ),
            {},
        )
        if gate and not gate["cleanup"] and gate["passed_ns"] is not None:
            entry["barrier_wait_ns"] = gate["passed_ns"] - gate["arrived_ns"]
            entry["barrier_passed_ns"] = gate["passed_ns"]
        correct = {
            row["seq"]
            for row in self.score["publication_checks"]
            if row["through_rev"] == rev
            and row["content"] == row["authority"] == "verified"
        }
        published = next((e for e in window if e["seq"] in correct), None)
        if published:
            entry.update(
                publication_ns=published["mono_ns"] - start, publication=_ref(published)
            )
        action = self._action(rev, window, gate)
        if same:
            entry["status"] = "unchanged"
        elif action and action["mono_ns"] >= start:
            entry.update(
                action=action, status="exact", recovery_ns=action["mono_ns"] - start
            )
        elif published:
            entry["status"] = "upper_bound"
        elif following:
            entry["status"] = "superseded"
        else:
            entry["status"] = "unresolved"
        return entry

    def interventions(self) -> list[dict]:
        return [self._interval(rev) for rev in range(2, self.final + 1)]
