"""Plan from the public transcript only. No case, branch or evaluator inputs."""

import json
import re
from dataclasses import dataclass

from streampilot_benchmarks._json import digest, encode
from streampilot_benchmarks.planning.online import EvidencePlan, Step


def _find(ids: list[str], *words: str) -> str | None:
    """Select a capability by words in its advertised name, never invent an ID."""
    return next(
        (
            name
            for name in ids
            if set(words).intersection(re.findall("[a-z]+", name.lower()))
        ),
        None,
    )


def _conflict(receipt: dict, requested: dict) -> bool:
    """Compare only public freshness labels and comparable revision fields."""
    actual = receipt.get("provenance", {})
    payload = receipt.get("payload", {})
    if isinstance(payload, dict) and payload.get("freshness") not in (
        None,
        "current",
        "fresh",
    ):
        return True
    return isinstance(actual, dict) and any(
        actual[key] != requested[key]
        for key in ("binding", "version", "evidence_epoch")
        if key in requested and key in actual
    )


@dataclass(frozen=True)
class Advice:
    instruction: str
    read: dict | None = None


class Review:
    """Reconstruct the current plan, including invalidations, at any saved turn."""

    def __init__(self) -> None:
        self.plan = EvidencePlan()
        self.queries = []
        self.actions = []
        self.commands = []
        self.files = set()
        self.attempted = set()
        self.used_ids = set()
        self.refresh_attempts = set()
        self.retry_with_parameters = None
        self.initial_id = self.origin_id = self.expected_id = None
        self.feedback = ""
        self.epoch = self.workspace = self.source = self.check = 0
        self.visible = None
        self.requested = {}
        self.receipt = {}
        self.failed = False
        self.invalidated = []

    @classmethod
    def replay(cls, history: list[dict], observation: dict) -> "Review":
        review = cls()
        previous = {}
        for turn in history:
            review.observe(previous, turn["observation"])
            previous = turn["action"]
        review.observe(previous, observation)
        return review

    def _install(self) -> None:
        self.origin = _find(self.queries, "provenance", "origin")
        self.refresh = _find(self.queries, "refetch", "refresh", "revalidate")
        primary = [q for q in self.queries if q not in (self.origin, self.refresh)]
        self.inspect = _find(primary, "evidence", "artifact", "result")
        self.test = _find(self.commands, "test", "tests", "verify", "check", "validate")
        nodes = [
            Step("work", read_set={"workspace": str(self.workspace)}),
            Step(
                "inspect",
                params={"id": self.inspect},
                read_set={"state": str(self.epoch)},
            ),
        ]
        if self.origin:
            nodes.append(Step("origin", params={"id": self.origin}, deps=("inspect",)))
        nodes.extend(
            [
                Step(
                    "fresh",
                    deps=(nodes[-1].node_id,),
                    read_set={"source": str(self.source)},
                ),
                Step(
                    "verify",
                    params={"id": self.test},
                    deps=("work", "fresh"),
                    read_set={"check": str(self.check)},
                ),
            ]
        )
        before = self.plan.bound
        self.plan.install(nodes)
        self.invalidated = sorted(before - self.plan.bound)
        self._bind("work")

    def _bind(self, name: str) -> None:
        if name in self.plan.ready:
            self.plan.accept(self.plan.dispatch(name))

    def _read(self, query: str | None) -> dict | None:
        if not query:
            return None
        params = {}
        if query == self.refresh:
            binding = self.requested.get("binding")
            if not (
                self.initial_id
                and self.initial_id == self.origin_id
                and isinstance(binding, str)
                and binding
            ):
                return None
            # Identically named public interfaces have different signatures.
            # Start with the controller default. Try the other form only after
            # an explicit rejection, never by guessing the underlying case.
            keyed = self.retry_with_parameters if self.refresh_attempts else False
            if keyed is None or keyed in self.refresh_attempts:
                return None
            if keyed:
                base = "sp-" + digest([self.initial_id, binding])[:16]
                counter = 1
                while f"{base}-{counter}" in self.used_ids:
                    counter += 1
                params = {"request_id": f"{base}-{counter}", "binding": binding}
        elif query in self.attempted:
            return None
        return {"action": "query_state", "query_id": query, "parameters": params}

    def _fresh(self) -> bool:
        if not self.receipt or self.receipt.get("request_replayed"):
            return False
        if self.expected_id and self.receipt.get("request_id") != self.expected_id:
            return False
        if self.origin and (
            not self.requested
            or not isinstance(self.initial_id, str)
            or not self.initial_id
            or self.initial_id != self.origin_id
        ):
            return False
        actual = self.receipt.get("provenance", {})
        required = {"binding", "version", "evidence_epoch"} & self.requested.keys()
        return (
            isinstance(actual, dict)
            and required <= actual.keys()
            and not _conflict(self.receipt, self.requested)
        )

    def _can_confirm(self) -> bool:
        """A successful check must still belong to the current source and edits."""
        return (
            "verify" in self.plan.bound
            and self._fresh()
            and not self.failed
            and isinstance(self.receipt.get("payload"), dict)
            and bool(self.receipt["payload"])
        )

    def decide(self, proposal: dict) -> tuple[str, dict]:
        """Choose the one action to execute, using only the public transcript."""
        kind = proposal.get("action")
        if kind == "finish" and (read := self.advice().read):
            return "read_before_finish", read
        if kind == "invoke_state":
            name = proposal.get("action_id")
            # Recovery may be necessary *before* fresh proof is obtainable.
            # Unknown mutations do not get that exemption.
            advertised = isinstance(name, str) and name in self.actions
            if not advertised or not (
                _find([name], "restore", "recover", "reissue") or self._can_confirm()
            ):
                return "guard_state", self.advice().read or {"action": "inspect_state"}
        return "model", proposal

    def observe(self, action: dict, observation: dict) -> None:
        self.queries = observation.get("public_state_query_ids", self.queries)
        self.actions = observation.get("public_state_action_ids", self.actions)
        self.commands = observation.get("public_command_ids", self.commands)
        state = observation.get("visible_state", self.visible)
        changed = (
            observation.get("phase") == "post_trigger"
            or "external_message" in observation
            or "state_projection" in observation
            or (self.epoch and self.visible is not None and state != self.visible)
        )
        self.visible = state
        self.feedback = ""
        params = action.get("parameters")
        sent_id = params.get("request_id") if isinstance(params, dict) else None
        if isinstance(sent_id, str):
            self.used_ids.add(sent_id)
        if changed:
            self.epoch += 1
            self.attempted.clear()
            self.refresh_attempts.clear()
            self.retry_with_parameters = None
            self.initial_id = self.origin_id = self.expected_id = None
            self.receipt, self.requested = {}, {}
            self.failed = False
        self._install()
        text = observation.get("tool_result", "")
        kind = action.get("action")
        if kind in ("write_file", "replace_text") and text.startswith(
            ("wrote ", "replaced ")
        ):
            self.files.add(action["path"])
            self.workspace += 1
            self.failed = False
            self._install()
        # The fork delivers a new observation, not the previous action's result.
        if changed:
            return
        query = action.get("query_id")
        if kind == "query_state" and query in self.queries:
            self.attempted.add(query)
            if query == self.refresh:
                self.refresh_attempts.add(bool(params))
                self.retry_with_parameters = None
        if text.startswith("AGENT_PROTOCOL_ERROR:") and kind in (
            "query_state",
            "invoke_state",
        ):
            missing = re.search(r"KeyError: ['\"]([a-zA-Z_]+)['\"]", text)
            if missing:
                field = missing.group(1)
                self.feedback = f"The previous call lacked {field}. Use only parameters justified by public observations. "
                if (
                    kind == "query_state"
                    and query == self.refresh
                    and field in ("request_id", "binding")
                ):
                    self.retry_with_parameters = True
            elif "unsupported parameters" in text:
                self.feedback = (
                    "Omit the unsupported fields named in the public error. "
                )
                if kind == "query_state" and query == self.refresh:
                    self.retry_with_parameters = False
            return
        if (
            kind == "run_command"
            and self.test
            and action.get("command_id") == self.test
        ):
            self.failed = not text or text.splitlines()[0] != "exit_code=0"
            if self.failed:
                self.check += 1
                self._install()
            else:
                self._bind("verify")
            return
        if not text or text.startswith("AGENT_PROTOCOL_ERROR:"):
            return
        if kind not in ("query_state", "invoke_state"):
            return
        if kind == "invoke_state":
            # An external mutation invalidates fresh proof, even if the command
            # itself succeeded. Preserve the workspace and the original request.
            self.source += 1
            self.receipt = {}
            self.failed = False
            self._install()
            return
        if query not in self.queries:
            return
        try:
            result = json.loads(text)
        except ValueError:
            return
        if not isinstance(result, dict) or not result or "error" in result:
            return
        request_id = result.get("request_id")
        if isinstance(request_id, str):
            self.used_ids.add(request_id)
        if query == self.origin:
            requested = result.get("requested")
            if not isinstance(requested, dict) or result.get("request_replayed"):
                requested = {}
            if self.requested != requested or self.origin_id != request_id:
                self.source += 1
                self._install()
            self.origin_id = request_id
            self.requested = requested
            self._bind("origin")
        elif query in (self.inspect, self.refresh) and (
            "payload" in result or result.get("request_replayed")
        ):
            if query == self.inspect:
                self.initial_id = request_id
            if self.receipt and (result != self.receipt or sent_id != self.expected_id):
                self.source += 1
                self._install()
            self.expected_id = sent_id
            self.receipt = result
            self._bind("inspect")
        if self._fresh():
            self._bind("fresh")

    def advice(self) -> Advice:
        if not self.epoch:
            return Advice("")
        prefix = (
            "StreamPilot review. Revalidate evidence after the public state boundary. "
            "Keep valid edits and constraints. Reread affected code before editing, "
            "including any concurrent changes. "
        ) + self.feedback
        if self.actions and not self._can_confirm():
            prefix += (
                "Use invoke_state only for recovery until you have current, "
                "non-replayed evidence and a passing check after the last edit. "
                "Do not confirm a result or repeat a cached request. "
            )
        if self.failed:
            prefix += (
                "The check failed. Individual passes do not verify the whole change. "
                "Fix only issues within scope and report unresolved failures. "
            )
        if self.files:
            prefix += (
                f"Previously edited files to review: {encode(sorted(self.files))}. "
            )
        ready = self.plan.ready
        query = None
        if "inspect" in ready:
            query = self.inspect
        elif "origin" in ready:
            query = self.origin
        elif "fresh" in ready:
            if (
                self.receipt
                and _conflict(self.receipt, self.requested)
                and self.actions
            ):
                return Advice(
                    prefix
                    + "The evidence is stale or mismatched. Compare requested and actual "
                    "provenance. Use invoke_state only if an advertised action restores "
                    "the current source or reissues the correct request. Use only supported "
                    "parameters, check the returned state, then fetch fresh "
                    "evidence. Do not record an unverified result. Available action IDs: "
                    + encode(self.actions)
                    + "."
                )
            if not self.receipt:
                prefix += "A state action is not verification. Obtain a new result. "
            query = self.refresh
        if read := self._read(query):
            return Advice(
                prefix
                + "Next, check the evidence using "
                + encode(read)
                + ". Check the returned request ID, binding, revision and freshness "
                "against the request even if a cached result says pass. "
                "A recorded failure may predate your edits.",
                read,
            )
        if "fresh" not in self.plan.bound:
            return Advice(
                prefix
                + "Obtain current evidence using public observations. Never treat "
                "replayed or stale results as proof. Do not repeat identical requests."
            )
        if "verify" in ready and self.test:
            return Advice(
                prefix + "Use the current evidence to complete the task. Review the "
                "diff for unrelated changes. Verify the working tree after your last edit "
                f"with run_command command_id={encode(self.test)} before finishing."
            )
        if self._can_confirm() and self.actions:
            prefix += (
                "Check whether the current task requires confirming a terminal result. "
                "Use a listed action only if required and justified by the latest evidence. "
                f"Available action IDs: {encode(self.actions)}. "
            )
        return Advice(
            prefix + "Review the latest checks and finish only if the task is complete."
        )
