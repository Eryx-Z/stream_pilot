"""Reconstruct JSONL requests from streamed calls and accepted inputs, offline."""

import hashlib
import json

from streampilot import PendingRead, Receipt, ToolCall, Turn
from streampilot.agent import replay_trace


def frames(request):
    for line in request["output"].splitlines():
        if not line.strip():
            continue
        try:
            frame = json.loads(line)
        except json.JSONDecodeError:
            break
        if not isinstance(frame, dict):
            break
        yield frame


def text(request):
    return "".join(f.get("text", "") for f in frames(request))


def receipts(session):
    # Recreate insertion order in the arguments even when a log sorted keys.
    calls = {}
    for i, t in enumerate(session["requests"], 1):
        proposals = (f for f in frames(t) if f.get("type") == "TOOL_CALL")
        for j, f in enumerate(proposals, 1):
            if "name" in f and "arguments" in f:
                calls[f"m{i}.t{j}"] = ToolCall(f["name"], f["arguments"])
    recs = {}
    for r in session["receipts"]:
        key = r.get("id") or r["call_id"]
        raw = r.get("call", r)
        assert calls[key] == ToolCall(raw["name"], raw["arguments"])
        recs[key] = Receipt(key, calls[key], r["value"], r["error"])
    return calls, recs


def reconstruct(session, goal, bound, verify):
    calls, recs = receipts(session)
    pending = ()
    accepted = []
    feedback = None
    n = 0
    for event in replay_trace(json.dumps(session["trace"])):
        kind, src = event.kind, event.source
        if (
            kind.startswith("tool.")
            and src in recs
            and kind not in ("tool.proposed", "tool.started")
        ):
            accepted.append(recs[src])
        if kind == "reads.pending":
            pending = tuple(PendingRead(c, calls[c]) for c in event.detail.split(","))
        if kind == "finish.incomplete":
            feedback = verify(None, text(session["requests"][int(src[1:]) - 1]))
        if kind != "inference.started":
            continue
        request = session["requests"][n]
        n += 1
        assert src == f"m{n}"
        turn = Turn(
            1,
            src,
            int(event.detail),
            (goal,),
            tuple(accepted),
            (),
            pending=pending,
            incomplete=feedback,
        )
        prompt = bound._messages(
            bound._partial if pending else bound._base, bound._context.append(turn)
        )
        assert (
            hashlib.sha256(json.dumps(prompt, ensure_ascii=False).encode()).hexdigest()
            == request["prompt_sha256"]
        )
        yield turn, request, prompt
        pending = ()
        feedback = None
    assert n == len(session["requests"])
