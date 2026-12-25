"""Exercise the public SDK from a consumer's perspective, without a provider."""

import subprocess
import sys
from pathlib import Path

import pytest
from model_context import receipts
from test_agent_responses import call, completed, message

import streampilot
from streampilot import (
    Agent,
    Finish,
    Incomplete,
    NativeProtocol,
    ProposalProtocol,
    ReadTool,
    Text,
    ToolCall,
    agent,
    read_tool,
)
from streampilot.reads import Step, guarded_agent


def test_public_names_are_discoverable_and_keep_the_existing_types():
    assert set(streampilot.__all__) <= set(dir(streampilot))
    for name in set(streampilot.__all__) - {"ProposalProtocol", "read_tool"}:
        assert getattr(streampilot, name) is getattr(agent, name)
    assert not hasattr(streampilot, "no_such_entry")


def test_adapters_can_be_installed_without_the_agent_package(tmp_path):
    # Mirror the two paths mounted by scripts/validate_upstream.sh.
    package = tmp_path / "streampilot"
    package.mkdir()
    source = Path(streampilot.__file__).parent
    for name in ("__init__.py", "adapters"):
        (package / name).symlink_to(source / name)
    subprocess.run(
        [sys.executable, "-BES", "-c", "import streampilot.adapters"],
        cwd=tmp_path,
        check=True,
    )


def test_access_and_completion_rules_are_required():
    async def lookup(*, key):
        return key

    async def async_authorize(turn, call):
        return True

    with pytest.raises(TypeError, match="authorize"):
        read_tool(lookup)
    with pytest.raises(TypeError, match="authorizer"):
        read_tool(lookup, authorize=None)
    with pytest.raises(TypeError, match="synchronous authorizer"):
        read_tool(lookup, authorize=async_authorize)
    with pytest.raises(TypeError, match="verify"):
        Agent(lookup, {})


@pytest.mark.parametrize("build", [Agent, guarded_agent])
def test_proposal_callback_cannot_silently_drop_instructions(build):
    async def model(turn):
        yield Finish()

    app = build(
        model,
        {},
        protocol=ProposalProtocol(),
        verify=lambda turn, answer: False,
        instructions="Only use verified data.",
    )
    with pytest.raises(ValueError, match="instructions"):
        app.adapter()


async def test_local_proposals_use_declared_steps_and_authorized_references():
    observed = []

    async def read(*, key):
        observed.append(key)
        return {"A": "B", "B": "C"}[key]

    async def model(turn):
        if not turn.receipts:
            yield ToolCall("first", {"key": "A"})
        elif len(turn.receipts) == 1:
            yield ToolCall("next", {"key": {"$ref": turn.receipts[0].call_id}})
        else:
            yield Text("C")
            yield Finish()

    app = guarded_agent(
        model,
        {
            "first": read_tool(
                read, authorize=lambda t, c: c.arguments == {"key": "A"}
            ),
            "next": read_tool(read, authorize=lambda t, c: c.arguments == {"key": "B"}),
        },
        protocol=ProposalProtocol(),
        steps={
            "start": Step("first"),
            "end": Step("next", after="start", into=("key",)),
        },
        references=True,
        verify=lambda t, answer: answer == t.receipts[-1].value,
    )
    result = await app.start("A").result()
    assert result.text == "C" and observed == ["A", "B"]


async def test_a_local_proposal_cannot_bypass_authorization_or_publish_a_guess():
    delivered = []

    async def lookup(*, key):
        delivered.append(key)
        return key

    async def model(turn):
        if not turn.receipts:
            yield ToolCall("lookup", {"key": "private"})
        else:
            yield Text("guess")
            yield Finish()

    tool = read_tool(lookup, authorize=lambda t, c: c.arguments == {"key": "public"})
    app = Agent(
        model,
        {"lookup": tool},
        protocol=ProposalProtocol(),
        verify=lambda turn, answer: turn.receipts[0].error is None,
    )
    result = await app.start("public").result()
    assert delivered == []
    assert result.receipts[0].error == "DENIED"
    assert result.status == "BLOCKED" and result.reason == "FINISH_REJECTED"
    assert result.text is None


async def test_proposals_receive_completion_feedback_in_the_same_session():
    async def model(turn):
        if turn.incomplete:
            yield ToolCall("lookup", {"key": turn.messages[0]})
        else:
            yield Text("ok")
            yield Finish()

    async def lookup(*, key):
        return {"found": key}

    def verify(turn, answer):
        if not turn.receipts:
            return Incomplete(("lookup",))
        return turn.receipts[0].value == {"found": "k"} and answer == "ok"

    tool = read_tool(lookup, authorize=lambda t, c: c.arguments == {"key": "k"})
    app = Agent(model, {"lookup": tool}, protocol=ProposalProtocol(), verify=verify)
    async with app.start("k") as session:
        events = [event async for event in session.events()]
        result = await session.result()
    assert tuple(events) == result.events
    assert sum(e.kind == "finish.incomplete" for e in events) == 1
    assert result.text == "ok"


async def test_keyword_read_preserves_native_declarations_and_json_values():
    requests = []
    schema = {"type": "object", "properties": {"key": {"type": "string"}}}

    async def lookup(*, key):
        return [key, False, None]

    async def responses(request):
        requests.append(request)
        reads = receipts(request["input"][0]["content"])
        yield completed(message("ok") if reads else call())

    tool = read_tool(
        lookup,
        authorize=lambda t, c: c.arguments == {"key": "Ω"},
        description="Find a record.",
        parameters=schema,
    )
    assert isinstance(tool, ReadTool)
    app = Agent(
        responses,
        {"lookup": tool},
        protocol=NativeProtocol(),
        verify=lambda t, s: t.receipts[0].value == ["Ω", False, None] and s == "ok",
    )
    result = await app.start("Ω").result()
    assert result.text == "ok" and len(requests) == 2
    declaration = requests[0]["tools"][0]
    assert declaration["parameters"] == schema
    assert declaration["description"] == "Find a record."


def test_quickstart_runs_outside_the_checkout_without_credentials(tmp_path):
    script = Path(__file__).resolve().parents[1] / "examples" / "quickstart.py"
    output = subprocess.check_output(
        [sys.executable, str(script)], cwd=tmp_path, env={}, text=True, timeout=10
    )
    assert "tool.started m1.t1" in output
    assert "tool.completed m1.t1" in output
    assert "inference.started m2" in output
    assert output.splitlines()[-1] == "COMPLETED 雪松"
