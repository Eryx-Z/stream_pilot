"""Public protocol 3.0 surfaces used by the synthetic count fixture."""

import hashlib
import json
import re
from typing import Any

type Message = dict[str, Any]


class ProtocolError(ValueError):
    pass


def require(condition: object, reason: str) -> None:
    if not condition:
        raise ProtocolError(reason)


def encode(value: object) -> str:
    return json.dumps(
        value,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    )


def digest(value: object) -> str:
    return hashlib.sha256(encode(value).encode()).hexdigest()


def decode(line: str) -> Message:
    require(line, "unexpected EOF")
    event = json.loads(line)
    require(
        isinstance(event, dict) and isinstance(event.get("type"), str),
        "expected JSONL event",
    )
    return event


def identifier(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def ids(values: object) -> set[str]:
    if not isinstance(values, list) or not all(map(identifier, values)):
        raise ProtocolError("expected public IDs")
    require(len(values) == len(set(values)), "duplicate ID")
    return set(values)


def check_start(start: Message) -> None:
    require(
        start["type"] == "episode_started" and start["protocol_version"] == "3.0",
        "expected episode_started protocol 3.0",
    )
    require(
        start["execution_mode"] == "async" and start["result_gateway_required"] is True,
        "this probe requires async delivery through the gateway",
    )
    require(
        start.get("container_name") is None
        and not start.get("result_contract_enforced"),
        "this probe only supports a disabled workspace",
    )
    require(
        start.keys()
        <= {
            "type",
            "protocol_version",
            "episode_id",
            "case_id",
            "execution_mode",
            "agent_seed",
            "instruction",
            "guidance",
            "container_name",
            "result_gateway_required",
            "result_contract_enforced",
            "workspace_run_id",
            "allowed_work_units",
            "workstream_contracts",
            "initial_wave",
            "allowed_artifacts",
            "artifact_specs",
        },
        "unexpected episode field",
    )
    require(
        identifier(start["episode_id"]) and identifier(start["instruction"]),
        "invalid episode",
    )
    units, artifacts = ids(start["allowed_work_units"]), ids(start["allowed_artifacts"])
    require(
        units and units == start["workstream_contracts"].keys(), "workstream boundary"
    )
    require(
        artifacts and artifacts == start["artifact_specs"].keys(), "artifact boundary"
    )
    for key, spec in start["artifact_specs"].items():
        require(
            set(spec) == {"id", "path"}
            and spec["id"] == key
            and identifier(spec["path"]),
            "artifact binding",
        )
    wave = start["initial_wave"]
    require(
        isinstance(wave, list) and ids([w["workstream_id"] for w in wave]) == units,
        "initial wave must cover allowed workstreams once",
    )
    for job in wave:
        require(
            job.keys()
            <= {
                "workstream_id",
                "task",
                "targets",
                "expected_output",
                "priority",
                "required_evidence_fields",
            }
            and identifier(job["task"])
            and ids(job["targets"]) <= artifacts,
            "invalid task or target",
        )
        contract = start["workstream_contracts"][job["workstream_id"]]
        require(
            contract.keys()
            <= {
                "public_result_contract",
                "required_evidence_fields",
                "evidence_schema",
                "required_files",
                "allowed_files",
            }
            and contract["public_result_contract"] == {"kind": "payload_only"}
            and not contract.get("required_files")
            and not contract.get("allowed_files")
            and ids(contract["required_evidence_fields"]) == {"count"}
            and contract["evidence_schema"] == {"count": {"type": "integer"}},
            "only the synthetic count fixture is supported",
        )


def check_observation(result: Message, expected_path: str) -> None:
    require(result["observed_path"] == expected_path, "artifact path mismatch")
    require(
        re.fullmatch("[0-9a-f]{64}", result["observed_digest"]),
        "invalid artifact digest",
    )
