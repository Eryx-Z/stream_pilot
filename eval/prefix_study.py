"""Measure prefix caching and snapshot order on the frozen adaptive workload."""

import argparse
import asyncio
import json
import re
from pathlib import Path
from unittest.mock import patch

import adaptive_study as study
from stream_trial import seal
from vllm_sample import get

from streampilot.agent.protocol import freeze

ROOT = Path("reports/prefix")
ARMS = ("off", "off-last", "on", "on-last")


def pending_last(messages):
    system, user = messages
    state = json.loads(user["content"])
    state["pending"] = state.pop("pending")
    content = freeze(state, size=4 * 1024 * 1024, sort_keys=False)
    return [system, {**user, "content": content}]


def layout(driver):
    async def run(policy, message, model, tools, **kwargs):
        def ordered(messages):
            return model(pending_last(messages))

        return await driver(policy, message, ordered, tools, **kwargs)

    return run


def config():
    (line,) = (
        s
        for s in get("/metrics").splitlines()
        if s.startswith("vllm:cache_config_info{")
    )
    return dict(re.findall(r'(\w+)="([^"]*)"', line))


async def live(arm):
    plan = study.plan()
    seal(study.ROOT / "manifest.json", plan)
    root = ROOT / arm
    root.mkdir(parents=True, exist_ok=True)
    before = config()
    if before["enable_prefix_caching"] != str(arm.startswith("on")):
        raise ValueError("wrong prefix cache mode")
    seal(root / "config.json", before, create=True)
    with patch.object(study, "ROOT", root):
        if arm.endswith("-last"):
            with (
                patch.object(study.repo, "run_policy", layout(study.repo.run_policy)),
                patch.object(study, "run_adaptive", layout(study.run_adaptive)),
            ):
                await study.live(plan["jobs"])
        else:
            await study.live(plan["jobs"])
    if config() != before:
        raise ValueError("changed cache configuration")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("arm", choices=ARMS)
    asyncio.run(live(parser.parse_args().arm))
