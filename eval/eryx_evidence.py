"""Check vLLM aggregate counters against client measurements."""

import itertools


def counters(samples, client):
    if len(samples) < 2:
        raise ValueError("incomplete sampling window")
    first, last = samples[0], samples[-1]
    if any(
        s["num_requests_running"] or s["num_requests_waiting"] for s in (first, last)
    ):
        raise ValueError("sampling window starts or ends busy")
    cumulative = (
        "requests",
        "generation_tokens_total",
        "prompt_tokens_total",
        "num_preemptions_total",
        "prefix_cache_hits_total",
    )
    for prev, curr in itertools.pairwise(samples):
        if prev["t"] >= curr["t"] or any(curr[k] < prev[k] for k in cumulative):
            raise ValueError("clock or counter reset during sampling")

    def delta(name):
        return int(last[name] - first[name])

    duration = last["t"] - first["t"]
    requests = delta("requests")
    generated = delta("generation_tokens_total")
    unknown_in = delta("prompt_tokens_total") - client["input"]
    unknown_out = generated - client["output"]
    if (
        requests != client["requests"]
        or min(unknown_in, unknown_out) < 0
        or (not client["incomplete"] and (unknown_in or unknown_out))
    ):
        raise ValueError("service counters disagree with client")
    return {
        "seconds": duration,
        "requests": requests,
        "committed_requests": client["requests"],
        "unaccounted_requests": requests - client["requests"],
        "output_tok_s": generated / duration,
        "generated": generated,
        "prompt": delta("prompt_tokens_total"),
        "unaccounted_input": unknown_in,
        "unaccounted_output": unknown_out,
        "incomplete": client["incomplete"],
        "peak": max(s["num_requests_running"] for s in samples),
        "peak_waiting": max(s["num_requests_waiting"] for s in samples),
        "peak_kv_fraction": max(s["kv_cache_usage_perc"] for s in samples),
        "preemptions": delta("num_preemptions_total"),
        "prefix_hits": delta("prefix_cache_hits_total"),
    }


def server_info(header):
    (model,) = header["model"]["data"]
    return {
        "model": model["id"],
        "root": model["root"],
        "context": model["max_model_len"],
        "version": header["version"],
    }
