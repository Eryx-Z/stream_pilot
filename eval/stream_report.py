"""Analysis of the preregistered, fixed-cohort streaming comparison."""

from collections import Counter, defaultdict
from random import Random
from statistics import fmean, median

from stream_score import adjudicate

NS = 10**9


def overlap_ns(tools, inference):
    """Duration with at least one executing tool and one generating response."""
    changes = []
    for kind, spans in enumerate((tools, inference)):
        for a, b in spans:
            if b < a:
                raise ValueError("backwards interval")
            changes.extend(((a, kind, 1), (b, kind, -1)))
    active = [0, 0]
    total = prev = 0
    for t, kind, change in sorted(changes):
        if all(active):
            total += t - prev
        active[kind] += change
        prev = t
    return total


def randomization_p(groups, draws=50_000):
    """Within strata, reassign observed position differences to balanced first arms."""
    rng = Random(20261221)
    observed = abs(
        sum(delta if first else -delta for g in groups for delta, first in g)
    )
    strata = [([d for d, _ in g], sum(first for _, first in g)) for g in groups]
    fixed = sum(sum(values) for values, _ in strata)
    extreme = 0
    for _ in range(draws):
        selected = sum(sum(rng.sample(values, k)) for values, k in strata)
        extreme += abs(2 * selected - fixed) >= observed
    return (extreme + 1) / (draws + 1)


def metrics(row, score):
    events = row["trace"]["events"]
    ok, cost = adjudicate(events, score["acc_final"])
    elapsed = events[-1]["at_ns"]
    started = [e for e in events if e["kind"] == "tool.started"]
    wire = {f"m{i}": t for i, t in enumerate(row["wire"], 1)}
    early = sum(e["at_ns"] < wire[e["source"].split(".")[0]]["last"] for e in started)
    tools = [(c["start"], c.get("stop", elapsed)) for c in row["calls"]]
    decoding = [(w["first"], w["last"]) for w in row["wire"] if "first" in w]
    request_ns = sum(min(w["end"], elapsed) - w["start"] for w in row["wire"])
    usage = Counter()
    for turn in row["turns"]:
        usage.update(turn["usage"])
    return {
        "upstream": int(score["acc_final"]),
        "upstream_miss": score.get("upstream_miss", ""),
        "subtasks": score["subtasks_passed"],
        "strict": int(ok),
        "terminal": events[-1]["detail"],
        "elapsed_ns": elapsed,
        "cost_ns": cost,
        "request_ns": request_ns,
        "first_ns": started[0]["at_ns"] if started else None,
        "denied": sum(e["kind"] == "tool.denied" for e in events),
        "early": early,
        "overlap_ns": overlap_ns(tools, decoding),
        "tools": len(started),
        "requests": len(row["turns"]),
        "incomplete": sum(not t.get("eos") for t in row["turns"]),
        "input_tokens": usage["input_tokens"],
        "output_tokens": usage["output_tokens"],
    }


def paired(rows, grades, strata):
    """Match adjacent assignments, retaining each case in both profiles."""
    if len(rows) != len(grades):
        raise ValueError("incomplete grades")
    pairs = []
    for i in range(0, len(rows), 2):
        first, second = rows[i : i + 2]
        job = first["names"]
        if (
            job["case"] != second["names"]["case"]
            or job["profile"] != second["names"]["profile"]
            or job["delay_ms"] != second["names"]["delay_ms"]
            or {job["arm"], second["names"]["arm"]} != {"stream", "buffered"}
            or first["turns"][0]["input"] != second["turns"][0]["input"]
        ):
            raise ValueError(f"unmatched pair at {i}")

        def transcript(row):
            return [(t["input"], t["output"], t["eos"]) for t in row["turns"]]

        width, mixed = strata[job["case"]]
        slow = next((k for k, v in job["delay_ms"].items() if v == 1200), "")
        item = {
            "case": job["case"],
            "profile": job["profile"],
            "first_arm": job["arm"],
            "width": width,
            "mixed": mixed,
            "slow_task": slow,
            "same_turns": transcript(first) == transcript(second),
        }
        for j in (i, i + 1):
            row, grade = rows[j], grades[j]
            if grade["id"] != job["case"] or grade["index"] != j:
                raise ValueError(f"mismatched grade at {j}")
            item[row["names"]["arm"]] = metrics(row, grade)
        for key in ("elapsed", "cost"):
            field = key + "_ns"
            item[key + "_saved_ns"] = item["buffered"][field] - item["stream"][field]
        pairs.append(item)
    return pairs


def descriptive(pairs):
    if not pairs:
        return {"pairs": 0}
    before = [p["buffered"]["elapsed_ns"] for p in pairs]
    after = [p["stream"]["elapsed_ns"] for p in pairs]
    diffs = [a - b for a, b in zip(before, after, strict=True)]
    return {
        "pairs": len(pairs),
        "buffered_mean_s": fmean(before) / NS,
        "stream_mean_s": fmean(after) / NS,
        "mean_saved_s": fmean(diffs) / NS,
        "median_saved_s": median(diffs) / NS,
        "fraction_saved": sum(diffs) / sum(before) if sum(before) else None,
        "faster": sum(d > 0 for d in diffs),
    }


def decompose(pairs):
    """Partition elapsed time, treating overlapping work as inside the request."""
    result = descriptive(pairs)
    if pairs:
        delta = (
            fmean(
                p["buffered"]["request_ns"] - p["stream"]["request_ns"] for p in pairs
            )
            / NS
        )
        result.update(
            request_saved_s=delta, outside_saved_s=result["mean_saved_s"] - delta
        )
    return result


def compare(pairs, *, draws=50_000):
    if (
        not pairs
        or len({p["case"] for p in pairs}) != len(pairs)
        or len({p["profile"] for p in pairs}) != 1
    ):
        raise ValueError("expected one pair per case for one profile")
    groups = defaultdict(list)
    counts = Counter()
    contributions = Counter()
    both = []
    total = 0
    for p in pairs:
        b, s = p["buffered"], p["stream"]
        counts[b["strict"], s["strict"]] += 1
        if b["strict"] and s["strict"]:
            both.append(p)
        # The observed first-minus-second difference stays fixed for each case.
        delta = b["cost_ns"] - s["cost_ns"]
        total += delta
        contributions[b["strict"], s["strict"]] += delta
        b_first = p["first_arm"] == "buffered"
        groups[p["width"], p["mixed"]].append((delta if b_first else -delta, b_first))
    ordered = [groups[k] for k in sorted(groups)]
    if any(sum(1 if f else -1 for _, f in g) for g in ordered):
        raise ValueError("unbalanced assignment")
    primary = pairs[0]["profile"] == "skew"
    p_value = randomization_p(ordered, draws) if primary else None
    wins, losses = counts[0, 1], counts[1, 0]
    return {
        "pairs": len(pairs),
        "wins": wins,
        "losses": losses,
        "neither": counts[0, 0],
        "saved_s": total / len(pairs) / NS,
        # Each component uses all assignments as the denominator. A large
        # accuracy change must not be mistaken for faster tool execution.
        "cost_contribution_s": {
            label: contributions[key] / len(pairs) / NS
            for key, label in (
                ((1, 1), "both"),
                ((0, 1), "stream_only"),
                ((1, 0), "buffered_only"),
                ((0, 0), "neither"),
            )
        },
        "p_two_sided": p_value,
        "stable": (
            len(pairs) == 180 and wins >= losses and total > 0 and p_value < 0.05
        )
        if primary
        else None,
        "all_raw": descriptive(pairs),
        "both": decompose(both),
        "identical_both": decompose([p for p in both if p["same_turns"]]),
    }


def aggregate(items):
    """Count tokens only for completed streams with wire usage."""
    first = [i["first_ns"] for i in items if i["first_ns"] is not None]
    totals = {
        k: sum(i[k] for i in items)
        for k in (
            "upstream",
            "subtasks",
            "strict",
            "requests",
            "incomplete",
            "input_tokens",
            "output_tokens",
            "tools",
            "denied",
            "early",
        )
    }
    return {
        **totals,
        "cases": len(items),
        "with_tool": len(first),
        "with_denial": sum(i["denied"] > 0 for i in items),
        "verified_without_upstream": sum(
            i["terminal"] == "VERIFIED" and not i["upstream"] for i in items
        ),
        "upstream_without_strict": totals["upstream"] - totals["strict"],
        "upstream_misses": dict(
            Counter(i["upstream_miss"] for i in items if i["upstream_miss"])
        ),
        "median_first_s": median(first) / NS if first else None,
        "mean_overlap_s": fmean(i["overlap_ns"] for i in items) / NS,
        "mean_cost_s": fmean(i["cost_ns"] for i in items) / NS,
        "terminal_counts": dict(Counter(i["terminal"] for i in items)),
    }


def summarize(pairs):
    result = {}
    for profile in ("native", "skew"):
        group = [p for p in pairs if p["profile"] == profile]
        result[profile] = compare(group)
        first = [
            p["buffered"]["first_ns"] - p["stream"]["first_ns"]
            for p in group
            if p["buffered"]["first_ns"] is not None
            and p["stream"]["first_ns"] is not None
        ]
        result[profile]["paired_first"] = {
            "count": len(first),
            "median_saved_s": median(first) / NS if first else None,
        }
        subset = [p for p in group if not p["seed_sensitive"]]
        if subset:
            result[profile]["no_seed_change"] = {
                "pairs": len(subset),
                "buffered": sum(p["buffered"]["strict"] for p in subset),
                "stream": sum(p["stream"]["strict"] for p in subset),
                "saved_s": fmean(p["cost_saved_ns"] for p in subset) / NS,
                "both": descriptive(
                    [
                        p
                        for p in subset
                        if p["buffered"]["strict"] and p["stream"]["strict"]
                    ]
                ),
            }
        for arm in ("buffered", "stream"):
            result[profile][arm] = aggregate([p[arm] for p in group])
    return result
