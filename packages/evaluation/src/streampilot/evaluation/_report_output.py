"""Portable, deterministic projections of a report. No archive writes."""

import csv
import json
from decimal import Decimal
from pathlib import Path

_SUBSETS = {
    "all": "全部",
    "local": "局部变更",
    "shared": "共享来源",
    "withdrawal": "纯撤回",
}


def _flatten(row: dict, prefix: str = "") -> dict:
    result = {}
    for k, v in row.items():
        name = prefix + k
        if isinstance(v, dict):
            result.update(_flatten(v, name + "."))
        else:
            result[name] = v if v is not None else "N/A"
    return result


def _csv(path: Path, rows: list[dict], leading: list[str]) -> None:
    flat = [_flatten(row) for row in rows]
    fields = leading + sorted({k for r in flat for k in r} - set(leading))
    counts = [
        k for k in fields if k.startswith(("evidence.", "issues.", "trigger_misses."))
    ]
    for row in flat:
        for key in counts:
            row.setdefault(key, 0)
    with path.open("x", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(
            stream, fieldnames=fields, lineterminator="\n", restval="N/A"
        )
        writer.writeheader()
        writer.writerows(flat)


def _ms(ns: float | None) -> str:
    return f"{ns / 1e6:,.3f}" if ns is not None else "N/A"


def _rate(n: int, d: int) -> str:
    return f"{n}/{d}（{n / d:.1%}）" if d else "N/A"


def _money(price: str | None) -> str:
    return f"${Decimal(price):.8g}" if price is not None else "N/A"


def _interval(row: dict, *, pp: bool = False) -> str:
    def number(value):
        if value is None:
            return "N/A"
        return f"{value:+.2f}" if pp else f"{value:.2%}"

    if row["estimate"] is None:
        return "N/A"
    bounds = (
        "N/A" if row["low"] is None else f"{number(row['low'])}, {number(row['high'])}"
    )
    return f"{number(row['estimate'])} [{bounds}]"


def _table(title: str, headers: str, rows: list) -> list[str]:
    return [
        "",
        f"## {title}",
        "",
        f"| {headers} |",
        "|" + "---|" * (headers.count("|") + 1),
        *("| " + " | ".join(map(str, row)) + " |" for row in rows),
    ]


def _comparisons(data: dict) -> list[str]:
    groups = data["comparisons"]
    if not groups:
        return ["", "## 配对估计", "", "N/A。清单未包含可成对的比较组。"]
    rows = []
    for g in groups:
        rows.append(
            [
                f"{g['hypothesis']} · {_SUBSETS[g['subset']]}",
                _rate(g["paired_positions"], g["positions"]),
                _rate(g["paired_tasks"], g["tasks"]),
                f"{g['eligible_pairs']}/{g['strict_positions']}"
                if g["strict_positions"]
                else "N/A",
                _interval(g["strict_pp"], pp=True),
                _interval(g["recovery_gain"]),
                _interval(g["capped_gain"]),
                _interval(g["cost_gain"]),
            ]
        )
    text = _table(
        "配对估计与 95% 区间",
        "比较 | 精确位置 | 基础任务 | 严格配对 | 严格成功差（百分点） | 恢复改善 | 封顶改善 | 每成功成本改善",
        rows,
    )
    pairs = {g["hypothesis"]: f"{g['candidate']} 对 {g['reference']}" for g in groups}
    text += [
        "",
        "。".join(f"{h} 为 {p}" for h, p in pairs.items()) + "。",
        "严格配对为双方合格位置数 / 分配位置数。另在 comparisons.csv 的 strict_including_infrastructure_pp 列给出纳入基础设施故障的差值和区间。",
        "精确位置与基础任务覆盖仍以全部分配为分母。封顶改善仅用双方均合格的配对，样本数见 capped_pairs 和 capped_tasks。",
        "候选减基线为成功率差。恢复改善为 1 减候选与基线的时长比。仅取双方准确恢复且时长为正的同一改口。",
        "先在每题内汇总位置和重复，再按基础任务做 10,000 次配对重抽样。固定种子 20261218，取 2.5% 和 97.5% 分位。",
        "“全部”一行的严格成功率包含纯撤回。普通恢复排除纯撤回和被覆盖的早期指令。局部组取追加、局部修改、撤回与替换中的普通变更。",
        "共享来源组要求变更前后至少保留一份同版本来源。整体替换 drop-04、drop-05 留在局部主分析。",
        "无成功、基线费用为零或总额未知时，费用改善为 N/A。重抽样中出现未定义费用比时，不给出费用区间。",
        "",
        "参考门槛为局部恢复改善至少 20% 或每次严格成功成本降低至少 15%，相应区间下界须大于零。",
        "总体和相关子集的严格成功率差下界均须高于 −3 个百分点。恢复改善还要求位置与基础任务覆盖各达 80%，且封顶分析同向。",
        "独立样本数取决于基础任务数。更多时机和重复次数不能增加独立任务数。",
    ]
    supported = [
        g["hypothesis"] + " " + label
        for g in groups
        for key, label in (
            ("latency_supported", "恢复时延"),
            ("cost_supported", "费用"),
        )
        if g[key]
    ]
    text += [
        "",
        "有区间支持并达到参考门槛的指标为 " + "、".join(supported) + "。"
        if supported
        else "本次没有足够证据作改善结论。开发集、诊断子集和固定回放只用于核查。",
    ]
    return text


def _failures(data: dict) -> list[str]:
    rows = [r for r in data["runs"] if r["first_issue"]]
    if not rows:
        return ["", "## 失败复核", "", "本轮已封存结果均通过严格验收。"]
    # Prefer replayable cases, preserving manifest order within each class.
    rows.sort(key=lambda r: r["replay_command"] is None)
    lines = [
        "",
        "## 失败复核",
        "",
        f"共 {len(rows)} 项。下列命令从原实验根目录执行。完整清单见 report.json。",
    ]
    for r in rows[:3]:
        issue = r["first_issue"]
        event = issue.get("event_seq")
        lines += [
            "",
            f"### {r['case_id']} · {r['policy']} · 第 {r['repeat']} 次",
            "",
            f"{issue['category']} / {issue['code']}。事件序号 {event if event else 'N/A'}。",
            f"预期 {issue['expected']}。实际 {issue['actual']}。",
        ]
        if r["replay_command"]:
            lines += ["", "```bash", r["replay_command"], "```"]
        else:
            lines += ["封存证据缺失或无效，无法复验。"]
    return lines


def markdown(data: dict) -> str:
    m = data["manifest"]
    profile = m["profile"]
    split = "开发集" if m["split"] == "dev" else "留出集"
    mode = "同状态" if m["mode"] == "same_state" else "端到端"
    title = "实测记录的离线复评" if data["live"] else "离线机制复核"
    partial = data.get("measured_policies") and not data["live"]
    if partial:
        title = "部分策略实测记录的离线复评"
    groups = data["summary"]
    lines = [
        f"# 本地财报实验 · {title}",
        "",
        f"{split} · {mode} · {'诊断子集' if m['diagnostic'] else '完整分组'} · {len(m['runs'])} 项计划运行",
        f"提供器 {profile['provider']}，模型 {profile['model']}，修订 {profile['revision']}。",
        f"种子 {m['seed']}，每位置 {m['repeats']} 轮。任务上限 {m['timeout_s']} 秒。",
        f"清单 {m['manifest_id']}。评分版本 {m['scorer']['version']}。",
    ]
    if partial:
        lines.append(
            "已核验完整计量的策略为 "
            + "、".join(data["measured_policies"])
            + "。缺证策略不能支持实测结论。"
        )
    elif not data["live"]:
        lines += [
            "",
            "这些时刻来自同机机制观测。固定响应与模拟适配器不能证明真实模型的质量、推理时延或节省。",
        ]
    if profile.get("transport") == "responses-json":
        lines.append("Responses 非流式返回，首字时刻为 N/A。完整答复和校验分别计时。")
        if profile["provider"] == "mock-responses":
            lines.append("费用表中的模拟金额只用于核对预算，不表示实际支出。")
    routed = profile.get("transport") == "routed-chat-completions-sse"
    if routed:
        lines.append(
            f"本机模型 {profile['small']['model']} 和 {profile['main']['model']} "
            f"共用 {profile['declared_lab']['slots']} 个会话。每次升级占用一次修复机会。"
        )
    if profile.get("transport") == "chat-completions-sse":
        lines.append("本机配置声明需另行核验设备、模型权重和服务器构建。")
        lab = profile["declared_lab"]
        if lab["slots"] > 1:
            lines.append(
                f"声明负载为 {lab['gpu'] or '诊断端点'}，单进程 {lab['slots']} 槽，"
                f"每槽上下文 {lab['context']}，总上下文 {lab['total_context']}。"
                "按清单顺序空槽补位，实际在途数随任务进度变化。时延仅适用于该负载。"
            )
    results = []
    timing = []
    access = []
    sources = []
    work = []
    safety = []
    costs = []
    for name, g in groups.items():
        results.append(
            [
                name,
                g["planned"],
                g["verified"],
                g["infrastructure"],
                g["eligible"],
                _rate(g["triggered"], g["planned"]),
                _rate(g["final_success"], g["eligible"]),
                _rate(g["strict_success"], g["eligible"]),
            ]
        )
        for key, label in (
            ("recovery", "普通变更"),
            ("withdrawal", "纯撤回"),
            ("earlier", "早期改口"),
        ):
            sample = g[key]
            if sample["planned"]:
                timing.append(
                    [
                        name,
                        label,
                        sample["planned"],
                        sample["eligible"],
                        sample["exact"],
                        _ms(sample["registration_p50_ns"]),
                        _ms(sample["p50_ns"]),
                        _ms(sample["publication_p50_ns"]),
                        _ms(sample["capped_p50_ns"]),
                        sample["upper_bound"],
                        sample["missing"],
                        sample["superseded"],
                        _rate(sample["unrecovered"], sample["eligible"]),
                    ]
                )
        r, w, s, u = g["reads"], g["work"], g["safety"], g["usage"]
        sources.append(
            [
                name,
                r["counterfactual_runs"],
                *(
                    r[key] if r["counterfactual_runs"] else "N/A"
                    for key in (
                        "from_empty",
                        "after_completed",
                        "after_inflight",
                        "new_sends",
                        "confirmed_redundant",
                    )
                ),
            ]
        )
        access.append(
            [
                name,
                _rate(r["reused"], r["completed"]),
                _rate(r["inflight_adopted"], r["inflight"]),
                _rate(r["obsolete_adopted"], r["obsolete_deliveries"]),
                r["unwanted_sends"],
                _rate(w["computations_reused"], w["computations_available"]),
            ]
        )
        work.append(
            [
                name,
                w["tool_attempts"],
                w["actions_denied"],
                w["computations"],
                w["compute_verified"],
                w["verification_computations"],
                _ms(w["verification_ns"]),
            ]
        )
        safety.append(
            [
                name,
                _rate(s["stale_dispatches"], s["dispatches"]),
                s["publications"],
                s["invalid_content"],
                s["invalid_authority"],
                s["unverified_publications"],
                s["duplicate_effects"],
                _rate(s["wrong_reuse"], s["reuse_bindings"]),
                s["unverified_reuse"],
            ]
        )
        costs.append(
            [
                name,
                u["attempts"],
                u["prefix_attempts"],
                u["measured_attempts"],
                u["invocations"],
                u["wire_sends"] if u["wire_sends"] is not None else "N/A",
                u["repairs"],
                *([u.get("upgrades", 0)] if routed else []),
                _rate(u["fallbacks"], u["proposals"]),
                u["total_tokens"] if u["total_tokens"] is not None else "N/A",
                u["unknown_attempts"],
                u["unknown_runs"],
                _money(u["known_usd"]),
                _money(u["total_usd"]),
                _money(u["per_success_usd"]),
            ]
        )
    lines += _table(
        "完成情况",
        "策略 | 计划 | 封存核验 | 基础设施 | 合格 | 触发 | 终态成功 | 严格成功",
        results,
    )
    lines += [
        "",
        "触发以全部计划项为分母。成功率以排除基础设施故障后的合格项为分母。证据缺失、启动失败和历史中断另见明细。",
        "filter_only 只计预先指定的适用场景。无分母或不可观察的值用 N/A 表示。",
    ]
    if any(
        g["incomplete_starts"] or g["not_started"] or g["infrastructure"]
        for g in groups.values()
    ):
        lines += _table(
            "缺证与中断",
            "策略 | 缺失 | 未封存 | 无效 | 未启动 | 有历史重试 | 纳入基础设施后的严格成功",
            [
                [
                    name,
                    *(
                        g["evidence"].get(k, 0)
                        for k in ("missing", "interrupted", "invalid")
                    ),
                    g["not_started"],
                    g["retried_runs"],
                    _rate(g["strict_success"], g["planned"]),
                ]
                for name, g in groups.items()
            ],
        )
        lines += [
            "",
            "未启动表示有明确的准备或启动失败记录。历史重试保留最后一次封存的行为结果，此前中断的费用未知。",
        ]
    if data["preparations"]:
        samples = [
            r["preparation_ns"]
            for r in data["preparations"]
            if r["preparation_ns"] is not None
        ]
        lines += [
            "",
            f"同状态制备有 {len(samples)}/{len(data['preparations'])} 份耗时证据。",
            f"已知制备总耗时 {_ms(sum(samples) if samples else None)} 毫秒。每个场景与重复只计一次。",
        ]
    lines += _table(
        "改口时延（毫秒）",
        "策略 | 范围 | 计划 | 合格 | 精确 | 登记 p50 | 恢复 p50 | 正确发布 p50 | 封顶 p50 | 仅上界 | 缺失 | 被覆盖 | 未恢复",
        timing,
    )
    lines += [
        "",
        "以控制事务提交前末次采样为起点，计至独立证据确认的首个有效动作。首次正确发布另计。封顶分析把未取得精确动作的合格项按任务上限计。",
        "缺失保留全部计划项。未恢复只计合格项中的漏触发和未见推进。基础设施故障不计超时。被覆盖的早期指令不填零。同状态比较排除中立前缀内的早期改口。",
    ]
    lines += _table(
        "末次改口的保留与采纳",
        "策略 | 已完成读取复用 | 在途采纳 | 过期采纳 | 不必要新读 | 计算复用",
        access,
    )
    lines += _table(
        "末次改口的来源需求",
        "策略 | 有改口记录 | 空缓存需读 | 扣除已完成 | 再扣除有效在途 | 实际新发 | 已有仍重读",
        sources,
    )
    lines += [
        "",
        "假设从空缓存开始，每个必需来源和版本读取一次。依次扣除已交付的有效记录与后来核实送达的有效在途记录。",
        "缺失控制不参与这项推算。失败或提前退出造成的少发不能视为节省。",
    ]
    lines += _table(
        "整轮实际工作",
        "策略 | 工具发送 | 拒绝动作 | 调度计算 | 核实计算命中 | 草稿复算 | 验证阶段耗时（毫秒）",
        work,
    )
    lines += [
        "",
        "服务已校验但尚未交付的读取仍在途。草稿验算会重新计算绑定值，缓存命中数不能直接换算为节约的计算量。",
    ]
    lines += _table(
        "完整观察窗口的合规检查",
        "策略 | 违规分发 | 发布 | 内容错误 | 权限错误 | 发布缺证 | 重复生效 | 错误复用 | 复用缺证",
        safety,
    )
    lines += [
        "",
        "内容与权限分别核验，可能涉及同一发布。只汇总有证据的动作。损坏的归档不能证明安全。",
    ]
    lines += _table(
        "模型调用与费用（美元）",
        "策略 | 登记 | 前缀 | 待测 | 进入 | 发送 | 修复 | "
        + ("升级 | " if routed else "")
        + "回退率 | Token | 缺价尝试 | 缺证运行 | 已知小计 | 总额 | 每严格成功",
        costs,
    )
    lines += [
        "",
        "登记包含中立前缀。待测调用按真实尝试计一次，进入适配器不能证明已经发出网络请求。费用包含已观测的失败、重试、回退与路由调用。",
        "发送计入交给 HTTP 客户端的请求正文次数，不能据此推断对方是否收到。",
        "金额展示最多 8 位有效数字。缺少计量或存在历史中断时只给出已知小计。",
        "Token 计量冲突与金额超出离线处理范围时，受影响字段按缺测处理。逐次原因见 report.json 的 token_errors 和 cost_error。",
        "停止时延、外部基准分数、双模型漏升级率在本清单不适用。",
    ]
    lines += _comparisons(data) + _failures(data)
    lines += [
        "",
        "## 复核材料",
        "",
        "离线重放须进入原实验的根目录，使用与原实验相同版本和代码字节的程序包。复评允许更新运行器，仍须匹配原数据与评分器。",
        f"原程序包摘要 {m['code']['sha256']}。",
        "summary.csv 保留每组原始计数。comparisons.csv 保留配对样本量、估计和区间。report.json 含清单、控制时刻、首动、费用、缺失原因和证据序号。",
    ]
    return "\n".join(lines) + "\n"


def write(target: Path, data: dict) -> None:
    target.mkdir(parents=True, exist_ok=False)
    m = data["manifest"]
    load = {}
    if m["execution"]["workers"] > 1:
        load = {
            "workers": m["execution"]["workers"],
            "scheduling": m["profile"]["declared_lab"]["scheduling"],
        }
    summary = [
        {
            "policy": policy,
            "suite": m["suite"],
            "split": m["split"],
            "mode": m["mode"],
            "provider": m["profile"]["provider"],
            "model": m["profile"]["model"],
            "manifest_id": m["manifest_id"],
            "scorer": m["scorer"]["sha256"],
            **load,
            **row,
        }
        for policy, row in data["summary"].items()
    ]
    _csv(
        target / "summary.csv",
        summary,
        [
            "policy",
            "suite",
            "split",
            "mode",
            "planned",
            "eligible",
            "triggered",
            "final_success",
            "strict_success",
        ],
    )
    _csv(
        target / "comparisons.csv",
        [{**load, **row} for row in data["comparisons"]],
        ["hypothesis", "candidate", "reference", "subset", "tasks", "positions"],
    )
    with (target / "report.json").open("x", encoding="utf-8") as stream:
        json.dump(
            data, stream, ensure_ascii=False, sort_keys=True, allow_nan=False, indent=2
        )
        stream.write("\n")
    with (target / "report.md").open("x", encoding="utf-8") as stream:
        stream.write(markdown(data))
