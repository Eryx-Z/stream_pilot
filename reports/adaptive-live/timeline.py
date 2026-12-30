"""Build a self-contained, synchronized four-way timeline from SDK session logs."""

import json
from html import escape
from pathlib import Path

ROOT = Path(__file__).parent
MODES = {
    "batch": "整批等待",
    "immediate": "立即推理",
    "fixed": "固定窗口",
    "adaptive": "自适应窗口",
}
BRANCH = {"none": "A 和 B", "A": "A → C", "B": "A → C 和 B → D", "C": "A → C → D"}
TOOLS = {
    "locate_export": "A",
    "package_check": "B",
    "class_line": "C",
    "package_count": "D",
    "class_end": "D",
}


def frames(output):
    """Keep earlier tool names even if a later frame fails to decode."""
    for line in output.splitlines():
        if not line.strip():
            continue
        try:
            yield json.loads(line)
        except json.JSONDecodeError:
            yield None
            break


def intervals(run):
    events = run["trace"]["events"]
    ends = {
        e["source"]: e
        for e in events
        if e["kind"].startswith(("inference.", "tool."))
        and e["kind"].endswith((".completed", ".failed", ".timeout", ".discarded"))
    }
    receipts = {r["id"]: r for r in run["receipts"]}
    requests = iter(run["requests"])
    calls = {}
    window = None
    for event in events:
        kind, key = event["kind"], event["source"]
        at = event["at_ns"] / 1e6
        stop = ends.get(key, events[-1])
        end = stop["at_ns"] / 1e6
        failed = not stop["kind"].endswith(".completed")
        status = f"{stop['kind']} · {stop['detail']}\n" if failed else ""
        if kind == "inference.started":
            req = next(requests, {})
            output = req.get("output", "")
            items = list(frames(output))
            proposals = [
                f.get("name")
                for f in items
                if isinstance(f, dict) and f.get("type") == "TOOL_CALL"
            ]
            for idx, name in enumerate(proposals, 1):
                calls[f"{key}.t{idx}"] = name
            wait = items == [{"type": "WAIT"}]
            tokens = req.get("counts", {}).get("total_tokens", "—")
            yield (
                "模型",
                key,
                "cut" if failed else "wait" if wait else "model",
                at,
                end,
                f"{status}{key} · {tokens} token\n{output}",
            )
        elif kind == "tool.started":
            receipt = receipts.get(key)
            tool = receipt["name"] if receipt else calls.get(key)
            name = TOOLS.get(tool, "?")
            detail = (
                json.dumps(receipt, ensure_ascii=False)
                if receipt
                else f"{key} · {tool} · 未收到回执"
            )
            yield name, name, "cut" if failed else "tool", at, end, status + detail
        elif kind == "tool.denied":
            receipt = receipts.get(key)
            detail = json.dumps(receipt, ensure_ascii=False) if receipt else key
            yield None, "拒绝", "denied", at, at, detail
        elif kind == "idle.start" and "coalesce" in event["detail"].split(","):
            window = at
        elif kind == "idle.end" and window is not None:
            expired = event["detail"] == "coalesce"
            yield (
                "收集",
                "到期" if expired else "收集",
                "window expired" if expired else "window",
                window,
                at,
                "窗口到期" if expired else f"唤醒事件 · {event['detail']}",
            )
            window = None


def panel(run, baseline):
    mode, wall = run["mode"], run["wall_ms"]
    ok = run["reason"] == "VERIFIED"
    lanes = {lane: [] for lane in ["模型", "收集", *"ABCD?"]}
    rows, times, interrupted = [], {}, set()
    collected = waits = 0
    for lane, label, colour, start, end, detail in intervals(run):
        times.setdefault(label, (start, end))
        if colour == "cut":
            interrupted.add(label)
            label += " ×"
        if colour == "wait":
            waits += 1
            label = "WAIT"
        if lane == "收集":
            collected += end - start
        period = f"{start:.2f}–{end:.2f}"
        title = f"{label} · {period} ms · {end - start:.2f} ms"
        if lane is not None:
            lanes[lane].append(
                f'<span class="{colour}" data-start="{start}" data-end="{end}" '
                f'title="{escape(title)}"><b>{escape(label)}</b></span>'
            )
        # Preserve whitespace in pre-wrapped model output without trailing blanks in HTML.
        escaped_detail = escape(detail).replace(" \n", "&#32;\n")
        rows.append(
            f"<tr><th>{escape(label)}</th><td>{period}</td><td>{end - start:.2f}</td>"
            f"<td>{escaped_detail}</td></tr>"
        )
    completed = times.keys() - interrupted
    ready = max(times["A"][1], times["m1"][1]) if {"A", "m1"} <= completed else None
    requests = run["requests"]
    tokens = [r["counts"].get("total_tokens") for r in requests]
    metrics = {
        "请求": len(requests),
        "WAIT": waits,
        "token": f"{sum(tokens):,}" if tokens and None not in tokens else "—",
        "收集合计": f"{collected:.2f}",
    }
    for key, label in (("m2", "第二轮"), ("C", "C 启动"), ("D", "D 启动")):
        metrics[label] = (
            f"{times[key][0] - ready:+.2f}"
            if key in times and ready is not None
            else "—"
        )
    # Compare the last required read against the independent branch.
    x, y = {"B": "CD", "C": "BD"}.get(run["branch"], "BC")
    overlap = "—"
    if {x, y} <= completed:
        (x0, x1), (y0, y1) = times[x], times[y]
        overlap = f"{max(0, min(x1, y1) - max(x0, y0)):.2f}"
    metrics[f"{x}/{y} 并行"] = overlap
    stats = "".join(f"<div><dt>{k}</dt><dd>{v}</dd></div>" for k, v in metrics.items())
    tracks = "".join(
        f'<div class="track">{lane}<div class="lane">{"".join(bars)}</div></div>'
        for lane, bars in lanes.items()
        if bars or lane == "收集"
    )
    if not ok or baseline is None:
        delta = "未通过" if not ok else "无有效基准"
    else:
        delta = (
            "立即组基准" if mode == "immediate" else f"较立即 {wall - baseline:+.0f} ms"
        )
    label = MODES[mode]
    if mode in ("fixed", "adaptive"):
        label += f" {run['coalesce_ms']:g} ms"
    return f"""
    <section data-mode="{mode}" data-wall="{wall}" data-ready="{ready if ready is not None else ""}">
      <div class="panel">
        <div><div class="head"><strong>{label}</strong>
          <b>{wall / 1000:.3f} 秒</b><small>{delta}</small></div><dl>{stats}</dl></div>
        <div class="chart"><div class="axis"></div>{tracks}</div>
      </div>
      <details><summary class="{"ok" if ok else "error"}">
        {escape(run["status"])} · {escape(run["reason"])} · {escape(run["text"] or "无答案")}　查看事件</summary>
        <table><thead><tr><th>事件</th><th>时段</th><th>耗时</th><th>模型输出或回执</th></tr></thead>
        <tbody>{"".join(rows)}</tbody></table>
      </details>
    </section>"""


def comparison(scenario, symbol, group):
    if group.keys() != MODES.keys() or len({r["goal"] for r in group.values()}) != 1:
        raise ValueError(
            f"Incomplete or mismatched comparison for {scenario}, {symbol}"
        )
    base = group["immediate"]
    branch = base["branch"]
    timing = f"B {base['check_ms']}"
    if branch != "none":
        timing += f" / C {base['line_ms']}"
    if branch in ("B", "C"):
        timing += f" / D {base['extra_ms']}"
    label = f"{scenario} · {BRANCH[branch]} · {timing} ms"
    baseline = base["wall_ms"] if base["reason"] == "VERIFIED" else None
    panels = "".join(panel(group[m], baseline) for m in MODES)
    failed = sum(r["reason"] != "VERIFIED" for r in group.values())
    return f"""
    <template data-scenario="{escape(scenario)}" data-label="{escape(label)}" data-symbol="{escape(symbol)}" data-failed="{failed}">
      <p class="goal">{escape(base["goal"])}</p>{panels}
    </template>"""


PAGE = """<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>四种推理时机 · 纯 SDK 实测</title>
<style>
*{box-sizing:border-box}
body{margin:18px auto;padding:0 16px;max-width:1280px;color:#16304a;background:#f3f6f9;
font:14px/1.5 system-ui,sans-serif;font-variant-numeric:tabular-nums}
header,nav,.legend,.head,.axis{display:flex;align-items:center;gap:8px 18px;flex-wrap:wrap}
header,.head,.axis{justify-content:space-between}
nav,nav label{max-width:100%;min-width:0}
h1{font-size:22px;margin:0}select{font:inherit;color:inherit;background:white;max-width:100%;
border:1px solid #becdda;border-radius:6px;padding:5px}
label,summary,select{cursor:pointer}p{margin:7px 0}.goal{font-weight:550}
small,footer,dt,.legend,.track,.axis{color:#496278;font-size:12px}
.legend i{display:inline-block;width:14px;height:10px;border-radius:2px;margin-right:5px}
section{background:white;border:1px solid #d5e0e9;border-radius:10px;margin:8px 0;padding:10px 16px}
.panel{display:grid;grid-template-columns:354px 1fr;align-items:center;gap:28px}
.head{gap:4px}strong{font-size:15px}.head b{font-size:17px}
section[data-mode=adaptive]{border-left:4px solid #057562;padding-left:13px}
dl{display:grid;grid-template-columns:repeat(4,1fr);margin:7px 0 0;gap:4px}
dd{margin:0;font-size:15px}
.chart{margin-right:15px}.axis{margin-left:40px}.axis small{width:0;display:grid;justify-content:center}
.track{display:grid;grid-template-columns:40px 1fr;line-height:20px}
.lane{position:relative;background:linear-gradient(to right,#d3dde6 1px,transparent 1px) 0 0/25% 100%;
border-right:1px solid #d3dde6}
.lane:before{content:"";position:absolute;left:var(--ready);height:100%;border-left:1px dashed #355675}
.lane span{position:absolute;height:15px;top:2px;min-width:2px;border-radius:3px;
text-align:center;line-height:15px;font-size:11px;color:white;overflow:hidden;container-type:inline-size}
.model{background:#285597}.tool{background:#087567}.window{background:#8155b2}
.wait{background:repeating-linear-gradient(130deg,#96400d 0 5px,#b85c17 5px 10px)}
.cut{background:#a11d3b}
.expired{border-right:2px solid #c32146}@container(max-width:34px){.wait b,.window b{display:none}}
@container(max-width:19px){.lane b{display:none}}
details{border-top:1px solid #e8edf2;margin-top:6px;padding-top:5px;font-size:12px;overflow-wrap:anywhere}
.ok{color:#265980}.error{color:#b52141;font-weight:bold}
table{width:100%;text-align:left}td,th{padding:4px;vertical-align:top}
td:last-child{white-space:pre-wrap;font-family:monospace}th:nth-child(2){width:136px}
footer{margin-top:12px}
@media(max-width:850px){.panel{grid-template-columns:1fr;gap:8px}body{padding:0 9px}
section{padding:9px}section[data-mode=adaptive]{padding-left:6px}th:nth-child(2){width:60px}
dd{font-size:13px}.head b{font-size:15px}}
</style></head>
<body>
<header><h1>四种推理时机 · 纯 SDK 实测</h1>
<nav><label>场景 <select id="scenario"></select></label>
<label>输入 <select id="symbol"></select></label>
<label><input id="align" type="checkbox" checked> 按首次就绪对齐</label></nav></header>
<p class="legend"><span><i class="model"></i>模型流</span><span><i class="wait"></i>仅回复 WAIT</span>
<span><i class="tool"></i>工具执行</span><span><i class="window expired"></i>收集窗口，红边表示到期</span>
<span><i class="cut"></i>失败或中断</span><span>虚线 T 为 A 返回且首轮推理结束的时刻</span></p>
<p>时间单位为 ms。第二轮、C 和 D 的启动时间均相对 T。总耗时与立即组相比，负值表示更快。</p>
<main></main>
<footer>场景中的耗时为各工具延迟下限。A 定位文件，B 校验包，C 查定义行号，D 根据 B 统计文件数或根据 C 查类的结束行号。
极短事件按 2 像素显示。展开事件可查看从会话开始计算的时段、原始输出和回执。</footer>
VIEWS
<script>
const cases = [...document.querySelectorAll('template')];
const scenario = document.querySelector('#scenario'), symbol = document.querySelector('#symbol');
const align = document.querySelector('#align'), main = document.querySelector('main');
function position(){
  const sections = [...main.querySelectorAll('section')];
  align.disabled = sections.some(s=>!s.dataset.ready);
  const offset = s => align.checked && !align.disabled ? Number(s.dataset.ready) : 0;
  const before = Math.max(...sections.map(offset));
  const right = Math.max(...sections.map(s=>s.dataset.wall-offset(s)));
  // Use one tick at T even when all four first model calls took different times.
  const n = before ? Math.max(1, Math.min(3, Math.round(4*before/(before+right)))) : 0;
  const step = Math.max(100, 100*Math.ceil(Math.max(before/(n||1),right/(4-n))/100));
  const left = -n*step;
  const pct = ms => (ms*25/step)+'%';
  for(const s of sections){
    const origin = left+offset(s);
    s.querySelector('.axis').replaceChildren(...[0,1,2,3,4].map(i=>{
      const tick=document.createElement('small'); tick.textContent=left+i*step; return tick;
    }));
    s.style.setProperty('--ready', s.dataset.ready ? pct(s.dataset.ready-origin) : '-100vw');
    for(const bar of s.querySelectorAll('.lane span')){
      bar.style.left=pct(bar.dataset.start-origin);
      bar.style.width=pct(bar.dataset.end-bar.dataset.start);
    }
  }
}
function draw(){
  const choice=cases.find(t=>t.dataset.scenario===scenario.value && t.dataset.symbol===symbol.value);
  main.replaceChildren(choice.content.cloneNode(true));
  position();
}
function choose(){
  const old=symbol.value, choices=cases.filter(t=>t.dataset.scenario===scenario.value);
  symbol.replaceChildren(...choices.map(t=>{
    const {symbol,failed}=t.dataset;
    return new Option(symbol+(+failed ? ' · '+failed+' 场失败' : ''),symbol);
  }));
  if(choices.some(t=>t.dataset.symbol===old))symbol.value=old;
  draw();
}
for(const [id,label] of new Map(cases.map(t=>[t.dataset.scenario,t.dataset.label]))){
  const failed=cases.some(t=>t.dataset.scenario===id && +t.dataset.failed);
  scenario.add(new Option(label+(failed?' · 有失败':''),id));
}
scenario.onchange=choose; symbol.onchange=draw; align.onchange=position;
function openCase(){
  const [id,name]=location.hash.slice(1).split('/');
  if(cases.some(t=>t.dataset.scenario===id))scenario.value=id;
  choose();
  if(Array.from(symbol.options).some(o=>o.value===name)){
    symbol.value=name;
    draw();
  }
}
window.onhashchange=openCase;
openCase();
</script></body></html>"""


def main():
    groups = {}
    for line in (ROOT / "sessions.jsonl").read_text().splitlines():
        run = json.loads(line)
        key = run["scenario"], run["symbol"]
        group = groups.setdefault(key, {})
        if run["mode"] in group:
            raise ValueError(f"Duplicate mode for {key}")
        group[run["mode"]] = run
    if not groups:
        raise ValueError("No recorded sessions")
    views = "".join(comparison(*key, group) for key, group in groups.items())
    (ROOT / "timeline.html").write_text(PAGE.replace("VIEWS", views))


if __name__ == "__main__":
    main()
