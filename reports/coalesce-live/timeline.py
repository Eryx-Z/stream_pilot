"""Generate an offline, per-task comparison of SDK coalescing windows."""

import json
from html import escape
from math import ceil
from pathlib import Path

ROOT = Path(__file__).parent
TOOLS = {"locate_export": "A", "package_check": "B", "class_line": "C"}


def waiting(output):
    try:
        return json.loads(output) == {"type": "WAIT"}
    except json.JSONDecodeError:  # Multiple JSONL frames.
        return False


def timeline(run, scale):
    events = run["trace"]["events"]
    ends = {
        event["source"]: event["at_ns"] / 1e6
        for event in events
        if event["kind"] in {"tool.completed", "inference.completed"}
    }
    receipts = {item["id"]: item for item in run["receipts"]}
    requests = iter(run["requests"])
    tools = {}
    lanes = {key: [] for key in ("模型", "A", "B", "C")}
    rows = []
    expiries = 0
    for event in events:
        key, kind = event["source"], event["kind"]
        start = event["at_ns"] / 1e6
        left = f"left:{100 * start / scale:.4f}%"
        if kind == "idle.end" and event["detail"] == "coalesce":
            expiries += 1
            lanes["模型"].append(
                f'<i style="{left}" title="窗口到期 · {start:.2f} ms"></i>'
            )
            rows.append(
                f"<tr><th>到期</th><td>{start:.2f}</td><td>收集窗口到期</td></tr>"
            )
            continue
        if kind == "inference.started":
            req = next(requests)
            lane = "模型"
            label = "WAIT" if waiting(req["output"]) else escape(key)
            colour = "wait" if label == "WAIT" else "model"
            counts = req["counts"]
            usage = f"{counts['input_tokens']} 入 + {counts['output_tokens']} 出"
            detail = f"{usage}\n{req['output']}"
        elif kind == "tool.started":
            receipt = receipts[key]
            lane = label = colour = TOOLS[receipt["name"]]
            args = json.dumps(receipt["arguments"], ensure_ascii=False)
            result = json.dumps(receipt["value"], ensure_ascii=False)
            detail = f"{receipt['name']} {args} → {result}"
            tools[lane] = (start, ends[key])
        else:
            continue
        end = ends[key]
        period = f"{start:.2f}–{end:.2f}"
        width = 100 * (end - start) / scale
        lanes[lane].append(
            f'<span class="{colour}" style="{left};width:{width:.4f}%" '
            f'title="{label} · {period} ms"><b>{label}</b></span>'
        )
        rows.append(
            f"<tr><th>{label}</th><td>{period}</td><td>{escape(detail)}</td></tr>"
        )
    overlap = "—"
    if run["need_line"]:
        (b0, b1), (c0, c1) = tools["B"], tools["C"]
        overlap = f"{max(0, min(b1, c1) - max(b0, c0)):.1f}"
    axis = "".join(f"<small>{i * scale // 4}</small>" for i in range(5))
    chart = "".join(
        f'<div class="track">{name}<div class="lane">{"".join(bars)}</div></div>'
        for name, bars in lanes.items()
        if bars
    )
    return f'<div class="axis">{axis}</div>{chart}', "".join(rows), overlap, expiries


def panel(run, batch_ms, immediate_ms, scale):
    chart, rows, overlap, expiries = timeline(run, scale)
    requests = run["requests"]
    waits = sum(waiting(req["output"]) for req in requests)
    tokens = sum(req["counts"]["total_tokens"] for req in requests)
    duration = run["wall_ms"]
    label, change = "整批", "整批基准"
    if run["partial_reads"]:
        label = f"{run['coalesce_ms']:g} ms"
        change = f"较整批 {duration - batch_ms:+.1f} ms"
        if run["coalesce_ms"]:
            change += f"<br>较 0 ms {duration - immediate_ms:+.1f} ms"
    return f"""<section>
    <div class="comparison">
      <div>
        <div class="head"><strong>{label}</strong>
          <b>{duration / 1000:.3f} 秒</b><span>{change}</span></div>
        <dl>
          <div><dt>请求</dt><dd>{len(requests)}</dd></div>
          <div><dt>WAIT</dt><dd>{waits}</dd></div>
          <div><dt>token</dt><dd>{tokens:,}</dd></div>
          <div><dt>B、C 重叠 (ms)</dt><dd>{overlap}</dd></div>
          <div><dt>到期</dt><dd>{expiries}</dd></div>
        </dl>
      </div>
      <div class="chart">{chart}</div>
    </div>
    <details><summary>{escape(run["reason"])} · <code>{escape(run["text"])}</code>
     　查看模型输出与工具回执</summary>
      <table><thead><tr><th>事件</th><th>时段（ms）</th><th>原始输出或回执</th></tr></thead>
      <tbody>{rows}</tbody></table>
    </details></section>"""


PAGE = """<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>收集窗口 · SDK 实测时间线</title>
<style>
*{box-sizing:border-box}body{max-width:1180px;margin:20px auto;padding:0 16px;
font:14px/1.5 system-ui,sans-serif;color:#142d40;background:#f1f5f7;font-variant-numeric:tabular-nums}
header,.head,.axis{display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap}
h1{font-size:22px;margin:0}select{font:inherit;padding:5px;border:1px solid #becfd9;border-radius:6px;background:white}
p,footer,dt,.axis,.track,.head span{color:#485f72}p{margin:10px 0}
section{background:white;border:1px solid #d6e0e6;margin:9px 0;border-radius:10px;padding:8px 18px}
.comparison{display:grid;grid-template-columns:320px 1fr;gap:32px;align-items:center}
.head b{font-size:18px}strong{background:#173b53;color:white;font-size:16px;text-align:center;border-radius:6px;
width:70px;padding:2px}.head span{text-align:right;font-size:12px;min-width:120px}
dl{display:flex;justify-content:space-between;gap:5px;margin:10px 0 0}dt{font-size:12px}dd{font-size:16px;margin:0}
.chart{margin-right:12px}.axis{margin-left:38px}.axis small{width:0;display:grid;justify-content:center}
.track{display:grid;grid-template-columns:38px 1fr;font-size:12px;line-height:20px}
.lane{position:relative;background:linear-gradient(to right,#cddbe4 1px,transparent 1px) 0 0/25% 100%;
border-right:1px solid #cddbe4}.lane span{position:absolute;min-width:2px;top:2px;height:16px;line-height:16px;
border-radius:3px;color:white;text-align:center;overflow:hidden;container-type:inline-size}
.model{background:#305fa3}.A{background:#735296}.B{background:#526d7d}.C{background:#007569}
.wait{background:repeating-linear-gradient(130deg,#92400e 0 5px,#b65c19 5px 10px)}
.lane i{position:absolute;top:-2px;bottom:-2px;width:2px;background:#d40e4e;z-index:1}
@container(max-width:34px){.wait b{display:none}}@container(max-width:18px){.lane b{display:none}}
details{font-size:13px;border-top:1px solid #e6ecf0;margin-top:5px;padding-top:5px;overflow-wrap:anywhere}
summary{color:#245585;cursor:pointer}table{width:100%;text-align:left}td,th{padding:4px;vertical-align:top}
td:last-child{white-space:pre-wrap;font-family:monospace}th:first-child{width:50px}th:nth-child(2){width:146px}
footer{font-size:13px}@media(max-width:800px){.comparison{grid-template-columns:1fr;gap:6px}
body{padding:0 10px}section{padding:8px}th:nth-child(2){width:76px}h1{width:100%}}
</style></head>
<body><header><h1>收集窗口 · SDK 实测时间线</h1>
<label>B / C 延迟下限 <select id="delay"></select></label>
<label>公开类 <select id="name"></select></label>
<label>对比窗口 <select id="window"></select></label></header>
<p id="goal"></p>
<p>整批关闭 partial_reads。其余组开启，0 ms 立即推理。耗时差为负表示更快。蓝色为模型请求，橙色斜纹为仅输出 WAIT 的请求，红线表示收集窗口到期。</p>
<main></main>
<footer>工具 A 定位文件，B 校验包，C 查定义行号。时间轴和 B、C 重叠时长均以毫秒计。极短事件按 2 像素显示。展开查看精确时间与 token 用量。</footer>
<script>
const data=DATA_PLACEHOLDER;
const delay=document.querySelector('#delay'), symbol=document.querySelector('#name'), win=document.querySelector('#window');
function fill(select, options){
  const old=select.value;
  select.replaceChildren(...options.map(([label,value])=>new Option(label,value)));
  if(options.some(([,value])=>value===old))select.value=old;
}
function draw(){
  const view=data[delay.value][symbol.value];
  document.querySelector('#goal').textContent=view.goal;
  document.querySelector('main').innerHTML=view.panels
    .filter(([ms])=>ms===null || ms===0 || !win.value || String(ms)===win.value).map(([,html])=>html).join('');
}
function choose(){
  fill(symbol,Object.keys(data[delay.value]).map(s=>[s,s]));
  draw();
}
delay.onchange=choose; symbol.onchange=draw; win.onchange=draw;
fill(delay,Object.keys(data).map(s=>[s,s]));
fill(win,[['全部窗口',''],...WINDOW_PLACEHOLDER.map(n=>[n+' ms',String(n)])]);
choose();
</script></body></html>"""


def main():
    grouped = {}
    windows = set()
    for line in (ROOT / "sessions.jsonl").read_text().splitlines():
        run = json.loads(line)
        check, duration = run["check_ms"], run["line_ms"] if run["need_line"] else None
        key = check, duration, run["symbol"]
        ms = run["coalesce_ms"] if run["partial_reads"] else None
        group = grouped.setdefault(key, {})
        if run["reason"] != "VERIFIED" or ms in group:
            raise ValueError(f"Check session {key}, {ms} ms")
        group[ms] = run
        if ms is not None:
            windows.add(ms)
    if 0 not in windows or len(windows) < 2:
        raise ValueError("Expected 0 ms and at least one other window")
    views = {}
    for (check, duration, symbol), group in grouped.items():
        if (
            group.keys() != windows | {None}
            or len({r["goal"] for r in group.values()}) != 1
        ):
            raise ValueError(
                f"Incomplete or mismatched comparison for {check}, {duration}, {symbol}"
            )
        scale = 400 * ceil(max(r["wall_ms"] for r in group.values()) / 400)
        line = "无 C" if duration is None else f"{duration:g} ms"
        setting = f"{check:g} ms / {line}"
        views.setdefault(setting, {})[symbol] = {
            "goal": group[0]["goal"],
            "panels": [
                (
                    ms,
                    panel(
                        group[ms], group[None]["wall_ms"], group[0]["wall_ms"], scale
                    ),
                )
                for ms in [None, *sorted(windows)]
            ],
        }
    data = json.dumps(views, ensure_ascii=False).replace("<", r"\u003c")
    html = PAGE.replace("WINDOW_PLACEHOLDER", json.dumps(sorted(windows - {0})))
    (ROOT / "timeline.html").write_text(html.replace("DATA_PLACEHOLDER", data))


if __name__ == "__main__":
    main()
