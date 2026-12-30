"""Render paired SDK sessions as a self-contained, offline timeline."""

import json
from html import escape
from math import ceil
from pathlib import Path

ROOT = Path(__file__).parent
TOOLS = {"locate_export": "A", "package_check": "B", "class_line": "C"}
LANES = {"M": "模型", "A": "A · 定位", "B": "B · 校验", "C": "C · 行号"}


def waiting(output):
    try:
        return json.loads(output) == {"type": "WAIT"}
    except ValueError:
        return False


def usage(request):
    c = request["counts"]
    return f"{c.get('input_tokens', '?')} 入 + {c.get('output_tokens', '?')} 出"


def tokens(run):
    counts = [r["counts"].get("total_tokens") for r in run["requests"]]
    return None if None in counts else sum(counts)


def panel(run, scale):
    events = run["trace"]["events"]
    ends = {}
    starts = {}
    receipts = {r["id"]: r for r in run["receipts"]}
    marks = {key: [] for key in LANES}
    rows = []
    requests = iter(run["requests"])
    for event in events:
        k, key = event["kind"], event["source"]
        if k.startswith(("inference.", "tool.")) and not k.endswith(
            ("started", "proposed", "retired")
        ):
            ends[key] = event["at_ns"] / 1e6
    for event in events:
        key = event["source"]
        begin = event["at_ns"] / 1e6
        end = ends.get(key, run["wall_ms"])
        if event["kind"] == "inference.started":
            req = next(requests, None)
            if req is None:
                continue
            lane = "M"
            label = "WAIT" if waiting(req["output"]) else escape(key)
            detail = f"{usage(req)} · {req['output']}"
        elif event["kind"] == "tool.started":
            item = receipts.get(key)
            if not item:
                continue
            lane = label = TOOLS[item["name"]]
            args = json.dumps(item["arguments"], ensure_ascii=False)
            value = json.dumps(item["error"] or item["value"], ensure_ascii=False)
            detail = f"{item['name']} {args} → {value}"
            starts.setdefault(lane, (begin, end))
        else:
            continue
        colour = "wait" if label == "WAIT" else lane
        period = f"{begin:.1f}–{end:.1f} ms"
        size = 100 * (end - begin) / scale
        style = f"left:{100 * begin / scale:.4f}%;width:{size:.4f}%"
        marks[lane].append(
            f'<span class="{colour}" style="{style}" title="{label} · {period}">'
            f"<i>{label}</i></span>"
        )
        rows.append(
            f"<tr><th>{label}</th><td>{period}</td><td>{escape(detail)}</td></tr>"
        )
    axis = "".join(
        f'<small style="left:{i * 20}%">{i * scale // 5}</small>' for i in range(6)
    )
    chart = "".join(
        f'<div class="row">{name}<div class="lane">{"".join(marks[k])}</div></div>'
        for k, name in LANES.items()
    )
    caption = "无需查行号" if not run["need_line"] else "缺少 B 或 C"
    if "B" in starts and "C" in starts:
        lead = starts["B"][1] - starts["C"][0]
        caption = f"C 在 B 结束{'前' if lead > 0 else '后'} {abs(lead):.1f} ms 启动"
    count = tokens(run)
    waits = sum(waiting(req["output"]) for req in run["requests"])
    mode = "开启" if run["partial_reads"] else "关闭"
    return f"""<section>
    <div class="head"><b>{mode}　{run["wall_ms"] / 1000:.3f} 秒</b>
    <strong>{caption}</strong>
    <span>{len(run["requests"])} 次请求（含 {waits} 次 WAIT）· {count if count is not None else "用量缺失"} tokens</span></div>
    <div class="row">毫秒<div class="axis">{axis}</div></div>{chart}
    <details><summary>{escape(run["reason"])}　<code>{escape(run["text"] or "无最终输出")}</code>　查看各轮输出与回执</summary>
    <table>{"".join(rows)}</table></details></section>"""


def render(pair):
    off, on = pair[False], pair[True]
    scale = ceil(max(off["wall_ms"], on["wall_ms"]) / 500) * 500
    saved = off["wall_ms"] - on["wall_ms"]
    delta = "用量缺失"
    if tokens(on) is not None and tokens(off) is not None:
        delta = f"{tokens(on) - tokens(off):+d} tokens"
    return f"""<p>{escape(off["goal"])}</p>
    <div class="summary">开启后耗时{"缩短" if saved >= 0 else "增加"} {abs(saved) / 1000:.3f} 秒
    <span>请求 {len(on["requests"]) - len(off["requests"]):+d}　·　{delta}</span></div>
    {panel(off, scale)}{panel(on, scale)}"""


PAGE = """<!doctype html><html lang="zh-CN"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>部分回执 · SDK 实测时间线</title>
<style>
*{box-sizing:border-box}body{max-width:1040px;margin:28px auto;padding:0 18px;font:14px/1.6 system-ui,sans-serif;
color:#203545;background:#f4f6f7;font-variant-numeric:tabular-nums}h1{font-size:24px;margin:0}
header,.head,.summary{display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap}
select,section{background:white;border:1px solid #d5dfe6;border-radius:10px;padding:8px}select{font:inherit}
p,footer{color:#536979}section{margin:12px 0;padding:14px 22px 10px}.head b{font-size:18px}
.summary{background:#19384c;color:white;border-radius:10px;padding:11px 22px;font-size:16px}
strong{color:#006b5d}.row{display:grid;grid-template-columns:74px 1fr;height:27px;align-items:center;color:#516676}
.lane,.axis{position:relative;margin-right:12px;height:100%}.axis small{position:absolute;transform:translateX(-50%);bottom:0}
.lane{background:linear-gradient(to right,#dee6ed 1px,transparent 1px) 0 0/20% 100%;border-right:1px solid #dee6ed}
.lane span{position:absolute;container-type:inline-size;min-width:3px;top:3px;height:21px;border-radius:4px;text-align:center;overflow:hidden;
font:bold 12px/21px monospace;color:white}.M{background:#345da7}.A{background:#8054b1}.B{background:#587183}
i{font-style:normal}@container (max-width:34px){.wait i{display:none}}@container (max-width:16px){i{display:none}}
.C{background:#008272}.wait{background:repeating-linear-gradient(130deg,#a0540d 0 6px,#b96615 6px 12px)}
details{border-top:1px solid #e6eaed;margin-top:8px;padding:8px 0 0;font-size:13px;overflow-wrap:anywhere}
summary{cursor:pointer;color:#274f80}table{width:100%;text-align:left}td,th{padding:5px;vertical-align:top}
td:last-child{font-family:monospace;white-space:pre-wrap}td:first-of-type{width:160px}footer{font-size:13px}
@media(max-width:600px){section{padding:10px}.row{grid-template-columns:58px 1fr;font-size:12px}td:first-of-type{width:80px}}
</style>
<header><h1>部分回执 · SDK 实测时间线</h1>
<label>B / C 延迟下限 <select id="delay"></select></label><label>公开类 <select id="name"></select></label></header>
<main></main><footer>两组共用毫秒刻度。蓝色为模型请求，橙色斜纹为仅返回 WAIT 的请求。工具条表示启动至结算，极短事件按 3 像素显示。展开查看原始输出、输入及输出 token 数。</footer>
<script>
const data=DATA_PLACEHOLDER, delay=document.querySelector('#delay'), symbol=document.querySelector('#name');
function fill(select,keys){const old=select.value; select.replaceChildren(...keys.map(k=>new Option(k,k))); if(keys.includes(old))select.value=old}
function draw(){document.querySelector("main").innerHTML=data[delay.value][symbol.value]}
function choose(){fill(symbol,Object.keys(data[delay.value]));draw()}
delay.onchange=choose; symbol.onchange=draw;fill(delay,Object.keys(data));choose();
</script></html>"""


def main():
    pairs = {}
    for run in map(json.loads, (ROOT / "sessions.jsonl").read_text().splitlines()):
        line = f"{run['line_ms']} ms" if run["need_line"] else "无 C"
        setting = f"{run['check_ms']} ms / {line}"
        pair = pairs.setdefault((setting, run["symbol"]), {})
        pair[run["partial_reads"]] = run
    views = {}
    for (setting, symbol), pair in pairs.items():
        if len(pair) == 2:
            views.setdefault(setting, {})[symbol] = render(pair)
    data = json.dumps(views, ensure_ascii=False).replace("<", r"\u003c")
    (ROOT / "timeline.html").write_text(PAGE.replace("DATA_PLACEHOLDER", data))


if __name__ == "__main__":
    main()
