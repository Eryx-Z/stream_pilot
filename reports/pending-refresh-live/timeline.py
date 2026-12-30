"""Generate an offline, paired SDK replay from the two protocol runs."""

import json
import runpy
from pathlib import Path

ROOT = Path(__file__).resolve().parent
OLD = ROOT.parent / "adaptive-live"
# Use exactly the same stream, coalescing and interrupted-tool intervals as before.
replay = runpy.run_path(str(OLD / "timeline.py"))
MODES = replay["MODES"]
MATCH = (
    "model",
    "goal",
    "branch",
    "check_ms",
    "line_ms",
    "extra_ms",
    "partial_reads",
    "coalesce_ms",
    "adaptive_coalesce",
)


def sessions(directory):
    index = {}
    for line in (directory / "sessions.jsonl").read_text().splitlines():
        run = json.loads(line)
        key = run["scenario"], run["symbol"], run["mode"]
        if key in index:
            raise ValueError(f"Duplicate {key} in {directory}")
        index[key] = run
    return index


def chain_decision(run, pending):
    """First model turn with C's ticket available and the original B pending."""
    if run["branch"] != "C":
        return None
    events = run["trace"]["events"]
    when = {(e["kind"], e["source"]): e["at_ns"] for e in events}
    # A discarded check can have no receipt. Identify it from the proposal.
    turns = [e["source"] for e in events if e["kind"] == "inference.started"]
    frames = {
        m: list(replay["frames"](req["output"]))
        for m, req in zip(turns, run["requests"])
    }
    checks = set()
    for m, items in frames.items():
        proposals = (
            f for f in items if isinstance(f, dict) and f.get("type") == "TOOL_CALL"
        )
        for i, call in enumerate(proposals, 1):
            key = f"{m}.t{i}"
            if call.get("name") == "package_check" and ("tool.started", key) in when:
                checks.add(key)
    tickets = {
        r["value"]["ticket"]: when["tool.completed", r["id"]]
        for r in run["receipts"]
        if r["name"] == "class_line" and not r["error"] and "ticket" in r["value"]
    }
    for m, ids in pending.items():
        ready = {k for k, t in tickets.items() if t < when["inference.started", m]}
        if not ready or not checks.intersection(ids):
            continue
        items = frames.get(m, [])
        if items == [{"type": "WAIT"}]:
            action = "仅回复 WAIT"
        elif not items or None in items or ("inference.failed", m) in when:
            action = "推理失败"
        elif any(
            item
            == {"type": "TOOL_CALL", "name": "class_end", "arguments": {"ticket": k}}
            for item in items
            for k in ready
        ):
            action = "提议 D，ticket 匹配"
        else:
            action = "未正确提议 D"
        return f"{m} · C 已返回，B 在途 · {action}"
    return None


def panel(run, anchor, pair):
    pending = {
        e["source"]: e["detail"].split(",")
        for e in run["trace"]["events"]
        if e["kind"] == "reads.pending"
    }
    bars = list(replay["intervals"](run))
    done = {}
    for lane, _, kind, start, end, _ in bars:
        if kind == "tool":
            done.setdefault(lane, (start, end))
    overlap = None
    if all(k in done for k in pair):
        start = max(done[k][0] for k in pair)
        end = min(done[k][1] for k in pair)
        overlap = [start, max(start, end)]
    tokens = {}
    for key in ("input", "output", "total"):
        values = [r["counts"].get(key + "_tokens") for r in run["requests"]]
        tokens[key] = sum(values) if values and None not in values else None
    return {
        "reason": run["reason"],
        "text": run["text"],
        "wall": run["wall_ms"],
        "tokens": tokens,
        "requests": len(run["requests"]),
        "pending": pending,
        "decision": chain_decision(run, pending),
        "ready": done[anchor][1] if anchor in done else None,
        "overlap": overlap,
        "bars": bars,
    }


def comparisons(old, new):
    if not old or old.keys() != new.keys():
        raise ValueError(f"Unmatched sessions: {old.keys() ^ new.keys()}")
    cases = {}
    modes = list(MODES)
    for key in sorted(old, key=lambda k: (k[0], k[1], modes.index(k[2]))):
        base = old[key]
        run = new[key]
        for field in MATCH:
            if base[field] != run[field]:
                raise ValueError(f"Mismatched {field} for {key}")
        scenario, symbol, mode = key
        branch = base["branch"]
        anchor, pair = {
            "C": ("C", "BD"),
            "B": ("B", "CD"),
            "A": ("A", "BC"),
            "none": ("A", "AB"),
        }[branch]
        delay = f"B {base['check_ms']}"
        if branch != "none":
            delay += f" / C {base['line_ms']}"
        if branch in ("B", "C"):
            delay += f" / D {base['extra_ms']}"
        cases["/".join(key)] = {
            "scenario": scenario,
            "symbol": symbol,
            "mode": MODES[mode]
            + (f" {base['coalesce_ms']:g} ms" if base["coalesce_ms"] else ""),
            "goal": base["goal"],
            "setup": f"{replay['BRANCH'][branch]} · {delay} ms",
            "anchor": anchor,
            "pair": "/".join(pair),
            "runs": [panel(r, anchor, pair) for r in (base, run)],
        }
    return cases


PAGE = """<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>新旧协议对照 · 纯 SDK 实测</title>
<style>
*{box-sizing:border-box}
body{max-width:1280px;margin:24px auto;padding:0 16px;background:#f3f6f9;color:#16304a;
font:14px/1.5 system-ui,sans-serif;font-variant-numeric:tabular-nums}
header,nav,.legend,.head,.axis{display:flex;align-items:center;gap:8px 18px;flex-wrap:wrap}
header,.head,.axis{justify-content:space-between}
h1{font-size:22px;margin:0}p{margin:8px 0}
nav{margin:14px 0}label,summary,select,button{cursor:pointer}
select,button{font:inherit;color:inherit;background:white;border:1px solid #becdda;border-radius:6px;padding:5px 8px}
button:hover,select:hover{border-color:#285597}button:disabled{opacity:.5;cursor:default}
small,footer,dt,.legend,.track,.axis{color:#496278;font-size:12px}
#setup{font-weight:600}#delta{font-weight:600;margin:12px 0}
.legend i{display:inline-block;width:14px;height:10px;border-radius:2px;margin-right:5px}
section{background:white;border:1px solid #d5e0e9;border-radius:10px;margin:10px 0;padding:14px 18px}
section+section{border-left:4px solid #087567;padding-left:15px}
.panel{display:grid;grid-template-columns:352px 1fr;align-items:center;gap:28px}
.head{gap:4px}strong{font-size:16px}.head b{font-size:19px}
.decision{color:#235884;font-weight:600;margin:6px 0}.decision:empty{display:none}
dl{display:grid;grid-template-columns:repeat(4,1fr);margin:8px 0 0;gap:6px}
dd{margin:0;font-size:15px}dd.hot{font-weight:700;color:#087567}
.chart{margin-right:16px;min-width:0}.axis{margin-left:40px}.axis small{width:0;display:grid;justify-content:center}
.track{display:grid;grid-template-columns:40px 1fr;line-height:24px}
.lane{position:relative;background:linear-gradient(to right,#d3dde6 1px,transparent 1px) 0 0/25% 100%;
border-right:1px solid #d3dde6}
.lane:after{content:"";position:absolute;left:var(--ready);height:100%;border-left:1px dashed #355675;pointer-events:none}
.lane span{position:absolute;height:17px;top:3px;min-width:2px;border-radius:3px;
text-align:center;line-height:17px;font-size:11px;color:white;overflow:hidden;container-type:inline-size}
.model{background:#285597}.tool{background:#087567}.window{background:#8155b2}
.wait{background:repeating-linear-gradient(130deg,#96400d 0 5px,#b85c17 5px 10px)}
.cut{background:#a11d3b}.overlap{background:#caf0e4}.lane .overlap{height:100%;top:0;border-radius:0}
.expired{border-right:2px solid #c32146}@container(max-width:34px){.wait b,.window b{display:none}}
@container(max-width:19px){.lane b{display:none}}
details{border-top:1px solid #e8edf2;margin-top:10px;padding-top:7px;font-size:12px;overflow-wrap:anywhere}
.ok{color:#265980}.error{color:#ad1f3e;font-weight:bold}
table{width:100%;text-align:left}td,th{padding:4px;vertical-align:top}
td:last-child{white-space:pre-wrap;font-family:monospace}th:nth-child(2){width:136px}
footer{margin-top:12px}
@media(max-width:850px){.panel{grid-template-columns:1fr;gap:8px}body{padding:0 9px;margin:12px auto}
section{padding:9px}section+section{padding-left:6px}th:nth-child(2){width:60px}
dd{font-size:13px}.head b{font-size:15px}nav{gap:7px 10px}}
@media(max-width:600px){thead{display:none}table,tbody{display:block}
tr{display:grid;grid-template-columns:52px 1fr 78px;border-top:1px solid #e8edf2}
td:nth-child(3):after{content:" ms"}td:last-child{grid-column:1/-1}}
</style></head>
<body>
<header><h1>新旧协议对照 · 纯 SDK 实测</h1><span id="setup"></span></header>
<nav><label>场景 <select id="scenario"></select></label>
<label>输入 <select id="symbol"></select></label>
<label>模式 <select id="mode"></select></label>
<label><input id="align" type="checkbox" checked> <span id="alignment"></span></label>
<button id="next">下一组 C 就绪且 B 在途</button><button id="failure">下一组失败</button></nav>
<p id="goal"></p>
<p id="delta" aria-live="polite"></p>
<p class="legend"><span><i class="model"></i>模型流</span><span><i class="wait"></i>仅回复 WAIT</span>
<span><i class="tool"></i>工具执行</span><span><i class="overlap"></i>两工具重叠</span>
<span><i class="window expired"></i>收集窗口，红边表示到期</span>
<span><i class="cut"></i>失败或中断</span><span id="origin"></span></p>
<main></main>
<footer>新协议保持追加式上下文，在每轮部分推理前刷新 pending，并收紧 WAIT 条件。
时间单位为 ms。场景标注工具延迟下限。A 定位文件，B 校验包，C 查定义行号，D 根据 C 查结束行号或根据 B 统计文件数。
重叠只计算两项均完成的执行区间。模型决策以发起推理时的在途状态为准。C → D 记录 C 返回到 D 启动的间隔。极短事件按 2 像素显示。
展开事件可查看从会话开始计算的时段、在途调用编号、模型原始输出和回执。</footer>
<template>
<section>
  <div class="panel">
    <div><div class="head"><strong></strong><small></small><b></b></div><p class="decision"></p><dl></dl><small class="baseline"></small></div>
    <div class="chart"><div class="axis"></div></div>
  </div>
  <details><summary></summary>
    <table><thead><tr><th>事件</th><th>时段</th><th>耗时</th><th>模型输出或回执</th></tr></thead><tbody></tbody></table>
  </details>
</section>
</template>
<script>
const cases=DATA;
const ids=Object.keys(cases), $=selector=>document.querySelector(selector);
const scenario=$('#scenario'), symbol=$('#symbol'), mode=$('#mode'), align=$('#align');
const ok=r=>r.reason==='VERIFIED', failed=c=>!c.runs.every(ok);
const fmt=n=>n==null?'—':n.toLocaleString('en-US');
const diff=(a,b)=>a==null||b==null?'—':(b>a?'+':'')+fmt(b-a);
function speed(a,b){
  const saved=a.wall-b.wall;
  return Math.abs(saved)<1?'耗时差不足 1 ms':(saved>0?'快 ':'慢 ')+fmt(Math.round(Math.abs(saved)))+' ms';
}
function append(parent,tag,text,kind=''){
  const e=document.createElement(tag);e.className=kind;e.textContent=text;parent.append(e);return e;
}
function panel(c,r,i){
  const s=$('template').content.firstElementChild.cloneNode(true), q=selector=>s.querySelector(selector);
  q('strong').textContent=i?'新协议':'旧协议';
  q('small').textContent=ok(r)?'通过':'失败';q('small').className=ok(r)?'ok':'error';
  q('b').textContent=(r.wall/1000).toFixed(3)+' 秒';
  q('.decision').textContent=r.decision || (c.anchor==='C'?'未在 C 返回、B 在途时发起推理':'');
  const batch=cases[c.scenario+'/'+c.symbol+'/batch']?.runs[i];
  if(batch&&batch!==r&&ok(batch)&&ok(r)){
    q('.baseline').textContent='较同协议整批等待'+speed(batch,r)+' · token '+diff(batch.tokens.total,r.tokens.total);
  }
  const overlap=r.overlap && r.overlap[1]-r.overlap[0];
  const metrics={'请求':r.requests,'部分推理':Object.keys(r.pending).length,
    'WAIT':r.bars.filter(b=>b[2]==='wait').length,[c.pair+' 重叠']:overlap?.toFixed(1)??'—',
    '总 token':fmt(r.tokens.total),'输入 token':fmt(r.tokens.input),'输出 token':fmt(r.tokens.output),
  };
  if(c.anchor==='C'){
    const d=r.bars.find(b=>b[0]==='D');
    metrics['C → D']=d&&r.ready!=null?(d[3]-r.ready).toFixed(1):'—';
  }else{
    metrics['收集合计']=r.bars.reduce((sum,[lane,,,a,b])=>sum+(lane==='收集'?b-a:0),0).toFixed(2);
  }
  for(const [k,v] of Object.entries(metrics)){
    const metric=append(q('dl'),'div','');append(metric,'dt',k);append(metric,'dd',v,overlap&&k.includes('重叠')?'hot':'');
  }
  const lanes={};
  for(const name of ['模型','收集',...'ABCD?']){
    if(!['模型','收集'].includes(name)&&!c.runs.some(run=>run.bars.some(b=>b[0]===name)))continue;
    const track=append(q('.chart'),'div',name,'track');
    lanes[name]=append(track,'div','','lane');
    if(overlap)bar(lanes[name],...r.overlap,'overlap','',c.pair+' 重叠 '+overlap.toFixed(2)+' ms');
  }
  q('summary').className=ok(r)?'ok':'error';
  q('summary').textContent=r.reason+' · '+(r.text||'无答案')+'　查看事件';
  for(const [lane,key,kind,start,end,detail] of r.bars){
    const label=kind==='wait'?'WAIT':kind==='cut'?key+' ×':key;
    const period=start.toFixed(2)+'–'+end.toFixed(2), duration=(end-start).toFixed(2);
    if(lane)bar(lanes[lane],start,end,kind,label,label+' · '+period+' ms · '+duration+' ms');
    const row=append(q('tbody'),'tr','');append(row,'th',label);append(row,'td',period);append(row,'td',duration);
    const pending=r.pending[key];
    append(row,'td',(pending?'在途 · '+pending.join(', ')+'\\n':'')+detail);
  }
  return s;
}
function bar(lane,start,end,kind,label,title){
  const b=append(lane,'span','',kind);
  b.dataset.start=start;b.dataset.end=end;b.title=title;append(b,'b',label);
}
function position(){
  const c=cases[selected()], sections=[...document.querySelectorAll('main section')];
  align.disabled=c.runs.some(r=>r.ready==null);
  const aligned=align.checked&&!align.disabled, offset=r=>aligned?r.ready:0;
  $('#alignment').textContent='按 '+c.anchor+' 返回对齐';
  $('#origin').textContent='虚线为 '+c.anchor+' 返回时刻 · '+(aligned?'相对时间':'从会话开始')+'（ms）';
  const before=Math.max(...c.runs.map(offset)), right=Math.max(...c.runs.map(r=>r.wall-offset(r)));
  const n=before?Math.max(1,Math.min(3,Math.round(4*before/(before+right)))):0;
  const step=Math.max(100,100*Math.ceil(Math.max(before/(n||1),right/(4-n))/100));
  const pct=ms=>(ms*25/step)+'%';
  sections.forEach((s,i)=>{
    const r=c.runs[i], origin=offset(r)-n*step;
    const axis=s.querySelector('.axis');axis.replaceChildren();
    for(let j=0;j<=4;j++)append(axis,'small',(j-n)*step);
    s.style.setProperty('--ready',r.ready==null?'-100vw':pct(r.ready-origin));
    for(const b of s.querySelectorAll('.lane span')){
      b.style.left=pct(b.dataset.start-origin);
      b.style.width=pct(b.dataset.end-b.dataset.start);
    }
  });
}
function selected(){return [scenario.value,symbol.value,mode.value].join('/')}
function draw(){
  const id=selected(), c=cases[id], [a,b]=c.runs;
  $('#setup').textContent=c.setup;$('#goal').textContent=c.goal;
  const delta=$('#delta');delta.className=failed(c)?'error':'';
  delta.textContent=failed(c)?'存在未通过的会话，耗时和 token 仅展示各次实测值。':
    '新协议较旧协议'+speed(a,b)+'　请求 '+diff(a.requests,b.requests)+
    '　总 token '+diff(a.tokens.total,b.tokens.total)+'　输入 '+diff(a.tokens.input,b.tokens.input)+
    '　输出 '+diff(a.tokens.output,b.tokens.output);
  $('main').replaceChildren(...c.runs.map((r,i)=>panel(c,r,i)));
  position();
  if(location.hash!=='#'+id)history.replaceState(null,'','#'+id);
}
function choose(name,method){
  const options=Object.values(cases).filter(c=>c.scenario===scenario.value);
  const names=[...new Set(options.map(c=>c.symbol))];
  symbol.replaceChildren(...names.map(k=>new Option(k,k)));
  if(names.includes(name))symbol.value=name;
  const modes=ids.filter(id=>id.startsWith(scenario.value+'/'+symbol.value+'/'));
  mode.replaceChildren(...modes.map(id=>new Option(cases[id].mode+(failed(cases[id])?' · 失败':''),id.split('/')[2])));
  if(modes.some(id=>id.endsWith('/'+method)))mode.value=method;
  draw();
}
function openCase(id){
  const [s,name,method]=(ids.includes(id)?id:ids[0]).split('/');
  scenario.value=s;choose(name,method);
}
function jump(button,matches){
  const choices=ids.filter(id=>matches(cases[id]));
  button.disabled=!choices.length;
  button.onclick=()=>openCase(choices.find(id=>ids.indexOf(id)>ids.indexOf(selected()))||choices[0]);
}
for(const s of new Set(Object.values(cases).map(c=>c.scenario)))scenario.add(new Option(s,s));
scenario.onchange=symbol.onchange=()=>choose(symbol.value,mode.value);
mode.onchange=draw;align.onchange=position;
jump($('#failure'),failed);jump($('#next'),c=>c.runs.some(r=>r.decision));
window.onhashchange=()=>openCase(location.hash.slice(1)||'chain-early/Agent/adaptive');
window.onhashchange();
</script></body></html>"""


def main():
    cases = comparisons(sessions(OLD), sessions(ROOT))
    data = json.dumps(cases, ensure_ascii=False, separators=(",", ":")).replace(
        "<", "\\u003c"
    )
    (ROOT / "timeline.html").write_text(PAGE.replace("DATA", data))


if __name__ == "__main__":
    main()
