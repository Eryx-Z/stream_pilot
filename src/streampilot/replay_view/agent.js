"use strict";
const $ = id => document.getElementById(id);
const groups = JSON.parse($("records").textContent);
const pick = $("group");
const compact = matchMedia("(max-width:660px)");
let alignEdit = true;
const revisions = r => r.events.filter(e => ["user.amendment", "user.revision"].includes(e.kind));
const last = r => r.events.at(-1);
const ms = ns => (ns / 1e6).toFixed(1);
const seconds = ns => (ns / 1e9).toFixed(2);
const duration = ns => ns < 1e6 ? (ns / 1e3).toFixed(0) + " μs" : ms(ns) + " ms";
const blocked = new Set(["tool.discarded", "tool.failed", "tool.timeout", "inference.discarded", "inference.failed", "inference.timeout", "run.cancelled", "run.blocked"]);

function el(tag, parent, cls, text) {
  const node = document.createElement(tag);
  if (cls) node.className = cls;
  if (text !== undefined) node.textContent = text;
  if (parent) parent.append(node);
  return node;
}

function axis(section, left, right, aligned) {
  const row = el("div", section, "axis");
  el("span", row, "", aligned ? "改口 / s" : "起点 / s");
  const ticks = el("div", row, "ticks");
  el("span", row, "", "全程累计");
  const grid = el("div", section, "grid");
  const count = compact.matches ? 2 : 5;
  const width = right - left;
  const positions = Array.from({length:count + 1}, (_, i) => i / count);
  if (aligned) {
    const origin = -left / width;
    const closest = positions.reduce((a,b) => Math.abs(a-origin) < Math.abs(b-origin) ? a : b);
    positions[positions.indexOf(closest)] = origin;
  }
  for (const p of positions) {
    const t = left + p * width;
    const tick = el("span", ticks, "tick", Math.abs(t) < 0.5 ? "0" : seconds(t));
    tick.style.left = 100 * p + "%";
    el("span", grid, "line").style.left = tick.style.left;
  }
  return grid;
}

function eventTable(parent, events, offset) {
  const details = el("details", parent);
  const caption = el("summary", details, "", "查看 " + events.length + " 条事件");
  const log = el("div", details, "log");
  const table = el("table", log);
  const header = el("tr", el("thead", table));
  for (const title of ["序号", "相对时间 ms", "版本", "事件", "来源", "记录"]) el("th", header, "", title);
  const body = el("tbody", table);
  const rows = events.map(e => {
    const tr = el("tr", body);
    for (const value of [e.seq, ms(e.at_ns - offset), "v" + e.revision, e.kind, e.source, e.detail]) {
      el("td", tr, "", value);
    }
    return tr;
  });
  let start = 1;
  function reveal() {
    if (details.open) log.scrollTop = rows[start - 1].offsetTop - rows[0].offsetTop;
  }
  details.addEventListener("toggle", () => {
    caption.textContent = details.open ? "收起事件" : "查看 " + events.length + " 条事件";
    reveal();
  });
  return (first, end) => {
    start = first;
    rows.forEach((row, i) => row.classList.toggle("active", i + 1 === first || i + 1 === end));
    reveal();
  };
}

function drawRun(run, left, right, aligned) {
  const events = run.events, changes = revisions(run);
  const offset = aligned ? changes[0].at_ns : 0;
  const position = e => 100 * (e.at_ns - offset - left) / (right - left);
  const finish = last(run);
  const section = el("section", $("charts"));
  const summary = el("div", section, "summary");
  const outcome = el("div", summary, "outcome");
  el("h2", outcome, "", run.label);
  el("code", outcome, finish.kind === "run.completed" ? "done" : "", finish.detail);
  const time = el("div", summary, "time", aligned ? "改口后" : "全程");
  el("span", time, "value", ms(finish.at_ns - offset));
  time.append("ms");
  const info = el("div", section, "info");
  const lanes = lane => run.spans.filter(s => s.lane === lane);
  const reads = lanes("tool");
  const after = changes.length ? reads.filter(s => s.start > changes[0].seq) : reads;
  el("span", info, "", lanes("inference").length + " 次推理");
  el("span", info, "", (changes.length ? "改口后 " : "") + after.length + " 次读取");
  const states = {"evidence.reused":"已复用", "evidence.rejected":"未复用", "evidence.invalidated":"已失效"};
  for (const e of events) {
    if (states[e.kind]) el(e.kind === "evidence.reused" ? "b" : "span", info, "", e.source + " " + states[e.kind]);
    if (e.kind === "write.resolved") el(e.detail === "APPLIED" ? "b" : "span", info, "", "对账 " + e.detail);
  }
  const chart = el("div", section, "timeline");
  const grid = axis(chart, left, right, aligned);
  for (const e of changes) {
    const marker = el("span", grid, "line edit");
    marker.style.left = position(e) + "%";
    marker.title = e.kind + " · v" + e.revision;
  }
  const caption = el("div", section, "caption");
  const focus = el("div", caption, "inspector");
  focus.setAttribute("role", "status");
  const selectRows = eventTable(caption, events, offset);
  const controls = [];
  function row(name, spans, source) {
    if (!spans.length) return;
    const lane = el("div", chart, "lane");
    const label = el("div", lane, "label", name);
    if (source) el("code", label, "", source);
    const plot = el("div", lane, "plot");
    plot.addEventListener("click", event => {
      if (event.target !== plot) return;
      const distance = button => {
        const rect = button.getBoundingClientRect();
        return Math.max(0, rect.left - event.clientX, event.clientX - rect.right);
      };
      const closest = [...plot.children].reduce((a,b) => distance(a) <= distance(b) ? a : b);
      closest.click();
    });
    let sum = 0;
    for (const s of spans) {
      const a = events[s.start - 1], b = events[s.end - 1];
      const elapsed = b.at_ns - a.at_ns;
      sum += elapsed;
      const width = position(b) - position(a);
      const title = (a.source || name) + " · " + a.kind + " → " + b.kind + " · " + duration(elapsed);
      const text = s.lane === "inference" && width >= (compact.matches ? 18 : 7) ? a.source : "";
      const bar = el("button", plot, "bar " + s.lane, text);
      if (blocked.has(b.kind)) bar.classList.add("interrupted");
      bar.style.left = "min(" + position(a) + "%, 100% - 3px)";
      bar.style.width = width + "%";
      bar.title = title;
      bar.setAttribute("aria-label", title);
      bar.addEventListener("click", () => {
        for (const item of controls) item.bar.removeAttribute("aria-current");
        bar.setAttribute("aria-current", "true");
        focus.textContent = "#" + s.start + "–" + s.end + "  " + title;
        selectRows(s.start, s.end);
      });
      controls.push({bar, s});
    }
    el("div", lane, "stat", duration(sum));
  }
  row("推理", lanes("inference"));
  for (const span of reads) row("读取", [span], events[span.start - 1].source);
  row("对账", lanes("write"));
  row("空闲", lanes("idle"));
  const initial = controls.find(c => c.s.lane === "write") ||
    controls.find(c => c.s.lane === "tool" && changes.length && c.s.start > changes[0].seq) ||
    controls[0];
  if (initial) initial.bar.click();
  else focus.textContent = finish.detail;
}

function draw() {
  const i = pick.selectedIndex, runs = groups[i].runs;
  const hasEdit = runs.every(run => revisions(run).length);
  const aligned = hasEdit && alignEdit;
  $("index").textContent = (i + 1) + " / " + groups.length;
  $("prev").disabled = !i;
  $("next").disabled = i + 1 === groups.length;
  $("edit").disabled = !hasEdit;
  $("edit").setAttribute("aria-pressed", String(aligned));
  $("start").setAttribute("aria-pressed", String(!aligned));
  const origin = run => aligned ? revisions(run)[0].at_ns : 0;
  const left = Math.min(...runs.map(run => -origin(run)));
  const right = Math.max(1, ...runs.map(run => last(run).at_ns - origin(run)));
  $("charts").replaceChildren();
  for (const run of runs) drawRun(run, left, right, aligned);
}

groups.forEach((group,i) => pick.add(new Option(group.name, i)));
pick.addEventListener("change", draw);
$("prev").onclick = () => { pick.selectedIndex--; draw(); };
$("next").onclick = () => { pick.selectedIndex++; draw(); };
$("start").onclick = () => { alignEdit = false; draw(); };
$("edit").onclick = () => { alignEdit = true; draw(); };
compact.addEventListener("change", draw);
draw();
