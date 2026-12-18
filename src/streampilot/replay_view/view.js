"use strict";
const $ = id => document.getElementById(id);
const cases = JSON.parse($("records").textContent);
const now = () => run.events[position - 1];
const last = (events, kind) => events.findLast(e => e.type === kind);
const control = e => e.type === "control.accepted";
const conflict = e => e.type === "conflict.opened";
const published = e => e.type === "publication";
const percent = value => (100 * (value - 1) / Math.max(1, run.events.length - 1)) + "%";
const metrics = { revenue: "营收", gross_margin: "毛利率", revenue_yoy: "营收同比" };
const names = {
  "control.accepted": "已登记指令，冻结旧动作", "plan.requested": "请求新计划",
  "model.started": "开始规划", "model.completed": "规划完成", "planner.received": "收到提案",
  "graph.compiled": "完成依赖分析", "plan.installed": "新计划生效",
  "sources.active": "更新有效来源", "action.ready": "签发许可",
  "dispatch.prepared": "准备分发", "dispatch.denied": "拒绝分发",
  "tool.sent": "发出读取", "tool.verified": "工具校验通过",
  "callback.delivered": "回调到达", "result.received": "收到结果",
  "result.quarantined": "隔离", "result.adopted": "接纳", "artifact.reused": "复用",
  "node.started": "开始计算", "node.adopted": "采用计算结果",
  "graph.draft_verified": "完成草稿校验", "publication.staged": "暂存草稿",
  "graph.workbook_verified": "完成工作簿校验", "publication": "切换发布版本",
  "publication.denied": "阻止发布", "write.sent": "已发送写入",
  "reconcile.started": "查询写入回执", "reconcile.completed": "完成对账",
  "effect.applied": "观察器核对服务端提交", "conflict.opened": "发现冲突，等待用户",
  "observation.end": "观察结束", "run.failed": "运行失败", "plan.rejected": "拒绝计划",
  "planner.clarify": "需要澄清", "model.failed": "规划请求失败", "attempt.timed_out": "尝试超时",
};
const reasons = {
  MATCH: "输入与来源版本匹配", STATE_CHANGED: "状态变化，旧许可已冻结",
  RECONCILE_REQUIRED: "尚未确认首次写入，不能重复发送", STALE_EPOCH: "旧许可已失效",
  STALE_PLAN: "提案依据的版本已过期", USER_EDIT: "用户已手动修改，暂停写入",
  ZERO_DENOMINATOR: "分母为零", MODEL_TIMEOUT: "规划请求超时", READ_TIMEOUT: "读取超时",
};
const terminal = {
  SUCCEEDED: "已完成", FAILED: "运行失败", WAITING_USER: "等待用户",
  STOPPED: "已停止", PAUSED: "已暂停",
};
let run, position, timer, keySteps, lanes, versions;

function element(tag, text, className) {
  const item = document.createElement(tag);
  if (text != null) item.textContent = text;
  if (className) item.className = className;
  return item;
}

function jump(e, title) {
  const button = element("button", title);
  button.dataset.seq = e.seq;
  button.onclick = () => {
    if ($("drawer").open) $("drawer").close();
    seek(e.seq);
    if (document.activeElement === document.body) $("seek").focus();
  };
  return button;
}

function table(parent, caption, headers, data, styles = []) {
  const grid = element("table");
  grid.createCaption().className = "sr";
  grid.caption.textContent = caption;
  const tr = grid.createTHead().insertRow();
  headers.forEach((label, index) => {
    const th = element("th", label, styles[index]);
    th.scope = "col";
    tr.append(th);
  });
  const body = grid.createTBody();
  for (const row of data) {
    const tr = body.insertRow();
    row.forEach((value, j) => {
      const cell = element(j ? "td" : "th", value ?? "—", styles[j]);
      if (!j) cell.scope = "row";
      tr.append(cell);
    });
  }
  parent.replaceChildren(grid);
}

function pairs(rows) {
  const list = element("dl", null, "diff");
  for (const [name, value] of rows) {
    if (value != null) list.append(element("dt", name), element("dd", value));
  }
  return list;
}

function dialog(title, ...children) {
  pause();
  $("title").textContent = title;
  $("detail").replaceChildren(...children);
  $("drawer").showModal();
  $("drawer").scrollTop = 0;
}

function label(e) {
  return [e.resource || e.node_id || e.operation_id, names[e.type] || e.type,
          e.reason || e.error_code, e.book?.head_id.slice(0, 8)].filter(Boolean).join("　");
}

function eventLog(events) {
  const list = element("ol");
  for (const e of events) {
    const button = jump(e);
    const n = element("code", "#" + e.seq);
    button.append(n, element("span", label(e)));
    if (e === now()) button.setAttribute("aria-current", "step");
    const li = element("li");
    li.append(button);
    list.append(li);
  }
  return list;
}

function eventDetails() {
  const e = now();
  const before = run.events[position - 2];
  dialog(`观察 #${position} · ${names[e.type] || e.type}`, pairs([
    ["运行 ID", run.run_id], ["观察记录", e.type], ["运行事件", e.event_seq && "E" + e.event_seq],
    ["上一步", before && label(before)], ["本步", label(e)], ["计划版本", e.plan_version],
    ["许可版本", e.permit_plan_version], ["许可轮次", e.epoch],
    ["节点", e.node_id], ["代次", e.generation], ["尝试 ID", e.attempt_id],
    ["来源版本", e.version], ["回执状态", e.receipt_state], ["服务端提交 ID", e.server_commit_id],
    ["上版指针", e.book?.previous_head], ["发布指针", e.book?.head_id],
  ]));
}

function openBook(e) {
  const b = e.book;
  const area = element("div", null, "scroll");
  area.tabIndex = 0;
  area.setAttribute("role", "region");
  area.setAttribute("aria-label", "工作簿字段与来源版本");
  const rows = Object.entries(b.sources).map(([path, deps]) => {
    const parts = path.split("/");
    const metric = parts.pop();
    const name = metric === "mean_revenue" ? "营收均值" : metrics[metric] || metric;
    const reason = b.reasons[path];
    return [parts.join("/"), reason ? name + " · " + (reasons[reason] || reason) : name,
            Object.entries(deps).map(([key, v]) => `${key} v${v}`).join(" + ")];
  });
  table(area, "发布清单中的计算依赖", ["明细", "指标", "来源与版本"], rows);
  dialog("计算来源与版本", pairs([
    ["发布位置", `观察 #${e.seq} · 运行事件 E${e.event_seq} · 计划 v${e.plan_version}`],
    ["发布指针", b.head_id], ["上版指针", b.previous_head || "首次发布"], ["SHA-256", b.sha256],
  ]), area);
}

function goal(scope) {
  return Object.entries(scope).map(([id, spec]) =>
    `${id} ${spec.years.join(" / ")} · ${spec.metrics.map(m => metrics[m] || m).join("、")}`
  ).join("　｜　");
}

function fact(title, text, tone = "", code = "") {
  const part = element("div", null, "fact");
  const name = element("h3", title, tone);
  if (code) name.append(element("code", code));
  part.append(name, element("p", text));
  $("facts").append(part);
}

function waitForUser(row, rows) {
  const target = row.resource === "goal";
  $("decision").textContent = `等待用户 · #${row.seq}`;
  const difference = pairs([
    [target ? "原目标" : "原值", target ? goal(row.before) || "尚未生效" : row.before],
    [target ? "待澄清" : "用户现值", target ? row.current.join(" ") : row.current],
    [target ? "问题" : "拟写值", row.proposed ?? "未记录"],
  ]);
  const blocked = last(rows, "dispatch.denied");
  const nav = element("div", null, "facts-nav");
  if (blocked) nav.append(jump(blocked, `#${blocked.seq} 拒绝重发`));
  if (rows.some(e => e.type === "effect.applied")) {
    nav.append(element("span", "服务端已核对提交", "good"));
  }
  fact(`${target ? "目标" : row.resource} · ${row.reason}`,
    reasons[row.reason] || "运行已暂停，需用户确认。", "bad");
  $("facts").append(difference, nav);
}

function decisions(rows, reads, revision, plan, blocked) {
  const current = now();
  $("facts").replaceChildren();
  $("decision").textContent = "当前事件";
  $("phase").textContent = current.epoch ? "epoch " + current.epoch : "观察 #" + position;
  if (blocked) return waitForUser(blocked, rows);
  if (["dispatch.denied", "publication.denied", "plan.rejected", "run.failed"].includes(current.type)) {
    return fact(label(current), reasons[current.reason] || current.reason, "bad");
  }
  if (run.issue && current.type === "observation.end") {
    const {code, event_seq} = run.issue;
    fact("首个偏差 · " + code, event_seq ? "运行事件 E" + event_seq : "无运行事件号", "bad");
  }
  const late = reads.filter(r => r.sent.seq < revision.seq && r.callback?.seq > revision.seq)
    .sort((a, b) => a.callback.seq - b.callback.seq);
  if (late.length) {
    $("decision").textContent = "改口后的回调";
    for (const read of late) {
      const { sent, callback, decision, status, tone, removed } = read;
      const seq = decision?.seq ?? callback.seq;
      const quarantine = last(read.history, "result.quarantined");
      let detail = `v${sent.plan_version} 发出，#${callback.seq} 返回。`;
      if (decision?.type === "result.adopted") {
        if (quarantine) detail += `#${quarantine.seq} 暂时隔离。`;
        detail += `输入与来源版本仍符合 v${decision.plan_version}。`;
      }
      else if (removed) detail += `v${plan.plan_version} 已移除此来源。`;
      else if (decision) detail += reasons[decision.reason] || "未进入活动依赖。";
      else detail += "等待许可检查。";
      fact(`#${seq}　${sent.resource} · ${status}`, detail, tone, decision?.reason);
    }
    return;
  }
  if (control(current)) {
    return fact(`U${revision.accepted_rev} 已登记`, "已冻结旧动作，等待新计划生效。", "live");
  }
  const pending = reads.filter(r => !r.decision);
  const text = pending.length ? "尚在等待 " + pending.map(r => r.sent.resource).join("、")
    : current.book ? "已核对发布记录与工作簿摘要。" : `已有 ${reads.length} 次读取发出。`;
  fact(label(current), reasons[current.reason] || text, "live");
  const prior = rows.at(-2);
  if (prior) fact(`上一步 · #${prior.seq}`, label(prior));
}

function evidenceOnly(book) {
  const detail = new Set(book.detail.map(r => r.source_id));
  const result = new Map();
  for (const [path, deps] of Object.entries(book.sources)) {
    for (const [id, version] of Object.entries(deps)) {
      if (!detail.has(id)) result.set(id, {version, path});
    }
  }
  return result;
}

function sheet(e) {
  const known = Boolean(e);
  $("published").hidden = $("download").hidden = !known;
  $("pending").hidden = known;
  $("head").textContent = "";
  $("evidence").replaceChildren();
  $("table").replaceChildren();
  $("summary").replaceChildren();
  $("download").removeAttribute("aria-label");
  $("download").removeAttribute("href");
  $("download").removeAttribute("download");
  $("sources").onclick = null;
  if (!known) {
    $("sheet-title").textContent = "工作簿";
    $("pending").textContent = "尚未发布。当前没有可查看或下载的工作簿。";
    return;
  }
  const b = e.book;
  const old = e !== versions.at(-1);
  const head = b.head_id.slice(0, 8);
  const revision = run.events.slice(0, position).findLast(control);
  $("sheet-title").textContent = old ? "历史工作簿 · 只读" :
    revision?.accepted_rev > b.through_rev ? "已发布工作簿 · 只读" : "已发布工作簿";
  $("head").textContent = `v${e.plan_version} · ${head}`;
  $("download").href = "data:application/vnd.openxmlformats-officedocument.spreadsheetml.sheet;base64," + b.file;
  $("download").download = `report-${head}.xlsx`;
  $("download").setAttribute("aria-label", `下载 XLSX · 计划 v${e.plan_version} 已发布工作簿 ${head}`);
  const ratio = n => n == null ? null : (100 * n).toFixed(2) + "%";
  const rows = b.detail.map(r => [
    `${r.company} / ${r.fy}`, r.revenue, ratio(r.gross_margin), ratio(r.revenue_yoy), r.source_id, r.note
  ]);
  table($("table"), "工作簿 detail 明细", ["公司 / 财年", `营收 (${b.summary.unit})`, "毛利率", "营收同比", "来源", "用户备注"],
        rows, ["", "amount", "amount", "amount", "", "note"]);
  const s = b.summary;
  $("summary").replaceChildren(`FY${s.fy} · ${s.company_count} 家公司营收均值`, element("b", `${s.mean_revenue} ${s.unit}`));
  for (const [id, info] of evidenceOnly(b)) {
    const use = info.path.endsWith("/revenue_yoy") ? "同比" : "汇总";
    $("evidence").append(element("b", id), ` 仅作${use}计算依据，不单列明细。 `);
  }
  $("sources").onclick = () => openBook(e);
}

function publications(rows) {
  versions = rows.filter(published);
  const selector = $("versions");
  selector.hidden = versions.length < 2;
  selector.replaceChildren(...versions.map((e, i) => new Option(
    `#${e.seq} · ${i === versions.length - 1 ? "当前" : "历史"}`, i
  )));
  selector.selectedIndex = versions.length - 1;
  sheet(versions.at(-1));
}

function inspectRead(read) {
  const { sent, history, status } = read;
  dialog(`${sent.resource} · ${status}`, pairs([
    ["来源版本", sent.version], ["发出时计划", "v" + sent.plan_version],
    ["节点", sent.node_id], ["代次", sent.generation], ["尝试 ID", sent.attempt_id],
  ]), eventLog(history));
}

function classify(sent, rows, plan, evidence) {
  const history = rows.filter(e => e.attempt_id === sent.attempt_id && e.seq >= sent.seq);
  const callback = last(history, "callback.delivered");
  const decision = history.findLast(e => ["result.quarantined", "result.adopted", "attempt.timed_out"].includes(e.type));
  const accepted = decision?.type === "result.adopted";
  const removed = plan && Object.keys(plan.scope).length > 0 &&
    plan.plan_version > sent.plan_version && plan.reads[sent.resource] !== sent.version;
  const reuse = rows.filter(e => e.type === "artifact.reused" && e.producer === sent.attempt_id);
  const events = history.concat(reuse).sort((a, b) => a.seq - b.seq);
  if (accepted && removed && plan.seq > events.at(-1).seq) events.push(plan);
  let status = callback ? "已返回" : "在途", tone = "live", mark = "○";
  if (accepted) {
    tone = "good"; mark = "✓";
    status = sent.plan_version !== decision.plan_version ? "重验接纳" : "已接纳";
    if (reuse.length) { status = "已复用"; mark = "◇"; }
    if (evidence.get(sent.resource)?.version === sent.version) { status = "仅供计算"; mark = "◇"; }
    else if (removed) { status = "已移除"; mark = "−"; tone = "past"; }
  } else if (decision) {
    status = decision.type === "attempt.timed_out" ? "超时" : "已隔离";
    tone = "bad"; mark = "×";
  }
  return { sent, history: events, decision, callback, removed, reuse, status, tone, mark };
}

function at(plot, seq, style, text) {
  const item = element("span", text, style);
  item.style.left = percent(seq);
  plot.append(item);
  return item;
}

function segment(plot, from, to, cls) {
  const bar = at(plot, from, "span " + cls);
  bar.style.width = percent(to - from + 1);
}

function drawLane(lane, read, revisions, active) {
  const { sent, decision, history, reuse, status, tone, mark } = read;
  const plot = element("span", null, "plot");
  plot.setAttribute("aria-hidden", "true");
  revisions.forEach(e => at(plot, e.seq, e === active ? "guide revision" : "guide"));
  const end = decision?.seq ?? position;
  segment(plot, sent.seq, end, tone);
  at(plot, sent.seq, "dot " + tone);
  at(plot, end, "dot end " + tone);
  if (reuse.length) {
    segment(plot, end, reuse.at(-1).seq, "recheck " + tone);
    for (const e of reuse) at(plot, e.seq, "dot end reuse " + tone);
  }
  if (decision?.type === "result.adopted") {
    const latest = versions.at(-1);
    const linked = latest && decision.seq < latest.seq &&
      Object.values(latest.book.sources).some(s => s[sent.resource] === sent.version);
    if (linked) {
      const from = reuse.filter(e => e.seq < latest.seq).at(-1) ?? decision;
      segment(plot, from.seq, latest.seq, "source");
      at(plot, latest.seq, "pin");
    }
    for (const e of history) {
      if (e.type === "result.quarantined") at(plot, e.seq, "hold");
    }
  }
  if (position !== run.events.length) at(plot, position, "cursor");
  const code = element("span", sent.resource, "name");
  code.append(element("small", "v" + sent.version));
  const verdict = element("span", null, "verdict " + tone);
  const symbol = element("b", mark);
  symbol.setAttribute("aria-hidden", "true");
  verdict.append(symbol, status, element("small", "#" + history.at(-1).seq));
  lane.replaceChildren(code, plot, verdict);
  lane.onclick = () => inspectRead(read);
  lane.setAttribute("aria-label", `${sent.resource} v${sent.version} ${status} · 查看 #${sent.seq} 发出的读取`);
}

function trace(rows, revision, plan) {
  const revisions = rows.filter(control);
  const evidence = versions.length ? evidenceOnly(versions.at(-1).book) : new Map();
  const reads = [];
  $("marks").replaceChildren();
  const lastHead = versions.at(-1);
  if (lastHead && lastHead.seq > revision.seq) {
    at($("marks"), lastHead.seq, "pub", "发布 #" + lastHead.seq);
  }
  for (const e of revisions) at($("marks"), e.seq, "", "U" + e.accepted_rev);
  for (const {sent, lane} of lanes) {
    lane.hidden = sent.seq > position;
    if (lane.hidden) continue;
    const read = classify(sent, rows, plan, evidence);
    drawLane(lane, read, revisions, revision);
    reads.push(read);
  }
  $("empty").hidden = reads.length > 0;
  return reads;
}

function display(seq) {
  position = seq;
  const rows = run.events.slice(0, position);
  const revision = rows.findLast(control);
  const plan = last(rows, "plan.installed");
  const waiting = rows.findLast(e => conflict(e) || ["conflict.resolved", "conflict.cleared"].includes(e.type));
  const blocked = waiting && conflict(waiting) ? waiting : null;
  const current = now();
  const done = position === run.events.length;
  const pending = !plan || plan.through_rev !== revision?.accepted_rev;
  const status = done ? terminal[run.status] || run.status :
    blocked ? "等待用户" : published(current) ? "已发布" : pending ? "重规划中" : "运行中";
  $("state").textContent = status;
  $("state").className = "tag " + (blocked || status === "运行失败" ? "bad" : done || published(current) ? "good" : "");
  $("rev").textContent = revision ? "U" + revision.accepted_rev : "";
  $("quote").textContent = revision?.text ?? "等待用户指令";
  $("scope").replaceChildren();
  if (plan) {
    $("scope").append(element("b", `${pending ? "冻结" : "计划"} v${plan.plan_version}`),
       pending ? "新指令已登记，等待新计划。" : goal(plan.scope) || "本地写入 · 保留已发布的工作簿");
  } else $("scope").textContent = "等待首份计划生效。";
  $("seek").value = position;
  $("count").textContent = `#${position} / ${run.events.length}`;
  $("event").replaceChildren(element("code", current.event_seq ? "E" + current.event_seq : "独立观察"), label(current));
  $("announce").textContent = `观察 ${position}，${status}，${label(current)}`;
  const active = [...$("steps").children].findLast(b => Number(b.dataset.seq) <= position);
  for (const button of $("steps").children) {
    if (button === active) button.setAttribute("aria-current", "step");
    else button.removeAttribute("aria-current");
  }
  $("prev").setAttribute("aria-disabled", String(position === 1));
  $("next").setAttribute("aria-disabled", String(done));
  $("play").textContent = timer ? "暂停" : done ? "重播" : "播放";
  $("audit").textContent = run.strict == null ? "机制演示 · 不计入实验评分" :
    !done ? "观察窗口尚未结束" : run.strict ? "严格验收通过" : "严格验收未通过";
  publications(rows);
  decisions(rows, trace(rows, revision, plan), revision, plan, blocked);
}

function pause() {
  clearInterval(timer);
  timer = null;
  $("play").classList.remove("playing");
  $("play").textContent = position === run.events.length ? "重播" : "播放";
}

function seek(seq) {
  pause();
  display(seq);
}

function nextStep() {
  return keySteps.find(seq => seq > position) ?? run.events.length;
}

function makeSteps() {
  const steps = [];
  const buttons = [];
  let heads = 0;
  for (const e of run.events) {
    let title;
    if (control(e)) title = "U" + e.accepted_rev;
    if (published(e)) title = "发布 " + ++heads;
    if (conflict(e)) title = "等待用户";
    if (e.type === "publication.denied") title = "拒绝发布";
    if (e.type === "dispatch.denied" && e.reason === "RECONCILE_REQUIRED") title = "拒绝重发";
    if (title) buttons.push(jump(e, title));
    if (title || ["plan.installed", "result.quarantined", "write.sent", "observation.end",
       "run.failed", "plan.rejected", "result.adopted"].includes(e.type)) steps.push(e.seq);
  }
  $("steps").replaceChildren(...buttons);
  return steps;
}

function selectRun() {
  run = cases[$("case").selectedIndex];
  $("seek").max = run.events.length;
  keySteps = makeSteps();
  lanes = run.events.filter(e => e.type === "tool.sent").map(sent =>
    ({sent, lane: element("button", null, "grid lane")}));
  $("lanes").replaceChildren(...lanes.map(r => r.lane));
  $("run").textContent = `本地合成数据　${run.case_id}　·　${run.policy}　·　第 ${run.repeat} 次　·　${run.run_id.slice(0, 8)}`;
  document.title = $("case").selectedOptions[0].textContent + " · StreamPilot 运行回放";
  seek(run.events.length);
}

function caseName(c, index) {
  const boundary = c.events.findLast(control);
  const sent = new Set(c.events.filter(e => e.type === "tool.sent" && e.seq < boundary?.seq).map(e => e.attempt_id));
  const callback = c.events.find(e => e.type === "callback.delivered" && e.seq > boundary?.seq && sent.has(e.attempt_id));
  const prefix = (index + 1).toString().padStart(2, "0") + "　";
  if (c.case_id === "approval-conflict") return prefix + "审批冲突 · 等待用户";
  if (callback && c.case_id.endsWith(".B")) return prefix + `B · ${callback.resource} 先返回`;
  return prefix + `${c.case_id} · ${c.policy} · ${c.repeat}`;
}

$("prev").onclick = () => { if (position > 1) seek(keySteps.findLast(seq => seq < position) ?? 1); };
$("next").onclick = () => { if (position < run.events.length) seek(nextStep()); };
$("play").onclick = () => {
  if (timer) return pause();
  timer = setInterval(() => {
    const next = nextStep();
    if (next === run.events.length) pause();
    display(next);
  }, 2100);
  $("play").classList.add("playing");
  display(position === run.events.length ? 1 : position);
};
$("seek").oninput = event => seek(event.target.valueAsNumber);
$("log").onclick = () => {
  dialog("完整事件记录", element("p", "按观察序号排列。选择任一事件可跳转至当时的状态。", "hint"),
         eventLog(run.events));
  $("detail").querySelector("[aria-current]")?.scrollIntoView({block: "center"});
};
$("inspect").onclick = eventDetails;
$("close").onclick = () => $("drawer").close();
$("versions").onchange = () => { pause(); sheet(versions[$("versions").selectedIndex]); };
$("case").onchange = selectRun;
document.addEventListener("focusin", e => {
  if (timer && e.target !== $("play")) pause();
});
cases.forEach((c, i) => $("case").add(new Option(caseName(c, i), i)));
selectRun();
