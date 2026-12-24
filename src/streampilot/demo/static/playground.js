"use strict";

const byId = id => document.getElementById(id);
const labels = {
  running: "读取中", waiting: "等待选择", completed: "核验通过",
  blocked: "已停止", cancelled: "已取消", error: "请求失败",
};
const states = {
  reading: "读取中", done: "已返回", discarded: "已隔离",
  standby: "未启用", planned: "待读取",
};
const stateByEvent = {
  "tool.started": "reading", "tool.completed": "done",
  "tool.discarded": "discarded",
};
const keyEvents = new Set([
  ...Object.keys(stateByEvent), "user.message", "user.amendment", "tool.retired",
  "inference.started", "run.completed", "run.blocked", "run.cancelled",
]);
let run = null;
let timer;
let request = 0;
let events = [];

function drawReads(result) {
  const calls = new Map();
  const reads = new Map();
  for (const {kind, source, detail} of events) {
    if (kind === "tool.started") calls.set(source, detail);
    if (calls.has(source) && stateByEvent[kind]) {
      reads.set(calls.get(source), {source, state: stateByEvent[kind]});
    }
  }

  const values = new Map();
  if (result?.status === "COMPLETED") {
    for (const r of result.receipts) {
      values.set(r.call_id, r.value.revenue);
    }
  }

  for (const row of byId("reads").children) {
    const read = reads.get(row.querySelector("select").value);
    const state = read?.state || (row.id === "replacement" ? "standby" : "planned");
    row.dataset.state = state;
    row.querySelector("span").textContent = states[state];
    const note = row.querySelector("small");
    const revenue = values.get(read?.source);
    const fallback = row.id === "replacement" ? "备选公司" : "原始目标";
    note.textContent = revenue == null ? read?.source || fallback : revenue + " U";
    note.dataset.call = revenue == null ? "" : " · " + read.source;
    for (const wire of document.querySelectorAll('[data-wire="' + row.id + '"]')) {
      if (read && (state !== "reading" || wire.closest(".before"))) wire.dataset.state = state;
      else delete wire.dataset.state;
    }
  }
  byId("verifier").dataset.state = result?.status === "COMPLETED" ? "done" : "";
}

function drawEvents() {
  byId("count").textContent = events.length;
  byId("empty").hidden = events.length > 0;
  const rows = document.createDocumentFragment();
  for (const e of events) {
    if (!keyEvents.has(e.kind) && !byId("all").checked) continue;
    const row = document.createElement("li");
    row.dataset.result = e.kind;
    const elapsed = ((e.at_ns - events[0].at_ns) / 1e9).toFixed(3);
    for (const [tag, value] of [
      ["span", "+" + elapsed + " s"], ["span", "R" + e.revision],
      ["b", e.kind], ["span", [e.source, e.detail].filter(Boolean).join(" · ")],
    ]) {
      const cell = document.createElement(tag);
      cell.textContent = value;
      row.append(cell);
    }
    rows.append(row);
  }
  byId("events").replaceChildren(rows);
}

function render({phase, events: trace = [], result = null, detail = ""}) {
  events = trace;
  const amended = events.some(e => e.kind === "user.amendment");
  const [first, second, replacement] = choices.map(select => select.value);
  const waiting = phase === "waiting";
  const completed = phase === "completed";
  const status = byId("phase");
  status.textContent = labels[phase];
  status.dataset.phase = phase;

  let step = amended ? "修订目标 · R2" : "原始目标 · R1";
  let prompt = goal(first, amended ? replacement : second);
  let hint = amended ? `${first} 的财报已在上下文中，正在读取 ${replacement}。` : `两份财报正在并行读取。${first} 返回后，你就可以改口。`;
  let caption = amended ? `${second} 的旧结果不会进入新答案。` : "两次读取独立执行，互不等待。";
  if (waiting) {
    prompt = `要把 ${second} 换成 ${replacement} 吗？`;
    byId("amend").querySelector("span").textContent = `把 ${second} 换成 ${replacement}`;
    hint = `${first} 已返回，${second} 还在读取。可以现在改口，也可以按原目标完成。`;
    caption = "会话最多等你 10 分钟。";
  } else if (completed) {
    step = amended ? "最终答案 · R2" : "最终答案 · R1";
    hint = amended
      ? `${second} 的读取已取消。改口后查询了 ${result.receipts.map(r => r.call.name).join("、")}。`
      : "两份原始读取均已通过核验。重新开始后，可以试试中途更换公司。";
    caption = "答案已根据当前目标的两份财报核验。";
  } else if (phase === "error") {
    step = "未生成答案";
    prompt = detail ? "无法继续演示。" : "无法连接本机演示。";
    hint = detail || "请确认本机服务还在运行，然后重新开始。";
    caption = "未收到新的会话状态。";
  } else if (phase !== "running") {
    step = "未生成答案";
    prompt = "本次会话已停止。";
    hint = "请重新开始，等待第一份财报返回后选择下一步。";
    caption = result?.reason === "DEADLINE" ? "已达到 10 分钟会话时限。" : "未通过最终核验。";
  }

  byId("step").textContent = step;
  byId("prompt").hidden = completed;
  byId("prompt").textContent = prompt;
  byId("answer").hidden = !completed;
  byId("answer").textContent = result?.text || "";
  byId("hint").textContent = hint;
  byId("caption").textContent = caption;
  byId("controls").hidden = !waiting && !completed;
  byId("inspect").hidden = !completed;
  byId("start").hidden = true;
  byId("amend").hidden = !waiting;
  byId("continue").hidden = !waiting;
  byId("restart").hidden = false;
  drawReads(result);
  drawEvents();
  if (document.activeElement === document.body) {
    if (waiting) byId("amend").focus({preventScroll: true});
    if (completed) byId("answer").focus({preventScroll: true});
  }
}

async function api(path, method = "GET") {
  const response = await fetch(path, {method, credentials: "omit"});
  if (!response.ok) {
    const body = await response.json().catch(() => null);
    const error = new Error(String(response.status));
    error.status = response.status;
    if (typeof body?.detail === "string") error.detail = body.detail;
    throw error;
  }
  return response.json();
}

function release(path) {
  if (path) fetch(path, {method: "DELETE", credentials: "omit", keepalive: true}).catch(() => {});
}

async function update(action = "") {
  clearTimeout(timer);
  const ticket = ++request;
  if (action) byId("controls").hidden = true;
  try {
    if (action === "start") {
      release(run);
      run = null;
      render({phase: "running"});
      for (const select of choices) {
        select.hidden = true;
        select.nextElementSibling.hidden = false;
      }
      const [first, second] = choices.map(select => select.value);
      const {run_id} = await api("/api/runs?" + new URLSearchParams({first, second}), "POST");
      const path = "/api/runs/" + run_id;
      if (ticket !== request) return release(path);
      run = path;
      action = "";
    }
    const query = action === "amend" ? "?" + new URLSearchParams({replacement: choices[2].value}) : "";
    const snapshot = action ? await api(run + "/" + action + query, "POST") : await api(run);
    if (ticket !== request) return;
    const previous = byId("phase").dataset.phase;
    if (snapshot.phase !== previous || snapshot.events.length !== events.length || action ||
        (snapshot.phase === "waiting" && byId("controls").hidden)) {
      render(snapshot);
    }
    if (!snapshot.result) {
      timer = setTimeout(update, snapshot.phase === "waiting" ? 3000 : 150);
    }
  } catch (error) {
    if (ticket !== request) return;
    // The run may have expired or advanced since the last poll. Read the
    // current trace once without submitting the user's choice a second time.
    if (error.status === 409 && (action === "amend" || action === "continue")) return update();
    render({phase: "error", events, detail: error.detail});
  }
}

const choices = [...document.querySelectorAll("#reads select")];
const goal = (a, b) => `计算 ${a} 和 ${b} 的 2025 年平均营收。`;

function configure() {
  for (const select of choices) {
    select.nextElementSibling.textContent = select.value;
  }
  byId("prompt").textContent = goal(choices[0].value, choices[1].value);
}

api("/api/companies").then(names => {
  choices.forEach((select, index) => {
    for (const name of names) select.add(new Option(name, name));
    select.selectedIndex = index;
    select.onchange = () => {
      const other = choices.find(item => item !== select && item.value === select.value);
      if (other) other.value = select.nextElementSibling.textContent;
      configure();
    };
  });
  configure();
  byId("start").disabled = false;
}).catch(() => { byId("hint").textContent = "无法加载公司列表，请刷新页面重试。"; });

byId("start").onclick = byId("restart").onclick = () => update("start");
byId("amend").onclick = () => update("amend");
byId("continue").onclick = () => update("continue");
byId("inspect").onclick = () => {
  byId("trace").open = true;
  byId("trace").querySelector("summary").focus();
  byId("trace").scrollIntoView();
};
byId("all").onchange = drawEvents;
window.addEventListener("pagehide", () => {
  clearTimeout(timer);
  ++request;
  release(run);
  run = null;
});
window.addEventListener("pageshow", e => { if (e.persisted) location.reload(); });
