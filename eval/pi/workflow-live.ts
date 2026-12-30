/** Paired repo inspections. Only C has a scheduler. All model calls stay on loopback. */
import {
  runAgentLoop,
  type AgentEventSink,
  type AgentLoopConfig,
  type AgentMessage,
  type StreamFn,
} from "@earendil-works/pi-agent-core";
import { stream } from "@earendil-works/pi-ai/api/openai-responses";
import { createHash } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { withPiSession, type PiRunner } from "./index.ts";
import {
  correctAnswer,
  matches,
  orderedTask,
  verifyWorkflow,
  workflowTools,
  type WorkflowEvent,
  type WorkflowTask,
} from "./workflow-tools.ts";

const model = {
  id: "Qwen/Qwen4-35B-A3B",
  name: "Qwen4",
  api: "openai-responses" as const,
  provider: "vllm",
  baseUrl: "http://127.0.0.1:18086/v1",
  input: ["text" as const],
  reasoning: false,
  cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
  contextWindow: 65536,
  maxTokens: 512,
};
const originalInstructions = [
  "Use inspect exactly four times together in your first turn, in the requested order.",
  "After receiving all results return just the JSON array of the four observed integers in that order.",
].join(" ");
const parallelInstructions = [
  "Batch all four independent inspect calls in a single parallel tool call turn, in the requested order.",
  "After all four results, answer with only the raw JSON array of the four observed integers in that order.",
  "Start with [ and end with ]. No markdown.",
].join(" ");
const seed = 20261228;
const requestMs = 55000;
const hash = (bytes: string | Buffer) => createHash("sha256").update(bytes).digest("hex");
type Arm = "B" | "C";
type Wave = { arm: Arm; round: number; load: 1 | 4; slow: "first" | "last"; ids: number[] };

export function workflowPlan(smoke: boolean): Wave[] {
  const plan: Wave[] = [];
  for (const round of [0, 1]) {
    const slow = round ? "last" : "first";
    for (const load of [1, 4] as const) {
      if (smoke && load !== (round ? 4 : 1)) continue;
      for (let offset = 0; offset < (smoke ? load : 16); offset += load) {
        const ids = Array.from({ length: load }, (_, lane) => offset + lane);
        const arms: Arm[] = (offset / load + round) % 2 ? ["C", "B"] : ["B", "C"];
        for (const arm of arms) plan.push({ arm, round, load, slow, ids });
      }
    }
  }
  return plan;
}

type Event = WorkflowEvent & { turn: number };
type Turn = { at: number; stop: string; input: number; cached: number; output: number };
type Call = {
  id: string;
  name: string;
  at: number;
  turn: number;
  target: string;
  argsHash: string;
};
type Receipt = {
  id: string;
  name: string;
  at: number;
  error: boolean;
  value: number | null;
  resultHash: string;
};

export function prepareTrial(
  task: WorkflowTask,
  { arm, round, load, slow }: Wave,
  convertToLlm: AgentLoopConfig["convertToLlm"],
  makeTools: (record: (event: WorkflowEvent) => void) => ReturnType<typeof workflowTools>,
  fetch: typeof globalThis.fetch,
  instructions = originalInstructions,
) {
  const requests: { at: number; hash: string }[] = [];
  const turns: Turn[] = [];
  const calls: Call[] = [];
  const receipts: Receipt[] = [];
  const tools: Event[] = [];
  const currentTurn = () => requests.length - 1;
  const repo = makeTools((e) => tools.push({ ...e, turn: currentTurn() }));
  if (repo.tools.some((t) => t.executionMode === "sequential"))
    throw Error("Unexpected sequential tool");
  const prompts: AgentMessage[] = [
    { role: "system", content: instructions, timestamp: 0 },
    { role: "user", content: task.prompt, timestamp: 0 },
  ];
  const context = { messages: [], tools: repo.tools };
  const config: AgentLoopConfig = {
    model,
    convertToLlm,
    toolExecution: "parallel",
    finishTurn: async () => (requests.length >= 2 ? { action: "end" } : undefined),
  };
  const emit: AgentEventSink = (e) => {
    if (e.type === "message_update" && e.assistantMessageEvent.type === "toolcall_end") {
      const { id, name, arguments: args } = e.assistantMessageEvent.toolCall;
      const target = typeof args?.target === "string" ? args.target : "";
      calls.push({
        id,
        name,
        at: performance.now(),
        turn: currentTurn(),
        target,
        argsHash: hash(JSON.stringify(args)),
      });
    }
    if (e.type !== "message_end") return;
    if (e.message.role === "toolResult") {
      const { toolCallId, toolName, content, isError } = e.message;
      const text = content.length === 1 && content[0].type === "text" ? content[0].text : "";
      const value =
        Number.isSafeInteger(Number(text)) && String(Number(text)) === text ? Number(text) : null;
      receipts.push({
        id: toolCallId,
        name: toolName,
        at: performance.now(),
        error: !!isError,
        value,
        resultHash: hash(JSON.stringify(content)),
      });
    }
    if (e.message.role === "assistant") {
      const { usage, stopReason } = e.message;
      turns.push({
        at: performance.now(),
        stop: stopReason,
        input: usage.input + usage.cacheRead + usage.cacheWrite,
        cached: usage.cacheRead,
        output: usage.output,
      });
      if (stopReason === "error")
        console.error(task.id, arm, e.message.errorMessage?.slice(0, 300));
    }
  };
  const streamFn: StreamFn = (_, transcript, options) => {
    if (requests.length >= 2) throw Error("Exceeded model budget");
    return stream(model, transcript, {
      apiKey: "local",
      fetch,
      temperature: 0,
      toolChoice: requests.length ? "none" : "auto",
      cacheRetention: "none",
      maxTokens: model.maxTokens,
      maxRetries: 0,
      signal: options?.signal,
      timeoutMs: requestMs,
      onPayload(payload) {
        const request = {
          ...(payload as object),
          seed,
          parallel_tool_calls: true,
          chat_template_kwargs: { enable_thinking: false },
        };
        requests.push({ at: performance.now(), hash: hash(JSON.stringify(request)) });
        return request;
      },
    });
  };

  return async (resident?: PiRunner) => {
    if ((arm === "C") !== !!resident) throw Error("Wrong Pi runner for arm");
    const start = performance.now();
    let messages: AgentMessage[];
    if (resident) {
      const result = await resident({
        policy: "C",
        prompts,
        context,
        config,
        emit,
        streamFn,
        reads: repo.reads,
      });
      if (result.policy !== "C" || result.fallback) throw Error("Unexpected Pi fallback");
      messages = result.messages;
    } else {
      messages = await runAgentLoop(
        prompts,
        context,
        {
          ...config,
          async beforeToolCall({ toolCall, args }) {
            const tool = repo.tools.find((t) => t.name === toolCall.name);
            if (!tool || !repo.reads.allow(tool, args))
              return { block: true, reason: "Read denied" };
          },
        },
        emit,
        undefined,
        streamFn,
      );
    }
    const end = performance.now();
    const final = messages.at(-1);
    const answer =
      final?.role === "assistant"
        ? final.content
            .filter((c) => c.type === "text")
            .map((c) => c.text)
            .join("")
        : "";
    const status = turns.at(-1)?.stop ?? "empty";
    const answerOK = correctAnswer(task, answer);
    const ok =
      requests.length === 2 &&
      turns.length === 2 &&
      turns[0].stop === "toolUse" &&
      status === "stop" &&
      tools.length === 4 &&
      receipts.length === 4 &&
      new Set(calls.map((c) => c.id)).size === 4 &&
      matches(
        task,
        calls.map((c) => c.target),
        answer,
      ) &&
      calls.every((c, i) => {
        const t = tools.find((tool) => tool.id === c.id);
        const r = receipts[i];
        return (
          c.turn === 0 &&
          c.name === "inspect" &&
          t?.ok &&
          t.name === c.name &&
          t.target === c.target &&
          t.argsHash === c.argsHash &&
          t.value === task.values[i] &&
          !r.error &&
          r.id === c.id &&
          r.name === c.name &&
          r.value === t.value &&
          r.resultHash === t.resultHash
        );
      });
    const lead = (events: Event[]) => Math.max(0, ...events.map((t) => turns[0].at - t.start));
    return {
      id: task.id,
      arm,
      round,
      load,
      slow,
      start,
      end,
      requests,
      calls,
      tools,
      receipts,
      turns,
      targets: task.targets,
      expected: task.values,
      answer,
      status,
      answerOK,
      ok,
      earlyMs: lead(tools.filter((t) => t.target === "check")),
      firstEarlyMs: lead(tools),
    };
  };
}

type Trial = ReturnType<typeof prepareTrial>;
// Start every sidecar before timing any lane, and close them all before the next wave.
async function executeWave(
  arm: Arm,
  trials: Trial[],
  runners: PiRunner[] = [],
): Promise<Awaited<ReturnType<Trial>>[]> {
  if (arm === "C" && runners.length < trials.length)
    return withPiSession({}, (runner) => executeWave(arm, trials, [...runners, runner]));
  return Promise.all(trials.map((trial, lane) => trial(runners[lane])));
}

async function main() {
  const { values } = parseArgs({
    options: {
      live: { type: "boolean" },
      sdk: { type: "string" },
      root: { type: "string" },
      out: { type: "string" },
      smoke: { type: "boolean" },
      "parallel-prompt": { type: "boolean" },
    },
  });
  if (!values.live || !values.sdk || !values.root || !values.out)
    throw Error("Require --live --sdk <Pi SDK file> --root <prepared tasks> --out <new directory>");
  const { root, out } = values;
  const { convertToLlm, VERSION } = await import(pathToFileURL(values.sdk).href);
  if (VERSION !== "1.10.0") throw Error("Expected Pi Coding Agent 1.10.0");
  const smoke = !!values.smoke;
  const instructions = values["parallel-prompt"] ? parallelInstructions : originalInstructions;
  const plan = workflowPlan(smoke);
  const all = await verifyWorkflow(root);
  if (all.length !== 16 || all.some((t, i) => t.id !== i))
    throw Error("Expected sixteen tasks in order");
  const tasks = all.slice(0, smoke ? 4 : 16);
  const sources = Object.fromEntries(
    await Promise.all(
      [
        "workflow-live.ts",
        "workflow-tools.ts",
        "package-lock.json",
        "index.ts",
        "bridge.ts",
        "../../src/streampilot/pi_bridge.py",
        "../../eval/pi_workflow/prepare.py",
      ].map(async (path) => [path, hash(await readFile(new URL(path, import.meta.url)))]),
    ),
  );
  await mkdir(out, { mode: 0o700 });
  const manifest = {
    model,
    pi: VERSION,
    node: process.version,
    clock: "ms",
    clients: [1, 4],
    taskCount: tasks.length,
    tasks,
    plan,
    seed,
    requestMs,
    instructions,
    sources,
    smoke,
  };
  await writeFile(join(out, "manifest.json"), JSON.stringify(manifest) + "\n", { flag: "wx" });
  const first = new Map<string, string>();
  for (const [index, wave] of plan.entries()) {
    const trials = wave.ids.map((id) => {
      const task = orderedTask(tasks[id], wave.slow);
      return prepareTrial(
        task,
        wave,
        convertToLlm,
        (record) => workflowTools(root, task, record),
        (url, init) => globalThis.fetch(url, { ...init, redirect: "error" }),
        instructions,
      );
    });
    const rows = await executeWave(wave.arm, trials);
    await writeFile(join(out, "wave-" + index + ".json"), JSON.stringify(rows) + "\n", {
      flag: "wx",
    });
    console.log(
      index + 1,
      "/",
      plan.length,
      wave.slow,
      wave.arm,
      "verified",
      rows.filter((r) => r.ok).length,
      "/",
      wave.load,
    );
    for (const row of rows) {
      const key = row.round + ":" + row.id;
      if (!row.requests.length || row.turns.some((t) => ["aborted", "error"].includes(t.stop)))
        throw Error("Provider failure, see wave");
      if (first.has(key) && first.get(key) !== row.requests[0].hash)
        throw Error("Unmatched initial payloads");
      first.set(key, row.requests[0].hash);
    }
  }
}

if (import.meta.main) await main();
