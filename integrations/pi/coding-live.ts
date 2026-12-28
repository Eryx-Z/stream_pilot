/** Paired issue repair. B calls Pi's native loop directly. C only schedules trusted reads. */
import {
  runAgentLoop,
  type AgentLoopConfig,
  type AgentEventSink,
  type AgentMessage,
  type StreamFn,
} from "@earendil-works/pi-agent-core";
import { stream } from "@earendil-works/pi-ai/api/openai-responses";
import { createHash } from "node:crypto";
import { appendFile, mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { codingTools, type CodingEvent } from "./coding-tools.ts";
import { withPiSession, type PiRunner } from "./index.ts";

const { values } = parseArgs({
  options: {
    live: { type: "boolean" },
    sdk: { type: "string" },
    jobs: { type: "string" },
    out: { type: "string" },
    smoke: { type: "boolean" },
  },
});
if (!values.live || !values.sdk || !values.jobs || !values.out)
  throw Error("Require --live --sdk <Pi SDK file> --jobs <prepared tasks> --out <new directory>");
const sdk = await import(pathToFileURL(values.sdk).href);
if (sdk.VERSION !== "1.10.0") throw Error("Expected Pi Coding Agent 1.10.0");
const folder = values.out;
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
  maxTokens: 1536,
};
const hash = (s: string | Buffer) => createHash("sha256").update(s).digest("hex");
const budget = { turns: 6, wallMs: 180000, requestMs: 55000 };
const instructions = [
  "Fix the reported Python bug in the supplied repository files. Make the smallest correct edit.",
  "Use read to inspect relevant files. Batch independent reads together when possible.",
  "Use edit with exact oldText and newText for changes. Preserve unrelated behavior and APIs.",
  "The available tools are read, edit and write. Reads within a turn see the turn-start snapshot.",
  "Only the listed writable files may change. Tests run separately after your answer.",
  "You have up to six model turns including the final answer. Finish with one short sentence.",
].join(" ");
type Task = {
  id: string;
  caseHash: string;
  baseHash: string;
  prompt: string;
  writable: string[];
  files: Record<string, string>;
};
type Arm = "B" | "C";
type Turn = {
  at: number;
  stop: string;
  input: number;
  cached: number;
  output: number;
};
type Invocation = CodingEvent & { turn: number };

async function trial(task: Task, arm: Arm, round: number) {
  const requests: { at: number; hash: string }[] = [];
  const turns: Turn[] = [];
  const tools: Invocation[] = [];
  const receipts: { id: string; name: string; error: boolean }[] = [];
  const calls: { id: string; name: string; at: number; turn: number }[] = [];
  const record = (e: CodingEvent) => tools.push({ ...e, turn: currentTurn });
  const repo = await codingTools(sdk, task.files, task.writable, record);
  const prompts: AgentMessage[] = [
    { role: "system", content: instructions, timestamp: 0 },
    {
      role: "user",
      timestamp: 0,
      content: [
        task.prompt,
        "Files: " + Object.keys(task.files).sort().join(", "),
        "Writable: " + task.writable.join(", "),
      ].join("\n"),
    },
  ];
  const context = { messages: [], tools: repo.tools };
  const config: AgentLoopConfig = {
    model,
    convertToLlm: sdk.convertToLlm,
    toolExecution: "parallel",
    finishTurn: async () => (requests.length >= budget.turns ? { action: "end" } : undefined),
  };
  const control = new AbortController();
  const seed = 20261228 + round;
  let currentTurn = 0;
  let start = 0;
  let end = 0;
  const emit: AgentEventSink = (e) => {
    if (e.type === "turn_end") repo.finishTurn();
    if (e.type === "message_update" && e.assistantMessageEvent.type === "toolcall_end") {
      const { id, name } = e.assistantMessageEvent.toolCall;
      calls.push({ id, name, at: performance.now(), turn: currentTurn });
    }
    if (e.type !== "message_end") return;
    if (e.message.role === "toolResult")
      receipts.push({
        id: e.message.toolCallId,
        name: e.message.toolName,
        error: !!e.message.isError,
      });
    if (e.message.role === "assistant") {
      const { usage, stopReason } = e.message;
      turns.push({
        at: performance.now(),
        stop: stopReason,
        input: usage.input,
        cached: usage.cacheRead,
        output: usage.output,
      });
      if (stopReason === "error")
        console.error(task.id, arm, e.message.errorMessage?.slice(0, 300));
    }
  };
  const streamFn: StreamFn = (_, transcript, options) => {
    currentTurn = requests.length;
    if (currentTurn >= budget.turns) throw Error("Exceeded model budget");
    return stream(model, transcript, {
      apiKey: "local",
      temperature: 0,
      toolChoice: "auto",
      cacheRetention: "none",
      maxTokens: model.maxTokens,
      maxRetries: 0,
      signal: options?.signal,
      timeoutMs: budget.requestMs,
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
  const run = async (resident?: PiRunner) => {
    const timeout = setTimeout(() => control.abort(), budget.wallMs);
    start = performance.now();
    try {
      if (!resident) {
        // Same read permissions and tooling. No StreamPilot runtime or sidecar on B.
        await runAgentLoop(
          prompts,
          context,
          {
            ...config,
            async beforeToolCall({ toolCall, args }) {
              if (toolCall.name === "read" && !repo.reads.allow(repo.tools[0], args))
                return { block: true, reason: "Read denied" };
            },
          },
          emit,
          control.signal,
          streamFn,
        );
      } else {
        const result = await resident({
          policy: "C",
          prompts,
          context,
          config,
          emit,
          streamFn,
          reads: repo.reads,
        });
        if (result.policy !== "C" || result.fallback) throw Error("Unexpected native fallback");
      }
    } finally {
      end = performance.now();
      clearTimeout(timeout);
    }
  };
  const opened = performance.now();
  let failure: string | undefined;
  try {
    if (arm === "B") await run();
    else await withPiSession({ signal: control.signal }, run);
  } catch (error) {
    console.error(task.id, arm, error);
    failure = control.signal.aborted ? "timeout" : "loop_error";
  }
  const closed = performance.now();
  const changes = Object.fromEntries(
    Object.entries(repo.files()).filter(([k, v]) => task.files[k] !== v),
  );
  return {
    id: task.id,
    caseHash: task.caseHash,
    baseHash: task.baseHash,
    arm,
    round,
    seed,
    opened,
    start,
    end,
    closed,
    requests,
    turns,
    calls,
    tools,
    receipts,
    changes,
    status: failure ?? (control.signal.aborted ? "timeout" : (turns.at(-1)?.stop ?? "empty")),
  };
}

const jobs: Task[] = JSON.parse(await readFile(values.jobs, "utf8"));
if (!jobs.length || new Set(jobs.map((j) => j.id)).size !== jobs.length)
  throw Error("Expected unique tasks");
const plan = (values.smoke ? [0] : [0, 1]).flatMap((round) =>
  jobs.map((job, i) => ({
    id: job.id,
    round,
    order: ((i + round) % 2 ? ["C", "B"] : ["B", "C"]) as Arm[],
  })),
);
const sources = Object.fromEntries(
  await Promise.all(
    [
      "coding-live.ts",
      "coding-tools.ts",
      "index.ts",
      "bridge.ts",
      "package-lock.json",
      "../../src/streampilot/pi_bridge.py",
      "../../eval/pi_coding/judge.py",
    ].map(async (path) => [path, hash(await readFile(new URL(path, import.meta.url)))]),
  ),
);
await mkdir(folder, { mode: 0o700 });
await writeFile(
  join(folder, "manifest.json"),
  JSON.stringify(
    {
      model,
      pi: sdk.VERSION,
      node: process.version,
      clock: "ms",
      clients: 1,
      budget,
      sources,
      plan,
      smoke: !!values.smoke,
      instructions,
    },
    null,
    2,
  ) + "\n",
  { flag: "wx" },
);
for (const { id, round, order } of plan) {
  const task = jobs.find((x) => x.id === id)!;
  let first = "";
  for (const arm of order) {
    const row = await trial(task, arm, round);
    await appendFile(join(folder, "raw.jsonl"), JSON.stringify(row) + "\n", { mode: 0o600 });
    console.log(
      round,
      id,
      arm,
      row.status,
      ((row.end - row.start) / 1000).toFixed(2),
      "s",
      row.turns.length,
      "requests",
      row.tools.map((x) => x.name + (x.ok ? "" : "!")).join(" "),
    );
    if (!row.requests.length || ["error", "loop_error", "aborted"].includes(row.status))
      throw Error("Transport or runner failure. Preserve this incomplete batch separately.");
    if (first && row.requests[0].hash !== first) throw Error("Unmatched initial payloads");
    first = row.requests[0].hash;
  }
}
