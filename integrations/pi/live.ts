/** Explicit live-only trial. Pi's read tool sees a synthetic, immutable filesystem. */
import type { AgentTool } from "@earendil-works/pi-agent-core";
import { stream } from "@earendil-works/pi-ai/api/openai-responses";
import { createHash } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { type PiRunner, withPiSession } from "./index.ts";
import { type Job, clients, matches, snapshot, waves } from "./live-plan.ts";

const { values } = parseArgs({
  options: {
    live: { type: "boolean" },
    sdk: { type: "string" },
    out: { type: "string" },
    smoke: { type: "boolean" },
    stagger: { type: "boolean" },
  },
});
if (!values.live || !values.sdk || !values.out)
  throw Error("Require --live --sdk <Pi SDK file> --out <new directory>");
const folder = values.out;
const spacingMs = values.stagger ? 20 : 0;
const { createReadTool, convertToLlm, VERSION } = await import(pathToFileURL(values.sdk).href);
if (VERSION !== "1.10.0") throw Error("Expected Pi Coding Agent 1.10.0");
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
  maxTokens: 384,
};
const hash = (bytes: string | Buffer) => createHash("sha256").update(bytes).digest("hex");
const epoch = performance.now();
const clock = () => Math.round((performance.now() - epoch) * 1000);

async function trial(job: Job, run: PiRunner) {
  const s = snapshot(job);
  const files = s.paths.map((p) => "/snapshot/" + p);
  const reads: { file: number; start: number; end: number }[] = [];
  const calls: { path: unknown; at: number }[] = [];
  const turns: { at: number; stop: string; input: number; output: number; cached: number }[] = [];
  const requests: { at: number; hash: string }[] = [];
  const fileIndex = (path: string) => {
    const i = files.indexOf(path);
    if (i < 0) throw Error("Outside this snapshot");
    return i;
  };
  const read: AgentTool<any> = createReadTool("/snapshot", {
    operations: {
      async access(path: string) {
        fileIndex(path);
      },
      async readFile(path: string) {
        const file = fileIndex(path);
        const entry = { file, start: clock(), end: 0 };
        reads.push(entry);
        if (s.delays[file]) await delay(s.delays[file]);
        entry.end = clock();
        return Buffer.from(String(s.values[file]));
      },
    },
  });
  const start = clock();
  const result = await run({
    policy: job.policy,
    prompts: [
      {
        role: "system",
        content:
          "Batch all independent file reads in a single parallel tool call turn. After the tool results, answer with raw JSON only.",
        timestamp: 0,
      },
      { role: "user", content: s.prompt, timestamp: 0 },
    ],
    context: { messages: [], tools: [read] },
    config: { model, convertToLlm },
    reads: {
      tools: [read],
      version: () => String(job.id),
      allow: (_, args) => {
        const a = args as { path: string };
        return Object.keys(a).length === 1 && s.paths.includes(a.path);
      },
    },
    streamFn: (_, context, o) => {
      if (requests.length >= 2) throw Error("Unexpected extra inference");
      return stream(model, context, {
        apiKey: "local",
        temperature: 0,
        toolChoice: requests.length ? "none" : "auto",
        cacheRetention: "none",
        maxTokens: model.maxTokens,
        signal: o?.signal,
        maxRetries: 0,
        timeoutMs: 30000,
        onPayload: (payload) => {
          const request = {
            ...(payload as object),
            seed: 20261220,
            parallel_tool_calls: true,
            chat_template_kwargs: { enable_thinking: false },
          };
          requests.push({ at: clock(), hash: hash(JSON.stringify(request)) });
          return request;
        },
      });
    },
    emit(e) {
      if (e.type === "message_update" && e.assistantMessageEvent.type === "toolcall_end")
        calls.push({ path: e.assistantMessageEvent.toolCall.arguments.path, at: clock() });
      if (e.type === "message_end" && e.message.role === "assistant") {
        const { usage, stopReason } = e.message;
        turns.push({
          at: clock(),
          stop: stopReason,
          input: usage.input,
          output: usage.output,
          cached: usage.cacheRead,
        });
      }
    },
  });
  const end = clock();
  if (result.policy !== job.policy || result.fallback) throw Error("Unplanned policy fallback");
  const receipts = result.messages.filter((m) => m.role === "toolResult");
  const final = result.messages.at(-1);
  const answer =
    final?.role === "assistant"
      ? final.content
          .filter((c) => c.type === "text")
          .map((c) => c.text)
          .join("")
      : "";
  const receiptOK = receipts.map(
    (r, i) =>
      !r.isError &&
      r.content.length === 1 &&
      r.content[0].type === "text" &&
      r.content[0].text.trim() === String(s.values[i]),
  );
  const ok =
    turns.length === 2 &&
    turns[0].stop === "toolUse" &&
    turns[1].stop === "stop" &&
    receiptOK.length === job.width &&
    receiptOK.every(Boolean) &&
    reads.length === job.width &&
    new Set(reads.map((r) => r.file)).size === job.width &&
    matches(
      s,
      calls.map((c) => String(c.path)),
      answer,
    );
  return { ...job, start, end, requests, calls, reads, turns, receiptOK, answer, ok };
}

// Exclude process startup from all arms. Each lane has a resident scheduler, only C uses it.
async function collect(plan: Job[][], runners: PiRunner[] = []): Promise<void> {
  if (runners.length < plan[0].length)
    return withPiSession({}, (run) => collect(plan, [...runners, run]));
  for (const [wave, jobs] of plan.entries()) {
    const rows = await Promise.all(
      jobs.map(async (job, i) => {
        if (spacingMs && i) await delay(spacingMs * i);
        return trial(job, runners[i]);
      }),
    );
    await writeFile(join(folder, "wave-" + wave + ".json"), JSON.stringify(rows) + "\n", {
      flag: "wx",
    });
    console.log(
      wave + 1,
      "/",
      plan.length,
      "verified",
      rows.filter((r) => r.ok).length,
      "/",
      jobs.length,
      Math.round(clock() / 1e6),
      "s",
    );
    if (rows.some((r) => r.turns.some((t) => t.stop === "error" || t.stop === "aborted")))
      throw Error("Provider failure, see wave");
  }
}

const plan = values.smoke
  ? waves()
      .slice(0, 6)
      .map((w) => w.slice(0, 2).map((job) => ({ ...job, id: job.id + 1000 })))
  : waves();
const sources = Object.fromEntries(
  await Promise.all(
    [
      "live-plan.ts",
      "live.ts",
      "package-lock.json",
      "index.ts",
      "bridge.ts",
      "../../src/streampilot/pi_bridge.py",
      "live-plan.md",
      ...(values.stagger ? ["stagger.md"] : []),
    ].map(async (p) => [p, hash(await readFile(new URL(p, import.meta.url)))]),
  ),
);
await mkdir(folder);
await writeFile(
  join(folder, "manifest.json"),
  JSON.stringify({
    model,
    pi: VERSION,
    node: process.version,
    clock: "us",
    clients: values.smoke ? 2 : clients,
    spacingMs,
    sources,
    plan,
  }) + "\n",
  { flag: "wx" },
);
await collect(plan);
