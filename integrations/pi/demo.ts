/** Paired offline run. No service, credentials, real model, or Pi user profile. */
import { strict as assert } from "node:assert";
import { setTimeout as delay } from "node:timers/promises";
import { runPi, withPiSession, type PiRunner } from "./index.ts";
import { options, readTool, result } from "./test/fixture.ts";
import { offlineStream } from "./test/provider.ts";

const durations = [140, 40];
const modes = ["A", "B", "C-cold", "C-warm"] as const;
async function trial(mode: (typeof modes)[number], gap: number, resident: PiRunner) {
  const policy = mode === "A" || mode === "B" ? mode : "C";
  const calls: number[] = [];
  const reads: { key: number; start: number; end: number }[] = [];
  const tool = readTool(async (_, { key }) => {
    const read = { key, start: now(), end: 0 };
    reads.push(read);
    await delay(durations[key - 1]);
    read.end = now();
    return result(String(key));
  });
  const stream = offlineStream("openai-responses", async () => {
    if (gap) await delay(gap);
  });
  const requests: number[] = [];
  const opts = options(tool, (...args) => {
    requests.push(now());
    return stream(...args);
  });
  const ends: number[] = [];
  opts.emit = (e) => {
    if (e.type === "message_update" && e.assistantMessageEvent.type === "toolcall_end")
      calls.push(now());
    if (e.type === "message_end" && e.message.role === "assistant") ends.push(now());
  };
  const start = performance.now();
  function now() {
    return performance.now() - start;
  }
  const run =
    mode === "C-warm"
      ? await resident(opts)
      : await runPi({ ...opts, policy, signal: AbortSignal.timeout(5000) });
  const wall = now();
  assert.equal(run.policy, policy);
  assert.deepEqual(
    reads.map((r) => r.key),
    [1, 2],
  );
  assert.equal(calls.length, 2);
  assert.equal(ends.length, 2);
  assert.equal(requests.length, 2);
  const receipts = run.messages.filter((m) => m.role === "toolResult");
  assert.deepEqual(
    receipts.map((m) => m.content),
    [result("1").content, result("2").content],
  );
  assert.ok(receipts.every((m) => !m.isError));
  assert.ok(reads.every((r) => r.end <= requests[1]));
  assert.ok(reads.every((r, i) => r.start >= calls[i]));
  if (policy !== "C") assert.ok(reads.every((r) => r.start >= ends[0]));
  if (policy === "A") assert.ok(reads[1].start >= reads[0].end);
  const answer = run.messages.at(-1);
  assert.ok(answer?.role === "assistant" && answer.stopReason === "stop");
  assert.equal(answer.content[0]?.type === "text" && answer.content[0].text, "done");
  return { mode, gap, requests, calls, ends, reads, wall };
}

function median(values: number[]) {
  const a = values.sort((a, b) => a - b);
  return Number(((a[Math.floor((a.length - 1) / 2)] + a[Math.floor(a.length / 2)]) / 2).toFixed(2));
}
const opened = performance.now();
const { startup, trials } = await withPiSession(
  { signal: AbortSignal.timeout(120000) },
  async (resident) => {
    const startup = performance.now() - opened;
    const trials = [];
    // Rotate initial position and direction so each mode runs twice in each position.
    for (let pair = 0; pair < 8; pair++) {
      for (const gap of pair % 2 ? [0, 120] : [120, 0]) {
        for (let i = 0; i < 4; i++) {
          const mode = modes[(pair + (pair < 4 ? i : -i)) % 4];
          trials.push({ pair, ...(await trial(mode, gap, resident)) });
        }
      }
    }
    return { startup, trials };
  },
);
const rows = [];
for (const gap of [120, 0]) {
  for (const mode of modes) {
    const runs = trials.filter((r) => r.mode === mode && r.gap === gap);
    const baseline = trials.filter((r) => r.mode === "B" && r.gap === gap);
    rows.push({
      gap,
      mode,
      n: runs.length,
      setup: median(runs.map((r) => r.requests[0])),
      dispatch: median(runs.map((r) => r.reads[0].start - r.calls[0])),
      early: median(runs.map((r) => Math.max(0, r.ends[0] - r.reads[0].start))),
      wall: median(runs.map((r) => r.wall)),
      savedVsB: median(runs.map((r, i) => baseline[i].wall - r.wall)),
    });
  }
}
if (process.argv.includes("--json")) {
  console.log(
    JSON.stringify({
      unit: "ms",
      api: "openai-responses",
      node: process.version,
      durations,
      startup,
      rows,
      trials,
    }),
  );
} else {
  console.log(
    "Pi SDK · offline Responses SSE · paired medians in ms · resident Python startup",
    startup.toFixed(2),
    "ms (once)",
  );
  console.table(rows);
  console.log(
    "setup = run to first stream, dispatch = first toolcall_end to execute, early = lead over message_end",
  );
  console.log("savedVsB = median paired time saved vs native parallel Pi. Positive is faster.");
}
