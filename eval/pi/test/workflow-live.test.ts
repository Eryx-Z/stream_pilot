import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { withPiSession } from "../../../integrations/pi/index.ts";
import { prepareTrial, workflowPlan } from "../workflow-live.ts";
import type { WorkflowTask } from "../workflow-tools.ts";
import { result } from "../../../integrations/pi/test/fixture.ts";

test("workflow balances same-arm waves and reverses the order on the second visit", () => {
  const plan = workflowPlan(false);
  assert.equal(plan.length, 80);
  assert.equal(plan.flatMap((w) => w.ids).length, 128);
  assert.equal(workflowPlan(true).flatMap((w) => w.ids).length, 10);
  for (const load of [1, 4]) {
    const waves = plan.filter((w) => w.load === load);
    const first = waves.slice(0, waves.length / 2);
    const last = waves.slice(first.length);
    assert.deepEqual(
      first.filter((_, i) => !(i % 2)).flatMap((w) => w.ids),
      Array.from({ length: 16 }, (_, i) => i),
    );
    for (const [i, w] of first.entries()) {
      assert.equal(w.slow, "first");
      assert.equal(w.ids.length, load);
      const opposite = w.arm === "B" ? "C" : "B";
      assert.deepEqual(first[i ^ 1], { ...w, arm: opposite });
      assert.deepEqual(last[i], { ...w, arm: opposite, round: 1, slow: "last" });
    }
  }
});

const hash = (x: unknown) => createHash("sha256").update(JSON.stringify(x)).digest("hex");
const task: WorkflowTask = {
  id: 0,
  prompt: "Inspect all four.",
  targets: ["check", "a.py:f", "b.py:g", "c.py:h"],
  values: [39, 3, 10, 4],
  tests: [],
  snapshot: "offline",
};

function event(type: string, fields: object) {
  return "event: " + type + "\ndata: " + JSON.stringify({ type, ...fields }) + "\n\n";
}

// Exercise both real Pi loops and the provider parser. The HTTP transport is fully local.
async function simulate(arm: "B" | "C", badTarget = false) {
  const firstStarted = Promise.withResolvers<void>();
  const allStarted = Promise.withResolvers<void>();
  const targets = [...task.targets];
  if (badTarget) [targets[1], targets[2]] = [targets[2], targets[1]];
  let requests = 0;
  let active = 0;
  const trial = prepareTrial(
    task,
    { round: 0, slow: "first", load: 1, ids: [0], arm },
    (messages) => messages,
    (record) => {
      const tool = {
        name: "inspect",
        label: "inspect",
        description: "inspect all four",
        parameters: {
          type: "object" as const,
          properties: { target: { type: "string" } },
          required: ["target"],
        },
        async execute(id: string, { target }: { target: string }) {
          const start = performance.now();
          if (target === "check") firstStarted.resolve();
          // A serial baseline cannot clear this barrier.
          if (++active === 4) allStarted.resolve();
          await allStarted.promise;
          const value = task.values[task.targets.indexOf(target)];
          const output = result(String(value));
          record({
            name: "inspect",
            id,
            start,
            end: performance.now(),
            ok: true,
            target,
            value,
            argsHash: hash({ target }),
            resultHash: hash(output.content),
          });
          return output;
        },
      };
      return { tools: [tool], reads: { tools: [tool], version: () => "v1", allow: () => true } };
    },
    async (url, init) => {
      assert.equal(String(url), "http://127.0.0.1:18086/v1/responses");
      const body = JSON.parse(String(init?.body));
      assert.equal(body.parallel_tool_calls, true);
      assert.equal(body.temperature, 0);
      assert.equal(body.max_output_tokens, 512);
      const first = ++requests === 1;
      assert.equal(body.tool_choice, first ? "auto" : "none");
      const sse = new ReadableStream<Uint8Array>({
        async start(controller) {
          function send(type: string, fields: object) {
            controller.enqueue(new TextEncoder().encode(event(type, fields)));
          }
          if (first) {
            for (const [i, target] of targets.entries()) {
              const item = {
                type: "function_call",
                id: "fc_" + i,
                call_id: "c" + i,
                name: "inspect",
                arguments: "",
              };
              const args = JSON.stringify({ target });
              send("response.output_item.added", { output_index: i, item });
              send("response.function_call_arguments.delta", { output_index: i, delta: args });
              send("response.output_item.done", {
                output_index: i,
                item: { ...item, arguments: args },
              });
              if (i === 0 && arm === "C") await firstStarted.promise;
            }
          } else {
            send("response.output_item.done", {
              output_index: 0,
              item: {
                id: "msg",
                type: "message",
                role: "assistant",
                content: [{ type: "output_text", text: JSON.stringify(task.values) }],
              },
            });
          }
          send("response.completed", {
            response: {
              id: "offline",
              status: "completed",
              usage: {
                input_tokens: 100,
                output_tokens: 12,
                total_tokens: 112,
                input_tokens_details: { cached_tokens: 30 },
              },
            },
          });
          controller.close();
        },
      });
      return new Response(sse, { headers: { "content-type": "text/event-stream" } });
    },
  );
  return arm === "B" ? trial() : withPiSession({ signal: AbortSignal.timeout(5000) }, trial);
}

test(
  "native Pi runs four tools concurrently without a bridge, C starts during the stream",
  { timeout: 10000 },
  async () => {
    const baseline = await simulate("B");
    const candidate = await simulate("C");
    assert.equal(baseline.requests[0].hash, candidate.requests[0].hash);
    for (const row of [baseline, candidate]) {
      assert.equal(row.ok, true);
      assert.equal(row.requests.length, 2);
      assert.equal(row.turns[0].input, 100);
      assert.equal(row.turns[0].cached, 30);
      assert.equal(row.turns[0].output, 12);
      assert.equal(row.receipts.length, 4);
      assert.ok(row.tools.every((t) => t.end <= row.requests[1].at));
      assert.ok(
        Math.max(...row.tools.map((t) => t.start)) <= Math.min(...row.tools.map((t) => t.end)),
      );
    }
    assert.equal(baseline.firstEarlyMs, 0);
    assert.ok(candidate.earlyMs > 0);
    const mismatch = await simulate("B", true);
    assert.equal(mismatch.answerOK, true);
    assert.equal(mismatch.ok, false);
  },
);
