import { strict as assert } from "node:assert";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { tmpdir } from "node:os";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { play } from "../asynctool-live.ts";

const first = {
  system: "One call per round.",
  user: "Read task t.",
  tools: [
    {
      name: "lookup",
      description: "Retrieve one value",
      parameters: {
        type: "object",
        properties: { task_id: { type: "string" }, key: { type: "integer" } },
        required: ["task_id", "key"],
      },
    },
  ],
  guidance: "",
};
const hash = (s: string) => createHash("sha256").update(s).digest("hex");
function call(index = 0, args = '{"task_id":"t","key":"4"}', name = "lookup") {
  return { index, id: "c" + index, type: "function", function: { name, arguments: args } };
}

// Feed the actual Pi Chat Completions parser, including the final usage-only chunk.
function reply(delta: object, reason = "tool_calls") {
  const data = (body: object) => "data: " + JSON.stringify(body) + "\n\n";
  const usage = {
    prompt_tokens: 100,
    prompt_tokens_details: { cached_tokens: 20 },
    completion_tokens: reason === "length" ? 1024 : 12,
  };
  return new Response(
    data({ choices: [{ index: 0, delta, finish_reason: null }] }) +
      data({ choices: [{ index: 0, delta: {}, finish_reason: reason }] }) +
      data({ choices: [], usage }) +
      "data: [DONE]\n\n",
    { headers: { "content-type": "text/event-stream" } },
  );
}

test("Pi keeps committed AsyncTool events and excludes vetoes and temporary guidance", async () => {
  const requests: string[] = [];
  const records: Record<string, unknown>[] = [];
  await play(
    first,
    async (row) => {
      records.push({ ...row });
      if (records.length === 1) return { event: null, guidance: "Choose another task" };
      if (records.length === 2) return { event: "waiting", guidance: "Pending t" };
      return { end: true };
    },
    async (url, init) => {
      assert.equal(String(url), "http://127.0.0.1:18086/v1/chat/completions");
      requests.push(String(init?.body));
      return reply({ tool_calls: [call(requests.length)] });
    },
  );
  assert.equal(records.length, 3);
  assert.equal(requests.length, 3);
  const [base, veto, accepted] = requests.map((r) => JSON.parse(r));
  assert.equal(base.parallel_tool_calls, false);
  assert.equal(base.tool_choice, "required");
  assert.equal(base.max_tokens, 1024);
  assert.equal(base.seed, 20261218);
  assert.equal(base.temperature, 0);
  assert.deepEqual(base.chat_template_kwargs, { enable_thinking: false });
  assert.deepEqual(base.messages, [
    { role: "system", content: first.system },
    { role: "user", content: first.user },
  ]);
  assert.deepEqual(veto.messages, [
    ...base.messages,
    { role: "user", content: "Choose another task" },
  ]);
  assert.equal(accepted.messages.length, 5);
  assert.equal(accepted.messages[2].tool_calls[0].id, "c2");
  assert.deepEqual(accepted.messages.slice(3), [
    { role: "tool", content: "waiting", tool_call_id: "c2" },
    { role: "user", content: "Pending t" },
  ]);
  assert.deepEqual(records[0], {
    name: "lookup",
    args: { task_id: "t", key: 4 },
    raw: [{ name: "lookup", arguments: { task_id: "t", key: "4" } }],
    input: 100,
    cached: 20,
    output: 12,
    stop: "toolUse",
    requestHash: hash(requests[0]),
    historyHash: hash(requests[0]),
  });
  assert.equal(records[1].historyHash, records[0].historyHash);
  assert.equal(records[1].requestHash, hash(requests[1]));
  assert.notEqual(records[2].historyHash, records[0].historyHash);
});

for (const [label, delta, reason, count] of [
  ["unknown tool", { tool_calls: [call(0, "{}", "unknown")] }, "tool_calls", 1],
  ["malformed arguments", { tool_calls: [call(0, "{invalid")] }, "tool_calls", 1],
  ["missing parameter", { tool_calls: [call(0, "{}")] }, "tool_calls", 1],
  ["multiple calls", { tool_calls: [call(), call(1)] }, "tool_calls", 2],
  ["truncation", { tool_calls: [call()] }, "length", 1],
  ["text", { content: "done" }, "stop", 0],
] as const) {
  test("Pi reports one invalid AsyncTool decision for " + label, async () => {
    const rows: object[] = [];
    await play(
      first,
      async (row) => {
        rows.push(row);
        return { end: true };
      },
      async () => reply(delta, reason),
    );
    assert.equal(rows.length, 1);
    const row = rows[0] as { name: unknown; args: unknown; raw: object[]; stop: string };
    assert.equal(row.name, null);
    assert.equal(row.args, null);
    assert.equal(row.raw.length, count);
    assert.equal(row.stop, reason === "tool_calls" ? "toolUse" : reason);
  });
}

test("Pi accepts a single validated tool call accompanied by text", async () => {
  const rows: object[] = [];
  await play(
    first,
    async (row) => {
      rows.push(row);
      return { end: true };
    },
    async () => reply({ content: "I will look it up.", tool_calls: [call()] }),
  );
  assert.equal(rows.length, 1);
  assert.equal((rows[0] as { name: string }).name, "lookup");
});

test("AsyncTool stops without retrying a model or simulator transport failure", async () => {
  let requests = 0;
  let records = 0;
  const exchange = async () => {
    records++;
    throw Error("Simulator disconnected");
  };
  await assert.rejects(
    play(first, exchange, async () => {
      requests++;
      return new Response("unavailable", { status: 503 });
    }),
  );
  assert.equal(requests, 1);
  assert.equal(records, 0);
  await assert.rejects(
    play(first, exchange, async () => reply({ tool_calls: [call()] })),
    /Simulator disconnected/,
  );
  assert.equal(records, 1);
});

test("AsyncTool accepts end immediately after the version handshake from any cwd", () => {
  const path = fileURLToPath(new URL("../asynctool-live.ts", import.meta.url));
  const child = spawnSync(process.execPath, [path, "--live"], {
    cwd: tmpdir(),
    input: '{"end":true}\n',
    encoding: "utf8",
    timeout: 5000,
  });
  assert.equal(child.status, 0, child.stderr);
  assert.equal(child.stdout, '{"ready":"1.10.0"}\n');
});
