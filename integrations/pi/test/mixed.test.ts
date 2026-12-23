import { strict as assert } from "node:assert";
import { test } from "node:test";
import { runPi } from "../index.ts";
import { call, options, readTool, result, scripted } from "./fixture.ts";

test("only the trusted read prefix may run before the mixed batch is confirmed", async () => {
  const started = Promise.withResolvers<void>();
  const trace: string[] = [];
  let value = "old";
  const read = readTool(async (id) => {
    trace.push(id);
    started.resolve();
    return result(value);
  });
  const write = {
    ...readTool(async () => {
      trace.push("write");
      value = "new";
      return result("ok");
    }),
    name: "update",
  };
  const opts = options(
    read,
    scripted([call(1), { ...call(2), name: "update" }, call(3)], async () => {
      await started.promise;
      trace.push("done");
    }),
  );
  opts.context.tools = [read, write];
  opts.reads!.mixed = true;
  const run = await runPi({ ...opts, signal: AbortSignal.timeout(5000) });
  assert.equal(run.policy, "C");
  assert.deepEqual(trace, ["c1", "done", "write", "c3"]);
  assert.deepEqual(
    run.messages.filter((m) => m.role === "toolResult").map((m) => m.content),
    ["old", "ok", "new"].map((v) => result(v).content),
  );
});

test("an invalid native write stays in Pi validation and blocks early reads after it", async () => {
  let confirmed = false;
  let calls = 0;
  const read = readTool(async () => {
    assert.ok(confirmed);
    calls++;
    return result("ok");
  });
  const write = { ...read, name: "update" };
  const opts = options(read, scripted([{ ...call(1), name: "update", arguments: {} }, call(2)]));
  opts.context.tools = [read, write];
  opts.reads!.mixed = true;
  opts.emit = (e) => {
    if (e.type === "tool_execution_start") confirmed = true;
  };
  const run = await runPi(opts);
  assert.equal(calls, 1);
  assert.deepEqual(
    run.messages.filter((m) => m.role === "toolResult").map((m) => m.isError),
    [true, false],
  );
});

test("prefill only sees the contiguous approved prefix and cannot change Pi history", async () => {
  const release = Promise.withResolvers<void>();
  let signal: AbortSignal | undefined;
  const seen: string[] = [];
  let assistantCount = 0;
  const read = readTool(async (id) => {
    if (id === "c2") await release.promise;
    return result(id);
  });
  const opts = options(read, scripted([call(1), call(2), call(3)]));
  opts.prefill = {
    delayMs: 0,
    async warm(context, abort) {
      signal = abort;
      assistantCount = context.messages.filter((m) => m.role === "assistant").length;
      for (const m of context.messages) if (m.role === "toolResult") seen.push(m.toolCallId);
      context.messages.length = 0;
      release.resolve();
      throw new Error("provider unavailable");
    },
  };
  const run = await runPi({ ...opts, signal: AbortSignal.timeout(5000) });
  assert.deepEqual(seen, ["c1"]);
  assert.equal(assistantCount, 1);
  assert.ok(signal?.aborted);
  assert.deepEqual(
    run.messages.filter((m) => m.role === "toolResult").map((m) => m.toolCallId),
    ["c1", "c2", "c3"],
  );
});

test("fast batches and result transformers skip preview", async () => {
  for (const transform of [false, true]) {
    const read = readTool(async (id) => result(id));
    const opts = options(read, scripted([call(1), call(2)]));
    if (transform) opts.config.afterToolCall = async () => undefined;
    let previews = 0;
    opts.prefill = {
      delayMs: transform ? 0 : 100,
      async warm() {
        previews++;
      },
    };
    await runPi(opts);
    assert.equal(previews, 0);
  }
});
