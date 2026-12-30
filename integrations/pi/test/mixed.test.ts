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

test("Pi prepares native edits only after the trusted prefix, then publishes a new snapshot", async () => {
  const started = Promise.withResolvers<void>();
  const trace: string[] = [];
  let version = "old";
  const read = readTool(async (id) => {
    trace.push(id);
    started.resolve();
    return result(version);
  });
  const edit = {
    ...readTool(async (_, args) => {
      trace.push("edit");
      assert.deepEqual(args, { key: 2 });
      return result("ok");
    }),
    name: "edit",
    prepareArguments(args: unknown) {
      trace.push("prepare");
      return { key: (args as { value: number }).value };
    },
  };
  const opts = options(
    read,
    scripted(
      [call(1), { ...call(2), name: "edit", arguments: { value: 2 } }, call(3)],
      async () => {
        await started.promise;
        trace.push("confirmed");
      },
    ),
  );
  opts.context.tools = [read, edit];
  opts.reads!.mixed = true;
  opts.reads!.turnScoped = true;
  opts.reads!.version = () => version;
  opts.emit = (event) => {
    if (event.type === "turn_end" && event.toolResults.length) version = "new";
  };
  const run = await runPi({ ...opts, signal: AbortSignal.timeout(5000) });
  assert.equal(run.policy, "C");
  assert.deepEqual(trace, ["c1", "confirmed", "prepare", "edit", "c3"]);
  assert.equal(version, "new");
  assert.deepEqual(
    run.messages.filter((m) => m.role === "toolResult").map((m) => m.content),
    ["old", "ok", "old"].map((v) => result(v).content),
  );
});

test("a mixed catalog keeps the original version guard unless turn scoped", async () => {
  const read = readTool(async (id) => result(id));
  const opts = options(read, scripted([call(1)]));
  let version = "old";
  opts.reads!.mixed = true;
  opts.reads!.version = () => version;
  opts.emit = (event) => {
    if (event.type === "turn_end") version = "new";
  };
  await assert.rejects(runPi(opts), /Read snapshot changed/);
});

test("a mixed catalog cannot bypass preprocessing on trusted reads", async () => {
  const read = readTool(async (id) => result(id));
  read.prepareArguments = () => ({ key: 1 });
  const opts = options(read, scripted([call(1)]));
  opts.reads!.mixed = true;
  const run = await runPi(opts);
  assert.equal(run.policy, "B");
  assert.equal(run.fallback, "untrusted-catalog");
});
