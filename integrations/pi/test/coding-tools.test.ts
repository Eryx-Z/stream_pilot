import assert from "node:assert/strict";
import { test } from "node:test";
import { pathToFileURL } from "node:url";
import { codingTools, type CodingEvent } from "../coding-tools.ts";
import { runPi } from "../index.ts";
import { call, options, readTool, result, scripted } from "./fixture.ts";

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

// The coding SDK is an explicit dependency of the live benchmark, not of the bridge.
if (process.env.PI_CODING_SDK) {
  const sdk = await import(pathToFileURL(process.env.PI_CODING_SDK).href);
  assert.equal(sdk.VERSION, "1.10.0");
  const path = "src/model.py";
  const initial = { [path]: "x = 0\n", "docs.md": "read only" };
  test("native Pi operations only access the exact task files", async () => {
    const events: CodingEvent[] = [];
    const task = await codingTools(sdk, initial, [path], (e) => events.push(e));
    const [read, edit, write] = task.tools;
    for (const outside of ["../repo/src/model.py", "/etc/passwd", "src/missing.py", "docs.md"]) {
      if (outside !== "docs.md") {
        assert.equal(task.reads.allow(read, { path: outside }), false);
        await assert.rejects(read.execute("r", { path: outside }));
      }
      await assert.rejects(edit.execute("e", { path: outside, edits: [] }));
      await assert.rejects(write.execute("w", { path: outside, content: "x" }));
    }
    assert.ok(events.every((e) => !e.ok));
    await write.execute("w", { path: "/repo/" + path, content: "x = 2\n" });
    assert.deepEqual(task.files(), initial);
    task.finishTurn();
    assert.deepEqual(task.files(), { ...initial, [path]: "x = 2\n" });
    assert.equal(initial[path], "x = 0\n");
    assert.equal(task.reads.version(), "1");
    assert.equal(events.at(-1)?.ok, true);
    await assert.rejects(codingTools(sdk, { "../a": "" }, [], () => {}));
    await assert.rejects(codingTools(sdk, initial, ["missing"], () => {}));
  });

  for (const policy of ["B", "C"] as const) {
    test(policy + " native Pi read/edit/read sees stable text until turn_end", async () => {
      const events: CodingEvent[] = [];
      const task = await codingTools(sdk, initial, [path], (e) => events.push(e));
      const [read, edit] = task.tools;
      assert.equal(typeof edit.prepareArguments, "function");
      const opts = options(
        read,
        scripted([
          { ...call(1), name: "read", arguments: { path } },
          { ...call(2), name: "edit", arguments: { path, oldText: "x = 0", newText: "x = 1" } },
          { ...call(3), name: "read", arguments: { path } },
        ]),
      );
      opts.context.tools = task.tools;
      opts.reads = task.reads;
      opts.emit = (event) => {
        if (event.type === "turn_end") task.finishTurn();
      };
      const run = await runPi({ ...opts, policy, signal: AbortSignal.timeout(5000) });
      assert.equal(run.policy, policy);
      assert.equal(run.fallback, undefined);
      assert.deepEqual(task.files(), { ...initial, [path]: "x = 1\n" });
      assert.equal(events.length, 3);
      assert.ok(events.every((e) => e.ok && e.end >= e.start && e.resultHash.length === 64));
      const old = events.filter((e) => e.name === "read");
      assert.equal(old.length, 2);
      assert.equal(old[0].resultHash, old[1].resultHash);
      await read.execute("again", { path });
      assert.notEqual(old[0].resultHash, events.at(-1)?.resultHash);
    });
  }
}
