import { strict as assert } from "node:assert";
import { test } from "node:test";
import { setImmediate } from "node:timers/promises";
import { runPi, withPiSession, type PiOptions } from "../index.ts";
import { call, options, readTool, result, scripted } from "./fixture.ts";

for (const policy of ["A", "B", "C"] as const) {
  test(
    policy + " uses Pi's transcript, executes each call once and preserves receipt order",
    async () => {
      const started = Promise.withResolvers<void>();
      const trace: string[] = [];
      let active = 0;
      let peak = 0;
      const tool = readTool(async (id) => {
        trace.push(id);
        started.resolve();
        peak = Math.max(peak, ++active);
        if (id === "c1") await setImmediate();
        active--;
        return result(id);
      });
      const stream = scripted([call(1), call(2)], async () => {
        // For C the provider cannot finish until the first real execution starts.
        if (policy === "C") await started.promise;
        trace.push("done");
      });
      const run = await runPi({
        ...options(tool, stream),
        policy,
        signal: AbortSignal.timeout(5000),
        python: policy === "C" ? undefined : "/unused",
      });
      assert.equal(run.policy, policy);
      assert.equal(trace.indexOf("c1") < trace.indexOf("done"), policy === "C");
      assert.deepEqual(
        trace.filter((x) => x !== "done"),
        ["c1", "c2"],
      );
      if (policy !== "C") assert.equal(peak, policy === "A" ? 1 : 2);
      const receipts = run.messages.filter((m) => m.role === "toolResult");
      assert.deepEqual(
        receipts.map((m) => m.toolCallId),
        ["c1", "c2"],
      );
      assert.deepEqual(
        receipts.map((m) => m.content),
        [result("c1").content, result("c2").content],
      );
      assert.ok(receipts.every((m) => !m.isError));
    },
  );
}

test("C enforces four slots, even when the stream ends with queued reads", async () => {
  const allBusy = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  let active = 0,
    peak = 0,
    started = 0;
  const tool = readTool(async (id) => {
    started++;
    peak = Math.max(peak, ++active);
    if (active === 4) allBusy.resolve();
    await release.promise;
    --active;
    return result(id);
  });
  const stream = scripted(
    Array.from({ length: 33 }, (_, i) => call(i)),
    async () => {
      await allBusy.promise;
    },
  );
  const opts = options(tool, stream);
  opts.emit = (event) => {
    if (event.type === "message_end" && event.message.role === "assistant") release.resolve();
  };
  const run = await runPi({ ...opts, signal: AbortSignal.timeout(5000) });
  assert.equal(peak, 4);
  assert.equal(started, 33);
  assert.equal(run.messages.filter((m) => m.role === "toolResult" && !m.isError).length, 33);
});

for (const policy of ["A", "B", "C"] as const) {
  test(policy + " enforces the same schema, permissions and once-only error path", async () => {
    const executed: string[] = [],
      finalized: string[] = [];
    const tool = readTool(async (id, args) => {
      executed.push(id);
      if (id === "c1") throw new Error("read failed");
      return result(typeof args.key);
    });
    const opts = options(
      tool,
      scripted([
        call(1),
        call(2),
        { ...call(3), arguments: {} },
        { ...call(4), arguments: { key: "4" } },
        { ...call(5), argumentsError: "broken json" },
        call(6),
      ]),
    );
    opts.reads!.allow = (_, args) => {
      const { key } = args as { key: number };
      if (key === 6) throw new Error("permission service unavailable");
      return key !== 2;
    };
    opts.config.afterToolCall = async ({ toolCall }) => {
      finalized.push(toolCall.id);
      return undefined;
    };
    const run = await runPi({ ...opts, policy });
    const receipts = run.messages.filter((m) => m.role === "toolResult");
    assert.deepEqual(executed, ["c1", "c4"]);
    assert.deepEqual(finalized, executed);
    assert.deepEqual(
      receipts.map((r) => r.isError),
      [true, true, true, false, true, true],
    );
    assert.deepEqual(receipts[3].content, result("number").content);
  });
}

test("unsafe catalogs, dynamic checks and unsupported APIs use native Pi without spawning Python", async () => {
  const cases: [string, (o: PiOptions) => void][] = [
    [
      "unsupported-api",
      (o) => {
        o.config.model = { ...o.config.model, api: "openai-completions" };
      },
    ],
    [
      "sequential",
      (o) => {
        o.context.tools![0].executionMode = "sequential";
      },
    ],
    [
      "untrusted-catalog",
      (o) => {
        o.context.tools!.push({ ...o.context.tools![0], name: "another" });
      },
    ],
    [
      "untrusted-catalog",
      (o) => {
        o.reads = undefined;
      },
    ],
    [
      "untrusted-catalog",
      (o) => {
        o.reads!.tools = [{ ...o.context.tools![0] }];
      },
    ],
    [
      "untrusted-catalog",
      (o) => {
        o.context.tools![0].prepareArguments = (args) => args;
      },
    ],
    [
      "dynamic-hooks",
      (o) => {
        o.config.prepareRequest = () => undefined;
      },
    ],
    [
      "dynamic-hooks",
      (o) => {
        o.config.prepareNextTurn = () => undefined;
      },
    ],
    [
      "dynamic-hooks",
      (o) => {
        o.config.beforeToolCall = async () => ({ block: true });
      },
    ],
  ];
  for (const [reason, change] of cases) {
    const trace: string[] = [];
    const tool = readTool(async (id) => {
      trace.push(id);
      return result(id);
    });
    const opts = options(
      tool,
      scripted([call(1)], async () => {
        trace.push("done");
      }),
    );
    change(opts);
    const run = await runPi({ ...opts, python: "/unused" });
    assert.equal(run.policy, "B");
    assert.equal(run.fallback, reason);
    assert.deepEqual(trace, opts.config.beforeToolCall ? ["done"] : ["done", "c1"]);
  }
});

for (const stopReason of ["length", "error", "aborted"] as const) {
  test(stopReason + " cancels pending reads and discards their results", async () => {
    const started = Promise.withResolvers<void>();
    let cancelled = 0;
    const tool = readTool(async (id, _, signal) => {
      started.resolve();
      await new Promise<void>((resolve) =>
        signal!.addEventListener("abort", () => resolve(), { once: true }),
      );
      cancelled++;
      return result("must never leak");
    });
    const stream = scripted([call(1)], async (reply) => {
      await started.promise;
      reply.stopReason = stopReason;
    });
    const run = await runPi({ ...options(tool, stream), signal: AbortSignal.timeout(5000) });
    assert.equal(cancelled, 1);
    assert.ok(!JSON.stringify(run.messages).includes("must never leak"));
    const errors = run.messages.filter((m) => m.role === "toolResult");
    assert.equal(errors.length, stopReason === "length" ? 1 : 0);
    assert.ok(errors.every((r) => r.isError));
  });
}

test("an external abort cancels the worker even if the provider never completes", async () => {
  const ctrl = new AbortController();
  let worker: AbortSignal | undefined;
  const tool = readTool(async (id, _, signal) => {
    worker = signal;
    ctrl.abort(new Error("changed goal"));
    return result(id);
  });
  const stream = scripted([call(1)], () => new Promise(() => {}));
  await assert.rejects(
    runPi({
      ...options(tool, stream),
      signal: AbortSignal.any([ctrl.signal, AbortSignal.timeout(5000)]),
    }),
    /changed goal/,
  );
  assert.equal(worker?.aborted, true);
});

test("failed scheduler startup cannot start the provider or silently run tools", async () => {
  let started = false;
  const tool = readTool(async (id) => result(id));
  const opts = options(tool, () => {
    started = true;
    throw new Error("unexpected inference");
  });
  await assert.rejects(runPi({ ...opts, python: "/missing-streampilot-python" }), /ENOENT/);
  assert.equal(started, false);
});

test("Pi may repeat an identical event but a read runs only once", async () => {
  let count = 0;
  const tool = readTool(async (id) => {
    count++;
    return result(id);
  });
  const c = call(1);
  const stream = scripted([c], async (partial, s) => {
    s.push({ type: "toolcall_end", contentIndex: 0, toolCall: structuredClone(c), partial });
  });
  await runPi(options(tool, stream));
  assert.equal(count, 1);
});

for (const change of ["version", "arguments", "deferred", "duplicate"] as const) {
  test(
    "C rejects a changed or ambiguous final response once dispatched (" + change + ")",
    async () => {
      const started = Promise.withResolvers<void>();
      let count = 0,
        published = 0,
        version = "1";
      const tool = readTool(async (id) => {
        count++;
        started.resolve();
        return result(id);
      });
      const stream = scripted([call(1)], async (reply) => {
        await started.promise;
        if (change === "version") version = "2";
        if (change === "arguments") reply.content[0] = { ...call(2), id: "c1" };
        if (change === "deferred") reply.stopReason = "deferred";
        if (change === "duplicate") reply.content.push(call(1));
      });
      const opts = options(tool, stream);
      opts.reads!.version = () => version;
      opts.emit = (e) => {
        if (e.type === "tool_execution_end") published++;
      };
      await assert.rejects(
        runPi({ ...opts, signal: AbortSignal.timeout(5000) }),
        /changed|Duplicate|Unconfirmed/,
      );
      assert.equal(count, 1);
      assert.equal(published, 0);
    },
  );
}

test("revocation during Pi parallel preparation suppresses earlier speculative results", async () => {
  let permitted = true;
  const tool = readTool(async (id) => result("secret " + id));
  const opts = options(tool, scripted([call(1), call(2)]));
  opts.reads!.allow = () => permitted;
  opts.emit = (e) => {
    if (e.type === "tool_execution_start" && e.toolCallId === "c2") permitted = false;
  };
  const run = await runPi(opts);
  const receipts = run.messages.filter((m) => m.role === "toolResult");
  assert.equal(receipts.length, 2);
  assert.ok(receipts.every((r) => r.isError));
  assert.ok(!JSON.stringify(run.messages).includes("secret"));
});

test("an explicitly sequential execution policy is preserved and reported", async () => {
  const opts = options(
    readTool(async (id) => result(id)),
    scripted([call(1)]),
  );
  opts.config.toolExecution = "sequential";
  const run = await runPi({ ...opts, python: "/unused" });
  assert.equal(run.policy, "A");
  assert.equal(run.fallback, "sequential");
});

test("one resident scheduler isolates runs, including reused call IDs and aborted responses", async () => {
  const trace: string[] = [];
  await withPiSession({ signal: AbortSignal.timeout(5000) }, async (run) => {
    for (const value of ["discard", "one", "two"]) {
      const started = Promise.withResolvers<void>();
      const tool = readTool(async () => {
        trace.push(value);
        started.resolve();
        return result(value);
      });
      const stream = scripted([call(1)], async (reply) => {
        await started.promise;
        if (value === "discard") reply.stopReason = "aborted";
      });
      const { messages } = await run(options(tool, stream));
      const receipts = messages.filter((m) => m.role === "toolResult");
      assert.deepEqual(
        receipts.map((m) => m.content),
        value === "discard" ? [] : [result(value).content],
      );
    }
  });
  assert.deepEqual(trace, ["discard", "one", "two"]);
});

test("a resident scheduler refuses overlapping runs and closes after an exception", async () => {
  const opts = options(
    readTool(async (id) => result(id)),
    scripted([call(1)]),
  );
  await withPiSession({}, async (run) => {
    const active = run(opts);
    await assert.rejects(run(opts), /already active/);
    await active;
    await assert.rejects(
      run({
        ...opts,
        streamFn: () => {
          throw new Error("provider failed");
        },
      }),
      /provider failed/,
    );
    await assert.rejects(run(opts), /closed/);
  });
});

test("a same-named replacement during startup cannot inherit the read grant", async () => {
  let replaced = false;
  const original = readTool(async (id) => result(id));
  const opts = options(original, scripted([call(1)]));
  const pending = runPi(opts);
  opts.context.tools![0] = readTool(async (id) => {
    replaced = true;
    return result(id);
  });
  await assert.rejects(pending, /catalog changed/);
  assert.equal(replaced, false);
});

test("a delta containing valid JSON cannot trigger early execution", async () => {
  const events: string[] = [];
  const tool = readTool(async (id) => {
    events.push(id);
    return result(id);
  });
  const stream = scripted([], async (partial, s) => {
    partial.content.push(call(1));
    s.push({ type: "toolcall_delta", partial, contentIndex: 0, delta: '{"key":1}' });
  });
  const opts = options(tool, stream);
  opts.emit = (e) => {
    if (e.type === "message_end" && e.message.role === "assistant") events.push("end");
  };
  await runPi(opts);
  assert.deepEqual(events, ["end", "c1", "end"]);
});

test("a snapshot invalidated inside the final Pi hook never reaches a receipt", async () => {
  let revision = "original";
  const opts = options(
    readTool(async () => result("private")),
    scripted([call(1)]),
  );
  opts.reads!.version = () => revision;
  opts.config.afterToolCall = async () => {
    await setImmediate();
    revision = "new";
    return undefined;
  };
  const events: string[] = [];
  opts.emit = (e) => {
    events.push(e.type);
  };
  await assert.rejects(runPi(opts), /snapshot changed/);
  assert.equal(events.includes("tool_execution_end"), false);
});
