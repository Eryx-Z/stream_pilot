import { strict as assert } from "node:assert";
import { test } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { AdaptivePrefill, runPi } from "../index.ts";
import { call, options, readTool, result, scripted } from "./fixture.ts";

const large = { inputTokens: 4489, stableTokens: 4478, cachedTokens: 0 };
function history() {
  const policy = new AdaptivePrefill({ blockSize: 2176, estimate: () => large });
  for (const ms of [1200, 1100, 1300]) policy.record("lookup", ms);
  return policy;
}

test("adaptive policy waits for three successful samples and forgets old timings", () => {
  const policy = new AdaptivePrefill({ blockSize: 2176, estimate: () => large });
  for (const ms of [NaN, -1, 1200, 1100]) policy.record("lookup", ms);
  assert.equal(policy.remaining("lookup", 0), 0);
  policy.record("lookup", 10000);
  assert.equal(policy.remaining("lookup", 240), 960);
  assert.equal(policy.remaining("lookup", 2000), 0);
  assert.equal(policy.remaining("different", 0), 0);
  for (let i = 0; i < 9; i++) policy.record("lookup", 50);
  assert.equal(policy.remaining("lookup", 20), 30);
});

test("skip unstable, already cached, oversized tails and malformed token estimates", () => {
  const p = history();
  assert.equal(p.accepts(large), true);
  for (const sample of [
    { inputTokens: 4357, stableTokens: 4346 },
    { inputTokens: 2176, stableTokens: 2170 },
    { cachedTokens: 4352 },
    { cachedTokens: 1 },
    { stableTokens: Infinity },
    { inputTokens: 5400 },
    { inputTokens: 4900, cachedTokens: 2176 },
  ])
    assert.equal(p.accepts({ ...large, ...sample }), false);
  assert.throws(() => new AdaptivePrefill({ blockSize: 0, estimate: () => large }), RangeError);
});

test("adaptive preview uses live dispatch times and does not publish estimated messages", async () => {
  const release = Promise.withResolvers<void>();
  const tool = readTool(async (id) => {
    if (id === "c2") await release.promise;
    return result(id);
  });
  const opts = options(tool, scripted([call(1), call(2)]));
  const adaptive = history();
  let size = 0;
  opts.prefill = {
    adaptive,
    delayMs: 0,
    async warm(context) {
      size = context.messages.filter((m) => m.role === "toolResult").length;
      release.resolve();
    },
  };
  const run = await runPi({ ...opts, signal: AbortSignal.timeout(4000) });
  assert.equal(size, 1);
  assert.equal(run.messages.filter((m) => m.role === "toolResult").length, 2);
  assert.equal(adaptive.remaining("lookup", 0), 1100);
});

test("an estimate cannot outlive the last tool or block an ordinary Pi turn", async () => {
  const release = Promise.withResolvers<void>();
  const finish = Promise.withResolvers<void>();
  let signal: AbortSignal | undefined;
  const adaptive = new AdaptivePrefill({
    blockSize: 2176,
    async estimate(_, s) {
      signal = s;
      release.resolve();
      await finish.promise;
      return large;
    },
  });
  for (let i = 0; i < 3; i++) adaptive.record("lookup", 2000);
  const tool = readTool(async (id) => {
    if (id === "c2") await release.promise;
    return result(id);
  });
  const opts = options(tool, scripted([call(1), call(2)]));
  let calls = 0;
  opts.prefill = {
    adaptive,
    delayMs: 0,
    async warm() {
      calls++;
    },
  };
  await runPi({ ...opts, signal: AbortSignal.timeout(4000) });
  assert.ok(signal?.aborted);
  finish.resolve();
  await wait(0);
  assert.equal(calls, 0);
});

test("skip estimation for cold and quick tools, and isolate estimator failures", async () => {
  for (const mode of ["cold", "quick", "failure", "unstable"]) {
    const release = Promise.withResolvers<void>();
    let estimates = 0,
      warms = 0;
    const policy = new AdaptivePrefill({
      blockSize: 2176,
      async estimate(preview) {
        estimates++;
        preview.messages.length = 0;
        release.resolve();
        if (mode === "failure") throw new Error("Tokenizer unavailable");
        return { ...large, stableTokens: 4200 };
      },
    });
    if (mode !== "cold")
      for (let i = 0; i < 3; i++) policy.record("lookup", mode === "quick" ? 25 : 2000);
    const tool = readTool(async (id) => {
      if (id === "c2") await Promise.race([wait(50), release.promise]);
      return result(id);
    });
    const opts = options(tool, scripted([call(1), call(2)]));
    opts.prefill = {
      adaptive: policy,
      delayMs: 0,
      async warm() {
        warms++;
      },
    };
    const run = await runPi(opts);
    assert.equal(warms, 0);
    assert.equal(estimates, mode === "cold" || mode === "quick" ? 0 : 1);
    assert.equal(run.messages.filter((m) => m.role === "toolResult").length, 2);
  }
});
