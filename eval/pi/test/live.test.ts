import test from "node:test";
import assert from "node:assert/strict";
import { waves, snapshot, matches } from "../live-plan.ts";

test("each 32-client wave has distinct snapshots and all six conditions", () => {
  const runs = waves();
  assert.equal(runs.length, 24);
  const cases = new Map<number, Set<string>>();
  const slow = [0, 0, 0, 0];
  for (const jobs of runs) {
    assert.equal(jobs.length, 32);
    assert.equal(new Set(jobs.map((j) => j.id)).size, 32);
    assert.equal(new Set(jobs.map((j) => j.policy + j.profile)).size, 6);
    for (const j of jobs) {
      if (!cases.has(j.id)) cases.set(j.id, new Set());
      cases.get(j.id)!.add(j.policy + j.profile);
      const s = snapshot(j);
      assert.equal(s.paths.length, j.width);
      if (j.profile === "native") assert.ok(s.delays.every((ms) => ms === 0));
      if (j.profile === "skew" && j.policy === "C" && j.width === 4) slow[s.delays.indexOf(1200)]++;
    }
  }
  assert.equal(cases.size, 128);
  assert.deepEqual(slow, [24, 24, 24, 24]);
  for (const arms of cases.values()) assert.equal(arms.size, 6);
});

test("reject missing, reordered, duplicated and extra reads even with a correct answer", () => {
  const s = snapshot(waves()[0][0]);
  const correct = JSON.stringify(s.values);
  assert.ok(matches(s, s.paths, correct));
  assert.ok(!matches(s, s.paths.slice(1), correct));
  assert.ok(!matches(s, s.paths.toReversed(), correct));
  assert.ok(!matches(s, [...s.paths, s.paths[0]], correct));
  assert.ok(!matches(s, s.paths, JSON.stringify(s.values.toReversed())));
  assert.ok(!matches(s, s.paths, "not a result"));
});
