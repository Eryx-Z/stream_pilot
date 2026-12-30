import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import {
  correctAnswer,
  matches,
  orderedTask,
  verifyWorkflow,
  workflowTools,
  type WorkflowEvent,
  type WorkflowTask,
} from "../workflow-tools.ts";

const targets = [
  "check",
  "agent/native.py:NativeProtocol",
  "agent/jsonl.py:JsonlProtocol",
  "sdk.py:ProposalProtocol",
];
const task: WorkflowTask = {
  id: 0,
  prompt: "Targets: " + targets.join(", "),
  targets,
  values: [39, 37, 70, 32],
  tests: [],
  snapshot: "e046d5f",
};

test("moving the test suite preserves each source result and changes both required orders", () => {
  const last = orderedTask(task, "last");
  assert.deepEqual(last.targets, [...targets.slice(1), "check"]);
  assert.deepEqual(last.values, [37, 70, 32, 39]);
  assert.equal(last.prompt, "Targets: " + last.targets.join(", "));
  assert.deepEqual(orderedTask(last, "first"), task);
  const answer = JSON.stringify(last.values);
  assert.ok(matches(last, last.targets, answer));
  assert.ok(correctAnswer(last, answer));
  assert.ok(!matches(last, task.targets, answer));
  assert.ok(!matches(last, last.targets, JSON.stringify(task.values)));
  assert.ok(!matches(last, [...last.targets, "check"], answer));
  assert.ok(!correctAnswer(last, "ok " + answer));
  assert.ok(!correctAnswer(last, JSON.stringify(last.values.map(String))));
});

test("only the four exact labels are authorized, no command or test selector input", async () => {
  const events: WorkflowEvent[] = [];
  const { tools, reads } = workflowTools("/unused", task, (e) => events.push(e));
  const [tool] = tools;
  for (const target of targets) assert.ok(reads.allow(tool, { target }));
  assert.ok(!reads.allow({ ...tool }, { target: "check" }));
  for (const args of [
    {},
    { target: "check", options: ["--collect-only"] },
    { target: "tests/test_pi_bridge.py" },
    { target: "../sdk.py:ProposalProtocol" },
    { target: "check;pwd" },
    { target: ["check"] },
  ]) {
    assert.ok(!reads.allow(tool, args));
    await assert.rejects(tool.execute("x", args), /Unknown inspection target/);
  }
  assert.equal(events.length, 0);
});

const root = process.env.PI_WORKFLOW_ROOT;
if (root) {
  // Requires the prepared Git snapshot, Linux user namespaces and the project venv.
  test("all frozen workflows run real checks and independent lookups without changing the source", async () => {
    const tasks = await verifyWorkflow(root);
    assert.deepEqual(
      tasks.map((t) => t.id),
      Array.from({ length: 16 }, (_, i) => i),
    );
    for (let lane = 0; lane < tasks.length; lane += 4) {
      await Promise.all(
        tasks.slice(lane, lane + 4).map(async (base) => {
          const job = orderedTask(base, base.id % 2 ? "last" : "first");
          assert.ok(job.prompt.endsWith(job.targets.join(", ")));
          const events: WorkflowEvent[] = [];
          const { tools } = workflowTools(root, job, (e) => events.push(e));
          const values = await Promise.all(
            job.targets.map(async (target, i) => {
              const id = String(i);
              const { content } = await tools[0].execute(id, { target });
              const event = events.find((e) => e.id === id);
              assert.ok(event?.ok && event.end >= event.start);
              assert.equal(event.target, target);
              assert.equal(
                event.resultHash,
                createHash("sha256").update(JSON.stringify(content)).digest("hex"),
              );
              assert.deepEqual(content, [{ type: "text", text: String(event.value) }]);
              return event.value;
            }),
          );
          assert.deepEqual(values, job.values);
        }),
      );
    }
    assert.deepEqual(await verifyWorkflow(root), tasks);
  });
}
