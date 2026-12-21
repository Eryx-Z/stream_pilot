/** Optional compatibility check against a locally installed Pi Coding Agent SDK. */
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { dirname } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { runPi } from "./index.ts";
import { options, scripted } from "./test/fixture.ts";

const sdk = process.argv[2]
  ? pathToFileURL(process.argv[2]).href
  : "@earendil-works/pi-coding-agent";
const { createReadTool, convertToLlm, VERSION } = await import(sdk);
assert.equal(VERSION, "1.10.0");
const path = fileURLToPath(new URL("./package.json", import.meta.url));
const snapshot = await readFile(path);
const started = Promise.withResolvers<void>();
const trace: string[] = [];
const tool = createReadTool(dirname(path), {
  operations: {
    async access(absolute: string) {
      assert.equal(absolute, path);
    },
    async readFile(absolute: string) {
      assert.equal(absolute, path);
      trace.push("read");
      started.resolve();
      return Buffer.from(snapshot);
    },
  },
});
const stream = scripted(
  [
    { type: "toolCall", name: "read", id: "allowed", arguments: { path: "package.json" } },
    { type: "toolCall", name: "read", id: "blocked", arguments: { path: "other.txt" } },
  ],
  async () => {
    await started.promise;
    trace.push("done");
  },
);
const opts = options(tool, stream);
opts.config.convertToLlm = convertToLlm;
opts.reads!.allow = (_, args) => (args as { path: string }).path === "package.json";
const { policy, messages } = await runPi({ ...opts, signal: AbortSignal.timeout(5000) });
assert.equal(policy, "C");
assert.deepEqual(trace, ["read", "done"]);
const receipts = messages.filter((m) => m.role === "toolResult");
assert.deepEqual(
  receipts.map((m) => [m.toolCallId, m.isError]),
  [
    ["allowed", false],
    ["blocked", true],
  ],
);
const text = receipts[0].content[0];
assert.ok(text.type === "text" && text.text.trim() === snapshot.toString().trim());
console.log(
  "Pi Coding Agent",
  VERSION,
  "· one early read from an immutable snapshot · second path denied",
);
