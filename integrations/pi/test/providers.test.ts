import { strict as assert } from "node:assert";
import { test } from "node:test";
import { runPi } from "../index.ts";
import { options, readTool, result } from "./fixture.ts";
import { offlineStream } from "./provider.ts";

for (const api of ["openai-responses", "anthropic-messages", "openai-completions"] as const) {
  test(
    api + " uses Pi's native SSE parser and only overlaps at an authoritative boundary",
    async () => {
      const started = Promise.withResolvers<void>();
      const trace: string[] = [];
      const tool = readTool(async (_, { key }) => {
        trace.push("read" + key);
        started.resolve();
        return result(String(key));
      });
      const early = api !== "openai-completions";
      const stream = offlineStream(api, async () => {
        if (early) await started.promise;
        trace.push("second frame");
      });
      const opts = options(tool, stream);
      opts.config.model = { ...opts.config.model, api };
      opts.emit = (e) => {
        if (e.type === "message_update" && e.assistantMessageEvent.type === "toolcall_end")
          trace.push("end");
        if (e.type === "message_end" && e.message.role === "assistant") trace.push("eos");
      };
      const run = await runPi({ ...opts, signal: AbortSignal.timeout(5000) });
      assert.equal(run.policy, early ? "C" : "B");
      const receipts = run.messages.filter((r) => r.role === "toolResult");
      assert.deepEqual(
        receipts.map((m) => m.content),
        [result("1").content, result("2").content],
      );
      const answer = run.messages.at(-1);
      assert.ok(answer?.role === "assistant" && answer.stopReason === "stop");
      assert.deepEqual(answer.content[0]?.type === "text" && answer.content[0].text, "done");
      if (early) {
        // The second read may race message_end. Its own toolcall_end must always come first.
        assert.deepEqual(trace.slice(0, 4), ["end", "read1", "second frame", "end"]);
        assert.deepEqual(trace.slice(4).sort(), ["eos", "eos", "read2"]);
      } else {
        assert.deepEqual(trace, ["second frame", "end", "end", "eos", "read1", "read2", "eos"]);
      }
    },
  );
}
