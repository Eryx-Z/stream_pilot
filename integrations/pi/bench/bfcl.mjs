// One isolated Pi conversation. Only declared BFCL methods cross the JSON pipe.
import { stream } from "@earendil-works/pi-ai/api/openai-responses";
import { createHash, randomUUID } from "node:crypto";
import { createInterface } from "node:readline";
import { withPiSession } from "../index.ts";

const model = {
  id: "Qwen/Qwen4-35B-A3B",
  name: "Qwen4",
  api: "openai-responses",
  provider: "vllm",
  baseUrl: "http://127.0.0.1:18086/v1",
  input: ["text"],
  reasoning: false,
  cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
  contextWindow: 65536,
  maxTokens: 1024,
};
const lines = createInterface({ input: process.stdin })[Symbol.asyncIterator]();
const send = (obj) => process.stdout.write(JSON.stringify(obj) + "\n");
const job = JSON.parse((await lines.next()).value);
const salt = randomUUID();
let turn,
  step,
  sequence = 0,
  streaming = false,
  started,
  first,
  failure;
const requests = [],
  messages = [],
  warm = [],
  pending = [];
const trajectory = createHash("sha256");
const native = new Set();
let queue = Promise.resolve();
const tools = job.tools.map((t) => ({
  ...t,
  label: t.name,
  async execute(callId, args) {
    const id = sequence++;
    send({ id, name: t.name, args, turn, step, early: streaming, scheduled: !native.has(callId) });
    const reply = queue.then(async () => {
      const response = JSON.parse((await lines.next()).value);
      if (response.id !== id) throw Error("Mismatched tool reply");
      return response.text;
    });
    queue = reply;
    return { content: [{ type: "text", text: await reply }], details: {} };
  },
}));
const reads = tools.filter((t) => job.reads.includes(t.name));
function generate(context, signal, preview = false) {
  return stream(model, context, {
    apiKey: "local",
    temperature: 0,
    toolChoice: "auto",
    cacheRetention: "none",
    maxTokens: preview ? 1 : model.maxTokens,
    signal,
    maxRetries: 0,
    timeoutMs: 90000,
    onPayload: (payload) => ({
      ...payload,
      // Pi otherwise raises small output budgets to 16. This local vLLM accepts one.
      ...(preview ? { max_output_tokens: 1 } : {}),
      seed: 20261218,
      parallel_tool_calls: true,
      cache_salt: salt,
      chat_template_kwargs: { enable_thinking: false },
    }),
  });
}
function usage({ usage: u, stopReason: stop }) {
  return {
    input: u.input + u.cacheRead + u.cacheWrite,
    cached: u.cacheRead,
    output: u.output,
    stop,
  };
}
await withPiSession({}, async (run) => {
  const start = performance.now();
  for (turn = 0; turn < job.questions.length; turn++) {
    step = -1;
    const prompts = [{ role: "user", content: job.questions[turn], timestamp: 0 }];
    if (!turn)
      prompts.unshift({
        role: "system",
        timestamp: 0,
        content:
          "Use the available tools to carry out the user's requests. Use tool results for dependent calls. Do not invent missing information. Ask for clarification if needed. Answer concisely.",
      });
    try {
      const result = await run({
        policy: job.arm,
        context: { messages, tools },
        prompts,
        config: { model, convertToLlm: (m) => m },
        reads: { mixed: true, tools: reads, version: () => salt, allow: () => true },
        prefill: {
          async warm(context, signal) {
            const work = generate(context, signal, true)
              .result()
              .then((r) => warm.push(usage(r)));
            pending.push(work);
            await work;
          },
        },
        streamFn: async (_, context, opts) => {
          if (++step >= 20) throw Error("step_limit");
          streaming = true;
          started = performance.now();
          first = undefined;
          if (job.probe && step === 0) {
            const { scripted } = await import("../test/fixture.ts");
            return scripted(
              tools.map(({ name }, index) => ({
                type: "toolCall",
                name,
                id: "call_" + index,
                arguments: {},
              })),
            )();
          }
          return generate(context, opts?.signal);
        },
        emit(e) {
          if (e.type === "tool_execution_start") native.add(e.toolCallId);
          if (e.type === "message_update" && /_delta$/.test(e.assistantMessageEvent.type))
            first ??= performance.now();
          if (e.type !== "message_end" || e.message.role !== "assistant") return;
          streaming = false;
          const msg = e.message;
          requests.push({
            turn,
            step,
            ...usage(msg),
            firstMs: first && Math.round(first - started),
          });
          trajectory.update(
            JSON.stringify(
              msg.content.map((c) => (c.type === "toolCall" ? [c.name, c.arguments] : c.text)),
            ),
          );
          if (["error", "aborted"].includes(msg.stopReason)) {
            failure = /context length|maximum context|too many tokens/i.test(msg.errorMessage)
              ? "context_limit"
              : msg.stopReason;
            console.error(msg.errorMessage?.slice(0, 200));
          }
        },
      });
      if (result.policy !== job.arm || result.fallback) throw Error("Unexpected fallback");
      messages.push(...result.messages);
      if (failure) break;
    } catch (e) {
      if (e.message !== "step_limit") throw e;
      failure = e.message;
      break;
    }
  }
  const ms = Math.round(performance.now() - start);
  await Promise.allSettled(pending);
  send({ done: true, ms, requests, warm, failure, trajectory: trajectory.digest("hex") });
});
process.stdin.destroy();
