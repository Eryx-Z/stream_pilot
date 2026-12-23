// Fixed tool plan, real Pi loop and one live output token per inference.
import { stream } from "@earendil-works/pi-ai/api/openai-responses";
import { createHash, randomUUID } from "node:crypto";
import { createInterface } from "node:readline";
import { setTimeout as wait } from "node:timers/promises";
import { withPiSession } from "../index.ts";
import { result, scripted } from "../test/fixture.ts";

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

function usage(msg) {
  const u = msg.usage;
  if (msg.stopReason === "error") throw Error(msg.errorMessage);
  return {
    input: u.input + u.cacheRead + u.cacheWrite,
    cached: u.cacheRead,
    output: u.output,
    stop: msg.stopReason,
  };
}

async function trial(run, { count, delay, tokens, enabled }) {
  const salt = randomUUID();
  const finishes = [],
    pending = [];
  const padding = " Padding.".repeat(tokens / 2);
  const tools = Array.from({ length: count }, (_, i) => ({
    name: "lookup_" + i,
    label: "Lookup",
    description: "Read an immutable record.",
    parameters: { type: "object", properties: {} },
    async execute() {
      if (i === count - 1 && delay) await wait(delay);
      finishes[i] = elapsed();
      return result("Record " + i + (i ? "" : padding));
    },
  }));
  const plan = scripted(
    tools.map(({ name }, i) => ({
      type: "toolCall",
      name,
      id: "call_" + i,
      arguments: {},
    })),
  );
  let step = 0,
    hash,
    formal,
    firstMs,
    warm,
    formalStart;
  function generate(context, signal, preview) {
    return stream(model, context, {
      apiKey: "local",
      temperature: 0,
      toolChoice: "none",
      cacheRetention: "none",
      signal,
      maxRetries: 0,
      timeoutMs: 30000,
      onPayload(payload) {
        const body = {
          ...payload,
          max_output_tokens: 1,
          seed: 20261218,
          parallel_tool_calls: true,
          chat_template_kwargs: { enable_thinking: false },
        };
        if (!preview) hash = createHash("sha256").update(JSON.stringify(body)).digest("hex");
        return { ...body, cache_salt: salt };
      },
    });
  }
  const start = performance.now();
  const elapsed = () => Math.round((performance.now() - start) * 100) / 100;
  const response = await run({
    policy: "C",
    context: { messages: [], tools },
    prompts: [
      { role: "user", content: "Read all records. Reply only with the digit 7.", timestamp: 0 },
    ],
    config: { model, convertToLlm: (m) => m },
    reads: { mixed: true, tools, version: () => salt, allow: () => true },
    prefill: enabled
      ? {
          async warm(context, signal) {
            warm = { start: elapsed() };
            const task = generate(context, signal, true)
              .result()
              .then((msg) => {
                Object.assign(warm, usage(msg), { end: elapsed() });
              });
            pending.push(task);
            await task;
          },
        }
      : undefined,
    streamFn: async (_, context, opts) => {
      if (++step === 1) return plan();
      if (step !== 2) throw Error("Unexpected extra inference");
      formalStart = elapsed();
      return generate(context, opts?.signal, false);
    },
    emit(e) {
      if (step !== 2) return;
      if (e.type === "message_update" && /_delta$/.test(e.assistantMessageEvent.type))
        firstMs ??= elapsed();
      if (e.type === "message_end" && e.message.role === "assistant") {
        formal = { ...usage(e.message), text: e.message.content.map((c) => c.text).join("") };
      }
    },
  });
  const ms = elapsed();
  await Promise.all(pending);
  if (
    response.policy !== "C" ||
    response.fallback ||
    finishes.length !== count ||
    !hash ||
    formal?.output !== 1 ||
    pending.length > 1
  )
    throw Error("Invalid trial " + JSON.stringify({ formal, finishes, hash }));
  return { ms, finishes, formalStart, firstMs, formal, hash, warm };
}

await withPiSession({}, async (run) => {
  for await (const line of createInterface({ input: process.stdin })) {
    const row = await trial(run, JSON.parse(line));
    process.stdout.write(JSON.stringify(row) + "\n");
  }
});
