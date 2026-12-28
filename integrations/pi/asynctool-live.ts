/** One Pi loop per task. The Python parent owns the simulator, clock, guard and score. */
import { runAgentLoop, type AgentTool, type StreamFn } from "@earendil-works/pi-agent-core";
import type { AssistantMessage, Tool } from "@earendil-works/pi-ai";
import { stream } from "@earendil-works/pi-ai/api/openai-completions";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { createInterface } from "node:readline";

const model = {
  id: "Qwen/Qwen4-35B-A3B",
  name: "Qwen4",
  api: "openai-completions" as const,
  provider: "vllm",
  baseUrl: "http://127.0.0.1:18086/v1",
  input: ["text" as const],
  reasoning: false,
  cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
  contextWindow: 65536,
  maxTokens: 1024,
  compat: { maxTokensField: "max_tokens" as const, supportsStore: false },
};
type Start = { system: string; user: string; tools: Tool[]; guidance: string };
type Next = { event: string | null; guidance: string } | { end: true };
const hash = (obj: object) => createHash("sha256").update(JSON.stringify(obj)).digest("hex");

export async function play(
  first: Start,
  exchange: (proposal: object) => Promise<Next>,
  fetch: typeof globalThis.fetch,
) {
  let guidance = first.guidance;
  let requestHash = "";
  let historyHash = "";
  let turns = 0;
  let assistant: AssistantMessage;
  let pending: Promise<Next> | undefined;
  let veto = false;
  const infer: StreamFn = (_, transcript, options) => {
    if (++turns > 26) throw Error("Exceeded AsyncTool decision budget");
    return stream(model, transcript, {
      apiKey: "local",
      fetch,
      temperature: 0,
      maxTokens: model.maxTokens,
      toolChoice: "required",
      cacheRetention: "none",
      maxRetries: 0,
      timeoutMs: 120000,
      signal: options?.signal
        ? AbortSignal.any([options.signal, AbortSignal.timeout(120000)])
        : AbortSignal.timeout(120000),
      onPayload(payload) {
        const { messages } = payload as { messages: { role: string; content: unknown }[] };
        const body = {
          ...(payload as object),
          seed: 20261218,
          parallel_tool_calls: false,
          chat_template_kwargs: { enable_thinking: false },
        };
        requestHash = hash(body);
        if (guidance && (messages.at(-1)?.role !== "user" || messages.at(-1)?.content !== guidance))
          throw Error("Missing turn guidance");
        historyHash = guidance ? hash({ ...body, messages: messages.slice(0, -1) }) : requestHash;
        return body;
      },
    });
  };

  function proposal(name: string | null, args: unknown) {
    const { content, usage, stopReason: stop } = assistant;
    const raw = content
      .filter((c) => c.type === "toolCall")
      .map((c) => ({ name: c.name, arguments: c.arguments }));
    const input = usage.input + usage.cacheRead + usage.cacheWrite;
    if (
      !input ||
      input < 0 ||
      !Number.isInteger(input) ||
      !Number.isInteger(usage.output) ||
      usage.output < 0 ||
      usage.output > model.maxTokens
    )
      throw Error("Invalid Pi token usage");
    return {
      name,
      args,
      raw,
      stop,
      input,
      output: usage.output,
      cached: usage.cacheRead,
      requestHash,
      historyHash,
    };
  }

  const tools: AgentTool[] = first.tools.map(({ name, description, parameters }) => ({
    name,
    description,
    parameters,
    label: name,
    async execute(_id, args) {
      // Pi catches tool errors. Keep the promise so finishTurn also sees IPC failures.
      pending = exchange(proposal(name, args));
      const next = await pending;
      const text = "end" in next ? "" : (next.event ?? "");
      return { content: [{ type: "text", text }], details: {} };
    },
  }));
  await runAgentLoop(
    [
      { role: "system", content: first.system, timestamp: 0 },
      { role: "user", content: first.user, timestamp: 0 },
    ],
    { messages: [], tools },
    {
      model,
      convertToLlm: (messages) =>
        guidance ? [...messages, { role: "user", content: guidance, timestamp: 0 }] : messages,
      async beforeToolCall({ assistantMessage, toolCall }) {
        const calls = assistantMessage.content.filter((c) => c.type === "toolCall");
        if (calls.length !== 1 || !toolCall.id)
          return { block: true, reason: "Expected exactly one tool call" };
      },
      async finishTurn({ message }) {
        if (message.stopReason === "error" || message.stopReason === "aborted")
          throw Error(message.errorMessage || message.stopReason);
        // Missing, malformed, unknown, multiple and truncated calls never reach execute.
        const next = await (pending ?? exchange(proposal(null, null)));
        if ("end" in next && next.end) return { action: "end" };
        if (
          !pending ||
          !("event" in next) ||
          typeof next.guidance !== "string" ||
          (next.event !== null && typeof next.event !== "string")
        )
          throw Error("Unexpected simulator response");
        pending = undefined;
        guidance = next.guidance;
        veto = next.event === null;
      },
      async prepareNextTurn({ context }) {
        // The rejected proposal consumed one request but did not advance simulator time.
        if (veto) return { context: { ...context, messages: context.messages.slice(0, -2) } };
      },
    },
    (e) => {
      if (e.type === "message_end" && e.message.role === "assistant") assistant = e.message;
    },
    undefined,
    infer,
  );
}

function send(value: object) {
  process.stdout.write(JSON.stringify(value) + "\n");
}

async function main() {
  if (process.argv.length !== 3 || process.argv[2] !== "--live") throw Error("Require --live");
  for (const name of ["@earendil-works/pi-ai", "@earendil-works/pi-agent-core"]) {
    const file = new URL("../package.json", import.meta.resolve(name));
    if (JSON.parse(readFileSync(file, "utf8")).version !== "1.10.0")
      throw Error("Unexpected Pi version");
  }
  const input = createInterface({ input: process.stdin, crlfDelay: Infinity });
  const lines = input[Symbol.asyncIterator]();
  async function receive() {
    const line = await lines.next();
    if (line.done) throw Error("Simulator disconnected");
    return JSON.parse(line.value);
  }
  try {
    send({ ready: "1.10.0" });
    const first = await receive();
    if (first.end === true) return;
    await play(
      first,
      async (record) => {
        send(record);
        return receive();
      },
      (url, init) => globalThis.fetch(url, { ...init, redirect: "error" }),
    );
  } finally {
    input.close();
    process.stdin.pause();
  }
}

if (import.meta.main) {
  process.stdout.on("error", (error) => {
    if (error.code === "EPIPE") process.exit(0);
    throw error;
  });
  await main().catch((error) => {
    send({ error: String(error).slice(0, 1000) });
    process.exitCode = 1;
  });
}
