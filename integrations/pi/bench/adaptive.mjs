// Live Pi replay on a fixed checkout. Only the tool plan is scripted.
import { stream } from "@earendil-works/pi-ai/api/openai-responses";
import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createInterface } from "node:readline";
import { promisify } from "node:util";
import { AdaptivePrefill, runPi } from "../index.ts";
import { result, scripted } from "../test/fixture.ts";

const execute = promisify(execFile);
const modules = ["runtime", "session", "adapters", "responses", "monitor", "progress"];
const files = modules.map((m) => "tests/test_agent_" + m + ".py");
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
  maxTokens: 32,
};

async function check(name, target, signal) {
  if (name === "search") {
    const { stdout } = await execute(
      "python",
      [
        "-c",
        "import sys,pathlib;print(sum(sys.argv[1] in pathlib.Path(p).read_text() for p in sys.argv[2:]))",
        target,
        ...files,
      ],
      { signal, timeout: 10000 },
    );
    return stdout.trim() === "1" ? "FOUND" : "MISSING";
  }
  const { stdout } = await execute(
    "python",
    ["-m", "pytest", "-q", "-p", "no:cacheprovider", ...files],
    { signal, timeout: 30000 },
  );
  if (!/228 passed\b/.test(stdout)) throw Error("Unexpected pytest result: " + stdout.slice(-200));
  return "PASS";
}

async function read({ module, target }, scenario) {
  const file = files[modules.indexOf(module)];
  const source = await readFile(file, "utf8");
  const lines = source.split("\n");
  const index = lines.findIndex((line) => line.includes("def " + target + "("));
  if (index < 0) throw Error("Test not found");
  let text = source;
  if (scenario === "brief") text = lines.slice(index, index + 12).join("\n");
  else if (scenario !== "file") {
    const companion = module === "adapters" ? "native" : module;
    text += "\n" + (await readFile("src/streampilot/agent/" + companion + ".py", "utf8"));
  }
  return text + "\nTest " + target + " starts on line " + (index + 1) + ".";
}

// This adapter covers a single Responses turn with two calls and one missing result.
// Pi fills that result with a placeholder. Reserve its entire template suffix.
async function estimate(preview, signal) {
  const messages = preview.messages.filter((m) => m.role !== "system" || m.content);
  const [user, assistant, receipt] = messages;
  const calls = assistant.content.map((c) => ({
    id: c.id,
    type: "function",
    function: { name: c.name, arguments: JSON.stringify(c.arguments) },
  }));
  if (messages.length !== 3 || calls.length !== 2) throw Error("Unsupported preview");
  const body = {
    model: model.id,
    tools: (preview.tools ?? preview.messages[0].toolsAdded).map((t) => ({
      type: "function",
      function: t,
    })),
    messages: [
      { role: "user", content: user.content },
      { role: "assistant", content: "", tool_calls: calls },
      { role: "tool", tool_call_id: calls[0].id, content: receipt.content[0].text },
      { role: "tool", tool_call_id: calls[1].id, content: "No result provided" },
    ],
    add_generation_prompt: true,
    chat_template_kwargs: { enable_thinking: false },
  };
  const r = await fetch("http://127.0.0.1:18086/tokenize", {
    method: "POST",
    body: JSON.stringify(body),
    headers: { "Content-Type": "application/json" },
    signal,
  });
  if (!r.ok) throw Error("Tokenizer failed");
  const { count } = await r.json();
  return { inputTokens: count, stableTokens: count - 32, cachedTokens: 0 };
}

let current;
const adaptive = new AdaptivePrefill({
  blockSize: 2176,
  minRemainingMs: 500,
  maxExtraFraction: 0.15,
  async estimate(preview, signal) {
    const log = current;
    log.measured = true;
    try {
      const size = await estimate(preview, signal);
      log.size = size;
      log.accepts = adaptive.accepts(size);
      return size;
    } catch (error) {
      log.measureError = signal.aborted ? "aborted" : String(error);
      throw error;
    }
  },
});

async function phase(job, subject, cancel, previous, salt) {
  const checkName = job.scenario === "search" ? "search" : "pytest";
  const controller = new AbortController();
  const log = { module: subject.module };
  current = log;
  const started = performance.now();
  const elapsed = () => Math.round((performance.now() - started) * 100) / 100;
  const pending = [];
  let timer,
    step = 0;
  const tools = ["read", checkName].map((name) => ({
    name,
    label: name,
    description:
      name === "read"
        ? "Read the requested regression test and its line."
        : "Check the regression suite.",
    parameters: { type: "object", properties: {} },
    async execute(_, __, signal) {
      const start = elapsed();
      if (cancel && name === checkName)
        timer = setTimeout(() => {
          log.edited = elapsed();
          controller.abort();
        }, 150);
      const value =
        name === "read"
          ? await read(subject, job.scenario)
          : await check(name, subject.target, signal);
      log[name] = elapsed() - start;
      return result(value);
    },
  }));
  const plan = scripted(
    tools.map(({ name }, i) => ({ type: "toolCall", name, id: "call_" + i, arguments: {} })),
  );
  const prompt =
    (previous ? "I first requested " + previous.target + ". Correction: ignore that test. " : "") +
    "Find " +
    subject.target +
    " in tests/test_agent_" +
    subject.module +
    ".py and " +
    (checkName === "search" ? "search for it across the suite" : "run the test suite") +
    ". Return only the check status and the test definition line separated by a comma, e.g. " +
    (checkName === "search" ? "FOUND" : "PASS") +
    ",25.";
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
          max_output_tokens: preview ? 1 : 24,
          seed: 20261218,
          parallel_tool_calls: true,
          chat_template_kwargs: { enable_thinking: false },
        };
        if (!preview) log.hash = createHash("sha256").update(JSON.stringify(body)).digest("hex");
        return { ...body, cache_salt: salt };
      },
    });
  }
  try {
    const response = await runPi({
      policy: "C",
      signal: controller.signal,
      context: { messages: [], tools },
      prompts: [{ role: "user", content: prompt, timestamp: 0 }],
      config: { model, convertToLlm: (m) => m },
      reads: { mixed: true, tools, version: () => salt, allow: () => true },
      prefill:
        job.arm === "A"
          ? undefined
          : {
              adaptive: job.arm === "C" ? adaptive : undefined,
              async warm(context, signal) {
                log.warm = { start: elapsed() };
                const task = generate(context, signal, true)
                  .result()
                  .then((msg) => {
                    if (msg.stopReason === "error") throw Error(msg.errorMessage);
                    log.warm = { ...log.warm, ...usage(msg), end: elapsed() };
                  });
                pending.push(task);
                await task;
              },
            },
      streamFn: async (_, context, opts) => {
        if (++step === 1) return plan();
        if (step !== 2 || cancel) throw Error("Unexpected formal request");
        log.formalStart = elapsed();
        return generate(context, opts?.signal, false);
      },
      emit(e) {
        if (step !== 2) return;
        if (e.type === "message_end" && e.message.role === "assistant") {
          if (["error", "aborted"].includes(e.message.stopReason))
            throw Error(e.message.errorMessage);
          log.formal = {
            ...usage(e.message),
            text: e.message.content
              .map((c) => c.text)
              .join("")
              .trim(),
          };
        }
      },
    });
    if (
      cancel ||
      response.policy !== "C" ||
      response.fallback ||
      !log.formal ||
      !log.hash ||
      response.messages.filter((m) => m.role === "toolResult" && !m.isError).length !== 2
    )
      throw Error("Unexpected Pi turn " + JSON.stringify(log));
  } catch (e) {
    if (!cancel || !controller.signal.aborted || log.formal || e.name !== "AbortError") throw e;
  } finally {
    clearTimeout(timer);
  }
  log.ms = elapsed();
  await Promise.all(pending);
  return log;
}

function usage(msg) {
  const u = msg.usage;
  return {
    input: u.input + u.cacheRead + u.cacheWrite,
    cached: u.cacheRead,
    output: u.output,
    stop: msg.stopReason,
  };
}

for await (const line of createInterface({ input: process.stdin })) {
  const job = JSON.parse(line);
  if (job.calibrate) {
    const times = {};
    for (const name of ["search", "pytest"]) {
      const start = performance.now();
      await check(name, job.subject.target);
      times[name] = performance.now() - start;
      adaptive.record(name, times[name]);
    }
    console.log(JSON.stringify(times));
    continue;
  }
  const salt = randomUUID();
  const start = performance.now();
  const old = job.previous ? await phase(job, job.previous, true, undefined, salt) : undefined;
  const final = await phase(job, job.subject, false, job.previous, salt);
  const ms = performance.now() - start;
  console.log(JSON.stringify({ old, final, ms }));
}
