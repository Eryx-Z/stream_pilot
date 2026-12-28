import {
  runAgentLoop,
  type AgentContext,
  type AgentEventSink,
  type AgentLoopConfig,
  type AgentMessage,
  type AgentTool,
  type AgentToolResult,
  type StreamFn,
} from "@earendil-works/pi-agent-core";
import { type ToolCall, validateToolArguments } from "@earendil-works/pi-ai";
import { isDeepStrictEqual } from "node:util";
import { type Batch, type Scheduler, withScheduler } from "./bridge.ts";

type Tool = AgentTool<any>;
type Policy = "A" | "B" | "C";
export interface ReadPolicy {
  /** Explicitly trusted, side-effect-free, snapshot-bound reads. Identity matters. */
  tools: readonly Tool[];
  /** Opt in to read prefixes in catalogs that also contain native, unregistered tools. */
  mixed?: boolean;
  /** Opt in to replacing a mixed catalog's snapshot on delivery of Pi's turn_end. */
  turnScoped?: boolean;
  version: () => string;
  allow: (tool: Tool, validatedArgs: unknown) => boolean;
}
export interface PiOptions {
  policy: Policy;
  prompts: AgentMessage[];
  context: AgentContext;
  config: AgentLoopConfig;
  streamFn: StreamFn;
  reads?: ReadPolicy;
  emit?: AgentEventSink;
  signal?: AbortSignal;
  python?: string;
}
export interface PiRun {
  policy: Policy;
  fallback?: string;
  messages: AgentMessage[];
}

function fallbackReason({ config, context, reads }: PiOptions): string | undefined {
  const tools = context.tools ?? [];
  if (!["openai-responses", "anthropic-messages"].includes(config.model.api))
    return "unsupported-api";
  if (config.prepareNextTurn || config.prepareRequest || config.beforeToolCall)
    return "dynamic-hooks";
  if (tools.some((t) => t.executionMode === "sequential")) return "sequential";
  if (
    !tools.length ||
    !tools.some((t) => reads?.tools.includes(t)) ||
    // Only prefix reads bypass Pi's normal argument preparation. Native edits
    // behind the barrier keep their original compatibility shim and validation.
    tools.some((t) => (reads?.tools.includes(t) ? t.prepareArguments : !reads?.mixed)) ||
    new Set(tools.map((t) => t.name)).size !== tools.length
  )
    return "untrusted-catalog";
}

function allowed(reads: ReadPolicy, tool: Tool, args: unknown): boolean {
  try {
    return reads.tools.includes(tool) && reads.allow(tool, structuredClone(args)) === true;
  } catch {
    return false;
  }
}

type Entry = {
  call: ToolCall;
  index: number;
  tool: Tool;
  args: unknown;
  used?: boolean;
  outcome?: { result: AgentToolResult<any> } | { error: unknown };
};

type SessionOptions = Pick<PiOptions, "python" | "signal">;
export type PiRunner = (options: Omit<PiOptions, keyof SessionOptions>) => Promise<PiRun>;

export function runPi(options: PiOptions): Promise<PiRun> {
  return execute(options);
}

/** Amortize one child across serial Pi runs. Cancellation belongs to the session. */
export function withPiSession<T>(
  { python, signal }: SessionOptions,
  use: (run: PiRunner) => Promise<T>,
): Promise<T> {
  return withScheduler(python, signal, async (scheduler) => {
    let busy = false;
    let closed = false;
    return use(async (options) => {
      scheduler.signal.throwIfAborted();
      if (busy) throw new Error("Pi session already active");
      if (closed) throw new Error("Pi session closed after failure");
      if ("signal" in options || "python" in options)
        throw new Error("Set signal and python on withPiSession");
      busy = true;
      try {
        return await execute({ ...options, signal: scheduler.signal }, scheduler);
      } catch (error) {
        closed = true;
        throw error;
      } finally {
        busy = false;
      }
    });
  });
}

/** Pi alone mutates the transcript. Speculative outcomes stay private until Pi requests them. */
async function execute(options: PiOptions, resident?: Scheduler): Promise<PiRun> {
  const { context, prompts, reads, streamFn, signal, emit = () => {} } = options;
  if (typeof streamFn !== "function") throw new Error("An explicit Pi streamFn is required");
  if (!["A", "B", "C"].includes(options.policy)) throw new Error("Unknown Pi policy");
  signal?.throwIfAborted();
  const sequential = options.config.toolExecution === "sequential" && options.policy !== "A";
  const fallback = sequential
    ? "sequential"
    : options.policy === "C"
      ? fallbackReason(options)
      : undefined;
  const policy = sequential ? "A" : fallback ? "B" : options.policy;
  const config: AgentLoopConfig = {
    ...options.config,
    toolExecution: policy === "A" ? "sequential" : (options.config.toolExecution ?? "parallel"),
  };
  if (reads) {
    const before = config.beforeToolCall;
    config.beforeToolCall = async (check, abort) => {
      const decision = await before?.(check, abort);
      if (decision?.block) return decision;
      const tool = context.tools?.find((t) => t.name === check.toolCall.name);
      if (tool && reads.tools.includes(tool) && !allowed(reads, tool, check.args))
        return { block: true, reason: "Read denied" };
      return decision;
    };
  }
  if (policy !== "C" || !reads) {
    const messages = await runAgentLoop(prompts, context, config, emit, signal, streamFn);
    return { policy, fallback, messages };
  }

  // Capture identity before child startup or any callback can change the loadout.
  const registered = (context.tools ?? []).map((tool) => ({
    tool,
    read: reads.tools.includes(tool),
    execute: tool.execute,
    prepare: tool.prepareArguments,
    name: tool.name,
  }));
  const catalog = new Map(registered.map(({ tool, name }) => [name, tool]));
  const checkCatalog = () => {
    if (
      context.tools?.length !== registered.length ||
      registered.some(
        ({ tool, execute, prepare, name, read }, i) =>
          context.tools?.[i] !== tool ||
          read !== reads.tools.includes(tool) ||
          tool.name !== name ||
          tool.execute !== execute ||
          tool.executionMode === "sequential" ||
          tool.prepareArguments !== prepare,
      )
    )
      throw new Error("Pi tool catalog changed");
  };
  const scheduled = async ({ begin, signal: abort }: Scheduler): Promise<PiRun> => {
    checkCatalog();
    const entries = new Map<string, Entry>();
    let version: string;
    let batch: Batch | undefined;
    const checkVersion = () => {
      abort.throwIfAborted();
      checkCatalog();
      if (typeof version !== "string" || !version || version !== reads.version())
        throw new Error("Read snapshot changed");
    };
    const confirm = (entry: Entry | undefined) => {
      if (!entry?.used) return;
      checkVersion();
      if (!allowed(reads, entry.tool, entry.args)) throw new Error("Read permission revoked");
    };
    const propose = (raw: ToolCall, index: number) => {
      const tool = catalog.get(raw.name);
      if (
        !batch ||
        !tool ||
        !reads.tools.includes(tool) ||
        typeof raw.id !== "string" ||
        !raw.id ||
        raw.argumentsError !== undefined ||
        raw.namespace !== undefined
      )
        return;
      const existing = entries.get(raw.id);
      if (existing) {
        if (existing.index !== index || !isDeepStrictEqual(existing.call, raw))
          throw new Error("Conflicting Pi call");
        return;
      }
      const call = structuredClone(raw);
      let args: unknown;
      try {
        args = validateToolArguments(tool, structuredClone(call));
      } catch {
        return; // Pi reports validation errors in its normal order.
      }
      if (!allowed(reads, tool, args)) return;
      const entry: Entry = { call, index, tool, args };
      const accepted = batch.propose(async (scope) => {
        checkVersion();
        if (!allowed(reads, tool, args)) throw new Error("Read permission revoked");
        try {
          entry.outcome = { result: await tool.execute(call.id, structuredClone(args), scope) };
        } catch (error) {
          entry.outcome = { error };
        }
      });
      if (accepted) entries.set(call.id, entry);
    };

    const observe: AgentEventSink = async (event) => {
      abort.throwIfAborted();
      // Pi awaits hooks after execute() and buffers parallel receipts before publication.
      if (event.type === "tool_execution_end") {
        confirm(entries.get(event.toolCallId));
      }
      if (
        (event.type === "message_start" || event.type === "message_end") &&
        event.message.role === "toolResult"
      )
        confirm(entries.get(event.message.toolCallId));
      if (event.type === "turn_end" && reads.mixed && reads.turnScoped) {
        // All receipts have been delivered. A mixed-tool host may publish its
        // writes as a new snapshot in turn_end, before the next request.
        entries.forEach(confirm);
        entries.clear();
      }
      await emit(event);
      if (!batch) return;
      if (event.type === "message_update") {
        const update = event.assistantMessageEvent;
        if (
          update.type === "toolcall_end" &&
          update.partial.api === config.model.api &&
          isDeepStrictEqual(update.partial.content[update.contentIndex], update.toolCall)
        ) {
          // A write or an unconfirmed predecessor is a barrier, including missing stream events.
          if (
            !reads.mixed ||
            update.partial.content
              .slice(0, update.contentIndex)
              .every((c, i) => c.type !== "toolCall" || entries.get(c.id)?.index === i)
          )
            propose(update.toolCall, update.contentIndex);
        }
      }
      if (event.type !== "message_end" || event.message.role !== "assistant") return;
      const { content, stopReason } = event.message;
      if (stopReason !== "stop" && stopReason !== "toolUse") {
        await batch.end(false);
        entries.clear();
        if (
          (stopReason === "deferred" || stopReason === "pending") &&
          content.some((c) => c.type === "toolCall")
        )
          throw new Error("Unconfirmed deferred Pi calls");
      } else {
        const ids = content.filter((c) => c.type === "toolCall").map((c) => c.id);
        if (new Set(ids).size !== ids.length) throw new Error("Duplicate Pi call id");
        for (const entry of entries.values()) {
          if (!isDeepStrictEqual(content[entry.index], entry.call))
            throw new Error("Final Pi call changed");
        }
        if (reads.mixed && ids.slice(0, entries.size).some((id) => !entries.has(id)))
          throw new Error("Final Pi call order changed");
        await batch.end(true);
        if (entries.size) checkVersion();
      }
      batch = undefined;
    };

    const tools = [...catalog.values()].map(
      (tool): Tool => ({
        ...tool,
        async execute(id, args, signal, update) {
          checkCatalog();
          if (!reads.tools.includes(tool)) return tool.execute(id, args, signal, update);
          if (!allowed(reads, tool, args)) throw new Error("Read permission revoked");
          const entry = entries.get(id);
          if (!entry) return tool.execute(id, args, signal, update);
          checkVersion();
          if (entry.tool !== tool || !isDeepStrictEqual(args, entry.args) || !entry.outcome)
            throw new Error("Unconfirmed Pi read");
          entry.used = true;
          if ("error" in entry.outcome) throw entry.outcome.error;
          return entry.outcome.result;
        },
      }),
    );
    const stream: StreamFn = async (...args) => {
      entries.forEach(confirm);
      entries.clear();
      batch = await begin();
      checkCatalog();
      version = reads.version();
      return streamFn(...args);
    };
    try {
      const messages = await runAgentLoop(
        prompts,
        { ...context, tools },
        config,
        observe,
        abort,
        stream,
      );
      return { policy, messages };
    } finally {
      if (batch && !abort.aborted) await batch.end(false);
    }
  };
  return resident ? scheduled(resident) : withScheduler(options.python, signal, scheduled);
}
