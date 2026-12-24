import type { AssistantMessage, Context, ToolCall, ToolResultMessage } from "@earendil-works/pi-ai";
import type { AdaptivePrefill } from "./adaptive.ts";

export interface PiPrefill {
  /** Discard the response. Use the same provider, template and cache namespace as Pi. */
  warm: (context: Context, signal: AbortSignal) => Promise<void>;
  /** Skip short waits. Defaults to 10 ms. */
  delayMs?: number;
  /** Omit for the original timer-only policy. */
  adaptive?: AdaptivePrefill;
}

/** One best-effort preview per assistant message. Never publish a speculative receipt. */
export function prefillWindow(
  options: PiPrefill,
  parent: AbortSignal,
  context: Context,
  assistant: AssistantMessage,
  prefix: ToolCall[],
  receipt: (call: ToolCall) => ToolResultMessage | undefined,
  runningMs: (call: ToolCall) => number | undefined,
) {
  const controller = new AbortController();
  const signal = AbortSignal.any([parent, controller.signal]);
  const calls = assistant.content.filter((c) => c.type === "toolCall");
  const remaining = new Set(calls.map((c) => c.id));
  const adaptive = options.adaptive;
  function enoughTime() {
    if (!adaptive) return true;
    return prefix.some((call) => {
      const elapsed = runningMs(call);
      if (elapsed === undefined || !remaining.has(call.id)) return false;
      const ms = adaptive.remaining(call.name, elapsed);
      return ms > 0 && ms >= adaptive.minRemainingMs;
    });
  }
  let timer: ReturnType<typeof setTimeout> | undefined;
  let started = false;
  let measuring = false;
  let changed = false;
  function close() {
    clearTimeout(timer);
    controller.abort();
  }
  function check() {
    if (started || signal.aborted || timer || !prefix.length || remaining.size < 1) return;
    if (measuring) {
      changed = true;
      return;
    }
    timer = setTimeout(async () => {
      timer = undefined;
      if (signal.aborted) return;
      try {
        const results: ToolResultMessage[] = [];
        for (const call of prefix) {
          const result = receipt(call);
          if (!result) break;
          results.push(result);
        }
        if (!results.length || results.length === calls.length || !enoughTime()) return;
        const preview = structuredClone({
          ...context,
          tools: context.tools?.map(({ name, description, parameters }) => ({
            name,
            description,
            parameters,
          })),
          messages: [...context.messages, assistant, ...results],
        });
        if (adaptive) {
          measuring = true;
          const estimate = await adaptive.estimate(structuredClone(preview), signal);
          if (signal.aborted || changed || !enoughTime() || !adaptive.accepts(estimate)) return;
          // Revalidate the snapshot and permissions after asynchronous tokenization.
          for (const call of prefix.slice(0, results.length)) if (!receipt(call)) return;
        }
        started = true;
        void options.warm(preview, signal).catch(() => {});
      } catch {
        // Neither an unavailable snapshot nor provider errors may replace the formal Pi turn.
      } finally {
        measuring = false;
        if (changed) {
          changed = false;
          check();
        }
      }
    }, options.delayMs ?? 10);
  }
  check();
  return {
    check,
    close,
    finish(id: string) {
      remaining.delete(id);
      if (!remaining.size) close();
    },
  };
}
