import type { AssistantMessage, Context, ToolCall, ToolResultMessage } from "@earendil-works/pi-ai";

export interface PiPrefill {
  /** Discard the response. Use the same provider, template and cache namespace as Pi. */
  warm: (context: Context, signal: AbortSignal) => Promise<void>;
  /** Skip short waits. Defaults to 10 ms. */
  delayMs?: number;
}

/** One best-effort preview per assistant message. Never publish a speculative receipt. */
export function prefillWindow(
  options: PiPrefill,
  parent: AbortSignal,
  context: Context,
  assistant: AssistantMessage,
  prefix: ToolCall[],
  receipt: (call: ToolCall) => ToolResultMessage | undefined,
) {
  const controller = new AbortController();
  const signal = AbortSignal.any([parent, controller.signal]);
  const remaining = new Set(
    assistant.content.filter((c) => c.type === "toolCall").map((c) => c.id),
  );
  let timer: ReturnType<typeof setTimeout> | undefined;
  let started = false;
  function close() {
    clearTimeout(timer);
    controller.abort();
  }
  function check() {
    if (started || signal.aborted || timer || !prefix.length || remaining.size < 1) return;
    timer = setTimeout(() => {
      timer = undefined;
      if (signal.aborted) return;
      try {
        const results: ToolResultMessage[] = [];
        for (const call of prefix) {
          const result = receipt(call);
          if (!result) break;
          results.push(result);
        }
        if (
          !results.length ||
          results.length === assistant.content.filter((c) => c.type === "toolCall").length
        )
          return;
        started = true;
        const preview = structuredClone({
          ...context,
          tools: context.tools?.map(({ name, description, parameters }) => ({
            name,
            description,
            parameters,
          })),
          messages: [...context.messages, assistant, ...results],
        });
        void options.warm(preview, signal).catch(() => {});
      } catch {
        // Neither an unavailable snapshot nor provider errors may replace the formal Pi turn.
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
