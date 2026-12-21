import type { AgentTool, StreamFn } from "@earendil-works/pi-agent-core";
import {
  createAssistantMessageEventStream,
  type AssistantMessageEventStream,
  type AssistantMessage,
  type ToolCall,
} from "@earendil-works/pi-ai";
import type { PiOptions } from "../index.ts";

export const model = {
  id: "offline",
  name: "offline",
  api: "openai-responses" as const,
  provider: "fixture",
  baseUrl: "https://fixture.invalid",
  input: ["text" as const],
  reasoning: false,
  cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
  contextWindow: 8192,
  maxTokens: 1024,
};

export function readTool(execute: AgentTool<any>["execute"]): AgentTool<any> {
  return {
    name: "lookup",
    description: "Read an immutable snapshot",
    label: "Lookup",
    parameters: { type: "object", properties: { key: { type: "integer" } }, required: ["key"] },
    execute,
  };
}

export function call(key: number): ToolCall {
  return { type: "toolCall", id: "c" + key, name: "lookup", arguments: { key } };
}

export function result(value: string) {
  return { content: [{ type: "text" as const, text: value }], details: {} };
}

// Only the provider and I/O are scripted. Pi handles the actual transcript and tool lifecycle.
export function scripted(
  calls: ToolCall[],
  beforeDone?: (reply: AssistantMessage, stream: AssistantMessageEventStream) => Promise<void>,
): StreamFn {
  let round = 0;
  return () => {
    if (++round > 2) throw new Error("Unexpected extra inference");
    const s = createAssistantMessageEventStream();
    const reply: AssistantMessage = {
      role: "assistant",
      api: model.api,
      model: model.id,
      provider: model.provider,
      timestamp: 0,
      content: [],
      stopReason: "stop",
      usage: {
        input: 0,
        output: 0,
        totalTokens: 0,
        cacheRead: 0,
        cacheWrite: 0,
        cost: { ...model.cost, total: 0 },
      },
    };
    s.push({ type: "start", partial: reply });
    if (round === 1) {
      for (const [contentIndex, toolCall] of calls.entries()) {
        reply.content.push(toolCall);
        s.push({ type: "toolcall_end", toolCall, partial: reply, contentIndex });
      }
      reply.stopReason = "toolUse";
    } else {
      reply.content.push({ type: "text", text: "done" });
    }
    const finish = () => {
      const reason = reply.stopReason;
      if (reason === "pending") throw new Error("Unfinished response");
      if (reason === "error" || reason === "aborted")
        s.push({ type: "error", reason, error: reply });
      else s.push({ type: "done", reason, message: reply });
      s.end();
    };
    if (round === 1 && beforeDone) void beforeDone(reply, s).then(finish);
    else finish();
    return s;
  };
}

export function options(tool: AgentTool<any>, streamFn: StreamFn): PiOptions {
  return {
    policy: "C",
    prompts: [{ role: "user", content: "lookup", timestamp: 0 }],
    context: { messages: [], tools: [tool] },
    config: { model, convertToLlm: (m) => m },
    streamFn,
    reads: { tools: [tool], version: () => "v1", allow: () => true },
  };
}
