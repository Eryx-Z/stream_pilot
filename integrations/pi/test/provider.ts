import type { StreamFn } from "@earendil-works/pi-agent-core";
import { stream as responses } from "@earendil-works/pi-ai/api/openai-responses";
import { stream as anthropic } from "@earendil-works/pi-ai/api/anthropic-messages";
import { stream as completions } from "@earendil-works/pi-ai/api/openai-completions";
import { model } from "./fixture.ts";

type Api = "openai-responses" | "anthropic-messages" | "openai-completions";
const data = (payload: object) => "data: " + JSON.stringify(payload) + "\n\n";
const event = (type: string, fields: object) => "event: " + type + "\n" + data({ type, ...fields });

function frames(api: Api, key: number) {
  const index = key - 1;
  const id = "c" + key;
  const name = "lookup";
  const args = JSON.stringify({ key });
  switch (api) {
    case "openai-responses": {
      const item = { type: "function_call", id: "fc_" + id, call_id: id, name, arguments: "" };
      return (
        event("response.output_item.added", { output_index: index, item }) +
        event("response.function_call_arguments.delta", { output_index: index, delta: args }) +
        event("response.output_item.done", {
          output_index: index,
          item: { ...item, arguments: args },
        })
      );
    }
    case "anthropic-messages":
      return (
        event("content_block_start", {
          index,
          content_block: { type: "tool_use", id, name, input: {} },
        }) +
        event("content_block_delta", {
          index,
          delta: { type: "input_json_delta", partial_json: args },
        }) +
        event("content_block_stop", { index })
      );
    case "openai-completions": {
      const fn = { index, id, type: "function", function: { name, arguments: args } };
      return data({
        id: "offline",
        choices: [{ index: 0, delta: { tool_calls: [fn] }, finish_reason: null }],
      });
    }
  }
}

function finish(api: Api, answer: boolean) {
  switch (api) {
    case "openai-responses":
      return (
        (answer
          ? event("response.output_item.done", {
              output_index: 0,
              item: {
                id: "msg",
                type: "message",
                role: "assistant",
                content: [{ type: "output_text", text: "done" }],
              },
            })
          : "") + event("response.completed", { response: { id: "offline", status: "completed" } })
      );
    case "anthropic-messages":
      return (
        (answer
          ? event("content_block_start", { index: 0, content_block: { type: "text", text: "" } }) +
            event("content_block_delta", {
              index: 0,
              delta: { type: "text_delta", text: "done" },
            }) +
            event("content_block_stop", { index: 0 })
          : "") +
        event("message_delta", {
          delta: { stop_reason: answer ? "end_turn" : "tool_use" },
          usage: { output_tokens: 3 },
        }) +
        event("message_stop", {})
      );
    case "openai-completions":
      return (
        data({
          id: "offline",
          choices: [
            {
              index: 0,
              delta: answer ? { content: "done" } : {},
              finish_reason: answer ? "stop" : "tool_calls",
            },
          ],
        }) + "data: [DONE]\n\n"
      );
  }
}

/** Real provider decoders. Their only transport returns two in-memory chunks, then an answer. */
export function offlineStream(api: Api, between: () => Promise<void>): StreamFn {
  let requests = 0;
  return (_, context, opts) => {
    if (++requests > 2) throw new Error("Unexpected extra request");
    const answer = requests === 2;
    const fetch: typeof globalThis.fetch = async () => {
      const body = new ReadableStream<Uint8Array>({
        async start(controller) {
          const push = (s: string) => controller.enqueue(new TextEncoder().encode(s));
          if (api === "anthropic-messages")
            push(
              event("message_start", {
                message: {
                  id: "msg",
                  model: model.id,
                  usage: { input_tokens: 1, output_tokens: 0 },
                },
              }),
            );
          if (!answer) {
            push(frames(api, 1));
            await between();
            push(frames(api, 2));
          }
          push(finish(api, answer));
          controller.close();
        },
      });
      return new Response(body, { headers: { "content-type": "text/event-stream" } });
    };
    const config = { apiKey: "offline", fetch, maxRetries: 0, signal: opts?.signal };
    switch (api) {
      case "openai-responses":
        return responses({ ...model, api }, context, config);
      case "anthropic-messages":
        return anthropic({ ...model, api }, context, config);
      case "openai-completions":
        return completions({ ...model, api }, context, config);
    }
  };
}
