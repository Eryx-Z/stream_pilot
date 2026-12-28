/** Offline schema check for eval/pi_asynctool_schema.py. Emit counts only. */
import { readFileSync } from "node:fs";
import { isDeepStrictEqual } from "node:util";
import { validateToolCall, type Tool, type ToolCall } from "@earendil-works/pi-ai";

type Turn = {
  raw: Pick<ToolCall, "name" | "arguments">[];
  stop: string;
  name: string | null;
  args: unknown;
};
type Fixture = { tools: Tool[]; calls: ToolCall[]; turns?: Turn[] };

function validate(tools: Tool[], call: ToolCall) {
  try {
    return validateToolCall(tools, call);
  } catch (error) {
    // Validation messages include arguments. Never print them.
    if (!(error instanceof Error && error.message.startsWith("Validation failed for tool ")))
      throw new Error("Unexpected Pi validator failure");
    return undefined;
  }
}

function audit({ tools, calls, turns }: Fixture, index: number) {
  const rejected: ToolCall[] = [];
  let coerced = 0;
  for (const call of calls) {
    const actual = validate(tools, call);
    if (actual === undefined) rejected.push(call);
    else if (!isDeepStrictEqual(actual, call.arguments)) coerced++;
  }
  if (!turns) return { calls: calls.length, rejected: rejected.length, coerced };

  const counts = {
    sessions: 1,
    turns: turns.length,
    dispatched: 0,
    finish_dispatched: 0,
    coerced: 0,
    rejected: 0,
    rejected_on_reference_tasks: 0,
    rejected_same_tool: 0,
    rejected_same_call: 0,
    unknown: 0,
    no_call: 0,
    multiple: 0,
    truncated: 0,
  };
  for (const [i, { raw, stop, name, args }] of turns.entries()) {
    const where = `line ${index + 1}, turn ${i + 1}`;
    if (
      !Array.isArray(raw) ||
      !["toolUse", "stop", "length"].includes(stop) ||
      raw.some((c) => typeof c?.name !== "string" || !Object.hasOwn(c, "arguments"))
    )
      throw new Error(`Invalid Pi record at ${where}`);
    if (stop === "length") counts.truncated++;
    else if (raw.length === 0) counts.no_call++;
    else if (raw.length > 1) counts.multiple++;
    else if (!tools.some((t) => t.name === raw[0].name)) counts.unknown++;
    else {
      const call: ToolCall = {
        type: "toolCall",
        id: String(i),
        name: raw[0].name,
        arguments: raw[0].arguments,
      };
      const actual = validate(tools, call);
      if (actual !== undefined) {
        if (name !== call.name || !isDeepStrictEqual(actual, args))
          throw new Error(`Pi dispatch mismatch at ${where}`);
        counts.dispatched++;
        if (name === "finish") counts.finish_dispatched++;
        if (!isDeepStrictEqual(actual, call.arguments)) counts.coerced++;
        continue;
      }
      counts.rejected++;
      const sameTool = rejected.filter((ref) => ref.name === call.name);
      if (rejected.length) counts.rejected_on_reference_tasks++;
      if (sameTool.length) counts.rejected_same_tool++;
      if (sameTool.some((ref) => isDeepStrictEqual(ref.arguments, call.arguments)))
        counts.rejected_same_call++;
    }
    if (name !== null || args !== null || i !== turns.length - 1)
      throw new Error(`Pi non-dispatch mismatch at ${where}`);
  }
  return counts;
}

const cases: Fixture[] = JSON.parse(readFileSync(0, "utf8"));
console.log(JSON.stringify(cases.map(audit)));
