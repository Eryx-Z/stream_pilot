/** Real pytest selections and definition lookups on a single frozen checkout. */
import type { AgentTool } from "@earendil-works/pi-agent-core";
import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual, promisify } from "node:util";
import type { ReadPolicy } from "./index.ts";

export type WorkflowTask = {
  id: number;
  prompt: string;
  targets: string[];
  values: number[];
  tests: string[];
  snapshot: string;
};
export type WorkflowEvent = {
  id: string;
  name: string;
  target: string;
  start: number;
  end: number;
  ok: boolean;
  value: number | null;
  argsHash: string;
  resultHash: string;
};

const run = promisify(execFile);
const prepare = fileURLToPath(new URL("../../eval/pi_workflow/prepare.py", import.meta.url));
const hash = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");

export async function verifyWorkflow(root: string): Promise<WorkflowTask[]> {
  await run("python3", ["-IB", prepare, "--verify", root]);
  return JSON.parse(await readFile(join(root, "jobs.json"), "utf8"));
}

export function orderedTask(task: WorkflowTask, slow: "first" | "last"): WorkflowTask {
  const sources = task.targets.filter((t) => t !== "check");
  const targets = slow === "first" ? ["check", ...sources] : [...sources, "check"];
  const values = targets.map((t) => task.values[task.targets.indexOf(t)]);
  const prompt = task.prompt.replace(task.targets.join(", "), targets.join(", "));
  return { ...task, targets, values, prompt };
}

export function correctAnswer(task: WorkflowTask, answer: string) {
  try {
    return isDeepStrictEqual(JSON.parse(answer), task.values);
  } catch {
    return false;
  }
}

export function matches(task: WorkflowTask, targets: string[], answer: string) {
  return isDeepStrictEqual(targets, task.targets) && correctAnswer(task, answer);
}

async function inspect(root: string, index: number, target: string, signal?: AbortSignal) {
  if (target === "check") {
    const { stdout } = await run(
      "python3",
      ["-IB", prepare, "--run", String(index), "--root", root],
      { signal, timeout: 14000 },
    );
    if (!/^[1-9]\d*\n$/.test(stdout)) throw Error("Missing pytest count");
    return Number(stdout);
  }
  // Independent of the Python AST oracle. Only accept simple module and symbol names.
  if (!/^(?:\w+\/)*\w+\.py:\w+$/.test(target)) throw Error("Invalid lookup");
  const [path, name] = target.split(":");
  const file = await readFile(join(root, "source/src/streampilot", path), {
    encoding: "utf8",
    signal,
  });
  const lines = file.split("\n");
  const pattern = new RegExp("^(?:class|def|async def) " + name + "\\b");
  const line = lines.findIndex((s) => pattern.test(s));
  if (line < 0) throw Error("Definition not found");
  return line + 1;
}

// The model can only select one of four labels. It cannot alter the command,
// pytest selectors, writable directories, file paths or environment.
export function workflowTools(
  root: string,
  task: WorkflowTask,
  record: (e: WorkflowEvent) => void,
) {
  const allowed = new Set(task.targets);
  function permitted(args: unknown): args is { target: string } {
    return (
      typeof args === "object" &&
      args !== null &&
      Object.keys(args).length === 1 &&
      "target" in args &&
      typeof args.target === "string" &&
      allowed.has(args.target)
    );
  }
  const tool: AgentTool<any> = {
    name: "inspect",
    label: "Inspect",
    description:
      "Return one integer. check runs the task's pytest suite and returns the passing count. module.py:symbol returns the definition line number.",
    parameters: {
      type: "object",
      properties: { target: { type: "string", description: "One exact target from the request." } },
      required: ["target"],
      additionalProperties: false,
    },
    async execute(id, args, signal) {
      if (!permitted(args)) throw Error("Unknown inspection target");
      const start = performance.now();
      const { target } = args;
      let value: number | null = null;
      let resultHash = "";
      try {
        signal?.throwIfAborted();
        value = await inspect(root, task.id, target, signal);
        const content = [{ type: "text" as const, text: String(value) }];
        resultHash = hash(content);
        return { content, details: undefined };
      } catch (error) {
        resultHash = hash(String(error));
        // Never leak host paths, command arguments or test output into a request.
        throw Error("Inspection failed", { cause: error });
      } finally {
        record({
          name: tool.name,
          id,
          target,
          start,
          end: performance.now(),
          ok: value !== null,
          value,
          argsHash: hash(args),
          resultHash,
        });
      }
    },
  };
  const reads: ReadPolicy = {
    tools: [tool],
    allow: (candidate, args) => candidate === tool && permitted(args),
    version: () => task.snapshot,
  };
  return { tools: [tool], reads };
}
