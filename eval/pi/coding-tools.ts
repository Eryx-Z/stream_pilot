/** Native Pi coding tools over an isolated in-memory copy of one repository slice. */
import type { AgentTool } from "@earendil-works/pi-agent-core";
import { createHash } from "node:crypto";
import type { ReadPolicy } from "./index.ts";

export interface CodingEvent {
  name: string;
  id: string;
  start: number;
  end: number;
  ok: boolean;
  argsHash: string;
  resultHash: string;
}

const root = "/repo";
const hash = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");

export async function codingTools(
  sdk: any,
  initial: Record<string, string>,
  writable: string[],
  record: (event: CodingEvent) => void,
) {
  const working = new Map<string, string>();
  for (const [path, content] of Object.entries(initial)) {
    if (!/^(?:[\w-][\w.-]*\/)*[\w-][\w.-]*$/.test(path) || typeof content !== "string")
      throw Error("Invalid task file");
    working.set(root + "/" + path, content);
  }
  const editable = new Set(writable.map((path) => root + "/" + path));
  for (const path of editable)
    if (!working.has(path)) throw Error("Editable file missing from task");

  let snapshot = new Map(working);
  let revision = 0;
  let changed = false;
  function permitted(args: unknown, write: boolean) {
    const path = (args as { path?: unknown } | null)?.path;
    if (typeof path !== "string") return false;
    const full = path.startsWith("/") ? path : root + "/" + path;
    return write ? editable.has(full) : snapshot.has(full);
  }

  // Check both the model spelling (before Pi tries any path variants) and
  // the exact resolved path handed to the native operations.
  function load(view: Map<string, string>, path: string) {
    const text = view.get(path);
    if (text === undefined) throw Error("File outside task");
    return Buffer.from(text);
  }
  async function writeFile(path: string, text: string) {
    if (!editable.has(path)) throw Error("File not editable");
    working.set(path, text);
    changed = true;
  }
  function instrument(tool: AgentTool<any>): AgentTool<any> {
    const name = tool.name;
    return {
      ...tool,
      async execute(id, args, signal, update) {
        const start = performance.now();
        const argsHash = hash(args);
        let ok = false;
        let resultHash = "";
        try {
          if (!permitted(args, name !== "read")) throw Error("Path not allowed for this tool");
          const result = await tool.execute(id, args, signal, update);
          ok = !result.isError;
          resultHash = hash(result.content);
          return result;
        } catch (error) {
          resultHash = hash(String(error));
          throw error;
        } finally {
          record({ name, id, start, end: performance.now(), ok, argsHash, resultHash });
        }
      },
    };
  }
  const read = instrument(
    sdk.createReadTool(root, {
      operations: {
        async access(path: string) {
          if (!snapshot.has(path)) throw Error("File outside task");
        },
        async readFile(path: string) {
          return load(snapshot, path);
        },
      },
    }),
  );
  const edit = instrument(
    sdk.createEditTool(root, {
      operations: {
        async access(path: string) {
          if (!editable.has(path)) throw Error("File not editable");
        },
        async readFile(path: string) {
          return load(working, path);
        },
        writeFile,
      },
    }),
  );
  const write = instrument(
    sdk.createWriteTool(root, {
      operations: { async mkdir() {}, writeFile },
    }),
  );
  const reads: ReadPolicy = {
    tools: [read],
    mixed: true,
    turnScoped: true,
    version: () => String(revision),
    allow: (tool, args) => tool === read && permitted(args, false),
  };
  return {
    tools: [read, edit, write],
    reads,
    // Call only from Pi's turn_end event, after delivery of all tool receipts.
    // Reads in the same turn always see the previous snapshot, even after a write.
    finishTurn() {
      if (!changed) return;
      snapshot = new Map(working);
      revision++;
      changed = false;
    },
    files() {
      return Object.fromEntries(
        [...snapshot].map(([path, text]) => [path.slice(root.length + 1), text]),
      );
    },
  };
}
