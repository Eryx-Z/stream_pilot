import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";

const pythonPath = fileURLToPath(new URL("../../.venv/bin/python", import.meta.url));
const hello = { type: "ready", version: 1, slots: 4, limit: 32 };
type Job = (signal: AbortSignal) => Promise<void>;
export type Batch = {
  propose: (job: Job) => boolean;
  end: (commit: boolean) => Promise<void>;
};
export type Scheduler = { begin: () => Promise<Batch>; signal: AbortSignal };

/** One child per scope. Only scheduling controls and integer tickets cross the boundary. */
export async function withScheduler<T>(
  python: string = pythonPath,
  external: AbortSignal | undefined,
  run: (scheduler: Scheduler) => Promise<T>,
): Promise<T> {
  external?.throwIfAborted();
  const child = spawn(python, ["-I", "-u", "-m", "streampilot.pi_bridge"], {
    stdio: ["pipe", "pipe", "ignore"],
    env: { PATH: process.env.PATH },
  });
  const controller = new AbortController();
  const signal = controller.signal;
  const fail = (error: unknown) => controller.abort(error);
  const abort = () => fail(external?.reason);
  external?.addEventListener("abort", abort, { once: true });
  child.on("error", fail);
  child.stdin.on("error", fail);
  const closed = new Promise<void>((resolve) =>
    child.once("close", () => {
      fail(new Error("Pi scheduler exited unexpectedly"));
      resolve();
    }),
  );
  const stopped = new Promise<never>((_, reject) =>
    signal.addEventListener("abort", () => reject(signal.reason), { once: true }),
  );
  const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
  const next = async () => {
    const line = await lines.next();
    if (line.done) throw new Error("Pi scheduler closed its output");
    return JSON.parse(line.value);
  };
  const expect = (actual: unknown, expected: unknown) => {
    if (!isDeepStrictEqual(actual, expected)) throw new Error("Unexpected Pi scheduler response");
  };
  let sequence = 0;
  async function begin(): Promise<Batch> {
    const turn = ++sequence;
    const send = (type: string, id?: number) => {
      signal.throwIfAborted();
      child.stdin.write(JSON.stringify({ type, turn, id }) + "\n");
    };
    send("begin");
    expect(await next(), { type: "inference.dispatch", turn });
    const jobs = new Map<number, Job>();
    const cancellation = new AbortController();
    const scope = AbortSignal.any([signal, cancellation.signal]);
    let count = 0;
    let completed = 0;
    let sealed = false;

    async function consume() {
      for (;;) {
        const message = await next();
        if (message.type !== "tool.dispatch") {
          if (!sealed) throw new Error("Pi scheduler ended a live response");
          if (cancellation.signal.aborted) return expect(message, { type: "cancelled", turn });
          if (completed !== count) throw new Error("Pi scheduler lost a receipt");
          return expect(message, { type: "settled", turn, count });
        }
        const id = message.id;
        const job = jobs.get(id);
        if (!job) throw new Error("Unknown or duplicate Pi dispatch");
        expect(message, { type: "tool.dispatch", turn, id });
        if (count - jobs.size - completed >= hello.slots)
          throw new Error("Pi scheduler exceeded its active read limit");
        jobs.delete(id);
        if (scope.aborted) continue;
        void job(scope)
          .then(() => {
            if (scope.aborted) return;
            completed++;
            send("tool.completed", id);
          })
          .catch(fail);
      }
    }
    const drained = consume();
    void drained.catch(fail);
    return {
      propose(job) {
        if (sealed || count === hello.limit) return false;
        jobs.set(++count, job);
        send("tool.proposed", count);
        return true;
      },
      async end(commit) {
        if (sealed) return drained;
        sealed = true;
        if (!commit) cancellation.abort();
        send(commit ? "seal" : "cancel");
        await drained;
      },
    };
  }
  const startup = setTimeout(() => fail(new Error("Pi scheduler startup timeout")), 5000);
  try {
    return await Promise.race([
      stopped,
      (async () => {
        expect(await next(), hello);
        clearTimeout(startup);
        signal.throwIfAborted();
        return run({ begin, signal });
      })(),
    ]);
  } finally {
    clearTimeout(startup);
    external?.removeEventListener("abort", abort);
    controller.abort();
    child.stdin.end();
    const kill = setTimeout(() => child.kill("SIGKILL"), 500);
    await closed;
    clearTimeout(kill);
  }
}
