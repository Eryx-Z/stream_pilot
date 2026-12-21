import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import type { PiOptions } from "./index.ts";

export type Job = {
  id: number;
  width: number;
  policy: PiOptions["policy"];
  profile: "native" | "skew";
};

export const clients = 32;
const policies = ["A", "B", "C"] as const;

// A balanced crossover. Each client sees every policy/profile on one snapshot.
// Within each block, the six orders shift independently of the slow position.
export function waves(): Job[][] {
  const result: Job[][] = [];
  for (const block of [0, 1, 2, 3]) {
    const width = block === 3 ? 2 : 4;
    for (const step of [0, 1, 5, 2, 4, 3]) {
      result.push(
        Array.from({ length: clients }, (_, lane): Job => {
          const id = block * clients + lane;
          const arm = (step + Math.floor(id / width) + (id % width)) % 6;
          return { id, width, policy: policies[arm % 3], profile: arm < 3 ? "native" : "skew" };
        }),
      );
    }
  }
  return result;
}

export function snapshot({ id, width, profile }: Job) {
  const paths = ["api", "web", "cli", "worker"]
    .slice(0, width)
    .map((name) => name + "-" + id + ".json");
  const values = paths.map(
    (path, i) => 100 + (createHash("sha256").update(path).digest().readUInt32BE() % 225) * 4 + i,
  );
  const delays = paths.map((_, i) => (profile === "native" ? 0 : i === id % width ? 1200 : 100));
  const count = width === 4 ? "four" : "two";
  const prompt = [
    "Use read on each of these files in the given order.",
    "Issue all " + count + " independent tool calls in one turn with only path.",
    paths.join(", ") + ". Each file contains one integer.",
    "After all " + count + " results, return only the JSON array of integers in that order.",
    "Your final answer must start with [ and end with ]. No markdown.",
  ].join(" ");
  return { paths, values, delays, prompt };
}

export function matches(expected: ReturnType<typeof snapshot>, paths: string[], text: string) {
  try {
    return (
      isDeepStrictEqual(paths, expected.paths) &&
      isDeepStrictEqual(JSON.parse(text), expected.values)
    );
  } catch {
    return false;
  }
}
