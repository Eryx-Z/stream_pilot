import type { Context } from "@earendil-works/pi-ai";

export interface PrefixEstimate {
  /** Serialized preview including placeholders, template and generation prompt. */
  inputTokens: number;
  /** Tokens before the first part that can change when pending tools finish. */
  stableTokens: number;
  /** Prefix already available without this preview, in whole cache blocks. */
  cachedTokens: number;
}

export interface AdaptiveOptions {
  blockSize: number;
  estimate: (preview: Context, signal: AbortSignal) => PrefixEstimate | Promise<PrefixEstimate>;
  minRemainingMs?: number;
  /** Maximum estimated duplicate work as a fraction of otherwise uncached input. */
  maxExtraFraction?: number;
}

/** Reuse one instance across runs with the same tool latency distribution and cache policy. */
export class AdaptivePrefill {
  private readonly samples = new Map<string, number[]>();
  readonly estimate: AdaptiveOptions["estimate"];
  readonly minRemainingMs: number;
  readonly maxExtraFraction: number;
  readonly blockSize: number;

  constructor(options: AdaptiveOptions) {
    this.estimate = options.estimate;
    this.minRemainingMs = options.minRemainingMs ?? 500;
    this.maxExtraFraction = options.maxExtraFraction ?? 0.15;
    this.blockSize = options.blockSize;
    if (
      !Number.isSafeInteger(this.blockSize) ||
      this.blockSize < 1 ||
      !Number.isFinite(this.minRemainingMs) ||
      this.minRemainingMs < 0 ||
      !(this.maxExtraFraction >= 0 && this.maxExtraFraction <= 1)
    )
      throw new RangeError("Invalid adaptive prefill settings");
  }

  record(name: string, ms: number) {
    if (!Number.isFinite(ms) || ms < 0) return;
    const recent = this.samples.get(name) ?? [];
    recent.push(ms);
    if (recent.length > 9) recent.shift();
    this.samples.set(name, recent);
  }

  remaining(name: string, elapsedMs: number): number {
    const recent = this.samples.get(name);
    if (!recent || recent.length < 3 || !(elapsedMs >= 0)) return 0;
    const sorted = recent.slice().sort((a, b) => a - b);
    return Math.max(0, sorted[Math.floor((sorted.length - 1) / 2)] - elapsedMs);
  }

  accepts({ inputTokens, stableTokens, cachedTokens }: PrefixEstimate) {
    if (
      ![inputTokens, stableTokens, cachedTokens].every(Number.isSafeInteger) ||
      cachedTokens < 0 ||
      cachedTokens % this.blockSize ||
      stableTokens > inputTokens
    )
      return false;
    // A sparse hybrid cache can keep just the last aligned state before the final token.
    const boundary = Math.floor((inputTokens - 1) / this.blockSize) * this.blockSize;
    return (
      boundary > cachedTokens &&
      boundary <= stableTokens &&
      inputTokens - boundary <= (inputTokens - cachedTokens) * this.maxExtraFraction
    );
  }
}
