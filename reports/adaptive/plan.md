# Adaptive partial read wakeups

One client, Qwen4, the M6 repository workload and permissions. Use the first
12 unique symbols of the seeded assignments. Cross real pytest and Ruff checks
with three streaming schedules. Balance all six schedule orders twice per check,
alternating check order and varying which clause the user mentions first.
Run each combination once and keep all failures. No synthetic delay.

* Wait for all receipts (C).
* Fixed partial reads (D), with a 200 ms grace window.
* Adaptive partial reads with the same minimum, extended to the time from
  the latest inference start to its first tool proposal. Require a successful
  new receipt and dispatch capacity. Do not speculate twice on the same read.

Primary comparison against fixed per check is requests and strict successes.
Report observed time and definition lookups during checks, including the
wait-for-all baseline. Use M6 scoring (60 seconds on failure). This small
repeated workload is a diagnostic, not evidence of general speedup.

Separately inspect each historical D partial wake in M6. Given its own prefix,
would the new rule refuse it or would the extended grace cover the remaining
reads? This local calculation cannot predict later model outputs or wall time.
