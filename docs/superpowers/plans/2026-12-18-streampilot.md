# StreamPilot v1.0 Implementation Plan

> **For agentic workers:** Use subagent-driven-development. Read the relevant spec sections and this plan. A task ends with its own reviewed local commit and a reproducible check.

**Goal** — Deliver an interruptible single-host report agent, an independent process and result evaluator, and evidence from paired experiments.

**Architecture** — A SQLite coordinator serializes control, permits and publication. A deterministic domain compiler interprets proposals, workers return private results, and synthetic services retain an independent operation history. A separate driver injects events and evaluates observations. Neither scoring code nor future inputs belong in model prompts.

**Tech Stack** — CPython 3.12, SQLite, asyncio, openpyxl, pytest, uv. Keep offline operation the default. Use standard Python packaging with src/streampilot and a locked environment.

**Spec** — [StreamPilot-Spec-v1.0.md](../../archive/StreamPilot-Spec-v1.0.md), particularly §§2, 4–7, 9–14. The source spec stays unchanged.

## Global Constraints

- Single writer per run. No network, LLM or file rendering inside a database transaction. Refuse stale permits at dispatch and commit. No old authority may revive after a failure.
- Only synthetic data and local mock writes. No credentials, private reasoning, future messages, hidden assertions or expected decisions in participant inputs. No paid requests by default.
- Immutable artifacts and resource versions. Evaluate actual observed writes and source versions independently of runtime success or cache logic. Preserve user notes. Keep public validation, local scores and official external scores separate.
- Use Python 3.12. Run targeted tests before and after implementation, then `uv run --frozen pytest -q` and `uv run --frozen ruff check src tests` before commit. Keep interfaces typed, Chinese user documentation and meaningful failure messages. Stage only task-owned files. Do not push.
- Domain interchange uses JSON-safe dictionaries. A public source is §2's report with explicit immutable version (default "1"), keyed by id. Key detail rows by COMPANY/YYYY. A normalized goal has entities mapped by company to display_years and metrics (revenue, gross_margin, revenue_yoy), summary indicating mean_revenue of latest common year, as_of, unit and user_owned_fields. Never derive business years from the wall clock. The evaluator owns its separate expected description. Public events use §7.2 names. Stable logical operation IDs are distinct from attempts. Compare actual artifacts, not planner promises.

### Task 1: Independent oracle and negative histories

Files: pyproject.toml, uv.lock, .python-version, .gitignore, src/streampilot/__init__.py, src/streampilot/evaluation/{__init__,oracle,histories}.py, eval/fixtures/report-switch-01.json, eval/oracles/report-switch-01.json, tests/test_oracle.py. Add focused supporting files in this scope as needed. Spec §§2, 9.2, 12–13, 14.3 last paragraph.

- [ ] Write failing tests with a correct §2 history and N01–N03. Assert `score["strict_success"] is False` for each fault and `score["final_success"] is True` for the repaired N01. Check a wrong mean, lost note, excluded or duplicate row, missing evidence, percent as text, source version, and equal-value stale evidence.
- [ ] Establish a minimal uv package and fixtures. Keep the exact six source records, note and clock. Preserve the expected inputs separately. Use the real xlsx format, numeric percentages, exact headers and two sheets. Test fixtures may build workbooks with openpyxl. A separate production renderer comes later.
- [ ] Implement `evaluate(fixture: dict, expected: dict, observations: list[dict], artifacts: pathlib.Path) -> dict` in evaluation.oracle. Read historical business publications from the observer's ordered log and immutable object paths rooted at artifacts. Check provenance per row/metric including both yoy inputs and member versions, aggregate participation, forbidden active sources after revocation, missing evidence and actual extra effects. Compute answers from raw data, never import the planner, scheduler or runtime. Make expected data generic for different company/year sets and metric selections. Always return final_success, strict_success, checks with reasons and evidence, violations and first_failure. Write the exact observation contract for later implementers in docs/evidence.md with a usable example.
- [ ] Demonstrate green with `uv run pytest -q tests/test_oracle.py` and commit as `feat: independently verify report histories and detect N01–N03`. No browser, online calls, planner or runtime in this step.

### Task 2: Durable coordinator, permits and recovery

Files: src/streampilot/core/, src/streampilot/execution/{store,operations}.py, tests/test_coordinator.py, tests/test_recovery.py, docs/runtime.md. Spec §§3,4,6,7.1–2. Consume the event and artifact contract from Task 1.

- [ ] Reproduce races as tests using barriers. For example `assert coordinator.snapshot(run_id)["status"] == "STOPPED"` after late proposals, stale writes and restart. Assert unchanged publication history and no driver sends. Cover T07–T12 and T15–T17 with real SQLite file reopens and independent service logs, not just status strings.
- [ ] Build a single-writer durable Coordinator with create, submit, snapshot, events, planning snapshot, compare-and-install, dispatch, callbacks and publish APIs. Provide a testable monotonic clock. Persist normalized revisions, command receipts (including idempotent creation), events, plans, attempts, bindings, operations, conflicts and publications. Document the exact Python calls. Use stable command keys, status and version guards, first invalidation then planning, two-phase stop, new observations before resume, conflict resolution and bounded reconciliation. Advance epoch when recovering live sessions and respect paused/waiting/terminal modes. No write through a stale permit.
- [ ] Stage private content-addressed files and verify hashes before CAS. Durably record possible external send before handing off, avoid a second send on ambiguous recovery. Model uncertain, applied, conflicting and definitely absent effects. Checkpoint tests include crash after the transport accepts but before local state changes. Expose run-local published reads only. Provide hooks for the later runtime and driver to observe effects.
- [ ] Run `uv run pytest -q tests/test_coordinator.py tests/test_recovery.py` and commit as `feat: serialize control, dispatch, reconciliation and durable publication`.

### Task 3: Proposal schema, graph and execution primitives

Files: src/streampilot/planning/, src/streampilot/execution/{report,tools}.py, tests/test_planning.py, tests/test_report.py, docs/planning.md. Spec §§2, 5, 6.1, 10.1. Consume Task 1 evidence contract and Task 2 persistence types.

- [ ] Test malformed JSON, extraneous fields, invalid topology, undeclared reads, source restatements, no-op repeats, cycles, changes in permissions, membership and notes. Cover T04–T06, T13–T14 and T18. Verify `old_generation != new_generation` on remove/re-add even with no intervening plan installed.
- [ ] Implement deterministic schema/validation, normalize goal and patch/replace/clarify payloads, compile DAG, stable fingerprints and journal identity generations across coalesced revisions. Express reads/writes, source versions, upstream digests, invalidate downstream selectively, reconcile in-flight read eligibility. Keep history independently of final-state diff. Expose full and patch strategies to the same compiler and cache. Reject model paths, code and unknown capabilities.
- [ ] Implement synthetic read, parse, Decimal calculation, report rendering and read-back verification primitives using the evidence contract. Handle zero denominators with reason codes. Return immutable draft data and provenance, never publish directly. Allow distinct fiscal ranges, per-company metrics, supported global changes. Document actual call signatures for the executor.
- [ ] Run `uv run pytest -q tests/test_planning.py tests/test_report.py` and commit as `feat: compile validated report changes and track reusable dependencies`.

### Task 4: Asynchronous runtime and controlled driver

Files: src/streampilot/{runtime.py,execution/,providers/replay.py}, src/streampilot/evaluation/driver.py, tests/test_runtime.py, tests/test_interleavings.py. Spec §§1–7, 9, 10.1, 13. Consume Tasks 1–3. Extend previous modules only where integration requires it.

- [ ] First exercise the actual async Runtime.create/submit/snapshot/events and run T01–T03 against the independent evaluator. Test `assert sum(e["type"] == "tool.sent" and e["resource"] == "NVDA-24" for e in trace) == 1`. Test both B orders, A, C, U2/U3 reverse planning order, a blocked planner, paused edits, stop, timeouts and late callbacks.
- [ ] Implement nonblocking orchestration, real per-run SQLite coordinator, model request and repair/fallback limits, execution of valid nodes only, at most three reads and one visible commit. Make model stream completion, driver release and controls independently awaitable. Record accepted, denied, adopted and quarantined decisions. Do not tie runtime logic to expected outputs or named cases. Use service-side observation for tool writes and publication records.
- [ ] Supply deterministic fixture-replay proposals and semantic barriers for §2 with separately controlled messages. Support full_async, patch_async, full_batch, patch_batch and filter_only with distinct behavior, shared cache validity and publication gate. Record missing triggers rather than selecting successful runs. Expose a reusable driver boundary for the remaining cases and live model. Record exact observed evidence, normalized events, public inputs and a replayable schedule.
- [ ] Run `uv run pytest -q tests/test_runtime.py tests/test_interleavings.py` then the whole suite. Commit as `feat: run interruptible asynchronous reports through real publication gates`.

### Task 5: Dataset, experiment CLI, reproducibility and reports

Files: eval/, configs/, src/streampilot/{__main__,cli}.py, src/streampilot/evaluation/, tests/test_experiments.py, tests/test_cli.py. Spec §§7, 9, 10, 12, 14. Consume Tasks 1 and 4.

- [ ] Test all five §14.2 CLI operations with real output directories, including `assert len({item["case_id"] for item in cases}) == 90`. Require missing events to fail strict validation. Test a tampered log, missing version, replay with live calls disabled, clean resume and stale manifest rejection. Compare separately initialized policies.
- [ ] Design 30 genuinely varied task instances in six families with one dev and four held-out per family, three grounded barriers each. Separate public reports, delivered prompts, controlled fault schedules and independent expectations. Enforce split and hash isolation. Add paired same-state and end-to-end runs, deterministic ordering, budget provenance and reproducible logs for comparisons. Use the shared runtime, with real pre-change cache/attempt restoration for snapshots.
- [ ] Implement demo, manifest, evaluate, replay, report in §14.2, §12 artifacts, independent re-execution and audit. Include paired bootstrap by task, coverage, costs, missingness, eligible denominator, first failure and conservative decisions. Distinguish first action on the changed requirements from reusing late unaffected results, and report first correct publication. Isolate provider/planner calls for Task 6 and keep annotated N/A for unobserved metrics.
- [ ] Run `uv run pytest -q tests/test_experiments.py tests/test_cli.py`, exercise documented commands in a fresh directory and commit as `feat: run paired scenarios and regenerate audited local reports`.

### Task 6: Real model, local API and budgets

Files: src/streampilot/{providers/,api.py,cli.py}, configs/, tests/test_providers.py, tests/test_api.py, docs/models.md, pyproject.toml, uv.lock. Spec §§7–8, 10.2, 14.3. Consume Tasks 2–5.

- [ ] Use a local test server to observe model request data, schema errors and costs. Assert `await runtime.submit(run_id, stop)` completes while model response is blocked, no unbounded retry and no paid dispatch under zero budget. Test the HTTP methods and status codes in §7.1, including duplicate IDs and inaccessible artifacts.
- [ ] Implement an actual local OpenAI-compatible chat/completions profile and a Responses API profile with schema-constrained output. Match prompt and public snapshot across paired strategies, validate output at runtime, log model/version, timings, tokens, retry and cost. Include fixed-response re-execution without any endpoint. Fail closed on unknown paid rates and reserve a shared budget before paid calls. Never retain secrets or reasoning.
- [ ] Wrap the same runtime in a localhost-only API following §7.1, including recoverable error responses. Add commands and examples for the live profile. Run `uv run pytest -q tests/test_providers.py tests/test_api.py`, an isolated local smoke and commit as `feat: add live planning, cost bounds and loopback control API`.

### Task 7: Async-RBench protocol and public validation

Files: src/streampilot/adapters/, tests/test_async_rbench.py, scripts/validate_upstream.sh, docs/async-rbench.md, reports/public_validation/. Spec §11. Use pinned upstream observations, wholly separate from Task 5's local experiment score.

- [ ] Test all six §11.2 event orders from a JSONL subprocess and explicit invalid transitions. Include `assert presented.delivery_occurrence_id != repeated.delivery_occurrence_id` for re-presented results.
- [ ] Implement a protocol bridge matching pinned upstream semantics, with actual presentation/consumption ordering, diagnostics on stderr, and public validation reproduction. Preserve logs/hash/version, document statuses for judge-dependent tasks. No fabricated scores, no claim of a general workflow solver.
- [ ] Run `uv run pytest -q tests/test_async_rbench.py` and public checks, then commit as `feat: validate public Async-RBench data and adapter event ordering`.

### Task 8: Release demonstration, quality gates and measured results

Files: README.md, docs/, scripts/, reports/, .github/workflows/, tests/test_acceptance.py. Spec §§1–15. Consume Tasks 1–7, the controller's measured runs and review findings.

- [ ] Validate `assert score["strict_success"] and not score["violations"]` for correct B orders. Check every T01–T18 and N01–N03 against code and actual behavior, including user conflict and repair paths. Establish an offline CI command and a clean install from a wheel. Include a concise acceptance map.
- [ ] Provide a readable Chinese quick start, architecture and reproducible terminal demonstration showing current goal, plan, nodes, rejected results, actual workbook and a waiting-user case. Supply real measured paired evidence with regenerated reports, model details, limitations, external status and raw replay instructions. Do not invent performance or equate virtual clock with online inference.
- [ ] Independently run all documented commands, lint, tests, packaging, replay and report integrity checks, then commit as `docs: ship reproducible acceptance evidence and StreamPilot demos`.
