# Read references experiment

Freeze before live generation. Run 60 synthetic tasks from the goal through final
verification in each of three conditions twice. Rotate starting arm by task index
and reverse the order of the waves on repeat two. Use the same Qwen4 service,
sampling settings, JSONL, tool limits and public goal throughout. Batches contain
up to 16 tasks. Keep failures and incomplete requests. No answer keys in prompts.

* Base uses the original public task coverage check and tool catalog.
* Guard adds declared steps, strict schemas, retry feedback, exact copy only
  where declared, and typed decoding only for the new encoded lookup.
* Ref adds the optional whole-receipt marker to guard for direct copies only,
  including a model-visible schema alternative and instructions. Literal calls
  remain available. Transform tasks get identical guard and ref prompts.

Report the 32 direct and 16 transformation tasks from the previous experiment
separately from 12 new long copies of 48 six-digit strings, returned as JSON
text. The latter are a stress test, not a representative workload. This is
a regression study, not a blind evaluation.

Primary success requires VERIFIED, the two correct executed calls and results in
order and the lookup completed before preview inference. Allow denied proposals
before recovery. Strict success also excludes denials. Use the actual encoding
returned to each arm for the lookup, the same typed answer key for the preview.
Count VERIFIED sessions failing the primary check as false completions.
Report paired wins and losses per repeat, reference use, requests and token
counts including retries. Check aggregate counters against the server. Repeats
of a task are not independent evidence. No latency or generalization claim.
