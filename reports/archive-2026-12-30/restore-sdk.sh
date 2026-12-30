#!/usr/bin/env bash
# Materialize an SDK source snapshot for offline analysis, never in the checkout.
set -euo pipefail
umask 077
cd "$(dirname "$0")/../.."
stages=(adaptive-wake-live pending-refresh-live adaptive-live coalesce-live partial-reads-live)
target=${1:-adaptive-wake-live}
if [[ $# -gt 1 || ! " ${stages[*]} " == *" $target "* || $target == *" "* ]]; then
    echo "Usage: $0 [${stages[*]}]" >&2
    exit 2
fi

work=$(mktemp -d)
work=$(cd "$work" && pwd -P)
trap 'rm -rf -- "$work"' EXIT
git archive refs/tags/archive/2026-12-30 \
    .gitignore .python-version pyproject.toml uv.lock README.md src examples \
    docs/{event-runtime.md,runtime.md,images/playground.png} \
    reports/archive-2026-12-30 "${stages[@]/#/reports/}" | tar -xf - -C "$work"
cd "$work"
for stage in "${stages[@]}"; do
    case "$stage" in
        adaptive-wake-live) ;;
        adaptive-live) patch -s --batch --forward --fuzz=0 -p1 < reports/pending-refresh-live/inspection-source.patch ;;
        *) patch -s --batch --forward --fuzz=0 -p1 < "reports/archive-2026-12-30/$stage.patch" ;;
    esac
    [[ $stage != "$target" ]] || break
done

python3 - "$target" <<'PY'
import hashlib
import json
import sys
from pathlib import Path

env = json.loads((Path("reports") / sys.argv[1] / "environment.json").read_text())
expected = env.get("sources_sha256") or env["installed_sources_sha256"]
actual = {
    p.relative_to("src").as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
    for p in Path("src/streampilot").rglob("*.py")
}
if actual != expected:
    raise SystemExit("SDK sources do not match the recorded experiment")
PY
trap - EXIT
printf '%s\n' "$work"
