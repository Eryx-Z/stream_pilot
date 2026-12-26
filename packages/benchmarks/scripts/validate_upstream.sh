#!/usr/bin/env bash
# Run only against an existing, pinned editable installation. No downloads.
set -euo pipefail
umask 077
if [[ $# -ne 3 ]]; then
    echo "usage: $0 UPSTREAM_REPO UPSTREAM_VENV NEW_OUTPUT_DIRECTORY" >&2
    exit 2
fi
root=$(cd -- "$(dirname -- "$0")/.." && pwd -P)
repo=$(realpath -e -- "$1")
venv=$(realpath -e -- "$2")
proof=$root/reports/public_validation
pin=526773fa96604f613f91ef397272979e8f86f0e2
export GIT_OPTIONAL_LOCKS=0 GIT_TERMINAL_PROMPT=0
if [[ $(git -C "$repo" rev-parse HEAD) != "$pin" ]] ||
   ! git -C "$repo" diff --quiet HEAD --; then
    echo "expected clean tracked files at Async-RBench $pin" >&2
    exit 1
fi
(cd "$proof" && sha256sum --quiet -c SHA256SUMS)
(cd "$proof/docker" && sha256sum --quiet -c SHA256SUMS)
base=$(env -i "$venv/bin/python" -IBS -c 'import sys; print(sys.base_prefix)')
mkdir -- "$3"
out=$(realpath -e -- "$3")
# Bind only the public inputs. Tests have loopback but no host network,
# writable checkout, resident credentials, Docker socket or host home.
bwrap --die-with-parent --new-session --unshare-all --clearenv \
    --ro-bind /usr /usr --ro-bind /etc /etc --symlink usr/lib /lib --symlink usr/lib64 /lib64 \
    --symlink usr/bin /bin --proc /proc --dev /dev --tmpfs /tmp \
    --ro-bind "$base" "$base" --ro-bind "$venv" "$venv" --ro-bind "$repo" "$repo" \
    --ro-bind "$root/src/streampilot/__init__.py" /bridge/streampilot/__init__.py \
    --ro-bind "$root/src/streampilot/adapters" /bridge/streampilot/adapters \
    --ro-bind "$proof/validation.json" /validation.json \
    --ro-bind "$proof/raw/pinned-list.stdout" /expected-list.json \
    --bind "$out" /out --chdir "$repo" \
    --setenv HOME /tmp --setenv TMPDIR /tmp --setenv PATH "$venv/bin:/usr/bin:/bin" \
    --setenv PYTHONDONTWRITEBYTECODE 1 --setenv PYTHONHASHSEED 0 \
    --setenv LC_ALL C.UTF-8 --setenv TZ UTC --setenv UV_OFFLINE 1 \
    -- /bin/bash -euo pipefail -c '
        async-rbench list > /out/list.stdout
        async-rbench validate-public | tee /out/validate-public.stdout
        python -B -m pytest -p no:cacheprovider -q tests/test_adapter_sdk.py \
            tests/test_event_store.py tests/test_presentation_queue.py > /out/protocol-subset.stdout
        cat /out/protocol-subset.stdout
        PYTHONPATH=/bridge python -B -m streampilot.adapters._upstream_probe
    '
(cd "$root" && sha256sum scripts/validate_upstream.sh \
    src/streampilot/adapters/{_rbench_contract,_upstream_probe,async_rbench,async_rbench_audit}.py) \
    > "$out/sources.sha256"
(cd "$out" && sha256sum ./*.stdout ./*.json ./*.jsonl ./sources.sha256 > SHA256SUMS)
