#!/usr/bin/env bash
# Opt-in integration check. Pass --stock to demonstrate the original failure.
set -euo pipefail
case ${1-} in
    --stock) cli=docker ;;
    '') cli=${SWE_SHIFT_DOCKER_BIN:?set to the prepared docker-grpc executable} ;;
    *) echo "usage: $0 [--stock]" >&2; exit 2 ;;
esac
image=sha256:fc9e9984e9d0489d8f3b095e4870a78b38159b9bafbe9a330e93859cd5698e77
cid=$("$cli" create --name "swe-shift-ssb-f11-a07-real-201-prefix-check-$$" \
    --pull never --network none --cap-drop ALL --security-opt no-new-privileges \
    --pids-limit 2048 --workdir /home/grpc-go --entrypoint /bin/sh "$image" \
    -c 'while :; do sleep 3600; done')
trap 'docker rm -f "$cid" >/dev/null' EXIT
docker start "$cid" >/dev/null
docker exec -i "$cid" bash -se <<'CHECK'
set -euo pipefail
source_file=internal/resolver/dns/dns_resolver.go
printf '\n// Test that an existing local edit survives both invocations.\n' >>"$source_file"
git diff --binary > /tmp/expected.diff
test -s /tmp/expected.diff
failed=0
for round in 1 2; do
    log=/tmp/round-$round
    start=$SECONDS
    status=0
    bash /home/test-run.sh >"$log" 2>&1 || status=$?
    tests=$(grep -c '^=== RUN ' "$log" || true)
    conflicts=$(grep -Ec 'patch failed|patch does not apply' "$log" || true)
    git diff --binary > /tmp/actual.diff
    unchanged=yes
    cmp -s /tmp/expected.diff /tmp/actual.diff || unchanged=no
    echo "round=$round exit=$status go_tests=$tests patch_errors=$conflicts unchanged=$unchanged seconds=$((SECONDS - start))"
    # This unfixed checkout is expected to fail real Go tests. Never mask that exit.
    if ((status != 1 || tests == 0 || conflicts != 0)) || [[ $unchanged != yes ]] ||
        ! grep -q '^FAIL' "$log"; then
        failed=1
    fi
done
if ((failed)); then exit 1; fi

# Unlike a clean checkout or an old snapshot, the candidate must fail to build.
printf '\ninvalid_candidate_source\n' >>"$source_file"
git diff --binary > /tmp/expected.diff
status=0
bash /home/test-run.sh >/tmp/build.log 2>&1 || status=$?
git diff --binary > /tmp/actual.diff
cmp /tmp/expected.diff /tmp/actual.diff
test "$status" -eq 1
grep -Eq 'dns_resolver\.go:.*syntax error' /tmp/build.log
echo "candidate build error propagated"

# A genuine conflict in the candidate's own tree must still be rejected.
git apply /home/test.patch
git diff --binary > /tmp/expected.diff
status=0
bash /home/test-run.sh >/tmp/conflict.log 2>&1 || status=$?
git diff --binary > /tmp/actual.diff
cmp /tmp/expected.diff /tmp/actual.diff
test "$status" -ne 0
grep -q 'patch does not apply' /tmp/conflict.log
if grep -q '^=== RUN ' /tmp/conflict.log; then exit 1; fi
echo "pre-existing conflict rejected"
CHECK
