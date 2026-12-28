#!/usr/bin/env bash
# Optional Go 1.24 diagnostic for a NEW run. The default runner stays unchanged.
# Use this in place of prepare.sh, then follow README.md with a separate run dir.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
dest=${1:?usage: prepare-go124.sh NEW_DIRECTORY}
test "$#" -eq 1
bash "$here/prepare.sh" "$dest" >/dev/null
cd "$dest"
sha256sum --check --quiet SHA256SUMS
sha256sum --check --quiet <<'CHECK'
014063273cf6b9318cc1994ed906487a8cdd73d596494a7b72b2256c998b85e7  test-run.sh
CHECK

# Insert the diagnostic just before git apply and go test. Keep vet enabled.
# A changed fixture skips the replacement without printing a spurious FAILED.
{
    head -n -2 test-run.sh | sed 's/sha256sum --check --quiet/sha256sum --check --status/'
    cat <<'GO124'
# The old unrelated constant gets an explicit rune conversion in the private copy.
# Make the edit only for the exact original fixture, never for a changed test.
file=internal/transport/http_util_test.go
if printf '%s  %s\n' 58322090b47854310e9e5624c55509abd136107b5baa552fd3b61cfb18e72ca5 "$file" | sha256sum --status --check; then
    sed -i '195s/^const binaryValue = string(128)$/const binaryValue = string(rune(128))/' "$file"
    test "$(sed -n '195p' "$file")" = 'const binaryValue = string(rune(128))'
fi

GO124
    tail -n 2 test-run.sh
} > test-run.go124
sha256sum --check --quiet <<'CHECK'
a3f9c7dfd84bf009db770fed874671a13cd041239b9883fad46b86cb6d69c483  test-run.go124
CHECK
chmod 644 test-run.go124
mv test-run.go124 test-run.sh
sha256sum certs/*.pem test-run.sh docker-grpc > SHA256SUMS
echo "SWE_SHIFT_DOCKER_BIN=$(realpath docker-grpc)"
