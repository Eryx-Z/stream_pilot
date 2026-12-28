#!/bin/bash
# Inside the pinned image only. Each invocation sees the current candidate,
# including uncommitted changes, but its test patch never reaches the workspace.
set -eu
tmp=$(mktemp -d /tmp/grpc-test.XXXXXXXX)
trap 'rm -rf -- "$tmp"' EXIT
cp -RP /home/grpc-go "$tmp/grpc-go"
cd "$tmp/grpc-go"

# Replace only the original expired fixtures, never a candidate's own changes.
if sha256sum --check --quiet <<'CHECK'
2907261efb8c04ef71e46b88f825d2545b05c3640e7ce373462e8874db29b097  testdata/ca.pem
31def7630d57571170374d30d222a4412a35ba8fcba651b3a8136ad316d31235  testdata/server1.pem
CHECK
then
    cp --remove-destination /opt/grpc-test-certs/{ca,server1}.pem testdata/
fi

git apply /home/test.patch
go test -v -count=1 ./...
