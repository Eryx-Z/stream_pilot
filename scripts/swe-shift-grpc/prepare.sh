#!/usr/bin/env bash
# Build one isolated test environment. Export only the two public fixture certs.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
dest=${1:?usage: prepare.sh NEW_DIRECTORY}
image=sha256:fc9e9984e9d0489d8f3b095e4870a78b38159b9bafbe9a330e93859cd5698e77
mkdir -m 700 -- "$dest"
mkdir -m 755 "$dest/certs"
docker run --rm --pull never --network none --cap-drop ALL --read-only \
    --security-opt no-new-privileges --tmpfs /tmp:rw,noexec,nosuid,nodev \
    --workdir /home/grpc-go --entrypoint bash -i "$image" -s <<'CREATE' |
set -eu
umask 077
sha256sum --check --quiet <<'CHECK'
185853f71067862294947c54eebdabaadfc95dc053626f5c39233c4b125c79ee  /home/test-run.sh
4d5d7d65b54c01c74a8399f6931cfd4080c08c663492b978693efb5d45ae84c8  /home/test.patch
2907261efb8c04ef71e46b88f825d2545b05c3640e7ce373462e8874db29b097  testdata/ca.pem
31def7630d57571170374d30d222a4412a35ba8fcba651b3a8136ad316d31235  testdata/server1.pem
CHECK
openssl genpkey -quiet -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out /tmp/ca.key
openssl req -new -x509 -sha256 -days 7 -key /tmp/ca.key \
    -subj '/C=AU/ST=Some-State/O=Internet Widgits Pty Ltd/CN=testca' \
    -addext 'basicConstraints=CA:TRUE' -addext 'keyUsage=critical,keyCertSign' \
    -out /tmp/ca.pem
openssl x509 -x509toreq -in testdata/server1.pem -signkey testdata/server1.key \
    -copy_extensions copy -out /tmp/server1.csr
openssl x509 -req -in /tmp/server1.csr -CA /tmp/ca.pem -CAkey /tmp/ca.key \
    -sha256 -days 7 -copy_extensions copy -out /tmp/server1.pem
for ext in subjectAltName basicConstraints keyUsage; do
    cmp <(openssl x509 -in testdata/server1.pem -noout -ext "$ext") \
        <(openssl x509 -in /tmp/server1.pem -noout -ext "$ext")
done
openssl verify -CAfile /tmp/ca.pem -verify_hostname x.test.youtube.com /tmp/server1.pem >&2
if openssl verify -CAfile /tmp/ca.pem -verify_hostname localhost /tmp/server1.pem >/dev/null 2>&1; then
    exit 1
fi
tar -C /tmp -cf - ca.pem server1.pem
CREATE
    tar -C "$dest/certs" -xf - ca.pem server1.pem
chmod 644 "$dest/certs/"*.pem
install -m 644 "$here/test-run.sh" "$dest/test-run.sh"
install -m 755 "$here/docker-grpc" "$dest/docker-grpc"
(cd "$dest" && sha256sum certs/*.pem test-run.sh docker-grpc > SHA256SUMS)
echo "SWE_SHIFT_DOCKER_BIN=$(realpath "$dest/docker-grpc")"
