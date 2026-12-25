#!/usr/bin/env bash
# Run on the GB10 via ssh -T eryx 'bash -s -- check' < scripts/serve-dflash-gb10.sh
# Replace check with serve for a foreground server, or serve-offline with cached
# weights and image. Use --apc to enable server-side prefix caching.
# Tunnel 127.0.0.1:18086 via SSH.
# Upstream recipe: https://github.com/Djordje-Stojanovic/dgx-spark-inferencetune
set -euo pipefail
umask 077
mode=${1:-check}
case "$mode" in check|serve|serve-offline) ;; *) echo "usage: bash $0 [check|serve|serve-offline] [--apc]" >&2; exit 2 ;; esac
cache_flag=--disable-prefix-caching
if [[ $# -eq 2 && $2 == --apc ]]; then
    cache_flag=--enable-prefix-caching
elif [[ $# -gt 1 ]]; then
    echo "Expected --apc as the only optional flag." >&2
    exit 2
fi
rev=b3db9795fae3293d647140df766f657002dffdfe
sha=c5fbbf3be2a2e3d21537505d66ba749e5d85579153724b506e2293732ff1de5d
url=https://codeload.github.com/Djordje-Stojanovic/dgx-spark-inferencetune/tar.gz/$rev
root=dgx-spark-inferencetune-$rev/qwen4-35b-a3b
fail() { echo "$*" >&2; exit 1; }
idle() {
    local active
    active=$(nvidia-smi --query-compute-apps=process_name --format=csv,noheader) || return 1
    [[ -z "$active" ]] || fail "GPU occupied. Leaving existing processes untouched."
    [[ -z "$(ss -H -ltn 'sport = :18086')" ]] || fail "Port 18086 occupied."
}
[[ $(nvidia-smi --query-gpu=name --format=csv,noheader) == "NVIDIA GB10" ]] || fail "Expected one GB10."
docker info --format '{{json .DiscoveredDevices}}' | grep -Fq 'nvidia.com/gpu=all' || fail "Missing NVIDIA Docker CDI device."
[[ $(df -Pk "$HOME" | awk 'END {print $4}') -ge 62914560 ]] || fail "Need 60 GiB free."
idle
if [[ $mode == check ]]; then echo "GB10 available. No downloads or container changes."; exit 0; fi

base=$HOME/.cache/streampilot-dflash
archive=$base/$rev.tar.gz
mkdir -p "$base"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
if [[ ! -f "$archive" && $mode != serve-offline ]]; then
    curl -fsSL --proto '=https' --retry 2 "$url" -o "$work/source.tar.gz"
    echo "$sha  $work/source.tar.gz" | sha256sum -c -
    mv "$work/source.tar.gz" "$archive"
fi
echo "$sha  $archive" | sha256sum -c -
tar -xzf "$archive" -C "$work" "$root/serve.sh" "$root/patches"
recipe=$work/$root
(cd "$recipe/patches" && sha256sum -c SHA256SUMS)
image=$(sed -n 's/^image=//p' "$recipe/serve.sh")
[[ $image == myllmbox/qwen4-35b-a3b-vllm@sha256:* ]] || fail "Unexpected image."
# Keep independent requests uncached unless explicitly opted in.
grep -Fq -- '--enable-prefix-caching' "$recipe/serve.sh"
sed -i "s|--served-model-name qwen |--served-model-name Qwen/Qwen4-35B-A3B |;s/--enable-prefix-caching/$cache_flag/" "$recipe/serve.sh"
grep -Fq -- '--served-model-name Qwen/Qwen4-35B-A3B ' "$recipe/serve.sh"
grep -Fq -- "$cache_flag" "$recipe/serve.sh"
cache=$base/huggingface
mkdir -p "$cache"
extra=()
if [[ $mode == serve-offline ]]; then
    # The pinned image otherwise installs Git with apt on every launch.
    [[ -x /usr/bin/git ]] || fail "Offline patching needs /usr/bin/git."
    extra=(--pull=never -e HF_HUB_OFFLINE=1 -v /usr/bin/git:/usr/bin/git:ro)
else
    docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image"
fi
idle
docker run --rm "${extra[@]}" --name streampilot-qwen4-dflash --device nvidia.com/gpu=all \
    --shm-size=8g -p 127.0.0.1:18086:8000 -e MAX_MODEL_LEN=65536 -e GPU_MEM_UTIL=0.75 \
    -v "$recipe:/recipe:ro" -v "$cache:/root/.cache/huggingface" \
    --entrypoint bash "$image" /recipe/serve.sh inside
