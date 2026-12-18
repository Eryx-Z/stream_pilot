#!/bin/bash
# Opt-in Linux lab. ARM64 uses an existing verified build. No download on install, startup, verify, or replay.
set -euo pipefail
umask 077
export PATH=/usr/bin:/bin
root="${STREAMPILOT_LAB:-$HOME/.cache/streampilot-lab}"
fail() { printf '%s\n' "$1" >&2; exit 2; }

action=${1:-}
benchmark=false
if [[ "$action" == serve-benchmark ]]; then
    [[ $# == 1 ]] || fail "外部基准固定使用两个长上下文槽。"
    benchmark=true
    action=serve-qwen4
fi
if [[ "$action" == serve ]]; then action=serve-qwen4; fi
parallel=1
if [[ "$action" == serve-qwen4 ]]; then parallel=6; fi
if [[ "$benchmark" == true ]]; then parallel=2; fi
if [[ $# == 3 && ( "$action" == serve-9b || "$action" == serve-small || "$action" == serve-qwen4 ) && "$2" == --parallel ]]; then
    parallel=$3
    if [[ "$action" == serve-qwen4 ]]; then
        [[ "$parallel" =~ ^[1468]$ ]] || fail "Qwen4 并发数须为 1、4、6 或 8。"
    else
        [[ "$parallel" =~ ^[14568]$ ]] || fail "并发数须为 1、4、5、6 或 8。"
    fi
    set -- "$action"
fi
[[ $# == 1 && "$root" = /* && "$root" != / && "$root" != *:* && "$root" != *$'\n'* &&
   "$root" == "$(realpath -m -- "$root")" ]] || fail "缓存须为独立绝对路径，不可经过符号链接。"

check_file() {
    [[ -f "$2" && "$(realpath -e -- "$2")" == "$root/$2" ]] || fail "缓存中文件缺失或路径越界。"
    [[ "$action" != serve-qwen4 || -O "$2" ]] || fail "Qwen4 缓存文件须归当前用户所有。"
    printf '%s  %s\n' "$1" "$2" | sha256sum --check
}

asset() {
    if [[ "$action" == prepare ]]; then
        [[ ! -e "$2" && ! -L "$2" ]] || fail "拒绝覆盖已有缓存。"
        env -i PATH="$PATH" curl -q --proto '=https' --proto-redir '=https' --location \
            --fail --show-error --connect-timeout 25 --speed-time 75 --speed-limit 4096 \
            --retry 5 --retry-all-errors --retry-delay 4 --output "$2" "$3"
    fi
    check_file "$1" "$2"
}

platform="$(uname -s)-$(uname -m)"
case "$platform" in
    Linux-x86_64) ;;
    Linux-aarch64)
        [[ "$action" != prepare && -d "$root" ]] || fail "ARM64 请先备好已核验的本机构建与模型缓存。"
        ;;
    *) fail "模型缓存仅适用于 Linux x86_64 或 ARM64。" ;;
esac
case "$action" in
    prepare)
        [[ ! -e "$root" && ! -L "$root" ]] || fail "缓存目录已存在。请先 verify 或指定新目录。"
        mkdir -p -- "$(dirname -- "$root")"
        mkdir -- "$root"
        cd -- "$root"
        mkdir -p download models runtime/{llama,cuda} cache/{home,CUDA,huggingface} tmp
        ;;
    serve-9b|serve-small|verify)
        [[ -d "$root" ]] || fail "缓存不存在。请先运行 prepare。"
        cd -- "$root"
        ;;
    serve-qwen4)
        [[ "$platform" == Linux-aarch64 ]] || fail "Qwen4 仅支持 Linux ARM64 上的 GB10 实验环境。x86_64 可显式使用 serve-small 或 serve-9b。"
        cd -- "$root"
        folders=(. runtime runtime/llama models tmp cache cache/{home,CUDA,huggingface})
        # The static ARM build may have no runtime/cuda, but it is on LD_LIBRARY_PATH.
        if [[ -e runtime/cuda || -L runtime/cuda ]]; then folders+=(runtime/cuda); fi
        for folder in "${folders[@]}"; do
            [[ -d "$folder" && -O "$folder" && ! -L "$folder" ]] || fail "Qwen4 须使用当前用户的真实缓存目录。"
        done
        [[ -x runtime/llama/llama-server ]] || fail "Qwen4 本机服务器缺失或不可执行。"
        ;;
    *) fail "用法　llama-lab.sh prepare | verify | serve | serve-benchmark | serve-qwen4 | serve-small | serve-9b [--parallel N]" ;;
esac

release=https://github.com/ggml-org/llama.cpp/releases/download/b13432
weights=https://huggingface.co/unsloth
llama="llama-b13432-bin-ubuntu-cuda-12.8-x64.tar.gz"
cuda=cudart-$llama
legacy=Qwen3.5-9B-Q4_K_M.gguf
small=Qwen3.5-2B-Q4_K_M.gguf
if [[ "$platform" == Linux-x86_64 ]]; then
    asset 5ce71bfe70523d0ffce3c2df0481ec067d277c8911296e2ceb18839ee8ddc1ee \
        "download/$llama" "$release/$llama"
    asset b7b74dce48bd496cfb6fa8c4ef2bae029f774346cd860d404528433e9c40f8ef \
        "download/$cuda" "$release/$cuda"
fi
if [[ "$action" == serve-qwen4 ]]; then
    qwen4=Qwen4-35B-A3B-Q4_K_M-00001-of-00003.gguf
    check_file 3541f3a49fa532033534566924d059f408365636fb0bb7e43743e3a1868e972c "models/$qwen4"
    check_file 5adee87dac6970b651dae0221d822f8ffbe99f3dbd49b9f654c750ae091a0634 models/Qwen4-35B-A3B-Q4_K_M-00002-of-00003.gguf
    check_file 70d8ede707bb6c36bdd91c3d728b76378e61a991177cdcc7b65bee70dde5f5e7 models/Qwen4-35B-A3B-Q4_K_M-00003-of-00003.gguf
else
    if [[ "$platform" == Linux-x86_64 || "$action" != serve-small ]]; then
        asset 03b74727a860a56338e042c4420bb3f04b2fec5734175f4cb9fa853daf52b7e8 \
            "models/$legacy" "$weights/Qwen3.5-9B-GGUF/resolve/3885219b6810b007914f3a7950a8d1b469d598a5/$legacy"
    fi
    if [[ "$platform" == Linux-x86_64 || "$action" != serve-9b ]]; then
        asset aaf42c8b7c3cab2bf3d69c355048d4a0ee9973d48f16c731c0520ee914699223 \
            "models/$small" "$weights/Qwen3.5-2B-GGUF/resolve/f6d5376be1edb4d416d56da11e5397a961aca8ae/$small"
    fi
fi

if [[ "$platform" == Linux-aarch64 ]]; then
    check_file bd122b7c9983b1cdc1f12d44b8dfe20778ba3a7f78b4410ecb1ef62657ef6e99 runtime/llama/llama-server
else
    if [[ "$action" == prepare ]]; then
        for section in llama cuda; do
            tar --extract --gzip --file "download/${!section}" --directory "runtime/$section" \
                --no-same-owner --no-same-permissions --strip-components=1 --keep-old-files
        done
    fi

    check_file ac14777ad9b2a6c0ce716f14866042e13c4bc3b3f5b188df2f09057c150274ff runtime/llama/llama-server
    check_file 68506b6ce3abb1e22eb6e406b44cde21b0de5c1efc2b71ce421da3c37e3f6fe3 runtime/llama/libggml-cuda.so
    check_file aa570b23c1179da319594325880347a40ab292334a3d4e674dbe6e282f8937ab runtime/llama/libllama-server-impl.so
    check_file 18a5df540d156e9aff0363776fefab7884b614f122847b51c3eb1da772048e5c runtime/cuda/libcublas.so.12
    check_file 974927b9af78cadc0412ea3ab296da791af02c2dd0de5a35b5f0fbb8dc5d0a4d runtime/cuda/libcublasLt.so.12
    check_file c3a75b33af334a3486d197dbd1584a2985183ba4688d237a2be5f2f679329920 runtime/cuda/libcudart.so.12
fi

case "$action" in
    serve-9b) file=$legacy; name=Qwen/Qwen3.5-9B; port=18082 ;;
    serve-small) file=$small; name=Qwen/Qwen3.5-2B; port=18083 ;;
    serve-qwen4) file=$qwen4; name=Qwen/Qwen4-35B-A3B; port=18084 ;;
    *) exit 0 ;;
esac
for folder in tmp cache/{home,CUDA,huggingface}; do
    [[ -d "$folder" && "$(realpath -e -- "$folder")" == "$root/$folder" ]] || fail "缓存路径越界。"
done
batch=(--batch-size 512 --ubatch-size 256)
context=8192
cache=(--no-cache-prompt --cache-ram 0 --no-cache-idle-slots --slot-prompt-similarity 0 --ctx-checkpoints 0)
if [[ "$benchmark" == true ]]; then
    port=18085
    context=65536
    cache=(--cache-prompt --cache-ram 0 --no-cache-idle-slots --slot-prompt-similarity 0.1 --ctx-checkpoints 4
        --chat-template-kwargs '{"enable_thinking":false}')
fi
if ((parallel > 1)) || [[ "$action" == serve-qwen4 ]]; then
    batch=(--cont-batching --batch-size 1024 --ubatch-size 512)
fi
exec env -i PATH="$PATH" LANG=C.UTF-8 HOME="$PWD/cache/home" TMPDIR="$PWD/tmp" TMP="$PWD/tmp" TEMP="$PWD/tmp" \
    XDG_CACHE_HOME="$PWD/cache" CUDA_CACHE_PATH="$PWD/cache/CUDA" HF_HOME="$PWD/cache/huggingface" \
    CUDA_VISIBLE_DEVICES=0 LD_LIBRARY_PATH="$PWD/runtime/llama:$PWD/runtime/cuda" \
    "$PWD/runtime/llama/llama-server" --model "$PWD/models/$file" \
    --alias "$name" --offline --host 127.0.0.1 --port "$port" --cors-origins localhost \
    --no-ui --no-agent --no-slots --no-mmproj --parallel "$parallel" --ctx-size "$((context * parallel))" --threads 6 \
    "${batch[@]}" --gpu-layers all --fit off --flash-attn on \
    --no-context-shift "${cache[@]}" \
    --jinja --reasoning off --temp 0 --seed 20261218 --log-timestamps --verbosity 3
