#!/usr/bin/env bash
# Replay the original local index verifier with its exact HEAD and unstaged files.
set -euo pipefail
umask 077
fail() { printf '复核失败 · %s\n' "$*" >&2; exit 1; }
[[ $# == 0 ]] || fail "请执行 bash $0，无需参数"
root=$(cd "$(dirname "$0")/../.." && pwd -P)
archive="$root/runs/qwen4-eryx-20261227.dBv7anUt"
python="$root/.venv/bin/python"
base=f0f6a5b5382e91a671bbf4feadf1447b860e2ad0
sdk=41d3bd89ce69f04307cebc148c231feb25b1b84a
snapshot=932a76908132416dc1b76f194ae8f8dc4510492b

[[ -x $python ]] || fail "缺少 $python，请先安装项目开发环境"
[[ -f $archive/verify.py ]] || fail "缺少原始实验目录 $archive，仅能在保留本机记录时运行"
for path in sdk-kv sdk-concurrency sdk-long benchmarks/sp-wait-20261220; do
    [[ -d $root/runs/$path ]] || fail "缺少历史记录 runs/$path"
done
# The ignored archive contains executable code. Check it before invoking Python.
(cd "$archive" && sha256sum --quiet --check <<'HASHES'
5548e35c22fa88a35cabd1b3d8375cee0717bb1931ad2e078cfacb74cae00a85  verify.py
e847d35cffb0ab205db75823bdbf742fd4fde05d320158e9261c0871ae6c4661  source-extra.sha256
HASHES
) || fail "原始核验脚本或源码摘要清单不匹配"

tmp=$(mktemp -d)
tmp=$(realpath "$tmp")
trap 'rm -rf -- "$tmp"' EXIT
# Keep inherited Git settings from redirecting the checkout to the caller's tree.
mapfile -t git_vars < <(git rev-parse --local-env-vars)
unset "${git_vars[@]}"
export GIT_ALLOW_PROTOCOL=file GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
git clone --quiet --local --no-hardlinks --no-checkout "$root" "$tmp/repo"
cd "$tmp/repo"
[[ $(git rev-parse "$snapshot^") == "$sdk" && $(git rev-parse "$sdk^") == "$base" ]] ||
    fail "本地缺少采集时的完整 Git 历史"
git checkout --quiet --detach "$base"
git restore --source="$snapshot" --worktree -- .
# The archived verifier compares the exact diff, including hunk placement.
git config --local diff.algorithm histogram
git config --local core.abbrev 7
sha256sum --quiet --check "$archive/source-extra.sha256"

mkdir runs
ln -s "$root"/runs/{sdk-kv,sdk-concurrency,sdk-long,benchmarks} runs/
PYTHONPATH=src:packages/benchmarks/src:eval PYTHONOPTIMIZE=0 \
    "$python" -B -P -s "$archive/verify.py"
