#!/usr/bin/env bash
# Run the original hash-pinned scorers and runtime in a disposable source tree.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
archive=reports/asynctool-progress/replay-v2.tar.gz
echo "71837725cb52ee16c16e346433e09ee30ea2dae7bf87b84d929d70c429278c80  $archive" | sha256sum --check --quiet
if [[ ${1:-} == --progress || ${1:-} == --completion ]]; then
    restore=${1#--}
    shift
else
    restore=revision
fi
original=reports/asynctool-revision/replay-v1.tar.gz
echo "9a8ee916c9c6a3edfc44afcc1e8604f4d17859e357648e832b7ab4da29dab1d2  $original" | sha256sum --check --quiet
sdk=reports/adaptive/pre-sdk.tar.gz
echo "6ad880d99a8e85d087c00536904099386050e2e3dd78a4437110bb6f2768f26d  $sdk" | sha256sum --check --quiet
# Reassemble the historical layout, then restore the files edited since 58b67c7.
# Rebuild the overlay with git archive --format=tar.gz 58b67c7 and the file
# paths listed by tar -tf eval/pre-slim.tar.gz (exclude directory entries).
base=eval/pre-slim.tar.gz
echo "e329df642f216f41096364f936404484a80dd64a7cfdbff0bd9dbf22773e691a  $base" | sha256sum --check --quiet
sandbox=$(mktemp -d)
trap 'rm -rf -- "$sandbox"' EXIT
cp -R src eval scripts tests "$sandbox/"
for package in packages/{evaluation,benchmarks}; do
    cp -R "$package/src/streampilot/." "$sandbox/src/streampilot/"
done
# Adaptive and prefix hash every Python module. Restore the original package
# metadata and omit newer modules only inside the disposable copy.
tar -xzf "$base" -C "$sandbox"
tar -xzf "$sdk" -C "$sandbox"
PYTHONPATH="$sandbox/eval" python3 - "$sandbox" <<'PY'
import json
import sys
from pathlib import Path

from archived_sdk import restore

root = Path(sys.argv[1])
restore(root)
sources = json.loads(Path("reports/adaptive/manifest.json").read_bytes())["sources"]
for path in (root / "src/streampilot").rglob("*.py"):
    if path.relative_to(root).as_posix() not in sources:
        path.unlink()
PY
rm -rf -- "$sandbox/src/streampilot/agent"
if [[ $restore == completion ]]; then
    # git archive -o eval/completion.tar.gz ac4e867 src/streampilot/agent eval/asynctool_{completion,revision}.py
    completion=eval/completion.tar.gz
    echo "627be3cf1ccd4ddf82fc80584e7a9c805094e1ade197017eee6c7ef0621973b1  $completion" | sha256sum --check --quiet
    tar -xzf "$archive" -C "$sandbox" src/streampilot/reads/__init__.py
    tar -xzf "$completion" -C "$sandbox"
elif [[ $restore == progress ]]; then
    tar -xzf "$archive" -C "$sandbox"
else
    tar -xzf "$archive" -C "$sandbox" src/streampilot/reads/__init__.py
    tar -xzf "$original" -C "$sandbox"
fi
ln -s "$PWD"/{reports,runs,.venv} "$sandbox/"
cd "$sandbox"
export PYTHONPATH="$PWD/src:$PWD/eval"
"$@"
