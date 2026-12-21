#!/usr/bin/env bash
# Run from the repository root with the existing loopback tunnel and idle model.
# This only samples an already running engine. It never starts or stops vLLM.
set -euo pipefail
export PYTHONPATH=src:eval PYTHONDONTWRITEBYTECODE=1 PYTHONHASHSEED=10
python=.venv/bin/python
for arm in "$@"; do
    case $arm in off|off-last|on|on-last) ;; *) exit 2 ;; esac
    d=reports/prefix/$arm
    mkdir "$d"
    ssh -T "${GB10_HOST:-eryx}" 'for i in {1..500}; do
        echo "$(date +%s.%N) $(nvidia-smi --query-compute-apps=process_name,used_memory --format=csv,noheader,nounits)"
        sleep 1
    done' > "$d/gpu.txt" &
    monitor=$!
    trap 'kill "$monitor" 2>/dev/null || true' EXIT
    "$python" -P eval/vllm_sample.py "$d/service.jsonl" "$python" -P eval/prefix_study.py "$arm"
    kill "$monitor" || true
    wait "$monitor" || true
    trap - EXIT
    gzip -n -9 "$d/gpu.txt" "$d/service.jsonl"
done
