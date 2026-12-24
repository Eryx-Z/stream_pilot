# 复核与复测

## 离线复核

在仓库根目录使用 Python 3.12、项目的开发依赖和[固定版本的 AsyncTool](../../docs/asynctool.md)。首次准备环境可能需要访问软件源和上游仓库。已有环境可以跳过这一步。

```bash
uv sync --locked
uv run --frozen python -m streampilot benchmarks prepare --suite asynctool
```

运行[复核脚本](../../scripts/verify_m6_full.py)。它在临时目录恢复[采集时的 Agent 源码](../asynctool-revision/replay-v1.tar.gz)和会话记录，不访问推理服务，不覆盖报告。本机全量复核约需 9 分钟。可加 `--study e2`、`--study repo` 或 `--study single` 单独运行。仓库实验只需要项目的 Python 环境。

```bash
python3 scripts/verify_m6_full.py
```

- **E2** 使用[原采集器的校验入口](../../eval/architecture_load.py)，从题单和源码重建清单，检查同题顺序、并发上限、首轮输入、每轮可见回执、工具输入与输出和完成条件，再运行上游评分器。对照文件、每题成绩、汇总和配对区间都要与存档一致。[首轮重放](../../eval/architecture_overlap.py)和[诊断](analysis.py)单独核对。
- **仓库** 使用[离线核对程序](../../eval/architecture_repo_report.py)重新选取符号，检查调用权限、流式派发时间和每轮模型输入，用采集时的源码重算文件名和行号。独立运行一次 pytest 和一次 Ruff，确认两种检查的预期结果。原会话的工具时长以采集记录为准。
- **单客户端** 对[补充实验](single-plan.md)使用与 E2 相同的核对程序和评分器，再逐项匹配 E2 中对应的题目、时延、策略和首轮输入。校验采集时钟的并发峰值为 1。独立核对本项时仍需保留发布的 E2 数据。
- **三次采集** 不带 `--study` 运行时，另核对三次服务采样的模型标识、权重来源、上下文上限、服务版本和时间窗口。采集按 E2、仓库、单客户端的顺序进行。
- **共同限制** 清单绑定了采集时的源码与依赖锁文件。代码改动会触发摘要不一致，应使用对应版本复核。服务采样只能交叉核对窗口、并发和总量。客户端记录不能独立证明远端硬件配置或单请求的服务端时间。

E2 的 `--failures` 步骤从原始记录重新检查推理失败轮的完整输出行，并按[既有工具类型清单](../protocol-e1/ordered/contracts.json)分组。清单的 SHA-256 记录在 [failures.json](failures.json)。如需从上游工具重建清单，按[此前的离线复核步骤](../protocol-e1/ordered/README.md#离线复核)安装可选的 `jsonschema==4.26.0`。这些诊断不改变计分。

如需查看首轮重放中慢读所在位置的影响，可用[开发集的同一分组函数](../protocol-e1/ordered/analysis.py)。该命令只读取已经核验的全量重放记录。

```bash
PYTHONPATH=reports/protocol-e1/ordered:src:packages/benchmarks/src:eval .venv/bin/python -P -c \
  'from analysis import first_turn, Path; print(first_turn(Path("reports/m6-full/e2")))'
```

## 配对核对首个工具的启动时间

逐题取两组 `tool.started` 首次出现的时间差。输出依次为策略、都有读取的题数、候选更早的题数和提前秒数的中位数。逐题差值的中位数通常与两列中位数之差不同。

```bash
python3 - <<'PY'
import csv
from collections import defaultdict
from statistics import median

times = defaultdict(dict)
with open("reports/m6-full/e2/sessions.csv") as f:
    for row in csv.DictReader(f):
        if row["profile"] == "skew" and row["first_ns"]:
            times[row["case"]][row["policy"]] = int(row["first_ns"])
for arm in ("C", "D"):
    lead = [(t["B"] - t[arm]) / 1e9 for t in times.values() if "B" in t and arm in t]
    print(arm, len(lead), sum(x > 0 for x in lead), median(lead))
PY
```

## 在新目录重复实测

以下命令会发送真实推理请求，只适用于已启动并空闲的兼容服务。服务须在本机回环地址 `127.0.0.1:18086` 提供模型、版本及指标接口。将环境变量 `SERVER_TAG` 设为实际的服务版本和配置。首次采集前应先复核[开发集流程](../protocol-e1/ordered/README.md)。与原实验相同，三次采集先后执行，服务采样窗口不重叠。

```bash
set -eu
umask 077
export PYTHONPATH=src:packages/benchmarks/src:eval PYTHONHASHSEED=10 PYTHONNOUSERSITE=1
export PYTHON_DOTENV_DISABLED=1 PYTHONDONTWRITEBYTECODE=1
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
py=runs/benchmarks/asynctool/.venv/bin/python
localpy=.venv/bin/python
work=$(mktemp -d runs/m6-live.XXXXXXXX)
echo "$work"
tag="${SERVER_TAG:?} M6-full-plan=$(sha256sum reports/m6-full/plan.md | cut -d' ' -f1)"

"$py" -P eval/vllm_sample.py "$work"/e2.stats \
  "$py" -P eval/architecture_load.py --live --stage e2 \
  --partial-grace-ms 200 --backend "$tag" --root "$work"/e2
gzip -n -9 -c "$work"/e2.stats > "$work"/e2/service.jsonl.gz
"$py" -P eval/architecture_load.py --create --root "$work"/e2
gzip -n -9 -c "$work"/e2/trials.jsonl > "$work"/e2/trials.jsonl.gz
"$py" -P eval/architecture_overlap.py --create --root "$work"/e2
"$py" -P reports/m6-full/analysis.py --create --root "$work"
"$py" -P reports/m6-full/analysis.py --failures --create --root "$work"

"$localpy" -P eval/vllm_sample.py "$work"/repo.stats \
  "$localpy" -P eval/architecture_repo.py --live --root "$work"/repo
gzip -n -9 -c "$work"/repo.stats > "$work"/repo/service.jsonl.gz
"$localpy" -P eval/architecture_repo_report.py --create --root "$work"/repo

"$py" -P eval/vllm_sample.py "$work"/single.stats \
  "$py" -P reports/m6-full/single.py --live --backend "$SERVER_TAG" \
  --root "$work"/single
gzip -n -9 -c "$work"/single.stats > "$work"/single/service.jsonl.gz
"$py" -P eval/architecture_load.py --create --root "$work"/single
gzip -n -9 -c "$work"/single/trials.jsonl > "$work"/single/trials.jsonl.gz
"$py" -P reports/m6-full/analysis.py --single --create --root "$work"
```

查看新目录中的 `e2/summary.json` 和 `repo/summary.json` 的 `primary`。E2 主比较的 `wins` 和 `losses` 是单方严格通过的题数。两组都通过时谁更快，要看 `both_mean_saved_s`。仓库主比较按符号配对后对两种检查取平均。两项的计分时间差均以正值表示候选方案更快。`analysis.json` 记录 E2 的失败分类和重叠情况。`single/comparison.json` 只对照两种负载下完全匹配的 20 题。
