# 复核 eryx 实验

[实验结论](README.md) · [Pi 方法](pi.md) · [M6-load 方案](../../eval/fixtures/architecture-load.md)

## 复核已发布的数据

进入仓库根目录。需要 Node.js 22.19 以上、仓库的 Python 3.12 环境和[固定版 AsyncTool](../../docs/asynctool.md) 的独立环境。已有依赖时只需运行第一条命令。它不会连接模型、创建 SSH 隧道或修改发布数据。

```bash
bash scripts/verify_eryx.sh
```

新环境首次准备依赖可使用以下命令。准备过程可能访问软件源和上游仓库。

```bash
uv sync --locked
uv run --frozen python -m streampilot benchmarks prepare --suite asynctool
```

| 证据 | 检查方式 |
| --- | --- |
| Pi 原始批次和生成器 | [pi_report.py](../../eval/pi_report.py) 只导入无模型的 TypeScript 题单，核对分配、调用、实际读取区间、回执标记、答案、首轮请求摘要和配对统计 |
| 服务采样 | [eryx_evidence.py](../../eval/eryx_evidence.py) 比较四批服务信息、请求总量、用量差额和两轮 Pi 的首请求摘要，检查采样窗口边界与计数回退 |
| M6 原始会话 | [architecture_load.py](../../eval/architecture_load.py) 校验清单、同题互斥和并发上限，重建模型所见输入并复算已返回的只读工具结果。E1 再用[原评分器](../../eval/architecture_report.py)核对上游评分、CSV 和汇总。E2 使用 `--verify-prefix`，不出成绩 |
| 唤醒与失败分析 | [eryx_diagnosis.py](../../eval/eryx_diagnosis.py) 从时间戳和结构化调用重新计算，核对部分回执推理总数及未发起新读取的轮数 |

复核脚本把 E1 的 `trials.jsonl.gz` 和 E2 的 `journal.jsonl.gz` 解压到临时目录。当前复核程序直接读取[采集时的源码归档](sources-v1.tar.gz)、[旧采集器](pi/collector-v1.txt)和[原版 Pi 入口](pi-index-v1.txt)核对摘要，不执行归档代码。历史工具回执按原种子单次计算。脚本还需要 [M6 题单及评分对照](../m6/README.md)。归档提供内部一致性检查，无法单独证明远端身份或单次推理的服务端耗时。

## 核对 E2 暂停边界

[中断记录](e2-paused/interruptions.json)按五段采集分别记录结束原因、累计会话数、累计日志摘要和退出后的空闲样本。前四段由旧采集器在最后一轮没有文字且达到会话截止时间时中止。最后一段按用户要求暂停。

1. 按每段的 `committed_sessions` 读取原始完成顺序的 [journal.jsonl.gz](e2-paused/journal.jsonl.gz)。每个边界重新计算从首行至该行的 `prefix_sha256`，与当时的日志副本比对。最终摘要针对解压后的 558 行。
2. 核对每段 `idle_after` 中运行和排队请求均为零。若有下一段，核对其首个样本的累计请求及用量与空闲样本相符。[服务采样](e2-paused/service.jsonl.gz)中每段均保留独立的模型和版本头。
3. 对比各段服务计数增量与落盘会话的请求数，差额单列为 `unaccounted_requests`。总时长包含暂停间隔。没有服务端逐请求日志，差额无法可靠分到特定组别。

## 用现有服务重新采集

**当前评测已暂停。** 下列命令仅供以后启动新实验时参考，会向模型发请求。使用无其他流量的同一服务，逐批执行并使用新的输出目录。采集器不启停模型。若服务位于 eryx，在独立终端保持下列转发，已有相同隧道时跳过。

```bash
ssh -NT -o ExitOnForwardFailure=yes -L 127.0.0.1:18086:127.0.0.1:18086 eryx
```

在仓库根目录的另一个终端执行。`/v1/models` 需有 `Qwen/Qwen4-35B-A3B`。Pi 使用 `/v1/responses`，M6 使用 `/v1/chat/completions`。采样还需要 `/version` 和 `/metrics`。

```bash
mkdir -p runs
dest=$(mktemp -d runs/eryx-repeat.XXXXXXXX)
export PYTHONPATH=src:packages/benchmarks/src:eval PYTHONHASHSEED=10 PYTHONNOUSERSITE=1
export PYTHON_DOTENV_DISABLED=1 PYTHONDONTWRITEBYTECODE=1
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
py=runs/benchmarks/asynctool/.venv/bin/python
```

### Pi

按 [Pi 接入](../../integrations/pi/README.md) 准备 Node 依赖和 Pi Coding Agent 1.10.0。`--sdk` 指向该 SDK 的入口。可以先用 `--smoke` 加独立的输出目录验证 12 个会话，流程检查不参与评分。

```bash
sdk="$(npm root -g)/@earendil-works/pi-coding-agent/dist/index.js"
for label in pi stagger; do
    flags=()
    if [[ $label == stagger ]]; then flags+=(--stagger); fi
    python3 eval/vllm_sample.py "$dest/$label.stats" \
        node integrations/pi/live.ts --live --sdk "$sdk" \
        --out "$dest/$label-waves" "${flags[@]}" || break
    .venv/bin/python -P eval/pi_report.py --from-waves "$dest/$label-waves" \
        --root "$dest/$label" || break
    gzip -cn9 "$dest/$label.stats" > "$dest/$label/service.jsonl.gz"
done
```

两次运行分别使用同步发起和 `--stagger`。早期同步记录用的采集器已保留在 [collector-v1.txt](pi/collector-v1.txt)，新代码增加了可选错峰参数。错峰开始前无需修改提示和题目。

### M6-load

`SERVER_TAG` 填写用于复测的实际构建和启动参数。[本次标识](e1/backend.json) 中的加速配置来自服务提供者，采样只核对可见的模型标识、上下文和版本。先运行 `stage=e1`。检查服务、对照和 160 个会话均可复核后，将第一行改成 `stage=e2` 重新执行本段，得到 1,440 个会话。

```bash
stage=e1
python3 eval/vllm_sample.py "$dest/$stage.stats" \
    "$py" -P eval/architecture_load.py --live --stage "$stage" \
    --root "$dest/$stage" --backend "${SERVER_TAG:?set actual backend details}" &&
"$py" -P eval/architecture_load.py --create --root "$dest/$stage" &&
gzip -cn9 "$dest/$stage/trials.jsonl" > "$dest/$stage/trials.jsonl.gz" &&
gzip -cn9 "$dest/$stage.stats" > "$dest/$stage/service.jsonl.gz"
```

新采集使用[修复后的随机回执规则](../m6/README.md#随机回执与评分)，不能续接旧批次。默认 `--partial-grace-ms 0`。若另测合并窗口，须预先固定数值，并另开实验目录。每题八个会话依次执行，`journal.jsonl` 逐条同步到磁盘。同版同配置中断后可用 `--verify-prefix` 核对未完成日志。保留失败行，在同一采集命令中加入 `--resume`，采样文件另起名称。续采只补每题未完成的后缀。中断产生的额外请求及分段采样另行核对与披露。

[服务采样脚本](../../eval/vllm_sample.py) 从本次采集的临时脚本整理而来，保留同样的字段、接口与约半秒的采样间隔，额外检查重复的引擎指标。重跑的模型、批次和系统时序都有随机性，原始记录才是复核已报告数值的依据。
