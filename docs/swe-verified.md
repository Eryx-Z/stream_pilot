# SWE-bench Verified 代码修复对照

用相同的模型、工具和预算，在相同仓库上比较三种读调度方式。任务来自 [SWE-bench Verified 固定版本](https://huggingface.co/datasets/SWE-bench/SWE-bench_Verified/tree/78f471bf655a3137b2e8a75af1501690ec009ec3)，补丁由 [SWE-bench 测试与判分程序](https://www.swebench.com/SWE-bench/guides/evaluation/)验证。[首轮报告](../reports/swe-verified-live/README.md)记录 20 道题的结果。

| 组 | partial_reads | coalesce_ms | 读取行为 |
|---|---|---:|---|
| A | False | 0 | 等本批结束再请求模型 |
| B | True | 0 | 部分结果可用时立即请求模型 |
| C | True | 20 | 最多再收集 20 ms，若所有结果到齐就立即继续 |

三组都允许在模型还在输出时启动工具。A 也能并行执行同一轮的多个读取。实验只改变何时可以开始下一轮推理。三组均不注入工具延迟，不规定工具顺序或任务依赖图。

上表为默认对照。加 `--adaptive-wake` 后，A、B 保持不变，C 改用 `partial_reads=True, adaptive_wake=True, coalesce_ms=0`。[唤醒策略](event-runtime.md#按在途时间唤醒)由通用 Runtime 实现，评测宿主只传入配置。两种实验都不启用 `adaptive_coalesce`。[新三组实测](../reports/swe-verified-wake/README.md)与固定窗口的结果分开存放。

## 依赖边界

所有评测适配逻辑都在 [可选评测包](../packages/benchmarks/src/streampilot_benchmarks/swe_verified/)中。SDK 与 Pi 不导入评测包。评分器使用独立 Python 环境。删除评测目录后的独立验收命令为 `bash scripts/verify_isolation.sh`。

| 组件 | 接收 | 产出 |
|---|---|---|
| [抽样器](../packages/benchmarks/src/streampilot_benchmarks/swe_verified/dataset.py) | 校验过摘要的 500 道题 | 仅含公开字段的清单 |
| [工作区](../packages/benchmarks/src/streampilot_benchmarks/swe_verified/workspace.py) | 每题对应的官方镜像 | 独立的文件树、查询结果和 Git diff |
| [Agent 宿主](../packages/benchmarks/src/streampilot_benchmarks/swe_verified/agent.py) | Issue 原文、通用文件工具和测试接口 | 运行轨迹、模型原文、用量、修改提案 |
| [评分器](../packages/benchmarks/src/streampilot_benchmarks/swe_verified/grader.py) | 补丁、完整评测数据 | 在全新容器执行官方脚本，记录结果和故障 |
| [统计器](../packages/benchmarks/src/streampilot_benchmarks/swe_verified/metrics.py) | SDK 事件、回执、请求和评分记录 | 校验时间线、补丁摘要和镜像，输出逐场 CSV |

模型看不到参考补丁、隐藏测试、评分结果和组别。每场使用新的无网络 Docker 工作区，不挂载宿主机目录。`files`、`search`、`read` 读取当前工作区。`test` 在一次性容器中应用当前 diff 后运行模型指定的命令，测试对文件系统的副作用随容器销毁。

## 编码宿主的测试支持

在[首轮轨迹审查](../reports/swe-verified-live/test-parallelism.md)之后，宿主增加了以下支持。[同题重跑报告](../reports/swe-verified-p01/README.md)比较了两轮的并行行为和成本。三组共用相同的工具和初始提示。SDK、Pi 和 Runtime 沿用原实现。

- **P0** 每场开始时，用隔离的 Python 读取解释器版本、pytest 模块和命令的可见性以及少量已跟踪的常见入口、配置文件名。探测不导入仓库模块，不执行测试，耗时计入求解时间。入口只表示文件存在。模型仍需判断适用范围。测试命令使用 Bash 的 `pipefail`，避免最后的 `tail` 掩盖上游命令失败。Python 脚本自行捕获异常或忽略子进程状态时仍需查看输出。
- **P0** 格式错误时，宿主根据这次请求的工具启动事件，报告实际启动的工具。如果输出中提到了测试且本轮没有测试启动，重试反馈会明确告知模型。宿主不会执行被拒绝的尾部或自动补发调用。
- **P1** 提示给出一个与具体项目无关的 JSONL 示例。在复现与查找互相独立且都有用时，可以同轮先发出慢测试，再发起搜索。没有指定题目、测试命令或依赖图。模型可以直接提交，测试和并行均为可选。

轨迹增加 `test_environment`、`discovery_ms` 和重试会话中的 `retry_feedback`。新旧宿主请分开输出，保留原始记录。模型在同一回复中发出多次调用、工具执行区间重叠、使用部分结果在旧工具结束前启动新调用，这三项分别统计。

一个 SDK 会话对应一个稳定的工作区版本。所有读取结算后，模型可用 `TEXT` 和 `FINISH` 提交一次精确替换或 `DONE`。只有会话正常结束且替换目标唯一，宿主才会写文件。接下来用原始 Issue、最近 18,000 个字符的历史观察与编辑结果开启新会话。写入不会注册成只读工具。这项实验覆盖跨轮读取，写入仍串行。

## 复现

需要 Python 3.12、uv、可用的 x86-64 Docker 和回环端口上的 Qwen4 vLLM。模型名为 `Qwen/Qwen4-35B-A3B`，上下文 65,536 tokens。只对可信的官方镜像和已核验的发布数据执行以下步骤。工作目录保留原始输出、测试和答案，请勿公开。

从仓库根目录在 Bash 中执行。初次准备需要联网。抽样按 `sha256("{seed}:{instance_id}")` 升序取前 20 个，抽样前不读取题目难度或参考修复内容作为筛选条件。

```bash
set -eu
umask 077
mkdir -p runs
d=$(mktemp -d runs/swe-verified.XXXXXXXX)
mkdir -p "$d/frozen/swe_verified"
cp packages/benchmarks/src/streampilot_benchmarks/swe_verified/*.py "$d/frozen/swe_verified/"
m=streampilot_benchmarks.swe_verified
bench=(uv run --frozen --project packages/benchmarks)
"${bench[@]}" --with pyarrow==27.0.0 python -m "$m.dataset" \
    --download --data "$d/data.jsonl" --sample "$d/sample.jsonl" \
    --count 20 --seed 20261230

uv venv --python 3.12 "$d/grader-venv"
uv pip install --python "$d/grader-venv/bin/python" swebench==5.0.2
url=http://127.0.0.1:18088/v1
curl -fsS "$url/models" > "$d/models.json"
"${bench[@]}" streampilot-benchmarks swe-verified \
    --sample "$d/sample.jsonl" --out "$d/live" --url "$url" --pull
```

镜像已就绪时去掉 `--pull`。加 `--only pytest-dev__pytest-7205` 可只跑清单内的指定题，顺序仍以原清单为准。按题轮换 ABC、BCA、CAB、CBA、BAC、ACB，三个工作区均从相同镜像重新创建。按场写入 `live/attempts`，重启时跳过已写入的场次。配置变化时请使用新目录。

每场最多 20 个模型请求、40 个工具调用、180 秒，所有 SDK 会话共享预算。使用 SDK 的 `VllmChat` 参数，温度 0，种子 20261218，关闭思考，单次输出上限 1,024 tokens。格式错误、无进展或提交格式不合格时，若有完整用量且预算允许，宿主最多重新开启两次会话。被拒绝的输出不会用于修改文件。所有重试都计入耗时与请求预算。

执行评分和汇总。评分容器不联网，不加载 SDK。容器内配置 `PIP_NO_INDEX=1` 和 `PIP_NO_BUILD_ISOLATION=0`，让 pip 使用镜像已有的构建依赖。运行时使用官方包的测试规格、补丁应用命令、测试脚本和判分函数。评分结果以 `(instance_id, mode)` 分开，避免复用另一组的结果。

```bash
PYTHONPATH=packages/benchmarks/src "$d/grader-venv/bin/python" -m "$m.grader" \
    --data "$d/data.jsonl" --predictions "$d/live/predictions.jsonl" \
    --out "$d/live/grades"
"${bench[@]}" python -m "$m.metrics" --runs "$d/live/attempts" \
    --grades "$d/live/grades/grades.jsonl" --out "$d/attempts.csv"
```

无补丁按未解决处理。即使中途触发请求上限，仍提交已落盘的修改。超时和基础设施故障单列为未知，评分器非零退出。修复环境后可再次运行评分命令。已有有效结果受任务和补丁摘要保护。

### 核对评分环境和三组配对

在评分环境中，把同一批题的官方参考补丁送入全新容器。参考补丁的输入、日志和结果均保存在单独目录，绝不能作为模型输入。这里的 `A` 仅用于兼容评分文件的组别字段，参考补丁不计入实验。以下命令使用前面的变量，汇总脚本检查固定的 20 题、运行顺序、镜像、补丁摘要和参考补丁评分。

```bash
PYTHONPATH=packages/benchmarks/src "$d/grader-venv/bin/python" - "$d" <<'PY'
import json, sys
from pathlib import Path
from streampilot_benchmarks.swe_verified.dataset import load, load_sample
from streampilot_benchmarks.swe_verified.grader import grade

root = Path(sys.argv[1])
tasks = {r["instance_id"]: r for r in load(root / "data.jsonl")}
pred = root / "controls/gold.jsonl"
pred.parent.mkdir(exist_ok=True)
with pred.open("w") as out:
    for row in load_sample(root / "sample.jsonl"):
        key = row["instance_id"]
        print(json.dumps({"instance_id": key, "mode": "A", "model_patch": tasks[key]["patch"]}), file=out)
grade(root / "data.jsonl", pred, pred.parent / "gold")
PY

# psf__requests-1766 的独立离线复核，放在模型和常规评分都完成之后
uv pip install --target "$d/httpbin-site" --python-version 3.11 --only-binary=:all: \
    -r reports/swe-verified-live/httpbin-requirements.txt
PYTHONPATH=packages/benchmarks/src "$d/grader-venv/bin/python" \
    reports/swe-verified-live/httpbin_check.py "$d"
"${bench[@]}" python -I reports/swe-verified-live/analyze.py "$d" --out "$d/report"
```

`psf__requests-1766` 的测试默认访问外部 HTTPBin。原始断网环境中参考补丁也失败，统计时单列。复核脚本用测试自带的 `HTTPBIN_URL` 在各评分容器的回环地址启动独立 HTTPBin。混合大小写协议测试切换 HTTP 与 HTTPS，旧版 Requests 读取仓库内置的信任列表。只在一次性容器中把临时 localhost 证书附加到这个列表。保留证书验证，原样运行官方脚本。先验证未修改的代码未解决、参考补丁已解决，再复评三份模型补丁。该补测不改原始判分。

## 如何读结果

- **时延**从宿主开始求解到提取 diff，包含模型、工具、沙箱内的自主测试和编辑。不含下载、创建初始容器或事后隐藏测试。快但未解决的题也进入全量成本，同时单列同题都解决的配对。
- **读取批次**指一次模型响应中提议了至少一次读取。发出两次及以上为多读批次。测试属于只读计算。
- **时间机会**指同一批有调用成功，且在发出该批的模型流结束与首个成功结果二者较晚时刻，仍有同批工具尚未结算。报告超过 20、100 和 500 ms 的数量。不同批次的时间段可能重叠。时间机会只能证明存在等待空档。
- **实际利用**先数 SDK 的在途快照和 WAIT，再数部分推理后发起的新读取。有效新读取要求同一会话中未执行过相同工具和参数，且正常返回。测试返回非零退出码仍是可用观察。只有启动时快照中的工具尚有未结算项才算实际重叠。工具重叠本身不能证明新调用确实依赖先前返回值，需另查模型原文与回执。
- **开销**根据服务端 usage 汇总每次请求的输入、输出与合计。使用量缺失单列，不补零。部分请求的总用量与相对 A 的整题增量分开看，后者还受模型选择不同路径的影响。
