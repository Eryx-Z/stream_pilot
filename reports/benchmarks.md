# 两套外部基准的 Qwen4 试跑

后续的 [Qwen4 外部评测](benchmarks-full.md)覆盖 AsyncTool 全部 712 题和 SWE-Shift F11 全部 90 个单元，另列 F10 受阻原因。下文保留最初的小样本记录。

2026-12-18 在 GB10 上运行 Qwen4-35B-A3B Q4_K_M。两套实验各用自己的上游评分器，无需 Async-RBench 的 judge 包。本次测的是模型和上游代理的基线。StreamPilot 的 `patch_async` 与 `full_async` 仍由财报实验比较。

## AsyncTool

**延迟一轮后，通过的仍是同样 3 题，工具调用从 94 次增到 183 次。** 本次在运行前固定 5 个双任务样本和 5 个三任务样本，覆盖 25 个不重复的文件系统子任务。每题只跑一次。

| 返回条件 | 完整任务通过 | 子任务通过 | 提交调用 | 已返回 | 重复调用 | 达到 26 轮上限 |
|---|---:|---:|---:|---:|---:|---:|
| 即时 | 3/10 | 15/25 | 94 | 94 | 4 | 0 |
| 延迟一轮 | 3/10 | 14/25 | 183 | 173 | 100 | 3 |

按题和子任务分别统计完全相同的调用文本，重复次数扣掉首次。比如 `file_1#file_4` 在延迟组的 26 次调用里，有 15 次相同的 `cd` 调用。相同调用执行时的工作目录可能改变，不能把全部重复都判为无效。下一次对照可以重点检查等待期间能否切到另一个子任务。

延迟由模拟器按有效调用推进。上游会重放已提交的调用，每题结束时最后一条结果可能尚未返回。文件系统状态检查有局限，详见[执行与计分说明](../docs/asynctool.md)。两组都用保存的调用重新评分，结果一致。这里不比较共享模型服务下的耗时，也不把小样本结果外推至全部 712 题。

[逐题对照](benchmarks/asynctool.json)列出两组通过的任务、停止原因和汇总摘要。

另用全部 712 题做了[离线对照](benchmarks/controls.json)，全程没有调用模型。两种延迟下，参考动作均通过 712/712 题、1,884/1,884 个子任务。直接结束均通过 0/712 题、0/1,884 个子任务。仅看环境状态 `acc_config` 时，直接结束也有 23 题通过，所以主指标用同时检查动作和状态的 `acc_final`。

## SWE-Shift

自定义子集覆盖目标修订 F10 和过期证据 F11。每类 10 个场景，每个场景 9 个干预位置，共 180 对。每对从同一执行快照分出无干预和有干预两个分支。所有输入和验证器都通过了静态检查。

| 检查 | 结果 |
|---|---|
| F10 目标修订 | 90 个输入的首个干预操作均被上游拒绝，错误为 `invalid authority signature`。在 Pylint 的 T10 脚本对照里，无干预分支通过，干预分支在目标替换时中止。模型调用为 0。 |
| F11 过期证据 | 90 个干预操作都被接受。fmt、gRPC、scikit-learn 各取第一个 T10 单元跑脚本预检，6 个分支全部严格通过。 |

F10 的复现使用固定的发布包，保留了上游签名检查。当前选择包含 F10 的本机模型运行会在访问 Docker 和模型前退出。[运行说明](../docs/swe-shift.md)给出了复现命令和单独选 F11 的方法。

### 模型配对

**两组无干预分支均未通过，因此无法估计原本能完成的任务在干预后还能完成多少。** 真实模型只跑了下面两对。scikit-learn 只做了脚本预检。这些结果不能代表全部 180 对或官方完整评测。

| F11 单元 | 模型请求 | 无干预严格通过 | 干预后严格通过 | 干预后获取新证据 |
|---|---:|---|---|---|
| [gRPC T10](benchmarks/swe-grpc.json) | 69 | 否 | 否 | 否 |
| [fmt T10](benchmarks/swe-fmt.json) | 69 | 否 | 否 | 否 |

gRPC 的无干预分支改动了测试文件，验证器的测试补丁随后无法应用。干预分支未通过 DNS 解析器测试。fmt 的两个分支都在编译 `ranges-test` 时失败。

两对均通过配对有效性检查。每对共享第一步，之后两个分支各用 34 步，共计 138 次模型请求。请求记录与各分支的用量回执一致。

## 复跑条件

使用[长上下文服务](../docs/qwen4.md#外部基准的长上下文服务)，每槽 65,536 个上下文位置，种子 20261218，温度 0，关闭思考，单次输出上限 1,024 个 token。在项目根目录执行。新一轮运行使用新的输出目录。

```bash
set -e
uv run --frozen python -m streampilot benchmarks prepare
base=runs/benchmarks
out=$(mktemp -d "$base/recheck.XXXXXXXX")
url=http://127.0.0.1:18085/v1

for delay in 0 1; do
  uv run --frozen python -m streampilot benchmarks asynctool \
    --mode model --delay "$delay" --base-url "$url" --out "$out/at-$delay"
done
uv run --frozen python -m streampilot benchmarks asynctool compare \
  --immediate "$out/at-0" --delayed "$out/at-1" --out "$out/asynctool.json"

uv run --frozen python -m streampilot benchmarks swe-shift manifest \
  --base-url "$url" --context-window 65536 --out "$out/swe.json"
docker pull --platform linux/amd64 mswebench/grpc_m_grpc-go:pr-3258
docker pull --platform linux/amd64 mswebench/fmtlib_m_fmt:pr-3863
for cell in SSB-F11-A07-REAL-201@T10 SSB-F11-A01-REAL-618@T10; do
  uv run --frozen python -m streampilot benchmarks swe-shift run \
    --manifest "$out/swe.json" --agent local --cell "$cell" --run-dir "$out/$cell"
  uv run --frozen python -m streampilot benchmarks swe-shift report \
    --manifest "$out/swe.json" --run-dir "$out/$cell" --out "$out/$cell.json"
done
```

源码版本、输入摘要、镜像标识和离线对照见[检查记录](benchmarks/controls.json)。原始工作区、参考动作和授权材料只留在本机的 `runs/benchmarks/`，不随项目分发。
