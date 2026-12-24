# StreamPilot 的 KV cache 优化机会

后续实测请看[Snapshot 与 Append 的 2 × 2 对照](../append-cache/README.md)。其中同时记录了引擎预填充量、命中量和工具任务成绩，并核对了仅按公共前缀估算时的偏差。

**先修缓存计量，再用 AsyncTool 长会话验证 vLLM 自动前缀缓存。** 现有短任务很难跨过 2,176 token 的命中边界。长会话中，v3 约 44.3% 的输入 token 有相同且对齐的历史前缀。直接调用有 50.1%，所以缓存也可能缩小两者的耗时差。

本次只做本地回放、重新分词和合成流测试。未启动模型，未修改 SDK、服务或评测默认配置。[离线复算](#离线复算) · [GB10 上的短前缀方案](../../docs/kv-cache-backend.md)

## 先分清三种结果

| 证据 | 观测 | 能判断什么 |
|---|---|---|
| [仓库检查任务](../prefix/README.md) | 缓存开启，456 个请求查询 295,576 个 token，命中 0。最长输入 718 | 请求比[命中粒度](../prefix/on/config.json)短，零命中符合预期 |
| [重复相同长输入](../prefix/probe-on.jsonl) | 3,039 token 输入，第一次冷算，后两次各命中 2,176。三次客户端都没有 `cached_tokens` | 同一配置能复用。客户端缺字段时不能填 0 |
| [1.0.0 的 AsyncTool](../final-benchmark/isolated/server.jsonl.gz) 和 [SDK](../final-benchmark/sdk/server.jsonl.gz) | 两个窗口的服务端查询和命中增量都为 0 | 命中率无定义。SDK 的 568 次请求有 560 次返回用量，已知最长 912，其余 8 次缺测 |

### 可以直接修的计量错误

[Chat](../../src/streampilot/agent/local.py#L73) 和 [Responses](../../src/streampilot/agent/local.py#L177) 都在流结束时执行 `counts.update(...)`。[现有用例](../../tests/test_architecture.py#L91)允许两轮共用同一个字典。用合成 SSE 顺序跑两轮，第一轮输入 3,039、缓存 2,176，第二轮输入 739、缺少缓存字段。两条路径都返回了 `input_tokens=739, cached_tokens=2176`，无法通过 [valid_usage](../../src/streampilot/providers/streaming.py#L114)。第二轮显式传 0 则正常。[SDK 评测](../../eval/sdk_native.py#L198)每轮新建字典，未发现旧值污染这批结果。

建议在每条流开始时清掉五个标准用量字段，完整读完才写入本轮结果。失败、取消、提前关闭都保留未知。补测正数后缺字段、显式 0、可选推理 token 缺失和中途取消。并发请求各用独立字典。

[采集器](../../eval/vllm_sample.py#L12)已经记录查询与命中，[通用汇总](../../eval/eryx_evidence.py#L25)只输出命中。新报告可沿用[已有校验](../../eval/prefix_report.py#L43)，报告两项增量及其比值，查询为零时比值为 `null`。拒绝计数回退和命中超过查询。保留旧归档的复核口径。

## 最值得跑的实验

从[逐会话隔离的延迟组](../final-benchmark/README.md)重建 712 对任务。它使用[原生 Chat 工具调用](../../eval/asynctool_native.py#L152)，与 SDK 的 Responses 快照分开统计。下表固定工具回执与模型输出，只改输入布局。候选请求至少有一个完整的 2,176 token 前缀块。

| 输入布局 | 候选 / 全部请求 | 总输入 token | 可匹配 token | 占输入 | 未匹配 token |
|---|---:|---:|---:|---:|---:|
| 直接调用 | 3,958 / 6,918 | 18,378,802 | 9,206,656 | 50.1% | 9,172,146 |
| 现有 v3 | 3,304 / 6,247 | 16,999,671 | 7,526,784 | 44.3% | 9,472,887 |
| v3 固定规则前移，离线试排 | 3,455 / 6,247 | 16,994,136 | 7,890,176 | 46.4% | 9,103,960 |

**少发请求仍可能要算更多输入。** v3 总输入少 7.5%，但假设上述块全部命中，未匹配量反而多 3.3%。[历史平均省时 12.3%](../final-benchmark/README.md)是在未查询前缀缓存时测得。这里无法推断开启后的胜负。[vLLM 的自动前缀缓存](https://docs.vllm.ai/en/stable/features/automatic_prefix_caching/)主要减少预填充计算，解码、工具和排队仍会影响整题耗时。

**差异出在每轮末尾。** 直接调用的 6,206 次后续请求都保留了上一轮完整输入。v3 的 5,535 次后续请求没有一次完整保留，仍能共享前半段。[策略](../../packages/benchmarks/src/streampilot/asynctool/policy.py#L184)每轮只给消息副本附加当前调度建议。下一轮该位置出现模型动作或新建议。[试排](replay.py#L140)只把不变的规则移到首条用户消息的问题之后，保留角色、动态建议和拦截逻辑。多匹配 363,392 个 token，需实跑检查指令位置对遵循率和重复写入的影响。

以 [file_1#file_4](../final-benchmark/isolated/outcomes.csv#L47) 第 7 次请求为例。前一轮输入 2,317 个 token，本轮输入 2,457 个，但只有前 2,152 个相同，差 24 个就能匹配一个块。规则前移后共同前缀变成 2,200 个，越过了边界。这道题原本没有通过，试排只能说明前缀变化。

### 通用 SDK 的改口场景

合并[进度实验](../asynctool-progress/README.md)和[缺项补做](../asynctool-completion/README.md)，复放 68 个逻辑会话、340 次 JSONL 请求。其中 333 次有用量且输入长度全部吻合，7 次仅用本地分词。补做沿用历史回复，两段采集之间未假定服务真实保留了缓存。

| 快照顶层顺序 | 后续请求中可匹配整块 | 匹配 token / 总输入 |
|---|---:|---:|
| 当前按键名排序 | 6 / 272 | 13,056 / 595,136 |
| 仅把已复核的 `retained` 移到 `receipts` 前 | 12 / 272 | 26,112 / 595,238 |
| 目标和已复核证据靠前，进度与补做反馈靠后 | 14 / 272 | 30,464 / 595,197 |

新增机会集中在 3 组题。按原快照首个变化字段分类，新增 6 次来自回执，2 次来自进度。**67 次首先变更 `amendments` 的请求，三种顺序均无整块匹配。** 短期保留默认顺序。[JSONL](../../src/streampilot/agent/jsonl.py#L69) 和 [Native](../../src/streampilot/agent/native.py#L138) 都通过 [freeze](../../src/streampilot/agent/protocol.py#L169) 递归排序。做实验时只在最终渲染处重排顶层，保持嵌套字段、数组和身份校验不变。[ProposalProtocol](../../src/streampilot/sdk.py#L35) 的输入由应用控制。

## 上机顺序与验收

1. **保持原请求，先开关缓存。** [GB10 启动器](../../scripts/serve-dflash-gb10.sh#L43)显式关闭了前缀缓存。另起隔离实验，保留相同镜像、权重、DFlash、并发和块大小。先用[长短探针](../../eval/prefix_probe.py)验证计数，再对直接调用、v3 分别跑关和开。分开缓存池或重置后再开始各组，避免同题两种策略互相预热。先串行核对输入 token ID 和预填充，再按原并发实跑，区分冷启动和连续请求。
2. **同时测效率和质量。** 按题配对报告实际命中、预填充量和耗时、排队、首 token、整题 p50/p95、显存、抢占、通过率、错误完成及重复写入。[vLLM 指标](https://docs.vllm.ai/en/stable/usage/metrics/)中可检查 `request_prefill_kv_computed_tokens` 和 `request_prefill_time_seconds`，镜像缺项则标记缺测。当前 [AsyncTool 非流式请求](../../eval/asynctool_native.py#L206)只能直接量到完整响应耗时。并发窗口计数不能分摊给单请求。若命中增加但整题无收益，维持默认关闭。
3. **再单独改一个变量。** 长任务可测固定规则前移，给新布局配一组关缓存对照。短任务可探测 [128 token 匹配粒度](../../docs/kv-cache-backend.md)，不要直接缩小物理块。若改用 llama.cpp，[长上下文启动器](../../scripts/llama-lab.sh#L139)与[客户端选项](../../src/streampilot/agent/local.py#L44)要一并核对，单独做 [cache_prompt](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md) 对照。

## 如果目标是改口后的 KV 修复

先从引擎可恢复的共同前缀末端重算后缀。即使保留 NVDA 回执，处理它时模型也可能看过被撤回的 AMD。[运行时](../../src/streampilot/agent/runtime.py#L200)的证据重验、迟到隔离与写入授权继续独立执行。

一个适合本项目的实验是对有模型推理的独立分支做上下文隔离。把 NVDA 分析所需的口径、日期和获准证据单独渲染。把 AMD 换成 Intel 时，检查 NVDA 的完整输入是否仍然相同。再改年份，验证所有依赖年份的分支都会失配。两组都重新核验权限，跨公司汇总读取最新成员。按[项目规格 §8](../../StreamPilot-Spec-v2.0-draft.2.md#L410)分别测任务正确率和从改口到首个有效动作的耗时，保留现有确定性计算。

若研究非前缀修复，可参考 [CacheBlend](https://arxiv.org/abs/2405.16444) 的选择性重算和 [SAFE-KV](https://arxiv.org/abs/2610.15186) 的后缀修复。两者研究的是检索增强生成。移植前先对同一最新输入做完整冷重算，核对混合模型的循环状态、logits、动作与撤回信息泄漏。不能验证时回退完整计算。

## 离线复算

沿用[历史算法](../../eval/prefix_tokens.py#L82)。每次在同会话所有早期输入里找最长公共 token 前缀，留出当前最后一个 token，再按粒度向下取整。首轮匹配为零，计入总输入。忽略跨会话复用、生成的延续、驱逐和状态保存位置。**这是可匹配量，实际命中与延迟须由服务测量。**

[复算脚本](replay.py)用[归档所列模型](../final-benchmark/isolated/evidence.json)的[公开分词器与聊天编码](https://huggingface.co/kenwaylabs/Qwen4-35B-A3B-NVFP4-FP8-Attn/tree/6380fbd69d392459fbabe75e516fc49ef5510ec9)，含工具定义，关闭思考。13,165 次原生请求全部通过请求指纹、输入长度和原始会话回放校验。另用[旧实验的 220 个不同输入](../prefix/tokens.json.gz)核对请求指纹与每个 token ID。原生归档缺少实际 token ID，长度一致仍不能证明线上逐 token 一致。

从仓库根目录执行。需 Linux、Python 3.12、uv 和[已准备的固定版 AsyncTool](../../docs/asynctool.md)。准备阶段下载分词文件和临时依赖，无需权重或 GPU。脚本核对四个文件的 SHA-256 后加载编码器。复算阶段使用本地回包。

```bash
set -eu
work=$(mktemp -d)
at="$PWD/runs/benchmarks/asynctool/.venv/bin/python"
uv build --wheel --offline --out-dir "$work"
uv pip install --python "$at" --target "$work/deps" tiktoken==0.14.0
base=https://huggingface.co/kenwaylabs/Qwen4-35B-A3B-NVFP4-FP8-Attn/resolve/6380fbd69d392459fbabe75e516fc49ef5510ec9
for f in encoding_qwen4.py tokenization_qwen4.py tokenizer_config.json tiktoken.model; do
    curl --max-time 80 --retry 2 -fsSL "$base/$f" -o "$work/$f"
done
export PYTHONPATH="$PWD/src:$PWD/packages/benchmarks/src:$PWD/eval:$work/deps" PYTHONHASHSEED=10
export PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1 PYTHON_DOTENV_DISABLED=1
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
"$at" -P reports/kv-cache/replay.py "$work" "$work/streampilot-1.0.0-py3-none-any.whl"
```
