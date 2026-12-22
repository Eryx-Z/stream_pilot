# SDK 实测 · 追加上下文与异步预热

**有长回执和并行慢工具时，建议同时打开 Append 和 Async Prefill。** 在这 12 个仓库任务上，加入预热比单独 Append 平均快 472 ms（10.5%），P95 降低 912 ms（17.4%）。两组各 24 次会话全部通过，逐轮正式输入指纹和生成文本在 24 对会话中全部相同。短输入组变慢，建议保留按需开启。

[接入示例](../../docs/event-runtime.md#追加上下文与异步预热) · [原始记录](live.jsonl.gz) · [汇总](summary.json) · [采集](../../eval/sdk_kv.py) · [离线复核](../../eval/sdk_kv_report.py)

## 三组结果

| SDK 配置 | 严格通过 | 平均整题 | 中位数 | P95 | 工具后等待 | 推理请求 | 命中 token | 实算输入 token |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| S · Snapshot | 23/24 | 4,462 ms | 4,247 ms | 5,229 ms | 939 ms | 73 | 0 | 142,733 |
| A · Append | 24/24 | 4,473 ms | 4,252 ms | 5,228 ms | 962 ms | 72 | 0 | 147,950 |
| P · Append + Async Prefill | 24/24 | 4,002 ms | 3,996 ms | 4,316 ms | 440 ms | 86 | 82,688 | 147,950 |

**单独 Append 没有带来提速。** 两个未预热的组在末轮之前的输入最长只有 715 token，远低于 2,176 的缓存对齐长度。读完长文件后只有一次正式回答，没有再下一轮可以复用它。A 相对 S 多耗时 12 ms，配对节省区间为 −63 至 +44 ms。S 第二轮的 `Session.revise` 曾把符号简写为 `revise`，授权拒绝后重试，最终草稿虽然答对，但多了一张拒绝回执，未通过严格验收。该次按实际耗时计入，单次失败不足以说明正确率差异。

**提前计算使最后一个工具返回后少等了 522 ms。** P 相对 A 的整题配对节省区间是 144 至 823 ms，相对 S 平均节省 460 ms（10.3%），区间为 134 至 810 ms。P 与 A 实算输入相同，但比 S 多 3.7%。P 多出 14 次推理请求和 13 个生成 token，另有分词开销。此次没有测并发吞吐或改口任务的模型正确率。

| 按 A 末轮输入分组 | 每组会话数 | A 平均整题 | P 平均整题 | P 相对 A 节省 | P 命中会话 |
|---|---:|---:|---:|---:|---:|
| 至少 2,176 token | 16 | 4,697 ms | 3,943 ms | 754 ms（16.1%） | 14/16 |
| 少于 2,176 token | 8 | 4,026 ms | 4,119 ms | −93 ms | 0/8 |

按整组三个会话共同分组，未按实际命中筛选。长输入组有两次要等最后一份回执加入才跨过一块，预热时仍不足一块。短输入也需要调用分词接口才能决定跳过。短组只有 4 个符号，均来自同一文件，无法单独归因这 93 ms。

**取消和命中可以同时发生。** SDK 记录完成 12 次、取消 2 次、跳过 10 次、失败 0 次。两次取消的会话均命中 8,704 个 token。其中一次已计入缓存查询量，未计入常规输入量。P 组按服务端核对为 230,638 个查询 token 减 82,688 个命中，等于 147,950 个实算输入 token。直接用常规输入量减命中会少算 8,704。

**改口的离线检查。** [回归测试](../../tests/test_sdk_kv.py)将[历史消融](../append-ablation/sessions.jsonl.gz)中 102 份会话的逐轮快照交给 SDK 的 Append 编码器，逐行应用更新，446 份状态全部还原，344 次后续输入都保留了前缀。这组数据只检查表示是否等价。实际运行中，替换目标或丢弃旧证据时会重建快照。

## 怎么测

2026-12-22，单台 NVIDIA GB10，Qwen4-35B-A3B，vLLM，DFlash 7，FP8 KV，最大上下文 65,536，自动前缀缓存开启，命中长度按 2,176 token 对齐。温度 0，种子 20261218，关闭思考。请求经本地 SSH 转发。每次会话使用独立随机的缓存隔离值，会话内预热与正式推理共用该值。

- [12 个仓库任务](../../eval/sdk_kv.py)各跑三组两遍，串行执行。每遍均衡覆盖三组的六种先后顺序，第二遍对同一题颠倒顺序。任务要求并行运行 414 项真实测试、查找符号并按依赖读取整个源文件。严格通过需要三个工具各执行一次、所有证据匹配，精确回答 `PASS,行号`。同一文件的不同符号会共享大部分输入内容。
- 三组都用正式 SDK 的 [adaptive_start](../../src/streampilot/scheduling.py)，最短宽限 200 ms。S 用默认快照，A 只开启 Append，P 再启用 Async Prefill。S 与 A 同时改变输入表示和解释它的系统指令。A 与 P 隔离了预热本身的影响。历史实验的预热回调保持关闭。
- 整题从首次事件计到终态，包含工具、模型和网络耗时。P95 取升序第 23 个值。工具后等待从最后一个工具返回算到后续正式请求的首段非空文本。按符号先平均两次差值，再按符号有放回重采样 20,000 次，给出配对平均节省的 95% 区间。符号数少且文件有重合，区间仅描述这批任务。
- 每次会话前后读取空闲服务的累计指标，计算整段差值。实际计算量取 `request_prefill_kv_computed_tokens_sum`，包含预热。核对实算量加命中量等于 `prefix_cache_queries_total` 的差值。取消时 `prompt_tokens_total` 可能漏计已处理的部分。请求数计入推理请求，分词 RPC 的时间包含在会话内，分词不计为生成请求。实算 token 数不能衡量全部 GPU 时间、网络开销或吞吐。

## 如何复核

在[采集版本 9af19a9](https://github.com/Eryx-Z/stream_pilot/tree/9af19a9fe64558ce991332622f90401ed22672be)仓库根目录运行。离线复核校验源码指纹，按事件重建每次正式模型输入，检查提议、授权、工具回执、严格评分和引擎计数。它不会执行记录中的工具，也无需加载模型。仅需在新版上对原始记录重新汇总时可省略 `--check-sources`。

```bash
uv sync --locked
export PYTHONPATH="$PWD/src:$PWD/eval" PYTHONHASHSEED=10 PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
.venv/bin/python -P eval/sdk_kv_report.py reports/sdk-kv/live.jsonl.gz --check-sources > /tmp/sdk-kv-summary.json
diff -u reports/sdk-kv/summary.json /tmp/sdk-kv-summary.json
```

真机复跑需要独占空闲、开启 APC 的 [相同配置](../append-cache/on/engine-args.txt)，通过回环端口 18086 访问。[启动脚本](../../scripts/serve-dflash-gb10.sh)支持 `serve-offline --apc`。上游配方默认并发上限为 16，本次沿用调优服务的 32。以下命令只采集数据，不切换服务配置。输出文件需尚不存在。

```bash
mkdir -p runs
.venv/bin/python -P eval/sdk_kv.py runs/sdk-kv-repeat.jsonl --rounds 2
gzip -nc runs/sdk-kv-repeat.jsonl > runs/sdk-kv-repeat.jsonl.gz
.venv/bin/python -P eval/sdk_kv_report.py runs/sdk-kv-repeat.jsonl.gz --check-sources
```

[采集后的服务核对](restored.json)确认 GB10 已恢复原来的启动参数，APC 关闭，健康检查通过。重启后引擎自动分配的 GPU 块从 1,651 变为 1,653，报告的 KV 容量从 1,545,713 变为 1,547,585 个 token。这发生在全部测量结束后。
