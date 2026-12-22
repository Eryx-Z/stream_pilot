# 工具执行期间如何提前预填充

**GB10 上先测一次独立的预热请求。** 复用已有的单 token 采样接口，明确丢弃输出。等最后一份回执到达，照常发送完整输入。这样可以单独判断等待时间能否覆盖预填充，以及引擎实际复用了多少计算。严格要求中间阶段完全跳过采样时，可另用 SGLang 的独立环境验证。

## 现有引擎能做到哪一步

[实测容器](../append-cache/on/server.json)自报 vLLM `0.1.dev26393+gf247de72b`，使用[定制的 GB10 启动配方](../../scripts/serve-dflash-gb10.sh)。以下 vLLM 源码链接固定在公开上游 `628f5ce`。[上次实验](../append-cache/README.md)验证过单 token 请求和前缀命中。其余接口及下述提前预热流程尚未在该镜像验证。

| 路径 | 中间阶段会发生什么 | 限制 |
|---|---|---|
| [项目已有的 Chat Completions 请求](../../eval/append_cache.py#L148-L163) | 用 `/v1/chat/completions` 和 `max_tokens=1` 计算前缀，采样一个 token 后结束 | 不运行长文本生成，仍有采样和服务开销。下次请求依赖自动前缀缓存 |
| vLLM `max_tokens=0` | 生成请求的 [SamplingParams](https://github.com/vllm-project/vllm/blob/628f5ce85be7dcb296b5d41c1b665ebff0ddea93/vllm/sampling_params.py#L734-L739) 要求至少 1。旧式 [Completions 的 echo 特例](https://github.com/vllm-project/vllm/blob/628f5ce85be7dcb296b5d41c1b665ebff0ddea93/vllm/entrypoints/openai/completion/protocol.py#L400-L428) 会把 `echo=true, max_tokens=0` 内部转成 1 | 返回零个新 token 不能证明跳过采样 |
| vLLM Python [AsyncLLM 的 StreamingInput](https://github.com/vllm-project/vllm/blob/628f5ce85be7dcb296b5d41c1b665ebff0ddea93/vllm/v1/engine/async_llm.py#L687-L721) | 每段可指定采样参数。前段停止后[等待下一段](https://github.com/vllm-project/vllm/blob/628f5ce85be7dcb296b5d41c1b665ebff0ddea93/vllm/v1/core/sched/scheduler.py#L3377-L3403)，追加时[丢弃前段最后一个采样 token](https://github.com/vllm-project/vllm/blob/628f5ce85be7dcb296b5d41c1b665ebff0ddea93/vllm/v1/core/sched/scheduler.py#L2180-L2232) | 中间段设为 1 可避免生成内容混入历史，仍要采样。等待期间[仍占并发槽](https://github.com/vllm-project/vllm/blob/628f5ce85be7dcb296b5d41c1b665ebff0ddea93/vllm/v1/core/sched/scheduler.py#L1226-L1232)。项目当前 HTTP 客户端不能直接使用 Python 生成器 |

[Chunked prefill](https://github.com/vllm-project/vllm/blob/628f5ce85be7dcb296b5d41c1b665ebff0ddea93/vllm/config/scheduler.py) 把已提交的长输入拆到多个调度步中执行。它本身没有提供向该请求追加未来回执的接口。Chat Completions 的 `stream=true` 控制输出流。升级到 [token 输入接口](https://github.com/vllm-project/vllm/blob/628f5ce85be7dcb296b5d41c1b665ebff0ddea93/docs/serving/online_serving/token_in_token_out.md#L5-L28) 也仍使用 SamplingParams，而且要先核对服务是否开放该端点。

## GB10 的缓存边界决定该不该预热

[仓库启动器](../../scripts/serve-dflash-gb10.sh)默认关闭前缀缓存。独立请求复用必须使用已开启缓存的实例，先核对[实测配置](../append-cache/on/cache.json)和[预热探针](../append-cache/on/probe.jsonl)。GB10 上这份 Qwen4 + DFlash 配方的块大小、命中粒度均为 2,176 token。缩到 128 的[简化分组测试](../../docs/kv-cache-backend.md)在滑窗管理器处被拒绝。

据[上游检查点策略](https://github.com/vllm-project/vllm/blob/628f5ce85be7dcb296b5d41c1b665ebff0ddea93/vllm/config/cache.py#L309-L316)，`prefix_cache_retention_interval=0` 只保留特定位置的状态。上游还会检查[预留尾部 token 和对齐](https://github.com/vllm-project/vllm/blob/628f5ce85be7dcb296b5d41c1b665ebff0ddea93/vllm/v1/kv_cache_interface.py#L713-L743)及 [Mamba 检查点能否导出](https://github.com/vllm-project/vllm/blob/628f5ce85be7dcb296b5d41c1b665ebff0ddea93/vllm/v1/core/single_type_kv_cache_manager.py#L2420-L2457)。

上一轮的[事后复算](../append-cache/prefix.py#L89-L119)为每条历史输入只考虑最后一个完整检查点，192 次开缓存回放都与实测一致。可用它筛选候选请求，但它不保证新请求一定命中。

- 对预热输入长度 `N`，估计检查点 `B = floor((N − 1) / 2176) × 2176`。要求正式输入至少有 `B + 1` 个 token，且两者实际 token ID 的公共前缀覆盖 `B`。保守做法是只使用已确定的原始 token 前缀，并校验所有特殊 token。
- 对照组本就可能命中历史检查点 `H`。能提前移出的计算量最多按 `max(0, B − H)` 估算。长度没跨越新边界、缓存已关闭、回执过期时，跳过预热。
- 例如，若此前已命中 2,176 个 token，早到回执让新输入达到 4,800 个 token，预计可保存到 4,352。若正式输入共享到该位置，理论上能再移出 2,176 个 token。若共享前缀只到 4,000，本次预热的末尾检查点就用不上。此前的检查点是否仍在取决于引擎保留和驱逐。

## 对 StreamPilot 的实现约束

1. **冻结正式输入格式。** [上次 Append 实验](../../eval/append_ablation.py#L84-L111)每次推理才追加一整行 JSON。若把早到回执写成一行，而正式请求将它与晚到回执合并重排，两者可能在 JSON 标点处提前分叉。实验组与对照组应按相同顺序写入相同的已授权事件，正式输入必须逐 token 相同。两组只差预热请求的有无。
2. **核对真实分词。** 用[模型模板](../kv-cache/replay.py#L111-L114)或 [`/tokenize`](../../eval/prefix_tokens.py#L21-L38)复核。聊天模板追加的结束符和 assistant 起始标记可能在下一次拼接时移动。若要精确裁剪，可验证 [`/v1/completions` 的整数数组 prompt](https://github.com/vllm-project/vllm/blob/628f5ce85be7dcb296b5d41c1b665ebff0ddea93/vllm/entrypoints/openai/completion/protocol.py#L51-L66) 加 [`add_special_tokens=false`](https://github.com/vllm-project/vllm/blob/628f5ce85be7dcb296b5d41c1b665ebff0ddea93/vllm/entrypoints/openai/completion/protocol.py#L120-L128)。先在同一引擎、模型、缓存隔离域上验证跨接口复用。
3. **预热没有决策权。** 只使用运行时认可的回执。给预热单独分配请求 ID，输出不进解析器、工具队列或历史。改口、取消或超时时废弃旧计划。满足原有唤醒条件就按原逻辑推理，不强制等待后台预热完成。先在单会话下验证，再测并发下争用和驱逐。
4. **分别记账。** 记录最后一份回执至首段有效文本、整题耗时、正式请求新算 token，以及预热和正式请求合计的新算 token 与采样量。独占串行探针可读取[引擎计数差](../../eval/append_cache.py#L78-L98)，并发窗口的总计数不能强行归给某一请求。预热可能用少量额外计算换取更短等待。

## 严格跳过采样的候选后端

- **SGLang**。原生 [`/generate`](https://github.com/sgl-project/sglang/blob/c9a29e11cb00aec947c10c53fe3309e61b92c37c/docs/docs/basic_usage/native_api.mdx#L1-L62) 支持 `sampling_params.max_new_tokens=0`。按该版本的[请求判断](https://github.com/sgl-project/sglang/blob/c9a29e11cb00aec947c10c53fe3309e61b92c37c/python/sglang/srt/managers/req.py#L874-L880)、[整批判断](https://github.com/sgl-project/sglang/blob/c9a29e11cb00aec947c10c53fe3309e61b92c37c/python/sglang/srt/managers/schedule_batch.py#L748-L758)和 [worker 采样分支](https://github.com/sgl-project/sglang/blob/c9a29e11cb00aec947c10c53fe3309e61b92c37c/python/sglang/srt/managers/tp_worker.py#L851-L878)，关闭推测解码且整批都满足条件时，worker 跳过常规采样。可以进一步参考[流式会话测试](https://github.com/sgl-project/sglang/blob/c9a29e11cb00aec947c10c53fe3309e61b92c37c/python/sglang/test/kits/streaming_session_kit.py#L39-L99)，按 `/open_session`、多次 `/generate`、`/close_session` 的顺序只提交新增 token。同一会话[禁止并发追加](https://github.com/sgl-project/sglang/blob/c9a29e11cb00aec947c10c53fe3309e61b92c37c/python/sglang/srt/session/session_controller.py#L265-L280)。零生成和会话续接的组合还需实测。
- **llama.cpp**。原生 [`POST /completion`](https://github.com/ggml-org/llama.cpp/blob/3f463db4e79139350ce5ab235de63bcc4bb5efdd/tools/server/README.md#L537-L577) 明确支持 `n_predict=0`，评估提示并存入缓存。可固定 [`id_slot` 并启用 `cache_prompt`](https://github.com/ggml-org/llama.cpp/blob/3f463db4e79139350ce5ab235de63bcc4bb5efdd/tools/server/README.md#L639-L641)，再提交扩展后的完整前缀。适合小模型流程验证。

两者均只作接口可行性参考。更换后端或关闭推测解码会改变基线，须在同一配置下分别测有无预热，不能将跨后端的绝对速度差归因于预热。
