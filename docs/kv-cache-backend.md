# GB10 上的 KV 前缀缓存能否匹配短请求

> 历史文档。以下命令、接口和源码路径适用于[冻结版本](reproduction.md#历史版本边界) `f999e2a`。

**现有 DFlash 配方先保留 2,176 token 的物理块与匹配粒度。** 参见[输入布局与缓存开关的实机对照](../reports/append-cache/README.md)和[原始调研](../reports/kv-cache/README.md)。[历史实验](../reports/prefix/README.md)开启缓存后，456 次请求共查询 295,576 个 token，命中为零。最长输入只有 718 个 token。[长输入对照](../reports/prefix/probe-on.jsonl)中，3,039 token 的请求后两次各命中 2,176 个 token。现有证据可以解释短请求零命中，尚未发现缓存失效。

## 2,176 从哪里来

[锁定的 GB10 配方](https://github.com/Djordje-Stojanovic/dgx-spark-inferencetune/blob/b3db9795fae3293d647140df766f657002dffdfe/qwen4-35b-a3b/serve.sh#L33-L51)显式指定了 `--block-size 2176`。[仓库启动器](../scripts/serve-dflash-gb10.sh)默认关闭前缀缓存，沿用配方的 16 个并发序列。复现历史实验时要按报告改为 32。

vLLM 的[混合缓存设计](https://docs.vllm.ai/en/latest/design/hybrid_kv_cache_manager/#case-4-different-kv_hidden_size-mainly-hybrid-mamba-models)允许增大注意力块，以容纳循环状态。[实验配置](../reports/prefix/on/config.json)中，Mamba 状态填充到 2,228,224 字节。按[模型的两个 KV 头、每头 256 维](https://huggingface.co/kenwaylabs/Qwen4-35B-A3B-NVFP4-FP8-Attn/raw/6380fbd69d392459fbabe75e516fc49ef5510ec9/config.json)计算，单层 FP8 键和值每 token 共占 1,024 字节，2,176 个恰好占一页。[配方补丁](https://github.com/Djordje-Stojanovic/dgx-spark-inferencetune/blob/b3db9795fae3293d647140df766f657002dffdfe/qwen4-35b-a3b/BLOG.md#L19-L20)还对齐了 QSA 索引器的环形缓冲区。这些数据不能证明 2,176 是最小可用块。直接缩小物理块有对齐风险。

## 128 能否生效

[实测镜像](../reports/prefix/on/server.json)自报 `0.1.dev26393+gf247de72b`。已在该镜像中用[最小分组测试](../reports/append-cache/check_unit.py)调用实际的 vLLM 配置解析器。采用开缓存启动日志的七组块尺寸，前四组模拟启用前缀缓存的 Mamba，另有环形缓冲、全注意力和滑窗组。滑窗大小为 2,048。默认解析得到 2,176。指定 128 时，普通滑窗和 DFlash 滑窗均因要求块对齐而[拒绝该参数](../reports/append-cache/unit.json)。移除模拟滑窗组后该项检查返回 128。测试未加载模型权重，也未验证完整启动、每层压缩约束或 128 下的真实命中。

- [vLLM 的匹配参数](https://docs.vllm.ai/en/stable/configuration/engine_args/#-prefix-match-unit)控制缓存键的计算间隔 `hash_block_size`。实际可命中的边界看 [`cache_hit_alignment_tokens`](https://github.com/vllm-project/vllm/blob/628f5ce85be7dcb296b5d41c1b665ebff0ddea93/vllm/v1/core/kv_cache_utils.py#L986-L1014)，还须在该处保留可恢复的状态。历史实验两项均为 2,176。128 可整除 2,176，256 和 512 均不行。
- [DFlash2 草稿模型](https://huggingface.co/RadixArk/Qwen4-35B-A3B-Dflash2/raw/cb9d9b21871526620506c9a6fb4d3f5ffff1bdc7/config.json)有五层滑动窗口注意力。[上游的滑窗管理器](https://github.com/vllm-project/vllm/blob/628f5ce85be7dcb296b5d41c1b665ebff0ddea93/vllm/v1/core/single_type_kv_cache_manager.py#L1658-L1698)沿用[基类的默认设置](https://github.com/vllm-project/vllm/blob/628f5ce85be7dcb296b5d41c1b665ebff0ddea93/vllm/v1/core/single_type_kv_cache_manager.py#L47-L65)，不支持块内查找。若该组参与缓存且块大小与请求粒度不同，[上游会拒绝该设置](https://github.com/vllm-project/vllm/blob/628f5ce85be7dcb296b5d41c1b665ebff0ddea93/vllm/v1/core/kv_cache_utils.py#L801-L970)。

## 最小验证

1. 若需继续验证 128，在隔离实例另做两组都关闭 DFlash 的对照。两组均开前缀缓存，实验组只加 `--prefix-match-unit 128`。记录启动日志及 `/metrics` 的两个粒度。单独报告关闭推测解码的代价。
2. 用[现有探针](../eval/prefix_probe.py)重复 739 和 3,039 token 输入，再测相同前缀、不同回执的请求。独占实例串行采集命中和查询计数的增量。若只能命中完全重复的请求，检查循环状态的保存位置。
3. 短前缀有命中再按原顺序实跑 72 个会话，配对看首段文本延迟、整题耗时和严格通过率。[离线分词](../reports/prefix/summary.json)按 128 取整可匹配 85,888 / 147,833 个输入 token（58.1%）。该值仅统计同会话的历史输入，未计状态保留和驱逐，不能推算加速比。
