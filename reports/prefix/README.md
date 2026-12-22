# KV 前缀复用实测

**当前仓库任务保留原快照顺序和默认服务配置。** 在 eryx 的 Qwen4-35B-A3B + DFlash2 上，vLLM 开启自动前缀缓存后，实际命中粒度为 2,176 个 token。四组中最长的请求只有 718 个输入 token。开启缓存的 456 次请求合计查询 295,576 个 token，命中为零。

[实验设计](plan.md) · [冻结的 72 个会话](../adaptive/manifest.json) · [汇总和校验值](summary.json) · [开启缓存后的服务配置](on/config.json)

## 四组真实会话

每组按同一顺序执行 12 个符号 × 2 种检查 × 3 种调度，每组 228 次模型请求。每次 pytest 检查执行 414 项测试。仅在实验中把快照顶层的 `pending` 移至末尾。系统消息、工具声明、回执顺序和授权规则保持原样。

| 前缀缓存 | 快照顺序 | 严格通过 | 命中 / 查询 token | 首段文本中位数 | 平均会话 | 引擎显存峰值 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 关 | 原顺序 | 72/72 | 未查询 | 172.9 ms | 2.376 s | 89,414 MiB |
| 关 | pending 置末 | 72/72 | 未查询 | 173.7 ms | 2.347 s | 89,414 MiB |
| 开 | 原顺序 | 72/72 | 0 / 147,682 | 173.4 ms | 2.362 s | 85,548 MiB |
| 开 | pending 置末 | 72/72 | 0 / 147,894 | 173.1 ms | 2.359 s | 85,548 MiB |

首段文本计时包含 SSH 隧道、推理和传输。会话耗时包含本地工具。GB10 采用统一内存，显存列是每秒采样的引擎进程读数。开关缓存后引擎重新分配了 KV 池，报告容量从 1,548,522 降到 1,388,859 个 token，池使用率的采样峰值均约为 2.12%。不能据此推断缓存命中节省了显存。

四轮按固定顺序各测一次。工具并行完成的先后会影响后续快照，最终输入 token 数可略有差异。没有缓存命中，毫秒级耗时差异无法归因于前缀复用。

## 为什么调顺序帮助有限

固定[上一轮归档](../adaptive/sessions.jsonl.gz)的回执和时序，重建 228 个请求，用服务的 `/tokenize` 对两种顺序分别分词。原顺序每个请求的长度都与当时记录一致。只在同一会话的历史输入中寻找最长相同前缀。

| 计数方式 | 原顺序 | pending 置末 |
| --- | ---: | ---: |
| 不按块取整的相同前缀 token 总数 | 92,776 | 93,492 |
| 假设每 128 个 token 可复用 | 85,888 | 87,424 |
| 按服务实际粒度 2,176 取整 | 0 | 0 |

即使逐 token 匹配，置末也仅让 156 次后续请求平均多匹配 4.6 个 token。128 是离线估算，未验证此模型支持这个粒度。

**顺序会影响模型回复。** 在固定窗口的 12 个慢检查会话里，第三轮推理时检查还在运行。原顺序下，12 次输出都包含 `FINISH`。置末后，两种缓存配置下各有 10 次仅输出 `TEXT`。最终答案全部通过，但整组请求数没减少。关闭缓存时总输出从 6,296 增至 6,507 个 token，开启时从 6,296 增至 6,557 个。这里按协议事件计数，不解析文本含义。

## 长输入对照

在正式计时窗口外[重复发送固定文本](../../eval/prefix_probe.py)。[打开缓存](probe-on.jsonl)后，3,039 个 token 的输入首次未命中，后两次各复用 2,176 个 token，首段文本分别耗时 294 和 246 毫秒。[关闭缓存](probe-off.jsonl)时，相应两次耗时为 505 和 519 毫秒。另一段 739 个 token 的输入重复两次均未命中。样本仅用于检查开关和计数，不用于估计真实任务的提速比例。

## 复核

从仓库根目录离线执行以下命令。无需模型或 GPU。

```bash
bash scripts/replay_pre_progress.sh .venv/bin/python -P eval/prefix_report.py --verify
```

[复核脚本](../../eval/prefix_report.py)从会话重建输入指纹，检查工具授权、回执、答案、唤醒条件和计数，再核对服务、GPU 与[分词记录](tokens.json.gz)。[采集脚本](../../eval/prefix_collect.sh)仅连接现有空闲服务，使用本地 18086 端口和 SSH 主机 `GB10_HOST`（默认 eryx）。重新采集需用独立工作副本，保留本目录的实验设计，将已归档的结果移出输出路径。

服务沿用[锁定的镜像和模型](../../scripts/serve-dflash-gb10.sh)，两种配置均设 `--max-num-seqs 32`、`--block-size 2176` 和 7 个推测 token。使用 `--disable-prefix-caching` 跑 `bash eval/prefix_collect.sh off off-last`，然后采集分词和关闭缓存的对照。仅切换为 `--enable-prefix-caching` 后先跑对照，再跑 `bash eval/prefix_collect.sh on on-last`。两轮间不清空缓存。

```bash
export PYTHONPATH=src:eval
# 关闭缓存的两组结束后
.venv/bin/python -P eval/prefix_tokens.py
.venv/bin/python -P eval/prefix_probe.py > reports/prefix/probe-off.jsonl
# 开启缓存的两组开始前
.venv/bin/python -P eval/prefix_probe.py > reports/prefix/probe-on.jsonl
# 四组结束后
.venv/bin/python -P eval/prefix_report.py --create
```
