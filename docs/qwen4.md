# 在 GB10 上运行本地主模型 Qwen4-35B-A3B

`--provider local` 和 `--provider qwen4-35b` 均使用 Qwen4-35B-A3B Q4_K_M，默认六槽。CLI 省略 `--provider` 时仍为离线的 `fixture-replay`。新实验单独建清单和运行目录，保留旧模型归档。模型服务不可用时不会切换到其他模型。

## 备好本机文件

使用 Linux aarch64、NVIDIA GB10 和 CUDA 13.0。启动器只读取已有文件。请在当前用户拥有的独立目录中准备以下文件，避免符号链接或共享写入。权重共 32,897,838,496 字节，约 30.64 GiB。还需为程序、缓存、推理时的上下文和运行归档预留空间。

- 服务器用 llama.cpp b13432 静态构建，提交 `34100709e7d87e4131c0ba1a641a486540993a85`。见[GB10 构建参数](./models.md)。服务器须可执行且匹配下表摘要。
- 权重用 `ggml-org/Qwen4-35B-A3B-GGUF` 的 Q4_K_M，固定仓库修订 `3491e7cd686ae33d406931faf76db98fc6cb9c06`。三个分片放在同一目录。程序从第一片加载，启动器逐一核验全部分片。

| 相对缓存目录的路径 | SHA-256 |
|---|---|
| `runtime/llama/llama-server` | `bd122b7c9983b1cdc1f12d44b8dfe20778ba3a7f78b4410ecb1ef62657ef6e99` |
| `models/Qwen4-35B-A3B-Q4_K_M-00001-of-00003.gguf` | `3541f3a49fa532033534566924d059f408365636fb0bb7e43743e3a1868e972c` |
| `models/Qwen4-35B-A3B-Q4_K_M-00002-of-00003.gguf` | `5adee87dac6970b651dae0221d822f8ffbe99f3dbd49b9f654c750ae091a0634` |
| `models/Qwen4-35B-A3B-Q4_K_M-00003-of-00003.gguf` | `70d8ede707bb6c36bdd91c3d728b76378e61a991177cdcc7b65bee70dde5f5e7` |

`prepare` 在 ARM64 上禁用。`verify` 仍检查旧模型。`serve` 和 `serve-qwen4` 均在启动前核验服务器和三个分片，无需 9B、2B 权重或 API 密钥。

## 启动模型、演示与本机控制 API

在项目根目录开两个终端。终端一启动单个模型进程，仅监听 `127.0.0.1:18084`。可将 `STREAMPILOT_LAB` 改成已有缓存的绝对路径。

```bash
export STREAMPILOT_LAB="$HOME/.cache/streampilot-lab"
mkdir -p "$STREAMPILOT_LAB"/{tmp,cache/{home,CUDA,huggingface}}
scripts/llama-lab.sh serve
```

等待模型加载完成。在终端二运行合成财报演示。演示会输出改口过程、验收结果及归档位置。每次演示使用新的 `--out` 路径。

```bash
uv run --frozen python -m streampilot demo --provider local \
  --case report-switch-01.B --policy patch_async --out runs/qwen4-demo
```

如需交互，在终端二另行启动控制 API。它监听 `127.0.0.1:18081`，通过本机 HTTP 调用终端一的模型进程。两项服务都只适合受信任的主机。按 Ctrl+C 分别停止。

```bash
uv run --frozen python -m streampilot serve --provider local \
  --port 18081 --root runs/qwen4-api
```

## 多槽开发集对照

沿用终端一的六槽服务。单进程加载一份权重，支持 1、4、6、8 槽。每槽 8192 个上下文位置，六槽共 49152。所有档位均开启连续批处理，逻辑批 1024，物理批 512，线程数 6。关闭思考、跨请求缓存和推测解码。新请求使用 `financial-report-v5`、严格 JSON 模式、温度 0、采样种子 20261218 和默认输出上限 1024。

`--parallel` 指模型槽数，在批量运行中也限定并发会话数。演示只运行一个场景，控制 API 按实际请求工作。若要沿用单槽配置，启动器和各条模型命令都加 `--parallel 1`。重放、复评无需指定槽数。

终端二先冻结开发集的 18 个场景、两种策略和顺序种子，再运行 36 个回合。服务、清单和执行的槽数须一致。每个会话各有预算，空槽按清单顺序补位。更换配置须另建清单和目录。

```bash
uv run --frozen python -m streampilot manifest --split dev --mode end_to_end \
  --policies patch_async full_async --seed 20261218 --provider local \
  --out qwen4-dev-6.json
uv run --frozen python -m streampilot evaluate --manifest qwen4-dev-6.json \
  --provider local --preserve-interrupted --out runs/qwen4-dev-6
```

Python 接口为 `streampilot.providers.live.local_provider()`，等效于 `local_provider(qwen4=True, parallel=6)`。默认模型地址是 `http://127.0.0.1:18084/v1`，服务须返回模型标识 `Qwen/Qwen4-35B-A3B`。在其他主机测试回环服务时，可给命令加 `--base-url http://127.0.0.1:28084/v1`。仅接受字面地址 `127.0.0.1` 或 `[::1]`。清单和执行须指定同一地址。显式给出地址即为诊断，即使用默认端口也不会登记为实测。

仅 Linux aarch64 的默认端点可声明 GB10 实测配置。清单不会探测硬件或服务。实测前须独立核对实际设备、权重、服务器、参数和每槽可用上下文。不同并发负载的延迟分开报告。

## 外部基准的长上下文服务

使用同一份已核验的服务器和权重，在 GB10 上执行 `scripts/llama-lab.sh serve-benchmark`。服务只监听 `127.0.0.1:18085`，固定两槽，每槽 65,536 个上下文位置。温度为 0，种子为 20261218，关闭思考和上下文滑动。服务允许复用提示前缀，AsyncTool 请求会单独关闭复用。SWE-Shift 参考代理会随每轮请求带上交互历史。

评测机使用 `--base-url http://127.0.0.1:18085/v1`，SWE-Shift 生成清单时另加 `--context-window 65536`。若评测机和 GB10 分开，可通过已授权的 SSH 连接将该端口转发到评测机的回环地址。详细命令见 [AsyncTool](asynctool.md) 和 [SWE-Shift](swe-shift.md)。财报主实验继续使用上面的 18084 配置。

## 离线重放

停止模型进程后，使用原运行版本的代码执行以下命令。重放和复评均无需模型文件、端点或密钥。保留原始运行目录。

```bash
uv run --frozen python -m streampilot replay --run-dir runs/qwen4-dev-6 \
  --case report-switch-01.B --policy patch_async --repeat 1
uv run --frozen python -m streampilot report --run-dir runs/qwen4-dev-6 \
  --out reports/qwen4-dev-6
```

## KV cache 复用与修复实验

**先测相同请求下的前缀复用，再研究异步回执和用户改口后的局部重计算。** 目前只做了离线统计。下列方案尚未实跑，保留现有基准配置和分数。

### 现有轨迹有多少重复输入

从 [AsyncTool v3 全量评测](../reports/asynctool-v3.md)取出同一题内相邻两轮的模型请求。每组 712 题，包含被拦截后重新决策的轮次。

| 条件 | 模型决策 | 输入字符总数 | 与前一轮相同的前缀字符数 | 占比 |
| --- | ---: | ---: | ---: | ---: |
| 即时返回 | 6,055 | 48,789,621 | 40,089,858 | 82.2% |
| 延迟一轮 | 6,569 | 57,324,036 | 46,503,456 | 81.1% |

复核时读取 `runs/benchmarks/sp-v3-online-20261219/final/async-{0,1}/*/result_simple.json`。按[原请求构造逻辑](../packages/benchmarks/src/streampilot/asynctool/policy.py#L184)把当轮调度提示附到最后一条用户消息，逐轮核对 `messages_sha256`。按顺序拼接各消息的 `content`，计算最长公共前缀。每题首轮的公共前缀记零，仍计入总输入。表中占比为两列字符总数之比。聊天模板、分词和服务槽位都会影响实际命中率，需用推理引擎的 token 计数另测。

同次运行的 `logs/gb10.log` 有 12,687 条预填充计时，累计 5.91 小时，解码累计 5.66 小时。预填充占两项之和的 51.1%。日志比表中 12,624 次决策多 63 条计时，且并发请求的时间会重叠。这里只描述服务端计算开销，不能据此预测整批任务能节省多少时间。

### 回执和改口怎样影响缓存

- **异步回执。** 假设历史已有 A 等待中、B 已成功。A 的结果到达后，优先在末尾追加带原调用 ID 的结果，明确它取代 A 的等待状态。保留 B 的结果。收到回执后还要检查业务是否成功。若为节省上下文而改写早期消息，普通前缀复用只能保留到首个变化的 token 之前。
- **用户改口。** 在[财报改口用例](./h4-full-duplex.md)中，用户把 AMD 换成 Intel。协调器先使旧目标失效，隔离迟到的 AMD 回执，保留仍有效的 NVDA 证据，并重算受影响的均值。缓存命中不能恢复旧目标的执行或发布许可。
- **局部修复。** 即使 NVDA 的文本未变，模型处理这段文本时也可能关注此前的 AMD 内容。业务依赖图可以帮助选择重计算的候选范围，但无法证明后续 KV 仍然有效。实验可参考 [CacheBlend 的选择性重计算](https://arxiv.org/abs/2405.16444)，用同一份最新输入的完整计算结果核验偏差。

### 分阶段对照

| 组别 | 做法 | 要回答的问题 |
| --- | --- | --- |
| A · 完整计算 | 沿用 [AsyncTool 配置](../packages/benchmarks/src/streampilot/asynctool/agent.py#L20)，关闭跨请求前缀复用 | 当前耗时和正确率是多少？ |
| B · 前缀复用 | 保持 A 的请求逐 token 相同，只开 [llama.cpp 的 `cache_prompt`](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md) | 引擎本身能省多少预填充？ |
| C · 追加更新 | 在 B 上保持历史前缀稳定，追加回执和修订。另跑相同新文本的无缓存对照 | 更长的前缀能否抵消历史增长和过时信息的影响？ |
| D · 局部修复 | 对必须改写历史的样本，用依赖信息选择重计算范围。对同一份改写后的输入分别测完整计算、仅前缀复用和局部修复 | 复用变化位置之后的 KV 是否还有收益，是否引入错误？ |

先固定现有轨迹和请求顺序测 A、B，核对实际复用及重算的 token 数、预填充耗时、首 token 延迟和峰值显存。固定权重、量化、聊天模板、采样参数、硬件、槽位与并发，分开报告冷启动和连续请求。若引擎无法报告复用量，标记缺测。

随后让模型重新生成动作，按题配对比较端到端耗时、严格成功率、错误写入和过时证据使用次数。改口场景另测从受理修订到首个有效动作的时间。逐题复核新增失败和重复写入。固定轨迹只能测计算开销，无法证明新策略下的任务正确率。

最后可单独测试**等待工具期间的推测性预填充**。仅提前计算已确定且可见的前缀，回执到达后再处理新增内容。用户改口或停止时丢弃失效部分，记录浪费的计算量和对其他请求排队时间的影响。
