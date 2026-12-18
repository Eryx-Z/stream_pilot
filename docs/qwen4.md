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
