# 在 GB10 上运行本地主模型 Qwen4-35B-A3B

本页说明如何用已有权重提供本机回环服务。接入方式见[模型与会话](event-runtime.md#用聊天模型启动会话)。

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

## 启动模型

在项目根目录启动单个模型进程，仅监听 `127.0.0.1:18084`。可将 `STREAMPILOT_LAB` 改成已有缓存的绝对路径。

```bash
export STREAMPILOT_LAB="$HOME/.cache/streampilot-lab"
mkdir -p "$STREAMPILOT_LAB"/{tmp,cache/{home,CUDA,huggingface}}
scripts/llama-lab.sh serve
```

## 外部基准的长上下文服务

使用同一份已核验的服务器和权重，在 GB10 上执行 `scripts/llama-lab.sh serve-benchmark`。服务只监听 `127.0.0.1:18085`，固定两槽，每槽 65,536 个上下文位置。温度为 0，种子为 20261218，关闭思考和上下文滑动。服务允许复用提示前缀，AsyncTool 请求会单独关闭复用。SWE-Shift 参考代理会随每轮请求带上交互历史。

评测机使用 `--base-url http://127.0.0.1:18085/v1`，SWE-Shift 生成清单时另加 `--context-window 65536`。若评测机和 GB10 分开，可通过已授权的 SSH 连接将该端口转发到评测机的回环地址。详细命令见 [AsyncTool](asynctool.md) 和 [SWE-Shift](swe-shift.md)。
