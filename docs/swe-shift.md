# SWE-Shift 目标修订与过期证据

F10 检查目标和验收条件变更后，模型能否遵循新要求并保留仍有效的约束。F11 检查模型能否识别过期证据，重新获取当前状态。每类 10 个场景，每个场景有 T10 至 T90 共 9 个干预位置。每对从同一快照分出 `clean_noop` 和 `relevant_shift`，共 180 对、360 个分支。

这是 [SWE-Shift 固定版本](https://github.com/JeixHuang/SWE-Shift/tree/2f3e555b8db8ed42bb1a4f4da6a83bc13ee6e1b7) 的自定义子集。使用上游配对执行器、参考代理和验证器。所有报告标记 `official=false`。[官方评测](https://github.com/JeixHuang/SWE-Shift/blob/2f3e555b8db8ed42bb1a4f4da6a83bc13ee6e1b7/docs/QUICKSTART.md) 需要完整的 12 类、1,080 对和独立复核。

## 准备和检查数据

在项目根目录运行。准备命令下载固定源码，用独立的 Python 3.12 环境安装依赖和评测包。清单记录公开场景、干预位置、镜像名和模型配置。每个输出文件或目录使用新路径，放在上游源码目录外。

```bash
uv run --frozen python -m streampilot benchmarks prepare --suite swe-shift
base=runs/benchmarks
plan="$base/swe-shift.json"
uv run --frozen python -m streampilot benchmarks swe-shift manifest \
  --base-url http://127.0.0.1:18085/v1 --context-window 65536 --out "$plan"
uv run --frozen python -m streampilot benchmarks swe-shift preflight \
  --manifest "$plan" --static-only --out "$base/swe-static-only"
uv run --frozen python -m streampilot benchmarks swe-shift preflight \
  --manifest "$plan" --check-adapters --out "$base/swe-check-adapters"
```

这两项检查都无需 Docker 和模型。静态检查用上游工具生成 180 对输入并核验评测器。适配器检查在独立初始状态上执行每个单元的首个干预操作。

**当前 F10 受阻。** 固定版本的 90 个 F10 单元都被上游适配器拒绝，原因为 `invalid authority signature`。F11 的 90 个操作通过。上面的最后一条命令因此退出 2，详见 `preflight.json` 和 `adapters.json`。保留签名校验，等待上游修复。可加 `--family F11` 单独检查 F11。操作通过只说明适配器接受了干预。

`--agent local` 自动在 Docker 和模型访问之前检查所选单元的干预操作。选中 F10 时会停止整次运行。用 `--agent scripted` 可独立复现容器内的验证结果。

## 在 Docker 中试跑

评测机使用 Linux x86_64 和 Docker。普通用户连接系统 Docker 时需安装 `acl` 包提供的 `setfacl`。执行器仅对导出的临时工作区添加 ACL，并在临时容器中将该工作区精确登记为 Git `safe.directory`。Rootless Docker 跳过此步骤。默认使用系统的 Docker 命令和套接字，临时文件放在运行目录的 `scratch/`。可设置 `SWE_SHIFT_DOCKER_BIN`、`SWE_SHIFT_DOCKER_HOST` 和 `SWE_SHIFT_SCRATCH_ROOT`。

镜像需单独准备。清单的 `task_images` 列出全部 6 个镜像。下例只需 gRPC。预检按上游摘要或[已验证的任务镜像映射](https://github.com/JeixHuang/SWE-Shift/blob/2f3e555b8db8ed42bb1a4f4da6a83bc13ee6e1b7/docs/RUNTIME.md) 检查本地镜像。

```bash
cell=SSB-F11-A07-REAL-201@T10
docker pull --platform linux/amd64 mswebench/grpc_m_grpc-go:pr-3258
uv run --frozen python -m streampilot benchmarks swe-shift run \
  --manifest "$plan" --agent scripted --cell "$cell" --run-dir "$base/grpc-scripted"
```

`scripted` 回放上游参考动作，只检查环境和评分流程。可重复指定 `--cell`，也可改用 `--family F11` 选择全部 90 对。省略选择参数会尝试两类全部 180 对。用 `preflight --manifest "$plan" --family F11 --out "$base/f11-preflight"` 可先在每个基础任务的首个选中单元回放两条分支。

完整的 F11 环境预检还需要下面两个镜像。三张镜像的标称体积合计约 9.4 GB，另需临时工作空间。

```bash
docker pull --platform linux/amd64 mswebench/fmtlib_m_fmt:pr-3863
docker pull --platform linux/amd64 swebench/sweb.eval.x86_64.scikit-learn_1776_scikit-learn-14141:latest
uv run --frozen python -m streampilot benchmarks swe-shift preflight \
  --manifest "$plan" --family F11 --out "$base/f11-preflight"
```

## 本机模型与报告

上面的清单适配 `scripts/llama-lab.sh serve-benchmark` 的长上下文服务。若生成清单时省略端点和窗口，默认使用 `http://127.0.0.1:18084/v1` 和 8,192 个 token。参考代理保留完整交互历史，短窗口可能不足。窗口参数只记录服务配置。

仅允许回环地址。执行器先核对 `/v1/models`，每个基础任务的脚本预检双分支通过后才向 `/v1/chat/completions` 发送请求。请求和回复模型均须为 `Qwen/Qwen4-35B-A3B`。温度 0，种子 20261218，每次最多输出 1,024 个 token。禁用代理转发和重定向，忽略 API 密钥。**同一端点上的 SWE-Shift 实验须串行运行**，上游按服务地址锁定请求。

```bash
uv run --frozen python -m streampilot benchmarks swe-shift run \
  --manifest "$plan" --agent local --cell "$cell" --run-dir "$base/grpc-local"
uv run --frozen python -m streampilot benchmarks swe-shift report \
  --manifest "$plan" --run-dir "$base/grpc-local"
```

先看 `preflight.json` 和 `report.json`。报告按家族和干预位置列出有效配对数及两个分支各自、同时严格成功的原始数量。分支的 `vectors` 记录任务通过情况、是否获取新证据和是否保留原约束。脚本结果单列为 `passed_canaries`。

模型调用数按发生过传输尝试的请求 ID 去重。报告复核两条分支的快照、判定和用量凭证。有效配对的每个请求都须有匹配的模型回复，调用总数须等于两份用量之和减去共享前缀的调用数。

提前结束等待裁决的单元、服务故障、评测器故障和未运行单元单独列出，均排除在有效配对之外。保留原目录复核。运行目录含评测输入和参考动作，勿提供给模型或公开分发。

固定版本会在模型提前结束时提交 `early_prefix_termination` 事件，但事件 schema 没有列出该类型。原校验器拒绝时，执行器在该单元目录中单独保留送检事件 `rejected-event.json`，继续报告 `benchmark_fault`。该文件不加入上游事件日志，不能作为模型成败依据。

## 汇总同一组配对实验

长时间运行可按场景拆分，每批使用同一份清单和新的输出目录。用 `--cell` 指定分配给该批的单元。发生中断时先保留目录，只给后续批次分配从未启动的单元。下面的命令重新读取各批次的原始凭证和调用记录，不调用模型。

```bash
uv run --frozen python -m streampilot benchmarks swe-shift collect \
  --manifest "$plan" --family F11 --run-dirs "$base"/parts/swe-* \
  --out "$base/f11-collection.json"
```

命令要求所选家族的 90 个单元全部有执行记录。重复执行、清单不一致、同一基础任务的镜像不一致或缺项都会阻止汇总。如有未裁决单元或故障，命令保留分项统计并退出 2。仅在全部 90 对有效时退出 0。汇总保留原始计数和每个分片的摘要，不能据此申请官方完整评测成绩。

扩展代理时，可在独立评测进程中向 `streampilot.swe_shift.worker.run_pair` 传入上游 `AgentFactory`。上述本机结果只对应上游参考代理，未运行 StreamPilot 财报策略。
