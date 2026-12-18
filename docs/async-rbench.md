# Async-RBench 公开验证

本页只报告 `public_validation`。固定 [Async-RBench 526773fa96604f613f91ef397272979e8f86f0e2](https://github.com/pope8zdt/Async-RBench/commit/526773fa96604f613f91ef397272979e8f86f0e2)，公开发布版为 `v11.0-paper`，协议为 3.0。[验证记录](../reports/public_validation/validation.json)列出 Git 树、运行环境、配置和文件摘要。

| 验证项 | 状态 | 范围与证据 |
|---|---|---|
| 公开数据 | 通过 | [200 个不同案例](../reports/public_validation/bridge/list.stdout)，[结构校验](../reports/public_validation/bridge/validate-public.stdout)返回 `valid=true`、`case_count=200`、`instances=200`。重新构建的发布清单与仓库一致 |
| 协议测试 | 合成夹具通过 | [本地子进程与证据测试](../reports/public_validation/adapter-tests.json) 51 项通过。[上游协议子集](../reports/public_validation/bridge/protocol-subset.stdout) 29 项通过。[实际对接](../reports/public_validation/bridge/summary.json)包含三个工作流、三次展示、三个已消费结果和一次模拟产物观察 |
| 真实任务执行 | `not_run` | 未接入通用工作流工具、线性批量交付或实际容器工作区。还需独立端到端验证 |
| 正式 conformance 和外部评分 | `not_run`、`judge_unavailable` | 缺少兼容的 [judge bundle](https://github.com/pope8zdt/Async-RBench/blob/526773fa96604f613f91ef397272979e8f86f0e2/docs/judge-bundle.md)，摘要未知。没有任务成功率或 DRS |

本页的测试数不计入 StreamPilot 本地实验样本。拿到 `command-boundaries-v1` 后，需核对包摘要与 `async-rbench-runtime-boundaries-1` 评分策略，按[规范 §11](../StreamPilot-Spec-v1.0.md)进行包验证、发布认证和正式 conformance。自定义适配器属于开发轨道。上游参考运行时和论文成绩另列。

## 离线复核

在 StreamPilot 项目根目录运行。以下步骤只需要 Python 3.12 和已缓存的项目依赖。

```bash
export UV_OFFLINE=1
proof=reports/public_validation
(cd "$proof" && sha256sum -c SHA256SUMS)
(cd "$proof/docker" && sha256sum -c SHA256SUMS)
(cd "$proof/bridge" && sha256sum -c SHA256SUMS)
sha256sum -c "$proof/bridge/sources.sha256"
uv run --frozen pytest -q tests/test_async_rbench.py
uv run --frozen python -m streampilot.adapters.async_rbench_audit \
  < "$proof/bridge/audit.synthetic.jsonl"
```

最后一条命令独立读取合成内核轨迹，预期为 `{"artifacts":1,"consumed":3,"presentations":3}`。审计器只用于离线复核。不要把内核轨迹送给参与者。原始包和脱敏副本的摘要区别见[证据说明](../reports/public_validation/README.md)。

### 使用固定版上游重新运行

需要 Linux、可用的 bubblewrap、干净的上游副本和对应的独立 Python 3.12 虚拟环境。将 `UPSTREAM_REPO` 指向该副本，`UPSTREAM_VENV` 指向已按可编辑模式安装上游及测试依赖的环境。若需离线重建，准备与 [requirements.lock](../reports/public_validation/requirements.lock) 匹配的本地 wheel 目录，在新环境中用 `pip install --no-index --find-links "$WHEELHOUSE" --require-hashes -r "$LOCK"` 安装依赖，再在上游根目录运行 `pip install --no-index --no-deps --no-build-isolation -e ".[test]"`。`LOCK` 为锁文件的绝对路径。

```bash
work=$(mktemp -d)
scripts/validate_upstream.sh "$UPSTREAM_REPO" "$UPSTREAM_VENV" "$work/check"
(cd "$work/check" && sha256sum -c SHA256SUMS)
cmp reports/public_validation/bridge/audit.synthetic.jsonl "$work/check/audit.synthetic.jsonl"
cmp reports/public_validation/bridge/rpc.synthetic.jsonl "$work/check/rpc.synthetic.jsonl"
```

脚本检查提交和受跟踪文件，要求输出目录尚不存在。它在独立网络命名空间中只读挂载上游及依赖，执行 `list`、`validate-public`、29 项上游协议测试和合成对接。记录中的时间戳和耗时会变化。脚本不下载依赖、不启动 Docker，也不运行完整上游测试集。

## 如何核对展示与采纳

参与者入口为 `python -m streampilot.adapters.async_rbench`。它通过 stdin 和 stdout 交换 JSONL，错误写 stderr。脚本只接受禁用工作区的异步计数夹具。子任务只统计各自公开任务文本的词数。内核检查子任务提交，决定何时释放。参与者不读取案例、工作区文件、隐藏断言或预计决策。

1. [上游探针](../src/streampilot/adapters/_upstream_probe.py)用固定版 `_make_start` 产生公开任务，并通过 `_dispatch_capability` 处理 RPC。子任务只绑定 `episode_started` 允许的工作流和产物。
2. 固定版实际用 `result_delivered` 放行。参与者比对来源、载荷和摘要，每次放行分配新的 `delivery_occurrence_id`，依次发送 `result_available` 和 `adapter_queued`。同一 `completion_id` 再次放行也会得到新展示实例。被拒的提交不能展示或引用。
3. 参与者只为队首请求 `prepare_result_presentation`。内核记录私有 `presentation_prepared`。只有请求 ID 匹配且 `ok` 和 `prepared` 均为真才继续。脚本后端收到实际请求后触发 `agent_progress` 的主调用开始事件。此时才发送 `result_presented`，随后发送调用结束事件。主请求只带公开指令与当前放行项，审计器重算请求摘要。
4. 展示只证明请求已携带该结果。脚本用 `acknowledge_result` 表示决策，用同一动作的 `result_consumed` 明确接受。产物来源只含已消费且指向该产物的完成 ID。路径和摘要来自 `observe_artifact`。禁用工作区只产生模拟摘要，没有写入真实文件。每个展示窗口在一次响应和确认动作完成后关闭，结束时没有开放窗口。该窗口不代表评分事件。
5. [审计轨迹](../reports/public_validation/bridge/audit.synthetic.jsonl)保留顺序、生产方与请求身份，去除计时及快照摘要。[RPC 摘要](../reports/public_validation/bridge/rpc.synthetic.jsonl)单列，准备响应只保留授权标志。上游 SDK 校验注册事件，运行时阶段事件按固定版 runner 单独处理。EventStore 用于重建状态。独立审计器另查准备、主请求、队列、动作、来源与窗口。四项上游事件检查只覆盖公开投影、交付前泄漏、网关交付和产物来源。

[负例测试](../tests/test_async_rbench.py)覆盖提前展示、复用展示 ID、未经消费引用、关闭未打开窗口，以及遗漏授权、错误角色、请求摘要或身份错配。正常顺序和同一结果重新展示均通过真实子进程管道验证。

## 历史结果与 Docker 补测

- [固定版默认运行](../reports/public_validation/raw/pinned-pytest.stdout)和[离线重装复跑](../reports/public_validation/raw/locked-pytest.stdout)均为 566 通过、18 跳过。上游协议子集已包含在 566 项中。18 项里有 [16 项依赖作者本地资源](../reports/public_validation/raw/pinned-skipped.stdout)，另 2 项需主动启用 Docker。
- [Docker 补测](../reports/public_validation/docker/verification.json)只运行这两项。原始构建因容器无法连接 PyPI 而失败，独立的合成哨兵隔离测试通过。用相同 Python 基础镜像和本地 wheel 缓存替换构建上下文后，[两项均通过](../reports/public_validation/docker/docker-supplement.stdout)。上游测试、任务 Dockerfile 和引导脚本保持原样。没有重跑合并后的全套测试，合成哨兵不提供 judge。
- [Docker 目录](../reports/public_validation/docker/)保留基础镜像摘要、wheel 哈希和安装记录。复核离线补测时，`Cache.Dockerfile` 的构建上下文只放校验过的 wheel 文件。将包装器放在隔离工作目录的 `bin/docker`，在同级 `logs/base-tag` 写入已构建的缓存镜像标签。包装器通过 buildx 的 `--build-context` 替换 `python:3.11-slim`，构建及容器运行均禁用网络。测试选择器见 `verification.json`。
- [当时的 main](../reports/public_validation/raw/main-pytest.stdout)为 564 通过、18 跳过、2 失败。两次提交[仅相差论文 PDF](../reports/public_validation/raw/main-diff.stdout)。两个失败均指向[站点发布清单与 PDF 摘要不符](../reports/public_validation/raw/main-integrity.stdout)。
