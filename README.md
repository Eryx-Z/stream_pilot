# StreamPilot

用户在报表生成途中改口时，哪些读取还能复用，哪些结果必须隔离？StreamPilot 用合成财报重现这个过程，生成可溯源的 XLSX，再独立核对每次发布、写入和复用。默认离线运行，无需密钥。

[打开三条离线回放](reports/demo/replay.html) · [查看工作簿](reports/demo/report.xlsx) · [验收与实测边界](reports/acceptance.md) · [原始规格](StreamPilot-Spec-v1.0.md)

## 跑通一条改口

在 Linux、Python 3.12 和 uv 环境中执行。首次安装需要包源或已备好的缓存。每次演示和导出请使用新路径。

```bash
uv sync --locked
uv run --frozen python -m streampilot demo --case report-switch-01.B --out runs/one
uv run --frozen python -m streampilot view --run-dir runs/one --out runs/one.html
```

在浏览器中直接打开 `runs/one.html`。选择 **U3**，查看 AMD-25 被隔离、NVDA-25 被接纳的原因。最终明细保留 NVDA 2025 和 Intel 2024、2025。NVDA 2024 仅作同比证据，营收同比为 20%，最新年营收均值为 105 U，原备注保留。加 `--reverse` 可交换回调顺序。加 `--clarify` 会等待用户补充信息，且不会发布。

## 重跑开发集

以下命令冻结 18 个开发场景和两种策略，共 36 次分配。可原样重跑 `evaluate` 检查断点续跑。修改代码或清单后请更换输出目录。

```bash
mkdir -p runs
uv run --frozen python -m streampilot manifest --suite local --split dev \
  --policies full_async patch_async --seed 20261218 --out runs/dev.json
uv run --frozen python -m streampilot evaluate --manifest runs/dev.json \
  --provider fixture-replay --out runs/dev
uv run --frozen python -m streampilot replay --run-dir runs/dev \
  --case report-switch-01.B --policy patch_async --repeat 1
uv run --frozen python -m streampilot report --run-dir runs/dev --out runs/dev-report
```

## 验收

```bash
uv sync --locked
uv build --wheel
export UV_OFFLINE=1
uv run --frozen ruff check src tests eval/transfer.py
uv run --frozen ruff format --check src tests eval/transfer.py
uv run --frozen pytest -q
bash scripts/verify_release.sh
```

[CI](.github/workflows/offline.yml) 先准备依赖，再执行上述离线检查。发布脚本核验公开协议记录，在临时环境安装 wheel，离开源码目录后运行两种回调顺序、澄清、重放、复评和导出。可选 Chromium 检查见[回放说明](docs/replay-view.md)与[购物站说明](docs/ib-shopping.md)。

## 继续查看

| 目标 | 入口 |
|---|---|
| 控制、停止与按版本新建运行 | [异步运行时](docs/async-runtime.md) · [版本接口](docs/version-restart.md) · [恢复与对账](docs/runtime.md) |
| 核对模型提案、评测依据和复用 | [规划与意图校验](docs/planning.md) · [独立证据](docs/evidence.md) · [统计方法](docs/reports.md) |
| 对照实测与开发诊断 | [历史实验复核](reports/acceptance.md) · [本地模型](docs/qwen4.md) · [生成中改口](docs/duplex-dev.md) |
| 对比 Qwen4 和 Qwen4 + StreamPilot | [两套基准的接入和配对方法](docs/benchmark-contrast.md) · [失败归因](reports/benchmark-failures.md) · [v2 在线对照](reports/benchmark-guard-live.md) · [v3 全量实跑与重复写入复核](reports/asynctool-v3.md) |
| 评测工具延迟和任务中途变化 | [Qwen4 评测结果与逐题数据](reports/benchmarks-full.md) · [AsyncTool](docs/asynctool.md) · [SWE-Shift](docs/swe-shift.md) · [早期试跑](reports/benchmarks.md) |
| 查看独立外部验证 | [Async-RBench](docs/async-rbench.md) · [InterruptBench 购物子集](docs/ib-shopping.md) |

本地模型别名 `local` 对应 Qwen4。固定响应可验证执行机制，不能据此估算模型速度或成功率。全部财报和写入均为模拟数据。发布物和回放可能包含用户原文及备注，仅分享确认可公开的记录。

## 一次改口如何生效

```mermaid
flowchart LR
    A[用户改口] --> B[协调器登记修订并冻结旧动作]
    B --> C[模型提出目标变更]
    C --> D{校验范围与来源}
    D -->|需要澄清| E[等待用户]
    D -->|通过| F[安装计划并复核在途结果]
    F --> G[读取与计算]
    G --> H[核验私有工作簿并发布]
    B --> I[独立评测器]
    F --> I
    G --> I
    H --> I
```

新修订生效时，协调器撤销旧许可。调度器逐项检查已返回的读取能否沿用。发布前再次核对当前版本和证据。独立评测器读取运行记录、服务回执和实际工作簿，分别判定过程及终态。
