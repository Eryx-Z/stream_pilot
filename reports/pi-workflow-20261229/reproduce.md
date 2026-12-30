# 复核 Pi Workflow 实验

从仓库根目录执行。每次完整采集有 16 个任务、80 个批次、128 个会话，共用同一题集。每个条件下，相邻两批使用相同的题目和负载，交替先运行原生 Pi 或 StreamPilot。题集和全部计时条件保存在本地清单中。

以 [评测目录说明](../../eval/pi/README.md) 为准。复算需要本地清单、逐批记录与服务日志。下面的测试只使用固定的 Git 快照，不请求模型。

## 验证题集与执行环境

需要 Linux、完整的 Git 提交 `e046d5f`、可使用非特权用户命名空间的 /usr/bin/bwrap、uv、Python 3.12、Node.js 22.19 及以上版本。使用全新检出目录准备环境，安装依赖可能联网。已有相同依赖时可跳过安装，再设置下方的路径。

```bash
set -euo pipefail
umask 077
mkdir -p runs
d=$(mktemp -d "$PWD/runs/pi-workflow.XXXXXXXX")
uv sync --locked
uv sync --project packages/benchmarks --locked
npm --prefix integrations/pi ci --ignore-scripts --no-audit --no-fund
npm --prefix eval/pi run setup
mkdir "$d/sdk"
cp reports/pi-native-20261228/sdk/package*.json "$d/sdk/"
npm --prefix "$d/sdk" ci --ignore-scripts --no-audit --no-fund
sdk="$d/sdk/node_modules/@earendil-works/pi-coding-agent/dist/index.js"
root="$d/input"
python3 -IB eval/pi_workflow/prepare.py --out "$root"
PI_CODING_SDK="$sdk" PI_WORKFLOW_ROOT="$root" npm --prefix eval/pi test
packages/benchmarks/.venv/bin/python -B -m pytest -q packages/benchmarks/tests/test_pi_workflow_report.py
npm --prefix eval/pi run check
```

[任务准备脚本](../../eval/pi_workflow/prepare.py)从 Git 归档构建只读快照。每题的 pytest 用例由程序固定，测试在无网络的隔离环境中运行。源码行号用 AST 提供参考值，采集器另用文本查找。工具只接受当前任务的四个标签。模型无法指定命令或读取其他路径。
