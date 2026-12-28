# 原生 Pi 与 Pi + StreamPilot 的编程对照

本轮检验同一模型修复同一份历史缺陷时，提前调度只读工具是否改善整题交付。模型自行决定工具、参数、修改内容和停止时机。工具不加人工时延。[四读和两读的受控实验](../../integrations/pi/live-plan.md)单独计分。

## 固定方案

- 12 道 Python 修复题来自 [StreamPilot 历史](cases/history)和 [boltons](cases/public)，各 6 道。每题记录原始提交、修复提交、可见文件、可写文件和独立测试。题目由历史修复整理，按标准库可运行和文件规模选取。JSONL 和 Responses 共用一次上游提交。模型只见问题描述、工具说明和修复前的文件，既有的只读参考测试也来自修复前。
- 每题独立跑两轮。按文件排序，第一轮奇数题 B 先，偶数题 C 先，第二轮互换。组内使用相同种子，轮次种子为 20261228 和 20261229。单客户端逐个运行，48 次会话对应 24 对，只有 12 道题。首请求正文哈希必须逐对相同，禁用服务端前缀缓存。流程检查另用一题，不参与计分。
- **B** 直接调用 Pi 1.10.0 的并行 `runAgentLoop`，不启动 Python 调度器。**C** 通过同版本 Pi 循环接入 StreamPilot，只提前启动开头连续、获准且参数完整的读取。意外回退到 B 时停止采集。两组共用 Pi 原生 `read`、`edit`、`write`、权限、消息转换和提示。每次会话独立复制任务文件，读取本轮开始时的快照，编辑由 Pi 执行，下一轮可见。不给模型 shell、判分器、参考答案、完整仓库和网络工具。
- 使用 Qwen/Qwen4-35B-A3B、Responses 流、温度 0、关闭思考。每题最多 6 次生成，每次输出最多 1,536 token，请求时限 55 秒，整题 180 秒。无自动重试。传输或运行器失败保留中断记录，不能把未配对的记录混入成绩。
- **主要指标**为正常结束、改动了允许的文件且通过全部隐藏回归测试的会话数。先确认原版失败，单独替换为历史修复涉及的可写文件后通过。再用同一套测试验证模型修改。测试在会话结束后隔离执行，不把测试结果反馈给模型。保留失败和未完成的会话。
- 报告全部配对和双方共同通过时的耗时、请求、输入和输出 token、工具执行、同会话同名同实参重复执行次数。重复调用可能是必要的复查。整题时间从进入循环至返回，包含生成、工具和调度通信，另计含启动退出的耗时。B 减 C 为正表示节省。对每题两轮差值取平均，再按题重抽样 10,000 次给出描述性 95% 区间。样本小，不能推断所有仓库的表现。

## 采集与重判

在仓库根目录执行。需要完整项目 Git 历史、Node.js 22.19+、`uv sync --locked`、Linux 的 `/usr/bin/python3`、`prlimit` 和支持非特权用户命名空间的 Bubblewrap。判分器无网络，只读挂载任务和 Python 运行库，每份提交限制为 3 秒 CPU、6 秒墙钟时间、512 MiB 地址空间。隔离不可用时停止。模型补丁和原始源码留在私有的 `runs/` 下。

```bash
set -euo pipefail
umask 077
mkdir -p runs
d=$(mktemp -d "$PWD/runs/pi-coding.XXXXXXXX")
git clone --quiet https://github.com/mahmoud/boltons.git "$d/boltons"
python3 -I eval/pi_coding/judge.py prepare --boltons "$d/boltons" --out "$d/jobs.json"
npm --prefix integrations/pi ci --ignore-scripts
mkdir "$d/sdk"
cp reports/pi-native-20261228/sdk/package*.json "$d/sdk/"
npm --prefix "$d/sdk" ci --ignore-scripts --no-audit --no-fund
sdk="$d/sdk/node_modules/@earendil-works/pi-coding-agent/dist/index.js"
PI_CODING_SDK="$sdk" npm --prefix integrations/pi test
```

仅在已有独占模型服务且准备好发起真实请求时执行以下命令。`127.0.0.1:18086` 需提供 `/v1/responses`、`/v1/models`、`/version` 和 `/metrics`。使用新目录，保留所有原始记录。

```bash
.venv/bin/python eval/vllm_sample.py "$d/coding.stats" \
  node integrations/pi/coding-live.ts --live --sdk "$sdk" --jobs "$d/jobs.json" --out "$d/coding"
python3 -I eval/pi_coding/judge.py score --jobs "$d/jobs.json" \
  --trials "$d/coding/raw.jsonl" --out "$d/coding/trials.jsonl"
python3 eval/pi_coding/report.py "$d/coding" --sources > "$d/summary.json"
```

汇总器检查任务清单、执行顺序、首请求摘要、收到的用量、工具时序和配对关系。它读取已保存的判分记录。使用 `--sources` 时还会核对采集入口和判分脚本的版本。复查原始补丁需要保留 `jobs.json` 和 `raw.jsonl`，以新的输出路径重跑 `score` 并比较两份结果。

## 用 boltons 上游测试交叉核对

作为补充检查，[upstream.py](upstream.py) 从每个修复提交读取对应的 pytest 文件及夹具，在同样的隔离环境中依次测试原版、历史修复和模型补丁。仅路径测试允许启动子解释器。脚本要求收集到相同的测试项，跳过或未执行完的测试记为不完整。这个检查不改动主要指标。见[本次结果与离线复核](../../reports/pi-native-20261228/README.md)。

```bash
python3 -I eval/pi_coding/upstream.py --boltons "$d/boltons" \
  --trials "$d/coding/raw.jsonl" --out "$d/coding/upstream.json"
```
