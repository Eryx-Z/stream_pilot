# 复核 Pi 与 Pi + StreamPilot 的 BFCL 对照

这是一项本地系统实验，使用公开的 BFCL V4 Multi-Turn Long Context 子集、工具模拟器与执行判分器。Pi 负责调模型、验证参数、发起工具执行、收齐回执并追加历史。没有使用 BFCL 官方模型适配器或提交榜单。

## 离线复核

在仓库根目录执行。汇总只依赖标准库，逐请求日志不含工具参数、用户问题、回答或凭证。

```bash
d=reports/bfcl-pi
python3 eval/bfcl_pi_report.py "$d/pilot" | diff - "$d/pilot/summary.json"
python3 eval/bfcl_pi_report.py "$d/pilot" "$d/remaining" "$d/resume" | diff - "$d/forwarded.json"
python3 eval/bfcl_pi_report.py "$d/colocated" | diff - "$d/colocated/summary.json"
parts=("$d/pilot" "$d/remaining" "$d/resume" "$d/colocated")
if test -d "$d/serial"; then parts+=("$d/serial"); fi
python3 eval/bfcl_pi_report.py "${parts[@]}" | diff - "$d/summary.json"
```

每行 `pairs.jsonl` 是同题两次完整会话，先运行的组排在前面。B 是 Pi，C 是 Pi 加 StreamPilot。每组按任务编号配对，不按完成时间配对。每组共享一台模型服务。两组在同一任务上顺序运行，其他任务并发。每个领域按题轮换 B 或 C 先跑，最多 8 个并发会话。计时从发起第一个用户回合开始，到最后一轮 Pi 返回为止。包括排队、生成、工具及调度开销，排除解释器和调度进程启动、判分。每题只保留一对完整结果。运行环境的负载会影响结果。

- `passed` 是 BFCL 的整题判分，模型或预算错误另记为失败。没有按文字回复自行判分。离线汇总读取已保存的判分，不重放原始模型文本。
- `requests` 是正式模型请求。输入包含已缓存 token。缓存命中率按总命中除以总输入计算，计入每个会话的冷首轮。实际计算量按输入减命中再加预热未命中量，并与 vLLM 计数器核对。`firstMs` 是 Pi 流出现第一条增量事件的时间，包括工具参数，不能等同于用户看到回复的时间。
- `scheduled` 是在 Pi 的原生工具启动事件前调度的调用数。`early` 进一步要求已进入工具的执行函数，且助手的 `message_end` 尚未发生。`warm` 单列预热请求。没有把所有被调度的调用都算成提前启动。
- `trajectory` 对各步助手文本与调用名、参数计算摘要，忽略请求 ID、耗时和 token 数。同一模型和采样设置仍可能产生不同轨迹，工具调用数与输出长度可以不同。
- `C_minus_B` 的三项是配对均值差与按任务有放回抽样 10,000 次得到的 95% 百分位区间，随机种子 20261218。通过率用百分点，耗时用毫秒。双方都通过的子集仅供描述。并发任务共享负载，区间未校正批次相关性。

## 重新运行

需要 Python 3.12、Node.js 22.19 或以上、已安装的项目和独占的本地模型端点。请先阅读 [Pi 接入说明](../../integrations/pi/README.md)。只安装 BFCL 模拟器和判分器所需的额外包，不改变 SDK 依赖。BFCL 版本和输入、参考答案的 SHA-256 在 [运行器](../../eval/bfcl_pi.py) 中强制校验。公开题、函数文档和参考调用来自 [Gorilla BFCL 数据目录](https://github.com/ShishirPatil/gorilla/tree/main/berkeley-function-call-leaderboard/bfcl_eval/data)。

```bash
uv sync --locked
npm --prefix integrations/pi ci --ignore-scripts
mkdir -p runs
run=$(mktemp -d runs/bfcl.XXXXXXXX)
uv pip install --target "$run/deps" --no-deps bfcl-eval==2026.3.23 mpmath==1.3.0
export PYTHONPATH="$PWD/src:$PWD/eval:$PWD/$run/deps" PYTHONNOUSERSITE=1 PYTHONHASHSEED=10
py=.venv/bin/python
npm --prefix integrations/pi run check
npm --prefix integrations/pi test
"$py" -P -m pytest -q tests/test_bfcl_pi.py tests/test_pi_bridge.py
```

模型服务需监听 `127.0.0.1:18086`，支持 `/v1/responses`、工具解析、会话级 `cache_salt` 和 vLLM 指标。使用与[实测服务](pilot/before.json)一致的 Qwen4-35B-A3B、65,536 token 窗口、FP8 KV、APC 和 2,176 token 块。模型温度为 0，种子 20261218，关闭思考，每次正式请求最多输出 1,024 token，每个用户回合最多 20 次请求。每个会话使用独立随机缓存命名空间，首轮命中非零时实验终止。运行器不会切换服务器的配置。

```bash
"$py" -P eval/bfcl_pi.py --live --out "$run/pilot" --clients 8
"$py" -P eval/bfcl_pi_probe.py --live --out "$run/probe.json"
"$py" -P eval/bfcl_pi.py --live --out "$run/remaining" --clients 8 --start 24 --stop 200
"$py" -P eval/bfcl_pi_report.py "$run/pilot" "$run/remaining"
```

[选题表](selection.json)固定首批 24 题，按领域各抽 6 题。完整集包含这 24 题，只计算一次。每组使用新进程初始化 BFCL 环境。模型只看到工具定义、统一提示、依次到达的问题和互动产生的历史。工具参数映射成 JSON Schema，执行只允许已声明的模拟方法。判分器使用执行过的调用和参考答案，200 题都用参考调用与空调用做过正反校验。

[独立探针](probe.json)固定第一条助手消息为两个读取调用，真实 Pi 负责后续工具及请求。第一份结果加长，第二份等待 3 秒。预热与正式生成使用相同模板，Pi 为缺失的末尾回执生成占位项。预热限制在本机 vLLM 输出一个 token，丢弃输出。探针只验证缓存复用，不参与公开题汇总。首批试跑后用探针修复了预热重复追加助手消息和输出上限问题，首批没有触发预热。公开题均未注入额外等待或脚本调用。

## 中断与重试

本次运行分段保存。首批 `pilot` 24 对，扩展批次 `remaining` 48 对，续跑批次 `resume` 61 对，这三段都经 SSH 转发到同一台推理机。续跑后期对新连接打开传输压缩。其余任务在该推理机上用同一份代码、Node.js 22.23.3 和 Python 3.12 直接访问本机端点，单列在 `colocated`。不同段落的任务难度不同，不可用段间差值估算网络成本。

首次中断后给运行器增加了逐题容错。模型调用异常或 Pi 子进程退出时，重试整对，每批每题最多 3 次尝试。模型上下文超限和步数耗尽直接判失败。未得到完整结果的题在新目录中续跑，使用 `--completed <目录>` 跳过已有配对，可以重复传入多个目录。运行器会校验双方的任务 ID 与组别。配对完成后才落盘，跨批次由汇总器检查重复 ID。

`audit.server_minus_pi` 是每段服务端累计增量减去保留记录的总量。首批各项为零。中断、重试以及未写入完整配对的请求都可能产生差额。汇总的耗时、计算量和通过率只适用于保留的完整配对，不包括失败尝试的成本，无法估计首次执行的可靠性。每次重试都会重新启动独立环境并分配新的缓存命名空间。

## 服务恢复

[重启后的核对记录](restored.json)显示实验前后启动参数的 SHA-256 一致，APC 已恢复为关闭，健康检查通过。vLLM 启动时自动分配的 GPU 缓存块从 1,665 变为 1,662，容量和理论并发随之变化。
