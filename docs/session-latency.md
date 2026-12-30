# 双会话改口延迟

[离线基准](../eval/session_latency.py)在同一个 asyncio 事件循环中运行两个会话。一个会话等待用户改口。另一个会话收齐 20 条回执，在提出接下来的 4 次读取前，安排 5 毫秒后调用前一个会话的 `amend()`。脚本要求 24 次读取全部成功，改口后的会话按新版本交付。

在项目根目录[安装基准扩展](reproduction.md#按需安装)。默认两个会话都使用 `ProposalProtocol`。加上 `--protocol jsonl` 可让负载会话走 SDK 默认的 JSONL 协议，测量构造模型输入和解码调用在内的会话耗时。等待改口的会话始终使用 `ProposalProtocol`。

```bash
uv run --project packages/benchmarks --offline --frozen python eval/session_latency.py --protocol jsonl --runs 9
```

两种模式都在第二轮模型拿到输入后才设置改口计时器。因此，序列化首批大回执的时间计入 `session_ms`，不计入 `amend_lag_ms`。

## 对比两个版本

在仓库根目录使用同一个 Python 3.12 评测环境和同一份基准脚本。依次运行，尽量保持机器空闲。下列命令只在临时目录解包旧版 SDK，不会切换分支。

```bash
work=$(mktemp -d)
git archive 54a4b59 src | tar -x -C "$work"
PYTHONPATH="$work/src" packages/benchmarks/.venv/bin/python -B eval/session_latency.py --runs 9 > "$work/before.json"
PYTHONPATH="$PWD/src" packages/benchmarks/.venv/bin/python -B eval/session_latency.py --runs 9 > "$work/after.json"
diff -u "$work/before.json" "$work/after.json"
```

前 20 次读取各返回一个整数数组或等长的 JSON 字符串，按数组长度分成 1,000、5,000 和 10,000 三组。后 4 次读取都返回整数 1。组内交替运行顺序，各测 9 次。用相同的 `protocol`、`items` 和 `kind` 对比两个版本的结果。在混合架构 CPU 上，建议将两次运行绑定到同一个逻辑核。

| 字段 | 含义 |
| --- | --- |
| `json_bytes` | 单个回执值的 JSON 编码字节数，包含字符串引号或数组分隔符 |
| `amend_lag_ms` | 改口回调开始执行时，相对预定时刻的迟到量中位数，不含预设的 5 毫秒和后续推理 |
| `session_ms` | 负载会话从启动到退出的耗时中位数，单位为毫秒 |
| `reads_per_s` | 以负载会话耗时中位数折算的每秒读取数 |
| `peak_bytes` | 另跑一次双会话，用 `tracemalloc` 记录新增 Python 分配峰值，不含预先创建的输入 |

短任务可能在改口回调到期前结束。计时受系统负载和调度顺序影响，建议连续复跑，对照同字节数的字符串结果。基准只使用本地回调，不测网络、模型生成或真实工具耗时。[自动测试](../packages/benchmarks/tests/test_session_latency.py)用虚拟时钟模拟延迟并校验指标计算，不设机器性能门槛。

## ProposalProtocol 的历史复测记录

在同一台机器上用 CPython 3.12.13 对比 `54a4b59` 和引入 [History 与 Snapshot](../src/streampilot/agent/_history.py) 的工作树。第一轮先跑旧版，第二轮先跑新版。下表列出 10,000 个整数和等长字符串的两轮结果，单个值均为 58,890 字节。每格按旧版 → 新版排列，内存单位为十进制 MB。

| 输入 | 轮次 | 改口迟到量（ms） | 负载会话耗时（ms） | 读取次数 / 秒 | Python 分配峰值（MB） |
| --- | --- | ---: | ---: | ---: | ---: |
| 整数数组 | 1 | 94.906 → 0.570 | 196.527 → 38.594 | 122.1 → 621.9 | 8.95 → 8.83 |
| 整数数组 | 2 | 95.358 → 0.490 | 199.888 → 65.342 | 120.1 → 367.3 | 8.95 → 8.83 |
| 字符串 | 1 | 0.612 → 0.587 | 5.658 → 4.571 | 4,242.0 → 5,250.5 | 1.29 → 1.30 |
| 字符串 | 2 | 0.558 → 0.929 | 5.707 → 7.865 | 4,205.7 → 3,051.7 | 1.29 → 1.30 |

两轮中，整数数组的改口迟到量都降至 1 毫秒以内。运行时在接收回执时记录嵌套容器的位置，后续只复制容器，省去了逐个遍历整数的开销。字符串的吞吐量变化方向不一致。大量嵌套对象仍需要逐个复制，不能据此推算任意 JSON 的改口延迟。
