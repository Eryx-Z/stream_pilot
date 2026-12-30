# 全量 Pi AsyncTool：恢复与配对评估（2026-12-29）

**结果：StreamPilot v3 在回执延迟一轮时有明确的工作负载内收益；即时回执时虽然更快，但整题通过率下降。** 这是同一 Qwen4-35B-A3B、真实 Pi 1.10.0 循环、固定模拟任务集合的对照，不是通用 Agent 或部署环境的性能保证。

## 验收

- 712 个 composite × 2 种回执时序 × 2 个 arm = **2,848 个 session / 1,424 组配对**。全部完成；12:05 中国时间正常退出。`COMPLETE 2848 sessions`，systemd exit 0，独立 SSH tunnel 已清理，未重启 DGX 推理服务。
- 原始运行保存 885 个完整 checkpoint，使用其中 878 个（439 个完整配对），逐字节核实复制一致；7 个孤立 arm 保留在原始目录，整个配对重新测量。续跑 1,970 个 session（985 对），无缺项、重复或意外 ID。
- 冻结 plan 与当前原始 collector 初始化完全一致；逐个核对 task ID、delay、arm、轮数、token、outcomes.jsonl 与 checkpoint 的完整行、初始 history hash、配对顺序与不重叠。
- **全部 2,848 个 checkpoint 离线重放通过（约 52.6 s）**，完整 row、simple、valid、turns 与已保存数据一致。15 个定向测试在续跑前通过；实际 Pi canary 5 轮，单独记录，不参与 A/B。
- 69 次基础设施级连接异常重试（49 个 session、47 个配对，最多 4 次 attempt），全部恢复，最终没有基础设施失败。不是策略层的重复工具调用，也不是独立训练样本。

## 同一 delay 内的配对比较

每个条件 712 对。`delay=0` 当轮收到工具回执；`delay=1` 下一次有效调用后才收到上一项回执。它是模拟的回执释放顺序，而非人为增加一秒网络延迟。通过定义为 `acc_final`（所有子任务通过），所有已完成评测的模型失败也保留在分母。耗时是成功采集的 session 内总耗时，包含模型与模拟器交互，不包括前一失败 attempt 的浪费。

| 指标 | 即时 baseline | 即时 StreamPilot | 延迟 baseline | 延迟 StreamPilot |
|---|---:|---:|---:|---:|
| 整题通过数 | 256/712 | 239/712 | 180/712 | 213/712 |
| 整题通过率 | 35.96% | 33.57% | 25.28% | 29.92% |
| 整题平均耗时 (s) | 72.59 | 68.97 | 83.56 | 72.48 |
| 工具调用 | 5,398 | 5,275 | 6,007 | 5,317 |
| 重复调用 | 166 | 197 | 624 | 255 |
| 重复事件提交 | 0 | 0 | 66 | 0 |
| 输入+输出 token | 15,618,059 | 16,001,211 | 18,223,119 | 16,651,508 |
| 错误完成声明（`false_finish`） | 394 | 404 | 460 | 429 |

- 延迟组：通过多 33 题（+4.63 pp，配对仅 pilot 72，对照 39）；耗时 −13.26%，重复调用 −59.13%，总 token −8.62%。
- 即时组：通过少 17 题（−2.39 pp，配对仅 pilot 20，对照 37）；耗时 −4.99%，重复调用 +18.67%，总 token +2.45%。
- [逐题复查即时组 57 道胜负不同的题](immediate.md)发现，原生独赢的 37 题中有 18 题 v3 声明完成却缺少参考步骤。v3 独赢的 20 题中，原生仅有 2 题属于这一类。
- 不区分 delay 的总体速度/正确率会掩盖这个权衡，不建议作为主要结论。建议在运行时依据待回执状态启用专用策略，并独立验证触发逻辑在开放任务上的有效性。

## 直接四格交互（同一 composite）

计算 `(pilot − baseline at delay 1) − (pilot − baseline at delay 0)`，712 个同一 composite，不把两个 delay 当成独立任务。通过率交互 **+7.02 pp**，耗时交互 **−7.46 s**。固定种子、10,000 次按 composite 重采样的百分位区间分别为 [3.51, 10.67] pp、[−10.13, −4.86] s。配对 McNemar p 值延迟 0.00224，即时 0.03314；不以 p 值差判断交互。数据集含共享子任务，且并发负载相关；区间和 p 值仅为当前回归语料的描述性敏感性，不建立独立任务总体的泛化结论。

## 恢复阶段与时序敏感性

| 组 | 配对数 | 通过率差 (pp) | baseline − pilot 耗时 (s) |
|---|---:|---:|---:|
| 延迟，原始完整配对 | 439 | +5.92 | 11.49 |
| 延迟，续跑配对 | 273 | +2.56 | 10.42 |
| 即时，续跑配对 | 712 | −2.39 | 3.62 |

全部配对保持在同一采集阶段；没有跨中断拼接单边时间。原阶段和续跑阶段模型根路径、vLLM/Rust frontend version 与冻结 collector 一致，但网络/并发环境可能不同；故上表独立报告阶段。合并的 delay=1 数字仅是完整固定语料内配对描述。按两个 delay 都在续跑阶段的 273 个任务做直接四格敏感性：通过率交互 +7.33 pp，耗时交互 −7.14 s；非代表性切片。按 arm 顺序及去除有重试 arm 的切片详见 `summary.json`；不把去除重试后的选择性切片当独立证明。

## 基础设施成本（不混入策略重复调用）

| 窗口 | 时长 (s) | 服务请求计数增量 | 保存的 client turns | 差额 | 未归属输入 token | 未归属输出 token |
|---|---:|---:|---:|---:|---:|---:|
| 原始窗口（包括 7 个原始单边记录） | 4398.1 | 7989 | 7912 | 77 | 218952 | 4020 |
| 续跑窗口（1970 个新 checkpoint） | 9324.8 | 17354 | 17002 | 352 | 918938 | 20552 |

差额含未保存/失败或其他未归属请求，不能逐个等同于重试。原始及续跑窗口首尾均无 running/waiting；未取得采样点分别 4、21 个，均无观察到的 KV 抢占或 prefix hit 增量。两段计数分别取差，canary（5 turns、7307 input、263 output）不进入续跑窗口。未对原始 `reports/pi-full-20261228/asynctool/verify.py` 的单窗口计数对账作通过声明，因为含失败 attempt、原始单边和双窗口的设计不同。

## 本地复现材料

- `plan.json`, `schema.json`, `outcomes.jsonl`：冻结计划、schema 与完整结果行；`summary.json` 与 `summarize.py`：可重算配对、阶段、交互、重试和计数；`replay.json`：全量 checkpoint 重放结果。另附 `turns.jsonl.gz` 和 `blocks.jsonl` 用于独立 tape 回放，`recovery.json`、`original-orphans.json`、`attempts.jsonl.gz`、`canary.json` 与两段 `*-server.jsonl.gz` 用于复核恢复成本。
- 原始证据 `runs/pi-full-20261228.WL5AiyrX` 保持不变。恢复证据 `runs/pi-full-20261229-resume.MW7Izn`，包括 `run/recovery.json`, `run/attempts.jsonl`, `server.jsonl`, `live.log`, `canary/`。旧 collector 源文件的哈希冻结；修复为 `eval/pi_asynctool_resume.py`，回归测试 `tests/test_pi_asynctool_resume.py`。
- `python3 reports/pi-full-20261229-resume/summarize.py` 仅离线读取本目录归档，可重算 `summary.json`。原始 AsyncTool 数据及冻结 Pi 环境准备方式见 `reports/pi-asynctool-20261228/reproduce.md`。在同一 Python 环境、`PYTHONHASHSEED=10` 等原始设置下运行 `python -P eval/pi_asynctool_tape.py reports/pi-full-20261229-resume` 可离线复核 tape 和 guard 位置。

[Pi Workflow 的真实 pytest 和源码定位对照](../pi-workflow-20261229/README.md)使用另一套题集和评分规则，单独报告。
