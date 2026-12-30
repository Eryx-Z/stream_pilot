# SWE-bench Verified 复测与核验

[返回结果](README.md) · [可选评测包及运行环境](../../docs/swe-verified.md) · [前次固定窗口](../swe-verified-p01/README.md) · [原策略回放](../swe-verified-p01/wake-replay/README.md)

沿用前次的 20 个实例、基础提交、镜像摘要、模型、提示、工具、修复重试和预算。按题轮换 ABC、BCA、CAB、CBA、BAC、ACB，逐场串行执行。宿主在新目录使用 `--adaptive-wake`。模型看不到分组，测试仍可选，无人为工具延迟。

服务报告的权重为 `kenwaylabs/Qwen4-35B-A3B-NVFP4-FP8-Attn`，上下文上限 65,536。调用使用[同一套 SDK 参数](../../src/streampilot/agent/local.py)，温度 0，种子 20261218，关闭思考，单次输出上限 1,024。每场最多 20 次模型请求、40 次工具调用、180 秒。约每 1.5 秒观察一次服务端负载，保留汇总。采样未看到排队，部分时刻有其他请求同时运行。

- A 等整批。B 在可以部分推理时立即请求模型。C 仅在开启部分推理的基础上启用 `adaptive_wake`。三组均用 `coalesce_ms=0`，不用旧的 `adaptive_coalesce`。
- 执行修改、重试会启动新的 SDK 会话。每次从零建立近期成功读取耗时的历史。同一容器里不同会话之间不传计时记录。一次修改是否被应用、是否通过测试和能否解题都不会进入唤醒策略。
- 耗时覆盖环境探测、模型、工具、重试、应用编辑和提取补丁。创建工作区、评分和离线审计单独执行。三组都能在单条流中并发调用工具。跨轮提前启动要求新的调用实际启动时，发起该轮推理时在途的旧调用仍未全部结算。另检查新调用是否非重复、有正常回执。
- 纯 WAIT 指开始时有在途读取，模型流正常结束，整条输出仅有一个合法的 WAIT 对象。该请求产生的输入加输出是直接用量。新的有效读取和推理提前量另计。实际整场净用量包括所有请求和重复上下文。
- 每题三组的补丁分别用独立的断网容器和 SWE-bench 5.0.2 脚本判分。空补丁直接计未通过。保留断网原始评分，另列提供本地 HTTPBin 的补测结果。

[采集与判分](../../docs/swe-verified.md) · [提示摘要审计](audit.py) · [统计脚本](analyze.py)

仅在具有本地原始记录和分词缓存时执行以下离线复核。

```bash
d=runs/swe-verified-wake
r=reports/swe-verified-wake
p=packages/benchmarks/.venv/bin/python
"$p" -I "$r/audit.py" "$d" --baseline runs/swe-verified-p01
"$p" -I "$r/analyze.py" "$d" "$d/recheck"
```
