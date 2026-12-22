# 复核与复跑自适应长度实验

从仓库根目录执行。先按[上轮分词器准备步骤](../gb10/reproduce.md#准备分词器)设置 `py`、`work` 和环境变量。使用相同的 Python 3.12 开发环境及 4 个分词文件。两轮实验共用一份工作树，采集器保留了源码、工作负载和计划的指纹。

## 离线复核

```bash
"$py" -P eval/prefill_report.py "$work"
"$py" -P eval/prefill_length_report.py "$work"
"$py" -m pytest -q tests/test_prefill_*.py
```

第一行按旧规则重建上轮报告。第二行对两份旧 D 轨迹重新决策并验证候选，再读取本次两个压缩归档，检查从真实任务到固定回放的服务计数是否衔接，逐字节比对汇总结果。均不调用模型。采集时的 [runtime.py 压缩备份](runtime.py.gz)供测试使用，防止今后的行号变化影响测试数据。复算整批归档需要与采集时一致的项目源码。

- [真实任务](live.jsonl.gz)保存每次推理、模型响应、调用参数、事件、回执摘要和引擎计数。程序重新计算预算、临时请求内容与正式输入，核对授权、源码和严格评分。
- [固定回放](fixed.jsonl.gz)每行一场。先用上轮 A 组的调用和事件重建正式输入，并与当时消息的指纹比对。采集前逐 token 核对服务端分词。离线再校验输入指纹、token 数、候选前缀和定时顺序。校验动作在决策之后进行。
- [汇总](summary.json)的 `retrospective` 为此前 D 组可缩短的窗口，`live.cases` 为本轮各题结果，`fixed.by_gap` 的键依次表示预计和实际等待毫秒数。`gains_ms` 是逐对的 D 减 E 耗时。`elapsed_ms.faster` 是将同一符号所有重复平均后，E 更快的符号数。`wins` 是不合并的配对胜数。
- `fixed.accurate_budget` 汇总前三档，`fixed.exploratory_longer_at_500_ms` 另将实际等待相同、预热长度不同的两组 E 按符号及轮次配对。该项和按输入长短分组的 `live.by_final_length` 均为事后分析。
- `totals.hit` 取引擎的 `prefix_cache_hits_total` 差值，`totals.computed` 取 `request_prefill_kv_computed_tokens_sum` 差值。客户端提前取消也可能在引擎上完成了部分或全部计算。各请求预填充时间总和不等于 GPU 独占时间。

## 实机复跑

使用[相同服务环境](../gb10/reproduce.md#实机复跑)，确认是启用了 APC、2,176 token 对齐、没有其他请求的实例。程序仅访问回环地址 18086，不会自动切换服务。用空目录收集，先跑 36 个真实任务，再跑 64 次固定输入。保持同一服务进程，不要在采集期间修改源码或启动其他压力测试。

```bash
out=$(mktemp -d)
"$py" -P eval/prefill_length_live.py "$work" "$out/live.jsonl"
"$py" -P eval/prefill_length_fixed.py "$work" "$out/fixed.jsonl"
for stage in live fixed; do
  gzip -nc "$out/$stage.jsonl" > "$out/$stage.jsonl.gz"
done
"$py" -P eval/prefill_length_report.py "$work" --root "$out" --create
"$py" -P eval/prefill_length_report.py "$work" --root "$out"
```

采集结束后恢复实验前的服务配置，核对模型健康和启动参数。不同实机运行的耗时及决策会变化，新生成的摘要只和它自身的原始归档核对。
