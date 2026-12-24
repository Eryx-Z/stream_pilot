# 复核与复跑

[实验计划](plan.md)和[补充长度对照](sizes.md)分别冻结。采集脚本不会启动或切换模型。使用[固定版 AsyncTool 环境](../../docs/asynctool.md)，在仓库根目录执行。

## 只读复核

以下代码不访问模型服务。它会确认两个启动参数记录只差缓存开关，复演模型收到的每个状态和每次模拟工具调用，重算整题成绩，并从原始引擎计数还原实测指标。另核对固定请求次序、输入指纹和用量。首次设置环境时可见上游工具代码的转义警告。

```bash
set -euo pipefail
export PYTHONPATH="$PWD/src:$PWD/packages/benchmarks/src:$PWD/eval" PYTHONHASHSEED=10 PYTHONNOUSERSITE=1
export PYTHON_DOTENV_DISABLED=1 PYTHONDONTWRITEBYTECODE=1
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
at=runs/benchmarks/asynctool/.venv/bin/python
root=reports/append-cache
"$at" -P eval/append_cache_report.py
.venv/bin/python -m pytest -q tests/test_append*.py
```

按[分词复算说明](../kv-cache/README.md#离线复算)准备 `$work` 中的 4 个分词文件和 `deps`，无需模型权重。复核真实请求和固定回放的输入长度。缺失客户端用量的请求也纳入整批核算。合并同一缓存模式下的真实任务和全部回放，若不同会话间出现相同的第一个完整输入块则终止。匹配估算只用已有输入，不含生成延续或淘汰。固定回放的 `checkpoints` 分别核对每个完整块都能恢复的假设和只保留末尾检查点的假设。

```bash
PYTHONPATH="$PYTHONPATH:$work/deps" "$at" -P "$root/prefix.py" "$work" > "$work/append-cache.json"
cmp "$root/prefix.json" "$work/append-cache.json"
```

## 实机采集

使用项目专用的空闲 GB10。参考[原前缀实验](../prefix/README.md)，在回环地址 18086 提供同镜像和配方的服务。保持 Qwen4-35B-A3B、上下文 65,536、物理块 2,176、DFlash 7、并发上限 32。实验前检查两个命令与[关闭](off/engine-args.txt)和[开启](on/engine-args.txt)这两条日志一致。在每种模式下使用独立的冷缓存，运行期间仅允许该实验发请求。保存新目录，避免覆盖原归档。沿用前述环境变量。

```bash
out=$(mktemp -d runs/append-cache.XXXXXXXX)
for mode in off on; do
  "$at" -P eval/append_cache.py --root "$out" "$mode" freeze
  "$at" -P eval/append_sizes.py --root "$out" "$mode" --freeze
done

collect_append_mode() {
  local mode=$1 log=$2
  local dir="$out/$mode"
  grep -m1 'non-default args: ' "$log" | sed 's/^.*non-default args: //' > "$dir/engine-args.txt"
  "$at" -P eval/prefix_probe.py > "$dir/probe.jsonl"
  "$at" -P eval/vllm_sample.py "$out/$mode.jsonl" "$at" -P eval/append_cache.py --root "$out" "$mode" live
  gzip -nc "$out/$mode.jsonl" > "$dir/service.jsonl.gz"
  "$at" -P eval/append_cache.py --root "$out" "$mode" long
  "$at" -P eval/append_sizes.py --root "$out" "$mode"
}
```

服务关闭前缀缓存后执行 `collect_append_mode off "$off_log"`。另启动开启前缀缓存的配置，空闲且就绪后执行 `collect_append_mode on "$on_log"`。两个变量分别指对应启动日志的本地路径。生成结果可能有波动。采集结束恢复服务原配置。

```bash
"$at" -P eval/append_cache_report.py --root "$out" --create
PYTHONPATH="$PYTHONPATH:$work/deps" "$at" -P "$root/prefix.py" "$work" --root "$out" > "$out/prefix.json"
```

## 独立检查 128 token 参数

在同镜像内调用已安装的 vLLM 解析器，无需加载权重。该测试用启动日志的块尺寸和最小管理器对象，略过每层压缩规格。它能够证明这些对象组合会被拒绝。去掉滑窗后的成功仅表示通过本项参数检查。详见[测试程序](check_unit.py)和[原始输出](unit.json)。

```bash
docker exec -i -e CUDA_VISIBLE_DEVICES= -e VLLM_LOGGING_LEVEL=ERROR \
  streampilot-qwen4-dflash python3 - < reports/append-cache/check_unit.py
```
