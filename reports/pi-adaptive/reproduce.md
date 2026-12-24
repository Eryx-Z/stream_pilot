# 复核与复跑

本实验使用仓库 `3de97f9` 中的测试和实现文件。离线复核需要 Python 3.12 以上版本，从仓库根目录运行。使用原版测试文件才能核对 AST 定义行。完整三元组、相同正式请求、撤销、服务请求数、输入量与命中数都经过校验。

```bash
(
  work=$(mktemp -d)
  trap 'rm -rf -- "$work"' EXIT
  PYTHONPATH=eval python3 -c 'from pathlib import Path; from archived_sdk import restore; import sys; restore(Path(sys.argv[1]))' "$work"
  ln -s "$PWD"/{eval,integrations} "$work/"
  mkdir -p "$work/reports"
  cp -R reports/pi-adaptive "$work/reports/"
  cd "$work" || exit 1
  sha256sum -c reports/pi-adaptive/checksums.sha256 && python3 eval/pi_adaptive_report.py
)
uv run --offline --frozen python -m pytest -q tests/test_pi_adaptive.py
npm --prefix integrations/pi run check
npm --prefix integrations/pi test
```

在线采集需要本机独占的 vLLM 服务，地址为 `127.0.0.1:18086`，使用[本次配置](server.json)，开启 APC，缓存块和命中对齐为 2,176。Pi 1.10.0，Node 22.23.3，Python 3.12.3，pytest 9.2.0，pytest-asyncio 1.5.0。下列命令使用本地虚拟环境。若环境缺少依赖，先用包管理器安装。远端是独立临时环境，未安装浏览器等额外工具。

```bash
uv sync --locked
npm --prefix integrations/pi ci --ignore-scripts
export PATH="$PWD/.venv/bin:$PATH" PYTHONPATH="$PWD/src:$PWD/eval" PYTHONHASHSEED=10
export PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1
python -P eval/pi_adaptive.py --live --smoke --out runs/pi-adaptive-smoke
python -P eval/pi_adaptive.py --live --out runs/pi-adaptive-new
python -P eval/pi_adaptive_report.py --out runs/pi-adaptive-new
```

每次采集必须使用新输出目录。仓库测试和模型校验不接受外部工具名称或自由命令。Python 固定任务清单，Node 运行 Pi、选择预热策略并启动测试和搜索。模型只负责生成最终短答，正式请求最多 24 个输出 token，预热最多 1 个，无重试。计时从单题开始至所有回合返回，包含 Pi 子进程启动、工具执行、取消、分词和请求处理。预热清理也在计时内。不同试次间串行运行，每次采集前后检查服务空闲。

初次冒烟暴露了空系统消息携带工具定义的问题。工具定义读取已修正，第二轮冒烟验证了改口、长回执预热和短搜索。两轮各三次，分别消耗 5 和 6 个推理请求，均未计分。正式数据从第 12 个请求开始。分词器接口的查询不计作推理请求，相关耗时在计时内。计算量取自 vLLM 的 `request_prefill_kv_computed_tokens_sum`，不等同于 GPU 时间或总服务开销。

额外报告的 95% 区间按六个目标模块配对重采样，每次保留该目标的五种场景，穷举全部 46,656 种有放回抽样。模块数少，而且各次共享同一服务与自适应耗时历史，区间仅描述这批任务的变动范围。
