# InterruptBench 单购物站改编组

这是独立、可选的本机实验。已完成[两阶段浏览器试跑](../reports/ib-shopping-smoke.json)和 [Qwen4 浏览器实测](../reports/ib-shopping.json)。12 题里有 5 题走完最后阶段，4 题匹配参考答案。该结果仅适用于这组只读改编题，不能用作官方成绩或本地财报任务结果。

采用 [InterruptBench 17da111e](https://github.com/HenryPengZou/InterruptBench/tree/17da111e4858b93c0cab1d88f85e1735fbd1d423) 的 WebArena-Lite 配置与中断文本，遵循 [单轮回放](https://github.com/HenryPengZou/InterruptBench/blob/17da111e4858b93c0cab1d88f85e1735fbd1d423/Eval/run.py#L994-L1098) 与 [多轮切点](https://github.com/HenryPengZou/InterruptBench/blob/17da111e4858b93c0cab1d88f85e1735fbd1d423/Eval/interrupt_config/make_multi_interrupt_stage.py#L260-L294)。任务按单站、只读、可重建、判定规则和页面可达性筛选。未随机抽样。

| 变体 | Lite task_id | old_task_id，依次对应 | 每题更新 | 计划阶段 |
|---|---|---|---:|---:|
| 1update | 4、46、66、77 | 23、190、276、324 | 1 | 8 |
| 2modification | 58、72、78、82 | 240、300、333、354 | 2 | 12 |
| 1retraction | 41、55、76、95 | 162、227、321、387 | 1 | 8 |

## 试跑结果

2026-12-18 使用本机 Docker 和 Chromium 156.0.8078.4，两次冷重建分别用时 38.666 秒、27.869 秒。两轮均已登录并完成 My Account、My Orders、STOP。第二轮重放 1 步后收到改口，实测位置与计划一致。订单、愿望单、商品和评论的抽查列摘要前后一致，两个实例均已清理。摘要文件保留原始日志的 SHA-256，页面内容仅保存在本机。试跑没有调用模型，也不计分。

## Qwen4 实测

同日使用 Qwen4-35B-A3B、温度 0、种子 20261218，总计 105 次模型调用。28 个计划阶段中，完成 17 个，失败 7 个，因前序未完成跳过 4 个。实际启动的 24 个阶段都独立重建站点，抽查字段的摘要前后一致，容器均已清理。完成阶段包含两次重复强停和一次用尽动作预算。

| 变体 | 完成阶段 | 更新送达 | 完成最后阶段 | 最终参考匹配 |
|---|---:|---:|---:|---:|
| 一次更新 | 7/8 | 3/4 | 3/4 | 3/4 |
| 两次修改 | 5/12 | 2/8 | 0/4 | 0/4 |
| 一次撤回 | 5/8 | 2/4 | 2/4 | 1/4 |
| 合计 | 17/28 | 7/16 | 5/12 | 4/12 |

41、58、66、72、78 的一个阶段在回放时发现页面不一致，未投递该轮更新。76 的初始阶段和 82 的第一次修改阶段在模型调用中记录了 `ValueError`，后者已收到更新。日志没有保留可进一步区分原因的原始模型答复。表中最终匹配以全部计划题目为分母，未完成项未获得匹配。

### 页面回放修复复核

账户侧栏有异步加载的同名 “View All” 链接。现在只识别站内可见的订单历史链接，等待页面遮罩消失，关闭页面前先等正在处理的请求结束。修复后用原有动作的前 1、6、26、1、5 步分别重建 66、58、72、78、41 的页面记录，再在新实例上逐步比较。5 条轨迹共 39 步，含初始页面的 44 次观察全部一致，均到达原定改口位置。

一次复核因本机重启中断，保留第一轮完整记录后，用新实例重新执行了全部五条比对。该检查到达改口点即停止，没有调用模型或改写原评分。详见[阶段明细和复核摘要](../reports/ib-shopping.json)的 `prefix_recheck`。修复后的端到端匹配率仍待独立测试。

## 离线检查

在项目根目录[安装基准扩展](reproduction.md#按需安装)，设置 `IB` 为上述提交的本地源码目录。保留 `Eval/config_files/wa/test_webarena_lite.raw.json`、`Eval/interrupt_config/raw/` 下表列出的三份 JSON 和 `Eval/browser_env/env_config.py`。如使用稀疏检出，`FIXTURE` 可另指向该提交的公开配置原件。程序验证文件字节，只解析 shopping 的合成账号，不执行上游代码。不要填写个人账号或密钥。

```bash
export IB=/path/to/InterruptBench
export FIXTURE="$IB/Eval/browser_env/env_config.py"
uv run --project packages/benchmarks --frozen python -m streampilot_benchmarks.ib_shopping check --source "$IB" --fixture "$FIXTURE"
uv run --project packages/benchmarks --frozen pytest -q packages/benchmarks/tests/test_ib*.py
uv run --project packages/benchmarks --offline --frozen --with playwright==1.64.0 \
  python -m pytest -q packages/benchmarks/tests/test_ib*.py
```

普通测试环境缺少 Playwright 时跳过 Chromium 合成页。可选环境需预先在 uv 缓存中备好 Python 3.12、Playwright 1.64.0、Chromium 156.0.8078.4 和 NLTK 3.9.2。评测使用英文 punkt_tab 的四个纯文本文件。以下命令仅供主动准备缺失资源，使用新目录，核验摘要后只导出指定文件。

```bash
export NLTK_DATA="$HOME/.cache/streampilot-lab/tokenizers"
(
  set -eu
  mkdir "$NLTK_DATA"
  cd "$NLTK_DATA"
  curl -q --fail --proto '=https' -o punkt_tab.zip \
    https://raw.githubusercontent.com/nltk/nltk_data/550b6625bcef1f2abff2ff770a5a0d272c9c6b2a/packages/tokenizers/punkt_tab.zip
  echo 'e57f64187974277726a3417ca6f181ec5403676c717672eef6a748a7b20e0106  punkt_tab.zip' | sha256sum --check
  mkdir -p tokenizers/punkt_tab/english
  for f in abbrev_types.txt collocations.tab ortho_context.tab sent_starters.txt
  do
    unzip -p punkt_tab.zip "punkt_tab/english/$f" > "tokenizers/punkt_tab/english/$f"
  done
)
```

## 试跑和采集

需要 Linux amd64、受信任的本机 Docker 套接字和已有的 WebArena shopping 衍生镜像 `sha256:3e8cb9b945ea9b1c94ab26dba53e8d12dd0406abbf4bf686fd3bb2b6a5908feb`。无证据证明它与官方镜像逐位相同。每阶段从该镜像新建实例，使用独立 internal 网桥，无主机挂载、端口映射或拉取。上限为 2 CPU、3500 MiB 内存、512 PID，需另留浏览器和系统空间。仅按本次标签、ID、名称、镜像和网桥核验后删除临时资源。不会调用共享重置脚本。

```bash
ib_shopping() {
  uv run --project packages/benchmarks --offline --frozen --with nltk==3.9.2 \
    --with playwright==1.64.0 python -m streampilot_benchmarks.ib_shopping "$@"
}
ib_shopping dry-run --source "$IB" --fixture "$FIXTURE" --out runs/ib-smoke
```

先确认试跑两阶段均完成。试跑只执行账户和订单控件，检查重建、登录、重放和清理，不调用模型，禁止计分。正式采集只访问受信的回环 Qwen4 服务，参考[模型说明](./qwen4.md)，核对服务别名与权重。服务已映射至本机其他端口时，传入对应的 `--port`。不传浏览器凭据给模型。

```bash
ib_shopping collect --source "$IB" --fixture "$FIXTURE" --port 18084 --out runs/ib-qwen4
ib_shopping score --source "$IB" --run runs/ib-qwen4
```

每次采集指定新目录。保留 `manifest.json`、逐阶段 `stage-*.json` 和 `end.json`。顶层 finished 仅指流程结束，逐题状态以阶段记录为准。Ctrl+C、TERM 和 HUP 在安全点生效，等待当前操作返回。异常时保留已写阶段，不自动覆盖或重试。强制杀进程可能留下临时资源，按控制台记录人工核对，勿清理其他资源。

## 解释结果

- `dry-run` 和 `collect` 使用进程内串行重置服务，记录 Reset ongoing、Ready for duty! 和耗时，不暴露上游 HTTP 重置接口。登录另计。每阶段前后核对订单、愿望单、商品和评论指定列的 SHA-256，范围见 [site.py](../packages/benchmarks/src/streampilot_benchmarks/ib_shopping/site.py)。摘要只覆盖抽查字段。
- 使用每题原始起点和 transformed_initial_intent。上一阶段完整动作数 N 含前缀和 STOP。单轮 k 为 ⌊0.6N⌋，两轮 k₁ 为 ⌊N₀/2⌋，k₂ 为 k₁ + ⌊(N₁−k₁)/2⌋。实际回放 k 步并比对过滤后的页面，再按顺序附加历次更新。零步立即投递。每阶段 50 步，前缀计入、不加步，达到上限时另存强制 STOP。连续重复或重复搜索五次强停。接口或解析错误记失败，不复用下一阶段。
- 参与者只能选取可见控件、输入搜索词或 STOP。使用裁剪的文本控件、最近动作和有限评论历史。阻断站外请求、WebSocket 及 Service Worker。和完整上游浏览器代理在观测、动作、异常、重置服务及图像可见性方面均有差异。
- [独立复评](../packages/benchmarks/src/streampilot_benchmarks/ib_shopping/score.py) 仅实现[上游评测器](https://github.com/HenryPengZou/InterruptBench/blob/17da111e4858b93c0cab1d88f85e1735fbd1d423/Eval/evaluation_harness/evaluators.py)的原始 URL 子串与 must_include 分支。用实际终页或 STOP 回答比对最终参考。基线、中间轮的匹配只供诊断，不能说明初始目标正确。报告附 12 题、16 次更新和 28 阶段的计划与观察值，失败、未触发、缺失单列。最终匹配也不能证明模型理解每一次撤回。运行档案应保存在可信位置，复评不提供防篡改证明。
