# 模型接入与本地实测约定

默认使用 `fixture-replay`，不会联网、加载权重或产生 API 费用。模型测试使用回环模拟服务，安装和测试均不要求 GPU。以下命令在仓库根目录执行，使用 Python 3.12 和锁定的依赖。离线安装须先备好对应的依赖缓存。

| `--provider` | 目标 | 计量 |
|---|---|---|
| `fixture-replay` | 固定的公开提案 | 不作模型质量或推理时延证据 |
| `qwen-9b` | `Qwen/Qwen3.5-9B`，端口 18082 | 本机流式，API 费用为零 |
| `qwen-2b` | `Qwen/Qwen3.5-2B`，端口 18083 | 本机流式，API 费用为零 |
| `responses` | `gpt-6.1-terra`，默认禁止付费 | 非流式。首字时刻缺测，保留返回、校验和生效时刻 |

## 本机控制 API

在一个终端启动服务。下面两条命令任选一条。第一条只用第 2 节的固定回放。第二条需要已在回环地址启动的 9B 服务，端口可替换。2B 用 `--provider qwen-2b` 和对应端口。

```bash
uv run --offline --frozen python -m streampilot serve --root runs/api --port 18081
uv run --offline --frozen python -m streampilot serve --root runs/api-9b --port 18081 \
  --provider qwen-9b --base-url http://127.0.0.1:18082/v1 --model-timeout-s 30
```

服务只绑定 `127.0.0.1`。先取得监听端口，再打开运行目录，端口被占用时不会消耗恢复预算。它核对连接对端、Host、端口和浏览器来源，拒绝跨源、Cookie 或授权头，不采信转发头。服务关闭了遥测、访问日志和重定向。控制接口没有账户隔离。仅在可信的本机使用合成文本，运行目录由服务独占，勿映射为静态文件目录。服务不接受付费配置。

另一终端用以下脚本创建运行，等到停止工作后核对下载摘要。固定回放需要第 2 节原文，其他文字会要求澄清。用同一目录重复执行脚本可得到原回执。新任务须更换 `client_event_id`。

```bash
uv run --offline --frozen python - <<'PY'
from hashlib import sha256
from pathlib import Path
from time import sleep
import httpx

with httpx.Client(base_url="http://127.0.0.1:18081", trust_env=False) as client:
    receipt = client.post("/v1/runs", json={
        "client_event_id": "demo-1", "policy": "patch_async",
        "fixture_id": "report-switch-01",
        "goal_text": "整理英伟达最近两个财年的营收、毛利率和出处，另列各公司最新年度营收的算术平均值。",
    }).raise_for_status().json()
    path = "/v1/runs/" + receipt["run_id"]
    print(path, receipt, flush=True)
    while True:
        state = client.get(path).raise_for_status().json()
        if state["status"] not in ("RUNNING", "REPLANNING") or state["freeze_reason"] == "CONTROL_FAILED":
            break
        sleep(0.1)
    print(state)
    if state["head_id"]:
        url = path + "/artifacts/" + state["head_id"]
        manifest = client.get(url).raise_for_status().json()
        mime = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        content = client.get(url, headers={"Accept": mime}).raise_for_status().content
        assert sha256(content).hexdigest() == manifest["sha256"]
        output = Path("runs") / f'{manifest["head_id"]}-report.xlsx'
        if not output.exists():
            output.write_bytes(content)
        print(output, manifest["read_versions"], manifest["provenance"])
PY
```

### 发送控制和恢复连接

用 `POST /v1/runs` 发送上面的四个字段，成功返回 201。策略可选 `patch_async`、`full_async`、`patch_batch`、`full_batch` 或 `filter_only`。将下表的 `path` 替换为脚本打印的运行路径。POST 需要完整的 UTF-8 JSON 对象，最多 64 KiB，不接受重复键和未声明字段。请求体须在 2 秒内发送完毕，不完整请求超时返回 408。Ctrl+C 退出时先清理工作器和数据库连接，HTTP 请求最多等 4 秒。

| 请求 | 用法 |
|---|---|
| `POST path/commands` | 例如 `{"client_event_id":"add","kind":"revise","text":"加上 AMD，要求一样。","observed_seq":1}`。202 只表示已登记，按 `accepted_seq` 查后续事件。 |
| `GET path` | 查看 `seq`、状态、冻结原因、已登记和已生效修订号、当前生效的 `goal`、节点摘要、在途尝试、未决写入、冲突与可见版本。 |
| `GET path/events?after_seq=0` | 返回严格大于游标的有序数组。断线后使用最后处理完的序号。保留事件原时钟和控制受理时间。 |
| `GET path/artifacts/{head_id}` | 返回该运行指定发布版本的摘要、来源和版本清单。用上例的 Accept 取工作簿，两种读取均重验 SHA-256。草稿 ID、路径和其他运行的版本均不可用。 |

每条命令都要有区分大小写的 `client_event_id` 和 `kind`。可附非负整数 `observed_seq`。暂停用 `pause`，接管用 `takeover`，恢复用 `resume`，永久停止用 `stop`。修订用 `revise` 并附 `text`。暂停时的修订只入队。裁决用 `resolve`，附当前冲突的 `conflict_id`、`resource_version` 和从 `choices` 选出的 `decision`，解决后仍要显式恢复。停止后检查 `control.quiesced` 及 `inflight_external`，已发出的请求仍可能完成。

错误返回 `code`、`message`、`retryable`、`run_id` 和 `current_seq`。404 表示资源不可用，422 表示输入错误。409 时先核对命令 ID、运行状态和冲突版本。终态错误的 `new_run` 提供创建入口和旧版本参考，先读旧版本，再用新 ID 和完整目标创建，原运行保持只读。相同 ID 和内容重投始终返回原回执，当前状态另查快照。收到 503 `CONTROL_FAILED` 后保持冻结，须用相同 ID 和原正文重试，或明确停止。

创建遇到 503 `SERVICE_UNAVAILABLE` 时，若已有 `run_id`，表示创建已登记，但运行环境不可用。仍可查事件、快照或停止。已登记的控制命令按原文重投可取回原回执，改用同一 ID 发送其他命令会返回 409。新的非停止命令会返回 503。

首次挂接未完成的运行在重启后继续冻结。修复目录后，用相同模型、来源、预算和首条回放内容重投原创建事件。服务核对登记的配置和已有记录，通过后才启动，计时从首次登记开始。没有返回 ID 时也用原事件重试。

事件中的 `t_accept_upper` 是控制事务提交后立即采集的单调时钟值。服务将其与原事件的 `clock_id` 一起独立保存。若在持久化采样前发生中断，该字段可能缺失，重试不会补算。

服务在启动时恢复未完成运行。暂停和等待任务继续阻塞，终态不自动启动。实际工作结束后释放终态会话的数据库连接，历史事件按需只读查询。保持原目录、模型端点和预算一致。默认每次运行限 180 秒、模型 12 次、工具 40 次，每次推理 30 秒、每次读取 15 秒。对应参数为 `--timeout-s`、`--max-requests`、`--max-tools`、`--model-timeout-s` 和 `--read-timeout-s`。暂停和停机计入总时限。进程内使用单调时钟，重启时按首条受理记录的 UTC 时间折算剩余时间，系统时间早于任一既有事件时按已超时处理。若仍处于暂停状态，恢复后才能观察到超时终态。

运行 `uv run --offline --frozen pytest -q tests/test_api.py` 可在无外网、密钥和 GPU 的环境复验。测试使用真实本机 HTTP 服务和阻塞的回环模型替身。

## 在本机试跑

[scripts/llama-lab.sh](../scripts/llama-lab.sh) 固定了 Linux x86_64、CUDA 12.8 运行包与两份 GGUF 的 HTTPS 下载地址、提交版本、SHA-256 和启动参数。`prepare` 是可选的联网步骤，下载约 7.6 GB，另需解压空间。使用自己的受信任缓存目录，避免共享写入目录。已有缓存直接用 `verify`，首次准备才用 `prepare`。若准备中断，保留原目录并另选空路径。脚本拒绝符号链接、非绝对路径和覆盖已有目录。

```bash
export STREAMPILOT_LAB="$HOME/.cache/streampilot-lab"
# 仅首次准备，目录须尚不存在
scripts/llama-lab.sh prepare
scripts/llama-lab.sh verify
# 在独立终端前台运行，停止时按 Ctrl+C
scripts/llama-lab.sh serve
```

`serve-small` 启动 2B，`serve` 启动 9B。默认均为一槽。脚本会先核对文件，再用隔离的环境启动服务，禁用下载、界面、思考和请求间缓存。首次启动后先用语料之外的虚构请求检查协议。端口无鉴权，只在可信主机使用。

另一终端可以执行以下开发集配对。清单会锁定两臂共用的模型配置，包括提示、模式、序列化方式、采样与预算。两种策略看到同一类公开事实，分别返回变更数组或完整目标。`--cases` 选择诊断子集，去掉该选项才覆盖开发集的 18 个场景。新实验使用新路径。

```bash
uv run --frozen python -m streampilot demo --provider qwen-9b --case report-switch-01.B
uv run --frozen python -m streampilot manifest --split dev --mode end_to_end \
  --policies patch_async full_async --cases report-switch-01.B --seed 20261218 \
  --provider qwen-9b --max-output-tokens 1024 --max-requests 12 --max-tools 40 \
  --timeout-s 180 --model-timeout-s 30 --read-timeout-s 15 --out dev-pair.json
uv run --frozen python -m streampilot evaluate --manifest dev-pair.json \
  --provider qwen-9b --max-output-tokens 1024 --preserve-interrupted --out runs/dev-pair
uv run --frozen python -m streampilot replay --run-dir runs/dev-pair \
  --case report-switch-01.B --policy patch_async --repeat 1
uv run --frozen python -m streampilot report --run-dir runs/dev-pair --out reports/dev-pair
```

`manifest` 不连接模型。`evaluate` 校验清单与全部已有记录后，按清单顺序逐项创建独立规划器。`--preserve-interrupted` 恢复已封存但未完成归档的结果，跳过已启动且未封存的回合，单列中断数，不补分、不替换。未登记启动的槽位可继续执行。日常调试默认仍允许受限重试。Python 接口为 `experiments.evaluate(..., preserve_interrupted=True)`，返回值的 `interrupted` 与 `completed` 分列，`skipped` 只计已封存的跳过项。

`replay` 和 `report` 可在模型服务关闭后运行。重放只使用已经校验的提案或公开的失败记录，复现原有的交付顺序和超时阶段，不再访问端点、读取凭据或写费用账本。重放时间不计入原推理时延。参见[归档约定](./experiments.md)与[报告分母](./reports.md)。

## 在 GB10 上并发试跑

本地 Qwen 可选 `--parallel 1`、`4`、`5`、`6` 或 `8`。服务、清单和执行须使用同一槽数。默认仍用单槽，批容量为 512 和 256。固定回放和 Responses 只接受单工作器。Python 用 `p = local_provider(parallel=6)` 创建提供器，传入 `manifest.build(profile=p.profile, ...)` 和 `await experiments.evaluate(root, m, provider=p, ...)`。并发数只从已校验的登记配置读取。

Linux ARM64 直接使用已核验的本机静态构建。脚本不安装软件，在 ARM64 上禁用 `prepare`。先把文末列出的服务器和选定模型放到受信任的缓存目录。9B 需要 `runtime/llama/llama-server` 和 `models/Qwen3.5-9B-Q4_K_M.gguf`。启动时脚本核验两者的 SHA-256。单独执行 `verify` 还要求存在 2B 权重。下面的服务只监听 `127.0.0.1:18082`。

```bash
export STREAMPILOT_LAB="$HOME/.cache/streampilot-lab"
mkdir -p "$STREAMPILOT_LAB"/{tmp,cache/{home,CUDA,huggingface}}
scripts/llama-lab.sh serve --parallel 6
```

在另一终端冻结并执行 36 个开发回合。若改用诊断端口，两个命令都必须加相同的 `--base-url`，结果只用于诊断。

```bash
uv run --frozen python -m streampilot manifest --split dev --mode end_to_end \
  --policies patch_async full_async --seed 20261218 --provider qwen-9b \
  --parallel 6 --out dev-6.json
uv run --frozen python -m streampilot evaluate --manifest dev-6.json \
  --provider qwen-9b --parallel 6 --preserve-interrupted --out runs/dev-6
```

- 服务器启动参数包含 `--parallel 6 --ctx-size 49152 --cont-batching --batch-size 1024 --ubatch-size 512 --threads 6`。每槽上下文为 8192，总上下文等于槽数乘 8192。仅加载一份模型，不启用推测解码、思考和请求间缓存。单次请求仍用 `financial-report-v2`、严格 JSON 模式、温度 0、种子 20261218，默认输出上限 1024。
- `execution.workers` 与 `profile.declared_lab.slots` 相同。调度版本 `fifo-refill-v1` 按既定配对顺序取下一项，某槽封存完成就补位，无需等待其他槽。进度按清单顺序显示，实际开始、完成及重叠情况以原记录为准。每个会话独立使用规划器、运行目录、数据库、工具、预算和时限。排队等待空槽不消耗任务时限。并发时先核验全部旧记录，在启动待测会话前制备同状态配对的中立前缀，各臂独立重建。
- 清单和回放不探测服务器。采集前后要独立核实设备、构建、权重、启动参数、槽数和可用 KV 容量，确保每槽实际有 8192 个上下文位置。报告时延只代表所登记的并发负载，启动、收尾或中断后实际在途数可能低于上限。同一清单内禁止换档。

## 提案边界和回执

- `local_provider(small=False)` 和 `responses_provider()` 位于 `streampilot.providers.live`。它们返回公开配置与惰性工厂。每个运行通过 `factory()` 新建规划器。只有 `propose` 或 `propose_with_telemetry` 会尝试联网。自定义 `--base-url` 只接受字面地址 `http://127.0.0.1:端口/v1` 或 `http://[::1]:端口/v1`。不跟随重定向、不使用代理、不向回环目标发凭据。显式给出地址时只做诊断，即使填写默认端口也不声明特定硬件。仍保留预期模型和权重摘要，实际服务装载的权重须另行核实。
- 模型输入包含当前目标、已受理且未应用的逐条修订、可访问目录与版本、别名、日期、单位、校验错误和请求预算。无财报数值、用户备注、控制 ID、未来指令、调度和判题材料。当前模型只处理公开合成文本。不要把敏感内容写入指令。
- `schema_version` 固定为 1。每条待处理修订对应一项，整批通过才可安装。两种策略使用同一业务规则和校验器。只为当前策略提供相应的提案模式，并保留单项澄清分支。结构合法的完整目标仍可能误解指令。确定性编译器校验范围、成员、来源、权限和依赖，独立验收器另查实际语义与工作簿。不得把私有真值传给模型修正答案。
- 本地向 `/v1/chat/completions` 发送严格 JSON 模式。只认同一模型、同一流和一个选项中的生成正文。角色、空片段、心跳、推理均不算首字。完整输出、`stop`、用量和 `[DONE]` 必须齐全。损坏的流、拒答和未知用量不产生执行许可。服务已完整返回但提案格式或约束失败时，允许一次修复。局部策略仍失败最多再试一次完整目标。超时、拒绝和额度不足不会引起隐式 HTTP 重试。澄清进 `WAITING_USER`，先检验原问题，再以修订号和固定业务字段提问，原文不可恢复。
- `model.started` 是一次逻辑登记。`invoked_ns` 表示进入提供器，`wire_sends` 表示向 HTTP 客户端交付了几次请求正文，不证明对端已接收。`queue_ms` 从提供器进入算到客户端发送正文，包含准备、额度等待和连接开销。服务端排队时间未知。未发送的尝试费用和用量均为零。发送后若服务未报告令牌量，保留缺测。本地无论是否拿到用量，API 费用均为零。
- `prompt_hash` 在清单中标识提示版本，在请求和事件中核对 `snapshot/revisions/budget`。另有 `wire_hash` 核对规范化的 HTTP JSON，`wire_body_sha256` 核对实际 UTF-8 字节。保持 JSON 模式声明顺序，让 `strategy`、`op` 先于对应的业务字段。原始推理、响应元数据、异常正文、请求头和非法提案不写档。首字、提供器返回、完整对象、校验成功、计划安装、有效动作与首次发布分别记录。

## Responses 预算

仅发送合成文本，无工具、会话续接和后台任务。使用 [Responses API](https://developers.openai.com/api/docs/guides/migrate-to-responses) 的 `POST /v1/responses`，`store=false`、`stream=false`、`service_tier=default`、`reasoning.effort=low`。按[结构化输出规则](https://developers.openai.com/api/docs/guides/structured-outputs)在 `text.format` 内提供严格对象模式。不发送温度或种子。只接收一个已完成助手消息中的单个 `output_text`。拒答、未完成、多重输出、工具调用和模型切换均不执行。非流式首字时刻为 N/A。

[默认配置](../configs/responses.disabled.toml)的两级上限均为零。以下命令只冻结配置，禁止实际付费。

```bash
uv run --frozen python -m streampilot manifest --provider responses \
  --responses-config configs/responses.disabled.toml --ledger runs/disabled.sqlite3 \
  --cases report-switch-01.B --out disabled.json
```

真实目的地只允许 `https://api.openai.com/v1/responses`。只有显式传 `--allow-paid`、给出正的任务和套件额度、已核对的完整单价、共享账本，以及进程专用环境变量 `STREAMPILOT_OPENAI_API_KEY` 才能发送。Python 接口用显式 `key_loader`。密钥不得放入配置、清单或命令行。提供 `--base-url` 时一律只做无凭据的本机协议模拟，禁止 `--allow-paid`。模拟费用只检验预算逻辑，不计为实际支出。此版本只在本机模拟环境验证了 Responses。

- 仅支持非区域加价、标准服务的文本费率。执行前按当日[模型计费说明](https://developers.openai.com/api/docs/models/gpt-6.1-terra)和账户实际条款核对单价。`rates.version` 填 UTC 核对日期。真实发送当日须匹配该日期，离线复评和回环模拟沿用原声明。`input_usd`、`cached_usd`、`output_usd` 为每百万令牌的美元单价，最多 8 位小数。`max_paid_usd` 与 `suite_max_paid_usd` 是任务额和套件总额，最多 15 位小数。金额用十进制字符串。单价未知、配置不匹配或服务有其他附加收费时不要启用。
- [显式缓存模式](https://developers.openai.com/api/docs/guides/prompt-caching)不设断点，避免缓存写入。每次发送前以整个 1,050,000 上下文窗口、长上下文费率和最大输出保守预留。单次上限为 `(2 × 1,050,000 × max(输入价, 缓存读价) + 1.5 × 输出上限 × 输出价) ÷ 1,000,000`。实际按普通输入、缓存输入与输出分别结算，输入超过 272,000 时整次输入及缓存乘 2，输出乘 1.5。推理计入输出，不重复收费。费用是冻结费率与服务用量计算值，最终以供应商账单为准。
- 一个套件的所有工作器须使用同一台机器、同一份不可替换的专用本地 SQLite 账本。只初始化空库。混入其他表、版本不符或记录状态冲突会阻断发送。父目录须已存在且可写。账本路径摘要计入清单。旧版缺少一次性许可字段的账本拒绝写入，切勿用新账本继续同一套件。
- `BEGIN IMMEDIATE` 先检查两级额度和速率，为同一任务、配置、规范请求及其 UTF-8 字节预留一次性许可。账本只存许可凭据的摘要。传输层使用独立配置副本，在连接前原子认领并更换凭据。申请人只能收回无人认领的许可，认领后只由该次传输结算。公开回执和已使用的许可都不能触发第二次发送或改写费用。
- 正文交付前再次检查控制权限、UTC 价格日、过去 60 秒发送次数和所有待发预留。默认每分钟最多 60 次。网络操作均在事务外。待发记录持续占位，直到 HTTP 客户端发送完正文，才以随后采样的 `sent_ns` 计算窗口。交付开始后如连接中断且缺少完成时刻，以更晚的结算时刻保守计入。
- 确认未发则按零结算并释放占位。若超时或取消发生在正文交付后，保留预留并在进程内结算。遇锁争用时，撤回或取消后的结算最多尝试三次，后两次分别退避 50 和 200 毫秒，每次 SQLite 锁等待上限为 5 秒。每次发起清理最多等 25 毫秒。规划器时限已到时跳过这段等待，剩余清理由本进程的执行器完成。进程死亡或持续故障时仍可能占用额度与速率名额，须先对账。
- 已发后用量缺失、非空输入、生成正文或推理内容与零令牌计量冲突、出现未知缓存写入或进程中断时，保留上限，未确认金额为未知。没有生成正文的明确拒答仍可能产生输入费。不要删除、重置或跨机复制正在使用的账本以重试。重放和离线复评不依赖这份账本。

## 本地实测安排

### 正式采集前选定的 GB10 六槽方案

用户在正式采集前指定 GB10 并发。2026-12-18 05:25 UTC 选定以下安排，替代[预登记设计](./local-design.md)和下方原案中的单工作器及设备分配。配对、干预、样本和分析门槛不变。

1. 先核验 750 个离线对照。H1 和 H2 分时独占同一台 NVIDIA GB10，使用同一个 Qwen3.5-9B Q4_K_M、CUDA 13.0、llama.cpp b13432 静态构建和上面的六槽配置。ARM64 保持默认 CPU 亲和性，每 30 秒采样主机和 GPU。每次推理限 30 秒，单任务限 180 秒。零 API 账单不代表零设备成本。
2. H1 先跑 36 个端到端开发回合。留出集分别做端到端、同状态各 144 回合。H2 四策略另立两份清单。按下方原案第 2 项的开发墙钟估算与截止时间，两模式统一取一轮或三轮。第一条留出运行前冻结 H1、H2 全部四份清单。中断保留，不按结果补样。H3 的 2B、9B 和路由另行登记，同机分时采集，单独报告。
3. 选型使用固定顺序的 40 次非语料 HTTP 请求。六槽两轮用时 56.181 和 55.769 秒，合计输出速率分别为 136.20 和 137.21 token/s。两轮原始输出均逐字匹配单槽，最长单次 18.93 秒。八槽两轮用时 50.067 和 49.465 秒，首轮有 3 条原文改变，解析后 40 条一致，最长单次 19.22 秒。八槽可获得更高吞吐，单次延迟也可能增加。综合原文一致性、超时余量和批量耗时选六槽。短提示在诊断中出现退步，未采用。这些请求不计入正式样本，也不代表完整任务的速度或质量。

### 已替代的单槽原案

以下保留最初的分组和决策记录。实际采集使用上方六槽方案。

以下为采集前的分组和决策规则。统计口径见[预登记设计](./local-design.md)。只研究固定设备和合成数据上的表现，不推算其他设备的功耗、电价或通用收益。

1. RTX 4060 Laptop 先做 750 个离线机制回合。独占单进程 Qwen3.5-9B Q4_K_M 后，用同样的 18 个开发场景分别执行 `patch_async` 与 `full_async`，共 36 个端到端回合。如在开发阶段修复，保留原试验，锁定版本后完整重做 36 个回合。H1 预先指定这两组的比较。留出按端到端、同状态分别进行一轮配对，每种模式 144 次，分开报告。
2. 同一 RTX、主模型和预算另立探索性四策略清单。H2 在同一清单比较 `patch_async` 与 `patch_batch`，并检查 `full_async` 对 `full_batch` 是否同向。优先在两种模式各做三轮，每种模式 864 回合。采集留出前，取最终验收通过的 36 次开发试跑的采集子进程实际墙钟耗时，乘 `2016 / 36` 再乘 `1.3`。若超过到 2026-12-19 00:59:54 UTC 的剩余采集时间，则两个模式都改为一轮，每种模式 288 回合。否则都选三轮。截止时间已为核验与交付保留至少 100 分钟。决策只用开发运行数与耗时。两份清单不拼接为额外主试验重复，重复只估计波动，不扩充独立任务数。
3. ARM64 NVIDIA GB10 同时加载 Qwen3.5-2B 和 9B Q4_K_M，各一进程一槽，统一串行调度。先对相同输入快照分别调用两个模型，再做 `patch_async` 的小模型、主模型、保守升级三臂 H3。优先全量同状态留出，尽可能同时完成端到端。与 RTX 的 H1、H2 分报。若 GB10 因占用、驱动或网络无法运行，则整套 H3 转到同一 RTX 串行执行，另记设备变动。同一配对清单只用一台设备，不以跨设备时差说明策略节省，不替换已启动的回合。
4. 两台设备统一使用 llama.cpp b13432、上下文 8192、温度 0、种子 20261218、最大输出 1024。禁用思考、跨请求缓存和 API 计费。保持每项配对的模型配置与提示摘要一致，同一时刻只发一个请求。测量用 x86 Linux 主机的六个性能核及其 SMT 线程为 CPU 0–11，服务和采集批次均用 `taskset -c 0-11` 启动。其他主机不沿用该编号，ARM64 用默认亲和性。每 30 秒采集机器负载与 GPU 状态。
5. 先在各设备用独立的非语料字符串检查服务和协议，核对程序与权重 SHA-256。清单中的 `declared_lab` 仅表明目标硬件和构建声明。调用方还须独立记录设备、实物哈希和启动参数。离线复评沿用原始声明。保留实际输入、公开输出、上限、挂起、超时、重试、修复、回退、升级与用量未知记录。散热或外部干扰不构成按结果选样的理由。非语料诊断和开发样本不得并入留出，任何留出结果均不得用于改提示、参数、路由、判分、任务或阈值。若基础设施问题改变观测意义，保留原始失败并另行编号说明。清单和证据用 SHA-256 保全，另做异机离线复验。

两个程序使用 [llama.cpp b13432](https://github.com/ggml-org/llama.cpp/releases/tag/b13432)，提交 `34100709e7d87e4131c0ba1a641a486540993a85`，源码树 `9a4580364cf1a8ba36bd72391345520204dddef2`。x86 使用脚本中的官方 CUDA 12.8 包。ARM64 使用同一源码和权重，在 GB10 上以 CUDA 13.0 本机构建。CMake 要求 `121-real`，实际为 121a。程序哈希是测量机声明，其他编译环境的二进制不保证相同。

```bash
cmake -S src -B build -DCMAKE_BUILD_TYPE=Release -DCMAKE_CUDA_ARCHITECTURES=121-real \
  -DCUDAToolkit_ROOT=/usr/local/cuda -DGGML_CUDA=ON -DGGML_NATIVE=ON -DGGML_CCACHE=OFF \
  -DLLAMA_BUILD_SERVER=ON -DLLAMA_BUILD_TOOLS=ON -DLLAMA_BUILD_APP=OFF -DLLAMA_BUILD_UI=OFF \
  -DLLAMA_USE_PREBUILT_UI=OFF -DLLAMA_CONNECT=OFF -DLLAMA_OPENSSL=OFF -DLLAMA_SUBPROCESS=OFF \
  -DLLAMA_BUILD_TESTS=OFF -DLLAMA_BUILD_EXAMPLES=OFF -DLLAMA_BUILD_NUMBER=13432 \
  -DLLAMA_BUILD_COMMIT=34100709e -DBUILD_SHARED_LIBS=OFF
cmake --build build --config Release --parallel 10 --target llama-server
sha256sum build/bin/llama-server
```

GB10 的服务器 SHA-256 为 `bd122b7c9983b1cdc1f12d44b8dfe20778ba3a7f78b4410ecb1ef62657ef6e99`。x86_64 的服务器 SHA-256 为 `ac14777ad9b2a6c0ce716f14866042e13c4bc3b3f5b188df2f09057c150274ff`。
