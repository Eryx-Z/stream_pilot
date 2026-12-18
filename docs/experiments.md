# 本地实验命令与归档

在安装了 StreamPilot 的 Python 3.12 环境运行。源码目录也可以把 `python` 换成
`uv run --frozen python`。使用支持文件锁、硬链接和同盘目录重命名的本地文件系统。
下列实验使用合成数据和固定响应，不访问模型服务，不产生推理费用。
[实验设计](./local-design.md)列出触发边界、配对方法和判断标准。

## 演示与复验

```bash
python -m streampilot demo --case report-switch-01.B --provider fixture-replay
python -m streampilot demo --reverse
python -m streampilot demo --clarify
```

前两个演示用相反次序交付 NVDA-25 与 AMD-25。可在输出中核对改口、计划版本、
采用或隔离原因和已发布工作簿。第三个演示让规划器请求澄清，控制器暂停等待用户。
每次演示都保留完整证据，可用 `--out` 指定新目录。终端显示的工作簿来自实际发布版本。

```bash
python -m streampilot manifest --suite local --split dev \
  --policies full_async patch_async --seed 20261218 --out dev.json
python -m streampilot evaluate --manifest dev.json \
  --provider fixture-replay --out runs/dev
python -m streampilot replay --run-dir runs/dev --case report-switch-01.B \
  --policy patch_async --repeat 1
```

开发集有 18 个场景，这份清单共 36 次运行。默认从头执行，每个场景重复一次。
`--mode same_state` 单独冻结同状态比较。`--repeats` 改变重复数。
按种子打乱场景与重复编号组成的配对，再打乱每对内的合格策略，逐项串行执行。
可用 `--split holdout` 选择留出集。`--cases` 选择的子集标记为诊断实验。

以下诊断只允许一次规划。预期任务失败，仍可对其离线重放。

```bash
python -m streampilot manifest --cases report-switch-01.B --policies patch_async \
  --max-requests 1 --out limited.json
python -m streampilot evaluate --manifest limited.json --out runs/limited
python -m streampilot replay --run-dir runs/limited --case report-switch-01.B \
  --policy patch_async --repeat 1
```

演示和清单都可设 `--timeout-s`、`--model-timeout-s`、`--read-timeout-s`、
`--max-requests` 和 `--max-tools`。批量运行以清单为准。退出码 0 表示命令执行完成。
是否真正受理目标改口看 `triggered`，最终工作簿正确看 `final_success`，
过程与终态均通过看 `strict_success`。重放一致也可能复现失败。

## 续跑与迁移

重复执行同一条 `evaluate` 即可续跑。程序先检查整个清单和所有已有完成项。
已完成项包括任务失败，直接复评并跳过。中断项保留各次开始记录与暂存证据，
每项最多启动三次。封存后、目录移动前的中断可直接恢复，无需再发请求。
正式启动前发生中断时，只有空目录或身份与内容摘要均匹配的专用临时文件可沿用该编号。
所有启动记录的摘要都进入最终封存。封存前回读落盘数据，核对运行状态、控制回执、
独立服务、阶段时刻和评分。发现损坏时保留暂存目录并停止后续派发。
已有归档缺失或改动时停止。变更策略、模式、预算、模型配置、软件或环境须新建实验。

自定义提供器的公开配置只写 `provider`、`model`、`revision` 和 `prompt_hash`。
前三项均为最长 160 字符的公开标识。标识以 ASCII 字母或数字开头，后续还可含
`.`、`_`、`+`、`-`。仅 `model` 可用 `/` 分隔多个这样的标识，如 `org/model-3.5`。
`prompt_hash` 为 64 位小写十六进制 SHA-256 摘要。请勿把凭据、地址或请求头填入这些字段。
固定响应提供器使用单独校验的预设配置。

请保留整个运行根目录，包括隐藏目录。可将整个目录移到另一台机器，进入根目录，
在匹配的安装环境执行 `scores.json` 中的 `replay_command`。命令使用 `--run-dir .`。
复验验证程序包字节摘要、软件版本、数据与评分器，另行提示硬件或安装来源差异。
SHA-256 可检测文件变化。封存记录由运行者保管，无第三方签名。

| 根目录中的位置 | 用途 |
|---|---|
| `manifest.json` | 任务分配、顺序、预算、运行环境、数据、代码、评分器和提供器版本 |
| `.attempts/<场景>/<策略>/<重复>/<启动编号>/` | `start.json`、中断时的 `stage/`、完成时的 `seal.json` |
| `prefixes/<场景>/<重复>.json` | 同状态组共用的中立前缀、摘要、制备耗时和失败信息 |
| `runs/<场景>/<策略>/<重复>/` | 本次运行的完整结果 |

每个结果目录包含下列材料。

- `manifest.json` 保留本项配置和根清单摘要。`run.json` 保留运行状态、预算、公开输入、
  干预顺序、屏障与未到达原因。超时发生在全部干预后时，超时终态本身就是证据。
- `events.jsonl`、`observations.jsonl`、`service.jsonl` 和 `requests.jsonl`
  分别记录原始事件、独立观察、读取回执和模型调用。`state.sqlite3` 和 `services/`
  保留原始业务存储。模型记录保留公开提案、错误、用量和真实阶段时刻。
  无法解析的答复只保存可复现的校验错误。取消交付的答复没有可执行载荷。
- `artifacts/inputs.json` 保留合成输入与日程。`artifacts/normalized.json` 保存复验摘要。
  `artifacts/<run_id>/objects/<摘要>/report.xlsx` 包括必须保留的私有草稿。
  可见版本须有 `publication` 记录。文件存在本身不能证明已发布。
- `scores.json` 包含断言结果、最早失败断言 `first_failure` 和可定位的首个问题
  `first_issue`。例如模型请求先超时，随后才发现缺少发布。两者的证据位置分别保留。

同状态实验把前 `prefix_requests` 次尝试计入逻辑预算，待测模型用量只看余下尝试。
`requests.jsonl` 与 `model.started` 逐条对应。`invoked_ns` 为空表示这次登记后未进入提供器，
不计入物理发送或计费次数。已进入但 `returned_ns` 为空表示未观察到返回。单次实际费用
依据提供器回执，已进入却无费用证据时不得填零。各时刻含义见[规划器和预算](./async-runtime.md#规划器和预算)。
`preparation_ns` 对同一配对只计一次。制备失败时，各项均记为 `NOT_STARTED`，
保留在分母内，无运行时数据库。若制备成功但重建中断，保留已有中立请求与终态。
若规划服务启动时不可用，该项记为 `NOT_STARTED` 和 `startup_error`，归因于基础设施，
模型调用数为零。其他项继续运行。离线重放会重建这条启动失败记录，不重新连接服务。
若模型身份与清单冲突，整批停止。

## 离线复评与重放

```python
from pathlib import Path
from streampilot.evaluation import archive, manifest

root = Path("runs/dev")
m = manifest.load(root / "manifest.json", analysis=True)
for entry in m["runs"]:
    r = archive.read_run(root, m, entry)
    print(entry, r["score"]["strict_success"], r["score"]["first_issue"])
```

`analysis=True` 允许后续程序在数据与评分器完全一致时复评早期归档。分析应展示
`m["code"]` 和 `m["environment"]` 的原值。`read_run` 校验文件清单，
从数据库核对事件、控制提交上界和服务回执，回读工作簿并复算评分和重放命令。

`replay` 在临时目录从新状态执行。它按原回调进度释放已记录的答复，重新运行编译、
业务逻辑、文件生成和评分。复验比对事件、观察、服务、调用、日程、终态、工作簿及判定。
不透明标识做一一对应。先核对同一时钟内的阶段顺序、服务回执和屏障放行依据，
再比较阶段是否发生。工作簿按工作表、值、类型和格式计算摘要。
原始时刻和原件保留在归档中。评估时延与用量须使用原始证据。

超时复验核对每条公开输入、调用阶段、任务公用截止时刻和实际放行顺序。未进入的尝试只
核对登记。已进入的尝试按记录中实际到达的回调，以及驱动已消费的里程碑或正常放行推进。
总时限先中断驱动时，先登记运行失败，再取消仍在等待的传输。规划先超时时，保留规划
请求的失败依据。重放使用本次事件循环执行取消，无须等待原时长。重放时钟与原时钟分开，
不补记未触发的里程碑。重放仍需在原预算内完成本地执行。如果机器负载导致重放本身
超时，本次复验不能证明结果一致。

原件中的 `returned_ns` 必须与 `deadline_error` 双向吻合。答复按时返回时不得标为传输
超时。若总时限在收尾、交付或校验期间到达，另核对 `planner.timeout` 的时刻、
`run_timeout_phase` 和当时已经完成的阶段。重放把已验证的原件作为单独输入，不把
原时长写入新时钟。校验被中断且没有已验证提案时，重放只还原已完成的阶段。
新旧规划交错时，重放等待实际服务回调、计算结果采用和已消费的检查点。旧草稿拒绝
落盘、工作者通知驱动、驱动放行新计划分别核对。C 处旧草稿的拒绝通知可能在先前的
模型调用或校验期间到达。即使后续修复在登记时就超时，重放也会等待原先已经到达的通知，
并区分正常放行与取消时的清理。每轮恢复执行时仍须复核当前权限。

`run.json` 的 `barriers` 区分仅观察的检查点和需要放行的屏障。
每次到达都记录 `arrived_ns` 和原操作的 `source`，包括相应动作、尝试或调用标识。
日程中的里程碑只记录驱动实际等待的检查点。正常放行先记入日程，再记录屏障的
`released_ns`。允许先放行后到达，实际通过时刻 `passed_ns` 须晚于或等于两者。
等待中取消只记录 `cancelled_ns`，不会产生通过记录。未到达时来源和到达时刻均为空。
干预中断后清理放行单独标记为 `cleanup`。

仅观察的检查点会立即返回，驱动记录对应里程碑时该检查点已通过。
需放行的屏障可以先报到，等待驱动稍后放行。工作者全部结束、独立回执核对完毕后，
`observations.jsonl` 末条 `observation.end` 用本次运行的单调时钟记录观察终点。
它可以晚于业务终态，所有实际通过、取消和清理放行都须在观察结束前或同时发生。

复验按原操作核对预热、改口与连发时的读取派发、服务回调、提案交付和新计划执行。
改口可在旧读取得到放行前直接撤销许可。这时核对原许可的拒绝，不借用新读取的发送时间。
在同一次运行中核对时序后，跨运行比较保留各阶段是否发生和触发关系，允许耗时不同。

比对允许下列不改变业务状态的局部顺序差异。原始日志不重排。

- 旧草稿的 `STALE_EPOCH` 拒绝须与已暂存对象及许可匹配。它可以在撤销控制后、
  首个新执行动作前与新规划或安装交错。不能越过控制、实际派发、回调、采用、写入或发布。
- 被覆盖回复的校验与拒绝须匹配原请求、代次和修订。已采用的同一完成通知再次到达时，
  其重复交付与处理保留为一组。这两类记录可与无关的本地计算交错。
- 同一节点更新代际的结果已采用后，旧读取因 `STALE_INPUT` 隔离的记录可与本地计算、
  尚未使用的发布许可交错。观察者按实际回调、接收、隔离的顺序核对同一身份。
  不允许交换不同回调、服务发送、控制、计划安装或可见效果。
- 同一总时限触发两个计时器时，旧上下文的超时请求可能在当前调用取消、完成和运行失败
  之前或之后被拒。保留两次判定，并核对相邻事件、调用身份、代次和原因。

若关键顺序、内容或业务判定无法复现，命令报告不一致。固定响应与离线重放都不能证明
实际模型的性能改善。
