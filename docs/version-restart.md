# 从指定的已发布版本创建运行

> 历史文档。以下命令、接口和源码路径适用于[冻结版本](reproduction.md#历史版本边界) `f999e2a`。

终态 `SUCCEEDED`、`STOPPED`、`FAILED` 不可恢复。若要修改已发布报表，用
`POST /v1/runs` 创建独立运行。原运行的指针、工作簿和事件保持不变。
[本机服务说明](./models.md)包含启动命令和普通创建示例。

## 选择版本

普通创建仍需 `client_event_id`、`goal_text`、`policy`、`fixture_id`。
要沿用已有目标，在同一请求中再给出两个非空字符串。

| 字段 | 用途 |
|---|---|
| `source_run_id` | 同一运行目录中，使用同一 `fixture_id` 的终态运行 |
| `head_id` | 该运行中某次 `publication` 事件的发布版本号，可选早于当前指针的版本 |

先用 `GET /v1/runs/{source_run_id}/artifacts/{head_id}` 核对所选版本。
对原运行发命令收到 `409 TERMINAL` 时，响应中的 `new_run` 给出创建入口和
当前发布版本。将 `method` 和 `path` 用于 HTTP 请求，其他字段放入 JSON 正文。
补上新的 `client_event_id` 和本次修改的 `goal_text`。

例如，原运行已按[规格第 2 节](archive/StreamPilot-Spec-v1.0.md#2-贯穿案例与固定答案)的 U1 发布英伟达报表。
沿用该目标并加入 AMD 的请求如下。将两个示例 ID 换成实际值。

```json
{
  "client_event_id": "report-add-amd-1",
  "goal_text": "加上 AMD，要求一样。",
  "policy": "patch_async",
  "fixture_id": "report-switch-01",
  "source_run_id": "ec77a88bb719416092982b61bea1c92c",
  "head_id": "4bba6f1bc7f44e3bbf8ef03ed53a34b1"
}
```

若原运行没有发布过报表，`new_run` 只提供普通创建入口、策略和来源目录。
此时请写完整目标，省略两个版本字段。

## 核对结果

- `201` 回执给出新的 `run_id`。重复提交同一正文和事件 ID，返回原回执。
  使用相同事件 ID 更换版本或修改正文会收到 `409 IDEMPOTENCY_CONFLICT`。
- 新运行的首条 `control.accepted` 事件和 `GET /v1/runs/{run_id}` 快照都带
  `source`，记录原 `run_id`、`head_id`、`plan_version`、`through_rev`、
  `goal_hash` 和工作簿 `sha256`。新运行从修订 1 开始。
- 首次规划以前，`goal` 为所选发布版本的目标，`plan_version`、`applied_rev`
  均为 0，`head_id` 为空。新运行保留已发布行的用户备注及备注版本，
  按当前目录、读取权限和来源版本重新规划并读取。旧许可、在途操作和缓存不沿用。
  首次独立发布后，`previous_head` 为空。旧版仍通过原运行的地址读取。
- 固定回放须匹配已发布目标和下一条原文。比对目标时沿用编译器的年度规则，
  区分最新共同财年和固定年份。如果脚本已从修改指令开始，第一步须同时提供变更和完整目标。
  只有在所选版本上应用变更能得到该目标时才继续。无法匹配时请求澄清，不发布工作簿。
  改用其他规划器时，可直接描述要修改的部分。

## 创建错误

| 响应 | 处理 |
|---|---|
| `422 INVALID_INPUT` | 两个版本字段需成对提供。检查字段类型、策略和当前服务的来源目录。 |
| `404 NOT_FOUND` | 核对运行与版本的对应关系。私有草稿 ID、文件摘要和路径均不能充当发布版本。 |
| `409 INVALID_SOURCE` | 核对原运行是否已终结，且其来源目录与新运行一致。 |
| `503 DAMAGED_ARTIFACT` | 所选工作簿缺失、摘要错误或凭证不符。修复存储后重试。 |
| `503 SERVICE_UNAVAILABLE` | 若已有新 `run_id`，创建已登记。恢复服务后原样重投请求即可完成挂接。 |

运行 `uv run --offline --frozen pytest -q tests/test_api_versions.py` 可复验。
