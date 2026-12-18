# Async-RBench 公开材料验证

本目录记录 `public_validation`。2026-12-17 UTC 在 Linux x86_64 上用 CPython 3.12.13、uv 0.12.3、pytest 9.2.0 实测。两次固定版本运行均列出 200 个不同案例，`validate-public` 返回 `valid=true`、`case_count=200`、`instances=200`。用上游 `build_public_release` 重建的清单与仓库内 `v11.0-paper` 记录一致。

| 运行 | Git 提交 | 通过 | 跳过 | 失败 |
|---|---|---:|---:|---:|
| [固定版本](./raw/pinned-pytest.stdout) | [526773f](https://github.com/pope8zdt/Async-RBench/commit/526773fa96604f613f91ef397272979e8f86f0e2) | 566 | 18 | 0 |
| [固定版本，离线重装](./raw/locked-pytest.stdout) | 526773f | 566 | 18 | 0 |
| [当时的 main](./raw/main-pytest.stdout) | [56c2555](https://github.com/pope8zdt/Async-RBench/commit/56c25554768a7eeb9b493361f4243ef330dbff8b) | 564 | 18 | 2 |

main 与固定版本[仅相差论文 PDF](./raw/main-diff.stdout)。该文件的 [SHA-256 与站点清单不符](./raw/main-integrity.stdout)，导致两个站点测试失败。数据、代码、测试和配置的 Git 树对象一致。原仓库文件和断言均保留。[跳过记录](./raw/pinned-skipped.stdout)中有 16 项需要作者本地资源，2 项需主动启用 Docker。

[29 项上游协议单测](./raw/pinned-protocol-subset.stdout)已计入 566 项。范围包括 SDK、事件回放和展示队列。StreamPilot 的本地桥接测试须单列。上游正式 conformance、真实任务执行和评分均未运行。[评分包说明](https://github.com/pope8zdt/Async-RBench/blob/526773fa96604f613f91ef397272979e8f86f0e2/docs/judge-bundle.md)要求维护方单独提供兼容的 `command-boundaries-v1` 评测包。本次状态为 `judge_unavailable`，无任务成功率或 DRS。

## 核查记录

[汇总](./validation.json)记录完整 Git 提交、版本、配置和文件摘要。[命令日志](./commands.jsonl)逐行记录命令、UTC 起止时间、退出码和原始输出的 SHA-256。输出字节相同的记录共享一个文件。空流的路径为 `null`，摘要为零字节文件的 SHA-256。可在本目录执行 `sha256sum --check SHA256SUMS`。

三次运行各用独立检出和独立虚拟环境。测试用 bubblewrap 隔离网络，仅开放回环接口。未配置模型密钥或外部评分包。首次安装执行 `python -m pip install -e ".[test]"`。另一次重装用[带哈希的依赖锁](./requirements.lock)和本地 wheel 目录，未联网。离线重装所需依赖可用以下命令提前下载。

```bash
set -eu
proof="$PWD"
work="$(mktemp -d)"
git clone --no-checkout https://github.com/pope8zdt/Async-RBench.git "$work/repo"
cd "$work/repo"
git checkout --detach 526773fa96604f613f91ef397272979e8f86f0e2
git rev-parse HEAD
uv venv --managed-python --python 3.12.13 --seed "$work/.venv"
. "$work/.venv/bin/activate"
python -m pip download --only-binary=:all: --require-hashes \
  --dest "$work/wheelhouse" -r "$proof/requirements.lock"
python -m pip install --only-binary=:all: --require-hashes \
  --no-index --find-links "$work/wheelhouse" -r "$proof/requirements.lock"
python -m pip install --no-deps --no-build-isolation -e ".[test]"
python -m pip check
export PYTHONHASHSEED=0 TZ=UTC LC_ALL=C.UTF-8
async-rbench list
async-rbench validate-public
python -m pytest -q
python -m pytest -q tests/test_adapter_sdk.py tests/test_event_store.py tests/test_presentation_queue.py
```

命令从本目录开始，在新目录中检出和安装。复核时比较题号、校验对象、测试结果和版本。耗时及临时路径会变化。

## 公开副本与补充验证

发布前已核验原包的全部 SHA-256。为隐藏临时工作路径，公开副本在 7 份安装或环境日志中用 `<UPSTREAM_TMP>` 统一替换临时根目录。另在 main 的 pytest 输出中去除两行错误前缀后的行尾空格。对应的 `commands.jsonl` 流长度和摘要随之更新，并增补此说明。[原始摘要](./SHA256SUMS.original)保存替换前的记录，供持有原包的复核者使用。[公开摘要](./SHA256SUMS)对应当前目录内的公开副本。上文“原始输出”在这 8 份文件中指执行上述处理后的输出。

[Docker 补测](./docker/verification.json)和 [StreamPilot 合成协议测试](./bridge/summary.json)分别保存独立的 `SHA256SUMS`，计数不加到原测试上。详见[复核说明](../../docs/async-rbench.md)。
