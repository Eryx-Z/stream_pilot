# SWE-Shift F11 的 gRPC 隔离复测

此处适用于 [SWE-Shift 本地子集](../../docs/swe-shift.md) 的 `grpc__grpc-go-3258`。请为复测创建独立目录。测试环境已变，结果只供诊断。保留原批次，按相同场景和干预位置做配对比较。

原镜像的 `/home/test-run.sh` 在任务目录执行 `git apply /home/test.patch`，随后运行 `go test -v -count=1 ./...`。重复执行会再次应用同一测试补丁。工作区范围检查也会发现测试文件被改动。镜像里的测试 CA 与服务器证书分别于 2024 年和 2025 年过期，会卡住 TLS 用例。

## 用法

在仓库根目录操作。需要本机 Docker、Bash、GNU coreutils、GNU tar 和固定的 Linux amd64 镜像。以下命令沿用原清单和原有模型服务。

```bash
base=$(mktemp -d runs/grpc-retest.XXXXXXXX)
bash scripts/swe-shift-grpc/prepare.sh "$base/runtime"
runner="$PWD/$base/runtime/docker-grpc"
SWE_SHIFT_DOCKER_BIN="$runner" bash scripts/swe-shift-grpc/check.sh
SWE_SHIFT_DOCKER_BIN="$runner" uv run --project packages/benchmarks --offline --frozen streampilot-benchmarks \
  swe-shift run --manifest "$plan" --agent streampilot \
  --cell SSB-F11-A07-REAL-201@T10 --run-dir "$base/201-t10"
```

先按[原说明](../../docs/swe-shift.md)设置 `plan` 并准备对应端点。单独运行 `check.sh` 无需模型。它在一次性容器内保留一处本地改动，连续两次运行完整测试，要求两次都有 Go 结果且仓库差异不变。未经修复的候选代码应返回失败。还要确认临时加入的编译错误能被发现，真实的补丁冲突仍会中止测试。用 `check.sh --stock` 可复现旧镜像的失败，可能要等 Go 超时。

## 变更范围

- `prepare.sh` 只读取固定镜像，核对脚本、补丁和原证书的摘要。在断网容器的临时文件系统中生成有效七天的测试 CA，并为镜像自带的测试密钥重签证书。核对原域名、用途、正确和错误主机名。只导出两张公开证书。未修改系统时间或系统信任库。整个批次使用同一对证书。
- `docker-grpc` 通过项目已有的 `SWE_SHIFT_DOCKER_BIN` 入口生效。它对 F11 的 201、704、706、708、710 五个 gRPC 场景生效。仅为前缀和两个分支挂载只读脚本与证书。其他命令直接转发至 Docker。运行前核对 `SHA256SUMS`，每次创建容器时把标识、名称和镜像记入 `mounts.log`。
- `test-run.sh` 在容器内复制每轮当前工作区，保留未提交的候选改动。仅在副本中更新仍与原镜像一致的测试证书，应用原补丁并执行原 Go 命令。成功和失败都清理副本。评分器、任务要求、测试断言、干预、分叉及模型参数沿用原设置。

所有位置都应使用同一环境和独立的运行目录。若中断，保留已启动的位置，只给下一批分配新位置。不要把这一组与原镜像的记录混到同一个 `collect` 结果中。
