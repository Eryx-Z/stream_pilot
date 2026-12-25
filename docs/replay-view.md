# 离线运行回放

> 历史文档。以下命令、接口和源码路径适用于[冻结版本](reproduction.md#历史版本边界) `f999e2a`。

用浏览器直接打开 [三条回放](../reports/demo/replay.html)。HTML 内含页面、事件和已发布的 XLSX，无需服务或网络。可单独打开[第一条运行发布的工作簿](../reports/demo/report.xlsx)。

## 复查改口

1. 选择第一个案例，点 **U3**。此时旧动作已冻结，两项读取仍在途，工作簿尚未发布。点 **下一步** 逐次查看处置。选择任一读取行可检查尝试 ID、回调与接纳记录。
2. 点 **发布 1**。AMD-25 未进入新计划。NVDA-25 的输入和来源版本通过重验。NVDA-24 只用于同比。选择 **计算来源与版本** 核对来源、发布指针和 SHA-256。**下载 XLSX** 导出当前选中的已发布原件。
3. 切换到另一个 B 案例，比较回调到达顺序。再切换到审批冲突，依次查看两次发布、拒绝重发和等待用户。旧工作簿可在版本菜单中只读查看。

**上一步** 和 **下一步** 在关键步骤间移动。用 Tab 聚焦观察序号滑块，左右键逐条查看，Home 和 End 跳到两端。**完整事件记录** 可定位任意一步，Esc 关闭详情。窄屏可横向滚动明细表。

`#` 表示观察序号，`E` 表示运行日志序号。独立观察还包含服务回调和写入核对。蓝线标示用户指令，红色短线表示曾隔离，菱形表示复用，点线连接已发布的计算依据。图上间距和播放停顿均不表示实际耗时。

## 从已封存实验生成

在项目根目录执行。已有实验可跳过第一条命令。请使用新的输出路径。

```bash
uv run --frozen python -m streampilot demo --case report-switch-01.B --out runs/one
uv run --frozen python -m streampilot view --run-dir runs/one --out reports/one.html
```

`--run-dir` 可列多个实验根目录。可用 `--case report-switch-01.B --policy patch_async --repeat 1` 筛选各目录中的运行。生成前会核验清单、封存记录、数据库、观察、评分和工作簿字节。任一所选运行证据缺失或不一致时停止。HTML 包含用户原话、备注和全部已发布版本，只应分享可公开的合成记录。

## 重建三条演示

```bash
uv run --frozen python scripts/build_replay_demo.py --runs runs/inspection --out reports/inspection
```

前两条是固定响应的 B 诊断实验，封存于 `forward` 和 `reverse`。第三条在 `conflict` 保留独立机制演示的日志与数据库。它通过协调器两次发布非终态工作簿，再对本地服务的独立审批字段写入。写入未收到回执，系统拒绝重发。用户手改后，对账触发 `WAITING_USER`，只读回放不能裁决该冲突。这条演示不计入实验评分。三条运行均不用于推断真实模型表现。

若本地已有 Playwright、Chromium、中文字体及录像组件，可离线检查键盘、窄屏和工作簿，或录制无声 WebM。

```bash
uv run --offline --python 3.12 --no-project --with playwright==1.64.0 --with openpyxl==3.1.5 python tests/replay_view_browser.py reports/demo
uv run --offline --python 3.12 --no-project --with playwright==1.64.0 python scripts/record_replay.py reports/demo/replay.html --out dist/walkthrough
```
