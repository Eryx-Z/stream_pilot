# E1 回执使用提示对照

在看过本次协议对照和公开类型冲突后追加的探索。只在 E1 上运行，不用于正式判定，不筛题。

**假设**　当下一步要使用工具回执，通用的整值传递提示可以减少模型自行转换、删减、拆分中间结果的情况。保留已有函数说明和类型提示，运行时不解析问题或修正参数。

以协议对照中的 JSONL、C 调度、无额外工具时延为基线。实验组只在相同用户任务末尾补充以下一句，系统提示、工具目录、权限、评分与预算完全相同。

> When a step uses a previous result, pass the entire returned value as one argument, preserving its type, structure, order, precision and whitespace unless the task explicitly requests a transformation.

每轮 20 题各跑两次，按题单索引奇偶交错分配，第二批交换条件。做两轮，第二轮交换先后顺序，共 80 个会话。逐轮报告严格通过、子任务通过、整题成败变化和请求成本，同时报告公开类型冲突子集。两次均报告，不按效果择优。除上述一句外不调提示，不修改默认配置。
