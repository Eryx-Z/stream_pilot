"""Fresh, deterministic two-step tasks for the paired receipt prompt experiment."""

from copy import deepcopy
from dataclasses import dataclass

from stream_benchmark import Problem

from streampilot.agent.protocol import JSON, freeze


@dataclass(frozen=True)
class Case:
    problem: Problem
    kind: str
    transform: bool
    key: str
    receipt: JSON
    expected: JSON

    def calculate(self, family, invocation, seed):
        """An immutable lookup and a dry run. Never evaluate invocation text."""
        lookup, preview = self.problem.docs
        if family != self.kind:
            raise ValueError("wrong tool family")
        if invocation == f'{lookup["name"]}(key="{self.key}")':
            return deepcopy(self.receipt)
        if invocation.startswith(preview["name"] + "("):
            # Acknowledgement is independent of the offline answer key.
            return "processed"
        return None

    def correct(self, row) -> bool:
        """Check an inspected protocol_e1 trial independently of its finish claim."""
        if row["case"] != self.problem.name or len(row["calls"]) != 2:
            return False
        lookup, preview = self.problem.docs
        (field,) = preview["parameters"]

        def entry(tool, params, value):
            args = {"task_id": self.problem.name, "params": params}
            return {"call": {"name": tool["name"], "arguments": args}, "value": value}

        expected = [
            entry(lookup, {"key": self.key}, self.receipt),
            entry(preview, {field: self.expected}, "processed"),
        ]
        # Canonical JSON distinguishes true, 1 and 1.0, but ignores object key order.
        if freeze(row["calls"]) != freeze(expected):
            return False
        events = row["trace"]["events"]
        tools = [e for e in events if e["kind"].startswith("tool.")]
        if [e["kind"] for e in tools] != [
            "tool.proposed",
            "tool.started",
            "tool.completed",
        ] * 2:
            return False
        # A lucky guess in the first stream is not a handoff, even if the second
        # tool happened to be dispatched after the first one completed.
        second_turn = tools[3]["source"].split(".")[0]
        return any(
            e["kind"] == "inference.started"
            and e["source"] == second_turn
            and tools[2]["seq"] < e["seq"] < tools[3]["seq"]
            for e in events
        )


def _array(items):
    return {"type": "array", "items": items}


def suite() -> list[Case]:
    """For each family, four direct transfers and two explicit transformations."""
    cases = []
    string = {"type": "string"}
    integer = {"type": "integer"}

    def family(kind, lookup, preview, field, schema, prompts, values, convert):
        group = len(cases) // 6
        for i, value in enumerate(values):
            name = f"HC{group + 1}_{i + 1}"
            key = f"K{317 + 13 * len(cases)}"
            transform = i >= 4
            # Balance both languages within each condition, and alternate which
            # language gets the first transform across successive families.
            lang = (group + (0, 1, 1, 0, 0, 1)[i]) % 2
            request, direct, changed = prompts[lang]
            goal = request.format(key=key) + (changed if transform else direct)
            docs = [
                {
                    "name": lookup,
                    "parameters": {"key": string},
                    "description": f"Look up {kind} by key. Unknown keys return null.",
                },
                {
                    "name": preview,
                    "parameters": {field: schema},
                    "description": f"Preview the supplied {field}. Returns a processing acknowledgement.",
                },
            ]
            problem = Problem(name, f"{name} — {goal}", {name: kind}, docs)
            expected = convert(value) if transform else value
            cases.append(Case(problem, kind, transform, key, value, expected))

    family(
        "codes",
        "load_badges",
        "preview_badges",
        "badges",
        _array(string),
        (
            (
                "Get the badge IDs for {key}. ",
                "Preview the IDs.",
                "Preview the IDs in reverse order.",
            ),
            (
                "查出 {key} 对应的工牌编号。",
                "预览这批编号。",
                "将编号的排列顺序反过来再预览。",
            ),
        ),
        [
            ["004", "17", "0009"],
            ["05", "5", "50", "005"],
            ["200", "010", "02"],
            ["097", "0", "001", "18"],
            ["91", "006", "37"],
            ["03", "0", "042"],
        ],
        lambda v: v[::-1],
    )
    family(
        "precision",
        "read_samples",
        "plot_samples",
        "samples",
        _array({"type": "number"}),
        (
            (
                "Read the samples from {key}. ",
                "Plot the samples.",
                "Plot just the first two samples.",
            ),
            ("读取 {key} 的采样值。", "画出这批采样值。", "只画出前两个采样值。"),
        ),
        [
            [1.23456789, -0.000027, 12.00003],
            [-12.6359, 0.0078012, 3.14159265],
            [32.00001, -4.070001, 0.1234506],
            [0.999999, 0.000041, -0.03201],
            [0.12568, 0.007913, 4.721],
            [7.022008, -2.501, -0.0032],
        ],
        lambda v: v[:2],
    )
    family(
        "flags",
        "fetch_flags",
        "preview_flags",
        "flags",
        _array({"type": ["boolean", "integer", "null"]}),
        (
            (
                "Retrieve the diagnostic flags of {key}. ",
                "Preview them.",
                "Preview only the last two entries.",
            ),
            ("获取 {key} 的诊断标记。", "预览这些标记。", "仅预览最后两项。"),
        ),
        [
            [True, 0, 1, False, None],
            [0, False, None, True, 1],
            [False, 1, 0, None, False],
            [None, 0, True, 1, True],
            [False, 0, None, True],
            [1, None, False, 0],
        ],
        lambda v: v[-2:],
    )
    family(
        "nested",
        "get_shipments",
        "preview_shipments",
        "shipments",
        _array(
            {"type": "object", "properties": {"depot": string, "bins": _array(integer)}}
        ),
        (
            (
                "Look up shipments under {key}. ",
                "Preview the shipments.",
                "Preview just the first shipment in a one-item list.",
            ),
            (
                "查找批次 {key} 下的货运单。",
                "预览这批货运单。",
                "仅预览第一份货运单，使用只含这一项的列表。",
            ),
        ),
        [
            [{"depot": depot, "bins": [j, 9, j]}, {"depot": "N2", "bins": [j + 1, 0]}]
            for j, depot in enumerate(("E1", "W3", "E4", "W7", "A0", "A9"), 1)
        ],
        lambda v: v[:1],
    )
    family(
        "route",
        "get_itinerary",
        "map_stops",
        "stops",
        _array(string),
        (
            (
                "Find the stops on route {key}. ",
                "Map the stops.",
                "Map the stops after removing duplicates. Keep the first occurrence.",
            ),
            (
                "查询线路 {key} 的经停站。",
                "在地图上预览经停站。",
                "去除重复站点，保留首次出现的顺序，再在地图上预览。",
            ),
        ),
        [
            ["West", "Bay", "West", "Bay"],
            ["南门", "桥头", "南门", "西门"],
            ["D", "A", "A", "C", "D"],
            ["Mill", "Pier", "Lake", "Mill"],
            ["Inn", "Lock", "Inn", "Port"],
            ["山顶", "北门", "北门", "古城"],
        ],
        lambda v: list(dict.fromkeys(v)),
    )
    family(
        "matrix",
        "load_grid",
        "render_grid",
        "grid",
        _array(_array(integer)),
        (
            (
                "Fetch grid {key}. ",
                "Render the grid.",
                "Render the grid with the two rows swapped.",
            ),
            ("读取网格 {key}。", "渲染这个网格。", "互换两行的位置后渲染网格。"),
        ),
        [[[j, 0, -j], [3, j + 8, 0]] for j in (7, 3, 12, 5, 11, 4)],
        lambda v: v[::-1],
    )
    family(
        "text",
        "read_notice",
        "preview_notice",
        "text",
        string,
        (
            (
                "Read notice {key}. ",
                "Preview its text.",
                "Preview only the first line without the newline.",
            ),
            ("读取公告 {key}。", "预览公告正文。", "仅预览第一行，去掉换行符。"),
        ),
        [
            "Gate A\n  West  exit\n",
            " 东侧通道\n\n九点开门  ",
            "Desks\n\t1. Blue\n\t2. Gold\n",
            "一楼  入口\n  服务台\n",
            "平台开放\n\n今日限流",
            "Café hours\n  Open at 8\n",
        ],
        lambda v: v.split("\n")[0],
    )
    family(
        "path",
        "find_asset",
        "preview_path",
        "path",
        string,
        (
            (
                "Find the asset path for {key}. ",
                "Preview that path.",
                "Preview only the file name after the last slash.",
            ),
            (
                "查询素材 {key} 的路径。",
                "预览该路径。",
                "仅预览最后一个斜杠后的文件名。",
            ),
        ),
        [
            "展览/冬季/夜 景.png",
            "menu/été/crème 02.pdf",
            "tiles/β/南-北.svg",
            "原图/α 版/色谱 + 1.tif",
            "studio/桜/春 04.txt",
            "导览/Δ/river #2.jpg",
        ],
        lambda v: v.rsplit("/", 1)[1],
    )
    return cases
