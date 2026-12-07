"""Biểu đồ của dashboard. Màu cố định theo ý nghĩa: xanh tích cực, đỏ tiêu cực, xám trung lập."""

import altair as alt
import pandas as pd

SENTIMENT = {"negative": "Tiêu cực", "neutral": "Trung lập", "positive": "Tích cực"}
SENTIMENT_COLORS = alt.Scale(domain=list(SENTIMENT.values()), range=["#ec4647", "#bdbdbd", "#257de0"])
VOICE_COLORS = alt.Scale(domain=["Báo chí", "Dư luận"], range=["#257de0", "#f47230"])
BLUE = "#257de0"
SCORE_SCALE = alt.Scale(domain=[-1, 1])
LEGEND = alt.Legend(title=None, orient="top")
DAY_AXIS = alt.Axis(labelAngle=0, labelOverlap=True)
NAME_AXIS = alt.Axis(labelLimit=260, labelOverlap=False)


def _zero_line() -> alt.Chart:
    return alt.Chart(pd.DataFrame({"zero": [0]})).mark_rule(color="#9c9c9c").encode(y="zero:Q")


def sentiment_bars(frame: pd.DataFrame, time: str, height: int = 280) -> alt.Chart:
    """Cột chồng số tài liệu theo nhãn. `time` là mã hóa trục x của Altair, ví dụ "label:O"."""
    field = time.split(":")[0]
    long = frame.melt(id_vars=[field], value_vars=list(SENTIMENT), var_name="kind", value_name="count")
    long["Cảm xúc"] = long["kind"].map(SENTIMENT)
    x = alt.X(time, title=None, sort=None, axis=DAY_AXIS)
    if time.endswith(":T"):
        x = alt.X(time, title=None, axis=alt.Axis(format="%H:%M"))
    return (
        alt.Chart(long)
        .mark_bar(stroke="white", strokeWidth=1)
        .encode(
            x=x,
            y=alt.Y("count:Q", title="Số tài liệu"),
            color=alt.Color("Cảm xúc:N", scale=SENTIMENT_COLORS, legend=LEGEND),
            order=alt.Order("kind:N"),
            tooltip=[
                alt.Tooltip(time, title="Thời gian", **({"format": "%H:%M %d/%m"} if ":T" in time else {})),
                "Cảm xúc:N",
                alt.Tooltip("count:Q", title="Số tài liệu", format=","),
            ],
        )
        .properties(height=height)
    )


def score_line(frame: pd.DataFrame, time: str, height: int = 200) -> alt.LayerChart:
    """Điểm cảm xúc trung bình theo thời gian, thang cố định [-1, 1]."""
    line = (
        alt.Chart(frame)
        .mark_line(color=BLUE, strokeWidth=2, point=alt.OverlayMarkDef(size=60, color=BLUE))
        .encode(
            x=alt.X(time, title=None, sort=None, axis=DAY_AXIS),
            y=alt.Y("avg_score:Q", title="Điểm trung bình", scale=SCORE_SCALE),
            tooltip=[
                alt.Tooltip(time, title="Thời gian"),
                alt.Tooltip("avg_score:Q", title="Điểm", format="+.2f"),
                alt.Tooltip("total:Q", title="Số tài liệu", format=","),
            ],
        )
    )
    return (_zero_line() + line).properties(height=height)


def topic_bars(frame: pd.DataFrame) -> alt.LayerChart:
    base = alt.Chart(frame).encode(
        y=alt.Y("name:N", sort="-x", title=None, axis=NAME_AXIS),
        x=alt.X("total:Q", title="Số tài liệu", axis=alt.Axis(tickCount=6)),
        tooltip=[
            alt.Tooltip("name:N", title="Chủ đề"),
            alt.Tooltip("total:Q", title="Số tài liệu", format=","),
            alt.Tooltip("avg_score:Q", title="Điểm trung bình", format="+.2f"),
        ],
    )
    bars = base.mark_bar(color=BLUE, cornerRadiusEnd=4, height=alt.RelativeBandSize(0.6))
    labels = base.mark_text(align="left", dx=4, color="#666666").encode(
        text=alt.Text("total:Q", format=","),
    )
    return (bars + labels).properties(height=70 + 30 * len(frame))


def gap_dumbbell(frame: pd.DataFrame) -> alt.LayerChart:
    """Mỗi chủ đề một dòng: điểm báo chí, điểm dư luận và đoạn nối là khoảng cách."""
    order = frame["name"].tolist()
    y = alt.Y("name:N", sort=order, title=None, axis=NAME_AXIS)
    link = (
        alt.Chart(frame)
        .mark_rule(color="#bdbdbd", strokeWidth=2)
        .encode(y=y, x=alt.X("press_score:Q"), x2="public_score:Q")
    )
    long = frame.melt(
        id_vars=["name", "gap"],
        value_vars=["press_score", "public_score"],
        var_name="kind",
        value_name="score",
    )
    long["Nguồn"] = long["kind"].map({"press_score": "Báo chí", "public_score": "Dư luận"})
    dots = (
        alt.Chart(long)
        .mark_circle(size=130, opacity=1, stroke="white", strokeWidth=2)
        .encode(
            y=y,
            x=alt.X(
                "score:Q", scale=SCORE_SCALE, title="Điểm cảm xúc trung bình", axis=alt.Axis(tickCount=5)
            ),
            color=alt.Color("Nguồn:N", scale=VOICE_COLORS, legend=LEGEND),
            tooltip=[
                alt.Tooltip("name:N", title="Chủ đề"),
                "Nguồn:N",
                alt.Tooltip("score:Q", title="Điểm", format="+.2f"),
                alt.Tooltip("gap:Q", title="Khoảng cách", format="+.2f"),
            ],
        )
    )
    return (link + dots).properties(height=100 + 32 * len(frame))


def gap_lines(frame: pd.DataFrame) -> alt.LayerChart:
    long = frame.melt(
        id_vars=["label"], value_vars=["press_score", "public_score"], var_name="kind", value_name="score"
    ).dropna()
    long["Nguồn"] = long["kind"].map({"press_score": "Báo chí", "public_score": "Dư luận"})
    lines = (
        alt.Chart(long)
        .mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=60))
        .encode(
            x=alt.X("label:O", title=None, sort=None, axis=DAY_AXIS),
            y=alt.Y("score:Q", title="Điểm trung bình", scale=SCORE_SCALE),
            color=alt.Color("Nguồn:N", scale=VOICE_COLORS, legend=LEGEND),
            tooltip=[
                alt.Tooltip("label:O", title="Ngày"),
                "Nguồn:N",
                alt.Tooltip("score:Q", title="Điểm", format="+.2f"),
            ],
        )
    )
    return (_zero_line() + lines).properties(height=260)


def _quote(text: str) -> str:
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


def entity_dot(nodes: list[dict], edges: list[dict], max_edges: int = 60) -> str:
    """Đồ thị thực thể dạng DOT: cỡ chữ theo PageRank, độ dày cạnh theo số tài liệu cùng nhắc."""
    top_rank = max((node["pagerank"] for node in nodes), default=1) or 1
    top_weight = max((edge["weight"] for edge in edges), default=1) or 1
    lines = [
        "graph entities {",
        'layout=fdp; overlap=false; splines=true; bgcolor="transparent"; K=0.9;',
        'node [shape=box, style="rounded,filled", fillcolor="#cce3fd", color="#cce3fd",'
        ' fontname="sans-serif", fontcolor="#191919"];',
        'edge [color="#bdbdbd", fontname="sans-serif", fontsize=9];',
    ]
    for node in nodes:
        size = 10 + 14 * node["pagerank"] / top_rank
        lines.append(f"{_quote(node['key'])} [label={_quote(node['name'])}, fontsize={size:.1f}];")
    for edge in edges[:max_edges]:
        width = 0.8 + 4 * edge["weight"] / top_weight
        lines.append(f"{_quote(edge['src'])} -- {_quote(edge['dst'])} [penwidth={width:.1f}];")
    return "\n".join([*lines, "}"])
