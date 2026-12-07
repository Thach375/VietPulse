"""Dashboard VietPulse: chủ đề nóng, dòng thời gian, báo chí và dư luận, tìm kiếm.

Chạy: python -m streamlit run dashboards/app.py (API ở VP_API_URL, mặc định http://localhost:8000)
"""

import os
from datetime import date, datetime, timedelta

import pandas as pd
import requests
import streamlit as st

from dashboards import charts

API_URL = os.environ.get("VP_API_URL", "http://localhost:8000").rstrip("/")
TIMEZONE = "Asia/Ho_Chi_Minh"
SOURCES = {"news_article": "Bài báo", "news_comment": "Bình luận báo", "voz_post": "Bài VOZ"}
ANY = "Tất cả"
TABLE_COLUMNS = {
    "label": "Thời gian",
    "name": "Chủ đề",
    "total": st.column_config.NumberColumn("Số tài liệu", format="localized"),
    "positive": "Tích cực",
    "neutral": "Trung lập",
    "negative": "Tiêu cực",
    "avg_score": st.column_config.NumberColumn("Điểm TB", format="%+.2f"),
    "change": st.column_config.NumberColumn("So với kỳ trước", format="percent"),
    "press_score": st.column_config.NumberColumn("Báo chí", format="%+.2f"),
    "public_score": st.column_config.NumberColumn("Dư luận", format="%+.2f"),
    "comment_score": st.column_config.NumberColumn("Bình luận", format="%+.2f"),
    "voz_score": st.column_config.NumberColumn("VOZ", format="%+.2f"),
    "gap": st.column_config.NumberColumn("Khoảng cách", format="%+.2f"),
    "n_articles": "Số bài báo",
    "n_comments": "Số bình luận",
    "n_voz": "Số bài VOZ",
}


# ---------- gọi API và tiện ích ----------


@st.cache_data(ttl=20, show_spinner=False)
def _fetch(url: str, params: tuple) -> dict | list:
    response = requests.get(url, params=dict(params), timeout=15)
    response.raise_for_status()
    return response.json()


def get(path: str, **params):
    """Gọi API; lỗi thì báo trên trang và dừng trang, không hiện traceback khi trình bày."""
    values = tuple(sorted((key, str(value)) for key, value in params.items() if value not in (None, ANY)))
    try:
        return _fetch(API_URL + path, values)
    except requests.RequestException as error:
        status = getattr(error.response, "status_code", None)
        st.error(
            "Nguồn dữ liệu chưa sẵn sàng, thử lại sau." if status == 503 else f"Không gọi được API ({path})."
        )
        st.stop()


def local_time(values) -> pd.Series:
    """ISO có múi giờ → giờ Việt Nam không múi giờ, để trình duyệt không đổi giờ lần nữa."""
    return (
        pd.to_datetime(pd.Series(values, dtype="object"), utc=True)
        .dt.tz_convert(TIMEZONE)
        .dt.tz_localize(None)
    )


def number(value: int) -> str:
    return f"{value:,}".replace(",", ".")


def short_day(value: str) -> str:
    return date.fromisoformat(value).strftime("%d/%m")


def vn_time(value: str | None, pattern: str = "%H:%M %d/%m") -> str:
    return local_time([value]).iloc[0].strftime(pattern) if value else "chưa có"


def source_filter(column, key: str) -> str | None:
    options = {ANY: None, **{label: value for value, label in SOURCES.items()}}
    return options[column.selectbox("Nguồn", list(options), key=key)]


def date_range(column, key: str, days: int = 14) -> tuple[date, date]:
    today = pd.Timestamp.now(TIMEZONE).date()
    chosen = column.date_input(
        "Khoảng ngày",
        (today - timedelta(days=days - 1), today),
        max_value=today,
        format="DD/MM/YYYY",
        key=key,
    )
    if not isinstance(chosen, tuple) or len(chosen) != 2:
        st.info("Chọn thêm ngày kết thúc.")
        st.stop()
    return chosen


def table(frame: pd.DataFrame, columns: list[str]) -> None:
    with st.expander("Bảng số liệu"):
        st.dataframe(frame[columns], hide_index=True, column_config=TABLE_COLUMNS)


# ---------- 4 trang ----------


def topics_page() -> None:
    st.title("Chủ đề nóng")
    left, middle, right = st.columns(3)
    dims = {"Chủ đề": "topic", "Thực thể": "entity", "Chủ đề tự động (LDA)": "lda"}
    dim = dims[left.selectbox("Cách nhóm", list(dims), key="topics_dim")]
    days = middle.selectbox("Số ngày", [1, 3, 7, 30], key="topics_days")
    source = source_filter(right, "topics_source")
    result = get("/topics", dim=dim, days=days, source=source, limit=15)
    if not result["items"]:
        st.info("Chưa có kết quả batch. Trang này có số sau lần chạy batch đầu tiên.")
        return
    frame = pd.DataFrame(result["items"])
    frame["change"] = pd.to_numeric(frame["change"])
    end = date.fromisoformat(result["date"])
    start = end - timedelta(days=days - 1)
    period = end.strftime("%d/%m/%Y") if days == 1 else f"{start:%d/%m} đến {end:%d/%m/%Y}"
    st.caption(f"Số liệu batch, {period}. Một tài liệu có thể thuộc nhiều chủ đề.")
    st.altair_chart(charts.topic_bars(frame), width="stretch")
    table(frame, ["name", "total", "change", "avg_score", "positive", "neutral", "negative"])

    st.subheader("Diễn biến một chủ đề")
    labels = dict(zip(frame["key"], frame["name"], strict=True))
    key = st.selectbox("Chủ đề", list(labels), format_func=labels.get, key="topics_key")
    series = get("/topics/series", dim=dim, key=key, source=source, start=end - timedelta(days=29), end=end)[
        "points"
    ]
    points = pd.DataFrame(series)
    points["label"] = points["date"].map(short_day)
    left, right = st.columns(2)
    left.altair_chart(charts.sentiment_bars(points, "label:O", 240), width="stretch")
    right.altair_chart(charts.score_line(points, "label:O", 240), width="stretch")

    st.subheader("Các thực thể được nhắc cùng nhau")
    limit = st.slider("Số thực thể", 10, 50, 25, key="graph_limit")
    graph = get("/entities/graph", limit=limit)
    if graph["nodes"]:
        st.caption(
            f"7 ngày tới {short_day(graph['date'])}. Chữ to là PageRank cao, nét dày là cùng nhắc nhiều."
        )
        st.graphviz_chart(charts.entity_dot(graph["nodes"], graph["edges"]), width="stretch")
    else:
        st.info("Chưa có đồ thị thực thể.")


def timeline_page() -> None:
    st.title("Dòng thời gian")
    first, second, third, fourth = st.columns([2, 1, 1, 1])
    start, end = date_range(first, "timeline_range")
    source = source_filter(second, "timeline_source")
    sites = sorted(
        {
            row["site"]
            for row in get("/sources", start=start, end=end)
            if row["site"] and not row["site"].startswith("latency-")
        }
    )
    site = third.selectbox("Trang", [ANY, *sites], key="timeline_site")
    live = fourth.toggle("Tự làm mới 30 giây", value=True, key="timeline_live")

    @st.fragment(run_every=30 if live else None)
    def content() -> None:
        query = {"start": start, "end": end, "source": source, "site": site}
        daily = get("/timeline", bucket="day", **query)
        if not daily["points"]:
            st.info("Không có dữ liệu trong khoảng này.")
            return
        frame = pd.DataFrame(daily["points"])
        frame["time"] = local_time(frame["time"])
        suffix = frame["layer"].map({"batch": "", "speed": " (RT)"})
        frame["label"] = frame["time"].dt.strftime("%d/%m") + suffix
        total = int(frame["total"].sum())
        speed = int(frame.loc[frame["layer"] == "speed", "total"].sum())
        weighted = float((frame["avg_score"] * frame["total"]).sum() / total)
        cards = st.columns(4)
        cards[0].metric("Tổng tài liệu", number(total))
        cards[1].metric("Trong đó real-time", number(speed))
        cards[2].metric("Điểm cảm xúc", f"{weighted:+.2f}")
        cards[3].metric("Tỉ lệ tiêu cực", f"{frame['negative'].sum() / total:.0%}")
        st.caption(
            f"Trước mốc T ({vn_time(daily['T'])}) là số batch; từ T tới giờ là số real-time, ghi (RT)."
            if daily["T"]
            else "Batch chưa chạy lần nào, toàn bộ là số real-time."
        )
        st.altair_chart(charts.sentiment_bars(frame, "label:O"), width="stretch")
        st.altair_chart(charts.score_line(frame, "label:O"), width="stretch")
        table(frame, ["label", "total", "positive", "neutral", "negative", "avg_score"])

        st.subheader("Từ mốc T tới giờ")
        size = st.segmented_control(
            "Mỗi cột", ["5m", "hour"], default="hour", format_func={"5m": "5 phút", "hour": "1 giờ"}.get
        )
        recent = [
            p for p in get("/timeline", bucket=size or "hour", **query)["points"] if p["layer"] == "speed"
        ]
        # Chưa có T thì có thể còn nhiều ngày cũ; chỉ vẽ 24 giờ gần nhất.
        detail = pd.DataFrame(recent)
        if detail.empty:
            st.info("Chưa có số real-time sau mốc T.")
            return
        detail["time"] = local_time(detail["time"])
        detail = detail[detail["time"] >= detail["time"].max() - pd.Timedelta(hours=24)]
        st.altair_chart(charts.sentiment_bars(detail, "time:T", 240), width="stretch")
        st.caption(f"Cập nhật lúc {datetime.now().astimezone().strftime('%H:%M:%S')}")

    content()


def gap_page() -> None:
    st.title("Báo chí và dư luận")
    left, _ = st.columns([1, 3])
    days = left.selectbox("Số ngày", [1, 7, 30], index=1, key="gap_days")
    result = get("/gap", days=days, limit=20)
    if not result["items"]:
        st.info("Chưa có chủ đề nào đủ bài báo và đủ ý kiến dư luận để so sánh.")
        return
    frame = pd.DataFrame(result["items"])
    top = frame.iloc[0]
    direction = "tiêu cực hơn" if top["gap"] < 0 else "tích cực hơn"
    st.markdown(
        f"Lệch nhiều nhất: **{top['name']}**. Dư luận {direction} báo chí **{abs(top['gap']):.2f}** điểm."
    )
    st.caption("Điểm từ -1 (tiêu cực) đến +1 (tích cực). Dư luận gồm bình luận báo và bài VOZ.")
    st.altair_chart(charts.gap_dumbbell(frame), width="stretch")
    table(
        frame,
        [
            "name",
            "press_score",
            "public_score",
            "gap",
            "comment_score",
            "voz_score",
            "n_articles",
            "n_comments",
            "n_voz",
        ],
    )
    st.subheader("Diễn biến một chủ đề")
    labels = dict(zip(frame["topic_key"], frame["name"], strict=True))
    key = st.selectbox("Chủ đề", list(labels), format_func=labels.get, key="gap_key")
    end = date.fromisoformat(result["date"])
    points = pd.DataFrame(
        get("/gap/series", topic_key=key, start=end - timedelta(days=29), end=end)["points"]
    )
    points["label"] = points["date"].map(short_day)
    st.altair_chart(charts.gap_lines(points), width="stretch")


def search_page() -> None:
    st.title("Tìm kiếm")
    query = st.text_input("Từ khóa", placeholder="ví dụ: giá xăng", key="search_q")
    columns = st.columns(4)
    source = source_filter(columns[0], "search_source")
    moods = {ANY: None, **{label: value for value, label in charts.SENTIMENT.items()}}
    mood = moods[columns[1].selectbox("Cảm xúc", list(moods), key="search_mood")]
    sorts = {"Khớp nhất": "relevance", "Mới nhất": "newest"}
    sort = sorts[columns[2].selectbox("Sắp xếp", list(sorts), key="search_sort")]
    page = columns[3].number_input("Trang", 1, 100, 1, key="search_page")
    result = get("/search", q=query, source=source, sentiment=mood, sort=sort, page=page, size=20)
    if not result["total"]:
        st.info("Không tìm thấy tài liệu nào.")
        return
    cards = st.columns(4)
    cards[0].metric("Kết quả", number(result["total"]))
    for card, (value, label) in zip(cards[1:], charts.SENTIMENT.items(), strict=True):
        card.metric(label, number(result["by_sentiment"].get(value, 0)))
    for item in result["items"]:
        sentiment = item.get("sentiment") or {}
        with st.container(border=True):
            title = (
                item.get("title") or item.get("thread_title") or SOURCES.get(item["source"], item["source"])
            )
            body = item.get("summary") if item["source"] == "news_article" else item.get("content")
            # st.text không dịch Markdown/HTML, nên nội dung crawl không phá được giao diện.
            st.text(title)
            if body:
                st.text(body[:400] + ("…" if len(body) > 400 else ""))
            mood_name = charts.SENTIMENT.get(sentiment.get("label"), "Chưa chấm")
            score = sentiment.get("score")
            st.caption(
                f"{SOURCES.get(item['source'], item['source'])} · {item.get('site') or ''} · "
                f"{vn_time(item['event_time'])} · {mood_name}"
                + (f" {score:+.2f}" if score is not None else "")
            )
            if (item.get("url") or "").startswith(("http://", "https://")):
                st.link_button("Mở trang gốc", item["url"])


def status() -> None:
    meta = get("/meta")
    with st.sidebar:
        st.caption(f"Mốc T: {vn_time(meta['T'])}")
        last = meta["last_batch_date"]
        st.caption(f"Batch tới ngày: {short_day(last) if last else 'chưa chạy'}")
        st.caption(f"Real-time tới: {vn_time(meta['last_window_end'])}")


def main() -> None:
    st.set_page_config(page_title="VietPulse", page_icon=":material/monitoring:", layout="wide")
    page = st.navigation(
        [
            st.Page(timeline_page, title="Dòng thời gian", icon=":material/timeline:", url_path="timeline"),
            st.Page(topics_page, title="Chủ đề nóng", icon=":material/trending_up:", url_path="topics"),
            st.Page(gap_page, title="Báo chí và dư luận", icon=":material/compare_arrows:", url_path="gap"),
            st.Page(search_page, title="Tìm kiếm", icon=":material/search:", url_path="search"),
        ]
    )
    status()
    page.run()


if __name__ == "__main__":
    main()
