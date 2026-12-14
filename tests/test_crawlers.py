from datetime import datetime, timedelta

import pytest
import requests

from crawlers.base import PoliteSession, hash_user, parse_news_sitemap, parse_rss
from crawlers.news import (
    VN_TZ,
    article_id,
    parse_article_page,
    parse_tuoitre_comments,
    parse_vnexpress_comments,
)
from crawlers.sample import spark_lateness_min
from crawlers.voz import ThreadRef, parse_forum_page, parse_thread_page

_PUBLISHED = datetime(2026, 10, 24, 8, 0, tzinfo=VN_TZ)


def test_spark_lateness_uses_next_poll_after_comment_is_visible():
    written = _PUBLISHED + timedelta(hours=3)  # 11:00
    visible = written + timedelta(minutes=35)  # duyệt 11:35; 6 giờ đầu quét 15 phút/lần → thấy lúc 11:45
    assert spark_lateness_min(_PUBLISHED, written, visible) == 45


def test_spark_lateness_polls_hourly_after_six_hours_and_misses_after_last_poll():
    written = _PUBLISHED + timedelta(hours=10, minutes=10)  # sau 6 giờ quét mỗi giờ → thấy ở giờ thứ 11
    assert spark_lateness_min(_PUBLISHED, written, written) == 50
    too_late = _PUBLISHED + timedelta(hours=80)
    assert spark_lateness_min(_PUBLISHED, too_late, too_late) is None


RSS = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel>
  <item>
    <title>Tiêu đề A</title>
    <link>https://vnexpress.net/tieu-de-a-5133904.html</link>
    <description><![CDATA[<a href="x"><img src="y"/></a>Tóm tắt <b>A</b>]]></description>
    <pubDate>Sun, 18 Oct 2026 20:15:24 +0700</pubDate>
  </item>
</channel></rss>"""


def test_parse_rss_reads_items_with_timezone():
    [item] = parse_rss(RSS)
    assert item.title == "Tiêu đề A"
    assert item.summary == "Tóm tắt A"
    assert item.published.utcoffset().total_seconds() == 7 * 3600


def test_parse_rss_from_bytes_keeps_vietnamese_and_reads_us_dates():
    xml = (
        "<?xml version='1.0' encoding='UTF-8'?><rss><channel><item><title>Việt Nam</title>"
        "<link>https://tuoitre.vn/a-100261018182153684.htm</link>"
        "<pubDate>10/18/2026 8:21:00 PM</pubDate></item></channel></rss>"
    ).encode()
    [item] = parse_rss(xml, default_tz=VN_TZ)
    assert item.title == "Việt Nam"
    assert item.published.isoformat() == "2026-10-18T20:21:00+07:00"


def test_parse_rss_drops_naive_dates_without_default_tz():
    xml = (
        "<rss><channel><item><title>A</title><pubDate>10/18/2026 8:21:00 PM</pubDate></item></channel></rss>"
    )
    assert parse_rss(xml)[0].published is None


def test_parse_news_sitemap_reads_title_link_and_time():
    xml = b"""<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"
        xmlns:news="http://www.google.com/schemas/sitemap-news/0.9">
  <url>
    <loc>https://znews.vn/moi-lien-he-post1691710.html</loc>
    <news:news>
      <news:publication_date>2026-10-24T20:44:55+07:00</news:publication_date>
      <news:title><![CDATA[Moi lien he giua thanh cong va chi so IQ]]></news:title>
    </news:news>
  </url>
</urlset>"""
    [item] = parse_news_sitemap(xml)
    assert item.link == "https://znews.vn/moi-lien-he-post1691710.html"
    assert item.title == "Moi lien he giua thanh cong va chi so IQ"
    assert item.published.isoformat() == "2026-10-24T20:44:55+07:00"


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://vnexpress.net/viet-nam-bi-5136488.html", "5136488"),
        ("https://tienphong.vn/thu-khoa-post1888243.tpo", "1888243"),
        ("https://kenh14.vn/starbucks-215261024134013287.chn", "215261024134013287"),
        ("https://tuoitre.vn/sao-bong-chuyen-100261024194757437.htm", "100261024194757437"),
        ("https://doisongphapluat.com.vn/tong-bi-thu-a736336.html", "736336"),
    ],
)
def test_article_id_reads_numeric_id_from_url(url, expected):
    assert article_id(url) == expected


def test_article_id_falls_back_to_stable_hash():
    url = "https://example.vn/bai-viet-khong-co-so.html"
    assert article_id(url) == article_id(url + "?utm=x")
    assert len(article_id(url)) == 16


def test_parse_article_page_falls_back_to_json_ld_article_body():
    html = '<script type="application/ld+json">{"articleBody": "Đoạn \\u0031 <b>đậm</b>"}</script>'
    body, _ = parse_article_page(html)
    assert body == "Đoạn 1 đậm"


class _FakeResponse:
    def __init__(self, text="", status_code=200):
        self.status_code = status_code
        self.text = text
        self.headers = {"Content-Type": "text/xml; charset=utf-8"}

    def raise_for_status(self):
        pass


def test_get_retries_after_connection_reset(monkeypatch):
    session = PoliteSession(min_interval=0, retry_backoff=(0,))
    monkeypatch.setattr(session, "_allowed", lambda url: True)
    calls = []

    def flaky(url, timeout, **kwargs):
        calls.append(url)
        if len(calls) == 1:
            raise requests.ConnectionError("Remote end closed connection without response")
        return _FakeResponse("<rss/>")

    monkeypatch.setattr(session._http, "get", flaky)
    assert session.get("https://tuoitre.vn/rss/home.rss").status_code == 200
    assert len(calls) == 2


@pytest.mark.parametrize(
    ("robots", "allowed"),
    [
        ("User-agent: *\nAllow: /", True),
        ('<html><script>document.cookie="D1N=1";location.reload()</script></html>', False),
    ],
)
def test_robots_served_as_html_is_treated_as_disallow(monkeypatch, robots, allowed):
    session = PoliteSession(min_interval=0)
    monkeypatch.setattr(session._http, "get", lambda url, timeout: _FakeResponse(robots))
    assert session._allowed("https://laodong.vn/") is allowed


def test_parse_article_page_reads_body_and_published_time():
    html = """<script>{"datePublished": "2026-10-18T20:15:24+07:00"}</script>
    <article class="fck_detail"><p class="Normal">Đoạn 1</p><p class="Normal">Đoạn 2</p></article>"""
    body, published = parse_article_page(html, "article.fck_detail p.Normal")
    assert body == "Đoạn 1\nĐoạn 2"
    assert published.isoformat() == "2026-10-18T20:15:24+07:00"


def test_parse_vnexpress_comments():
    data = {
        "data": {
            "items": [
                {
                    "comment_id": 64790614,
                    "parent_id": 64790614,
                    "content": "Dòng 1<br />Dòng 2",
                    "creation_time": 1792332290,
                    "userid": 1048630107,
                    "full_name": "Không được lưu",
                    "userlike": 3,
                }
            ]
        }
    }
    [c] = parse_vnexpress_comments(data, "5133904")
    assert c["record_id"] == "vnexpress:64790614"
    assert c["event_time"] == "2026-10-18T14:04:50Z"
    assert c["payload"]["content"] == "Dòng 1 Dòng 2"
    assert "Không được lưu" not in str(c)
    assert c["payload"]["author_hash"] == hash_user("vnexpress", "1048630107")


def test_parse_tuoitre_comments_flattens_replies_and_converts_vn_time():
    items = [
        {
            "id": "a",
            "parent_id": "0",
            "content": "Gốc",
            "user_id": "u1",
            "likes": "9",
            "created_date": "2026-10-16T11:05:23.4734128",
            "published_date": "2026-10-16T11:54:15.166967",
            "child_comments": [
                {"id": "b", "parent_id": "a", "content": "Trả lời", "created_date": "2026-10-16T12:00:00"}
            ],
        }
    ]
    root, reply = parse_tuoitre_comments(items, "100261016093123076")
    assert root["event_time"] == "2026-10-16T04:05:23.473412Z"
    assert root["payload"]["published_time"] == "2026-10-16T04:54:15.166967Z"
    assert root["payload"]["parent_id"] is None
    assert reply["payload"]["parent_id"] == "a"


def test_parse_tuoitre_comments_skips_null_entries():
    items = [
        None,
        {
            "id": "a",
            "created_date": "2026-10-16T11:05:23",
            "child_comments": [None, {}],
        },
    ]
    [comment] = parse_tuoitre_comments(items, "100261016093123076")
    assert comment["record_id"] == "tuoitre:a"


FORUM_HTML = """
<div class="structItemContainer-group structItemContainer-group--sticky">
  <div class="structItem structItem--thread"><div class="structItem-title">
    <a href="/t/noi-quy.1110746/">Nội quy</a></div></div>
</div>
<div class="structItemContainer-group">
  <div class="structItem structItem--thread"><div class="structItem-title">
    <a href="/forums/-/prefix">Tin</a><a href="/t/tin-moi.1289885/">Tin mới</a></div></div>
</div>"""

THREAD_HTML = """
<article class="message message--post" data-author="thuyvan" data-content="post-37305761">
  <header class="message-attribution"><time class="u-dt" data-timestamp="1749553204"></time></header>
  <div class="bbWrapper"><blockquote>trích dẫn bài khác</blockquote>Nội dung chính</div>
</article>"""


def test_parse_forum_page_marks_sticky_threads():
    sticky, normal = parse_forum_page(FORUM_HTML)
    assert sticky.sticky and sticky.thread_id == "1110746"
    assert not normal.sticky and normal.title == "Tin mới"


def test_parse_thread_page_drops_quotes_and_hashes_author():
    thread = ThreadRef("1289885", "https://voz.vn/t/tin-moi.1289885/", "Tin mới", False)
    [post] = parse_thread_page(THREAD_HTML, thread, 33)
    assert post["record_id"] == "voz:37305761"
    assert post["event_time"] == "2025-06-10T11:00:04Z"
    assert post["payload"]["content"] == "Nội dung chính"
    assert "thuyvan" not in str(post)
