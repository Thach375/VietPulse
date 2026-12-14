import io
import json
from datetime import UTC, date, datetime

import pytest
import requests

from common.envelope import make_envelope
from crawlers import backfill


def envelope(number, day=5, ingest="2026-12-06T00:00:00Z", source="news_article"):
    record = make_envelope(
        source,
        f"vnexpress:{number}",
        datetime(2026, 12, day, 3, tzinfo=UTC),
        {"site": "vnexpress", "article_id": str(number), "title": "t", "body": "b"},
    )
    record["ingest_time"] = ingest
    return record


def test_tuoitre_id_carries_publish_date():
    assert backfill.tuoitre_day("100261212191459682") == date(2026, 12, 12)
    assert backfill.tuoitre_day("20260615231558027") == date(2026, 6, 15)
    assert backfill.tuoitre_day("2026061519361761") == date(2026, 6, 15)
    assert backfill.tuoitre_day("202606151833127") == date(2026, 6, 15)


def test_export_dedupes_validates_and_writes_tab_separated_lines(tmp_path):
    folder = tmp_path / "vnexpress"
    folder.mkdir()
    rows = [
        envelope(1),
        envelope(1, ingest="2026-12-07T00:00:00Z"),
        envelope(2),
        {**envelope(3), "record_id": "replay:3"},
        {"source": "news_article"},
    ]
    (folder / "2026-12-05.jsonl").write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
    (folder / "2026-12-04.jsonl.part").write_text(json.dumps(envelope(9)) + "\n", encoding="utf-8")
    stream = io.StringIO()
    assert backfill.export(tmp_path, stream) == {"exported": 2, "invalid": 2}
    lines = dict(line.split("\t", 1) for line in stream.getvalue().splitlines())
    assert set(lines) == {"news_article:vnexpress:1", "news_article:vnexpress:2"}
    assert json.loads(lines["news_article:vnexpress:1"])["ingest_time"] == "2026-12-07T00:00:00Z"
    assert backfill.stats(tmp_path)["unfinished_units"] == 1


class FakeCrawler(backfill.Crawler):
    def __init__(self, out, pages, articles, fail=None):
        super().__init__("vnexpress", out, 3.0, comments=False, log=lambda *_: None)
        self.pages, self.articles, self.fail, self.requests = pages, articles, fail, 0

    def call(self, function, *args):
        self.requests += 1
        if self.fail and self.requests == self.fail:
            raise backfill.Blocked("blocked")
        if function is backfill.list_vnexpress_day:
            return self.pages.get(args[1], [])
        return self.articles[args[2].url]


def test_vnexpress_days_are_written_atomically_and_resumed(tmp_path):
    listed = [backfill.Listed(f"https://vnexpress.net/a-{n}.html", "thoi-su") for n in (1, 2, 3)]
    articles = {
        listed[0].url: envelope(1, day=5),
        listed[1].url: envelope(2, day=4),  # ngày khác: không được ghi vào đơn vị 05/12
        listed[2].url: envelope(3, day=4),
    }
    pages = {date(2026, 12, 5): listed[:2], date(2026, 12, 4): listed[1:]}
    crawler = FakeCrawler(tmp_path, pages, articles, fail=5)
    with pytest.raises(backfill.Blocked):
        crawler.crawl_vnexpress(date(2026, 12, 4), date(2026, 12, 5))
    folder = tmp_path / "vnexpress"
    assert [json.loads(line)["record_id"] for line in (folder / "2026-12-05.jsonl").open()] == ["vnexpress:1"]
    assert not (folder / "2026-12-04.jsonl").exists() and (folder / "2026-12-04.jsonl.part").exists()
    resumed = FakeCrawler(tmp_path, pages, articles)
    assert resumed.seen == {"vnexpress:1"}
    resumed.crawl_vnexpress(date(2026, 12, 4), date(2026, 12, 5))
    ids = [json.loads(line)["record_id"] for line in (folder / "2026-12-04.jsonl").open()]
    assert ids == ["vnexpress:2", "vnexpress:3"]
    assert backfill.stats(tmp_path)["records"] == 3


def test_blocking_status_stops_instead_of_retrying(tmp_path):
    crawler = backfill.Crawler("vnexpress", tmp_path, 3.0, comments=False, log=lambda *_: None)
    response = requests.Response()
    response.status_code = 429

    def blocked():
        raise requests.HTTPError(response=response)

    with pytest.raises(backfill.Blocked, match="429"):
        crawler.call(blocked)
    assert crawler.call(lambda: (_ for _ in ()).throw(ValueError("parse"))) is None


def test_cli_refuses_voz_and_fast_intervals(tmp_path):
    with pytest.raises(SystemExit):
        backfill.main(["crawl", "--site", "voz", "--since", "2026-12-01", "--out", str(tmp_path)])
    with pytest.raises(SystemExit):
        backfill.main(
            [
                "crawl",
                "--site",
                "vnexpress",
                "--since",
                "2026-12-01",
                "--interval",
                "1",
                "--out",
                str(tmp_path),
            ]
        )


class FakeSession:
    def __init__(self, pages):
        self.pages, self.urls = pages, []

    def get(self, url):
        self.urls.append(url)
        response = requests.Response()
        response.status_code = 200
        response._content = self.pages[url].encode()
        response.encoding = "utf-8"
        return response


def tt_link(day, n):
    return f'<a href="/bai-{n}-100{day:%y%m%d}101010{n:03d}.htm">x</a>'


def test_tuoitre_lists_by_timeline_url_using_zone_id():
    session = FakeSession(
        {
            "https://tuoitre.vn/thoi-su.htm": '<input type="hidden" id="hdZoneId" value="3" />',
            "https://tuoitre.vn/timeline/3/trang-2.htm": tt_link(date(2026, 12, 3), 1)
            + tt_link(date(2026, 12, 2), 2)
            + '<a href="/video.htm">v</a>',
        }
    )
    zone = backfill.tuoitre_zone(session, "thoi-su")
    listed = backfill.list_tuoitre_page(session, "thoi-su", zone, 2)
    assert zone == "3"
    assert sorted(day for _, day in listed) == [date(2026, 12, 2), date(2026, 12, 3)]
    assert session.urls[-1] == "https://tuoitre.vn/timeline/3/trang-2.htm"


class TuoitreCrawler(backfill.Crawler):
    """Mọi trang danh sách trả cùng một kết quả, như khi phân trang không chạy."""

    def __init__(self, out):
        super().__init__("tuoitre", out, 3.0, comments=False, log=lambda *_: None)
        self.pages = 0

    def call(self, function, *args):
        if function is backfill.tuoitre_zone:
            return "3"
        if function is backfill.list_tuoitre_page:
            self.pages += 1
            listed = backfill.Listed(f"https://tuoitre.vn/a-{args[1]}.htm", args[1])
            return [(listed, date(2026, 12, 12))]
        return None


def test_tuoitre_stops_category_when_a_page_repeats(tmp_path):
    crawler = TuoitreCrawler(tmp_path)
    crawler.crawl_tuoitre(date(2026, 12, 1), date(2026, 12, 12), max_pages=400)
    assert crawler.pages == 2 * len(backfill.CATEGORIES)


def test_tuoitre_sitemap_filters_dates_and_extracts_urls():
    sitemap_url = "https://tuoitre.vn/StaticSitemaps/sitemaps-2026-6-16-20.xml"
    xml = """<?xml version="1.0" encoding="utf-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
  <url>
    <loc>https://tuoitre.vn/bai-cu-20260616215941746.htm</loc>
    <lastmod>2026-06-16T22:00+07:00</lastmod>
  </url>
  <url>
    <loc>https://tuoitre.vn/bai-ngan-202606151833127.htm</loc>
    <lastmod>2026-06-15T18:40+07:00</lastmod>
  </url>
  <url>
    <loc>https://tuoitre.vn/bai-moi-100260617233847364.htm</loc>
    <lastmod>2026-06-17T23:40+07:00</lastmod>
  </url>
</urlset>"""
    session = FakeSession({sitemap_url: xml})
    items = backfill.list_tuoitre_sitemap_items(
        session,
        sitemap_url,
        date(2026, 6, 16),
        date(2026, 6, 16),
    )
    assert [item.url for item in items] == ["https://tuoitre.vn/bai-cu-20260616215941746.htm"]
