"""Thu dữ liệu quá khứ (M3.5) ra file JSONL, sau đó nạp vào topic raw.backfill. Không cần cụm.

Chạy được trên Windows và Linux, chỉ cần `pip install requests beautifulsoup4`. Chạy từ thư mục gốc repo:

    python -m crawlers.backfill crawl --site vnexpress --since 2026-11-13 --until 2026-12-12 --out backfill
    python -m crawlers.backfill crawl --site tuoitre   --since 2026-11-13 --until 2026-12-12 --out backfill
    python -m crawlers.backfill stats  --out backfill
    python -m crawlers.backfill export --out backfill > backfill.tsv   # khóa<TAB>envelope cho Kafka

- VnExpress: trang "tin theo ngày" của 6 chuyên mục; mỗi ngày là một đơn vị, mới nhất làm trước.
- Tuổi Trẻ: trang phân trang của 6 chuyên mục; id bài chứa ngày đăng nên biết khi nào dừng.
- Bình luận lấy bằng đúng API công khai mà crawler real-time dùng.
- VOZ không có ở đây: từ 12/12/2026 VOZ chặn bot bằng thử thách Cloudflare, và công cụ này không vượt chặn.

Mỗi đơn vị ghi vào `<out>/<site>/<đơn vị>.jsonl.part` rồi đổi tên khi xong; chạy lại sẽ bỏ qua đơn vị đã xong.
Giãn cách tối thiểu 3 giây mỗi host (docs/m1.5-nguon-du-lieu.md). Bị chặn (HTTP 403/429) thì dừng hẳn.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import requests
from bs4 import BeautifulSoup

from common.envelope import EnvelopeError, kafka_key, validate_envelope
from crawlers import news
from crawlers.base import FeedItem, PoliteSession

CATEGORIES = news._CATEGORIES
VNE_CATEGORY_IDS = {
    "thoi-su": 1001005,
    "the-gioi": 1001002,
    "kinh-doanh": 1003159,
    "phap-luat": 1001007,
    "giao-duc": 1003497,
    "suc-khoe": 1003750,
}
_VNE_ARTICLE = re.compile(r"^https://vnexpress\.net/[a-z0-9-]+-\d{7}\.html$")
_TT_ARTICLE = re.compile(r"^/[a-z0-9-]+-(\d{18})\.htm$")
_TT_SITEMAP = re.compile(
    r"^https://tuoitre\.vn/StaticSitemaps/sitemaps-(\d{4})-(\d{1,2})-(\d{1,2})-(\d{1,2})\.xml$"
)
_TT_SITEMAP_URL = re.compile(r"^https://tuoitre\.vn/[a-z0-9-]+-\d{10,20}\.htm$")
_TT_TIMELINE_EPOCH = date(2026, 6, 17)
MAX_CONSECUTIVE_ERRORS = 25


class Blocked(RuntimeError):
    """Trang trả 403/429: dừng hẳn, không thử lách."""


@dataclass
class Listed:
    url: str
    category: str


def vn_day(value: datetime) -> date:
    return value.astimezone(news.VN_TZ).date()


def meta_content(soup: BeautifulSoup, prop: str) -> str:
    tag = soup.find("meta", attrs={"property": prop}) or soup.find("meta", attrs={"name": prop})
    return (tag.get("content") or "").strip() if tag else ""


def article_record(session: PoliteSession, site: str, listed: Listed) -> dict[str, Any] | None:
    """Đọc trang bài; tiêu đề và tóm tắt lấy từ thẻ og: vì trang lưu trữ không có RSS."""
    html = session.get(listed.url).text
    body, published = news.parse_article_page(html, news.SITES[site].body_selector)
    if published is None:
        return None
    soup = BeautifulSoup(html, "html.parser")
    category = listed.category
    if not category:
        crumb = soup.select_one(".bread-crumbs a[href], .detail-cate a[href], .category-name a[href]")
        href = (crumb.get("href") or "").strip("/") if crumb else ""
        category = href.split("/", 1)[0].removesuffix(".htm") or "news"
    item = FeedItem(
        title=meta_content(soup, "og:title"),
        link=listed.url,
        summary=meta_content(soup, "og:description"),
        published=published,
    )
    ref = news.ArticleRef(site, news.article_id(listed.url), listed.url, category, item)
    return news.article_envelope(ref, body, published)


def list_vnexpress_day(session: PoliteSession, day: date) -> list[Listed]:
    start = int(datetime(day.year, day.month, day.day, tzinfo=news.VN_TZ).timestamp())
    found: dict[str, Listed] = {}
    for category in CATEGORIES:
        cate = VNE_CATEGORY_IDS[category]
        url = (
            f"https://vnexpress.net/category/day/cateid/{cate}"
            f"/fromdate/{start}/todate/{start + 86399}/allcate/{cate}"
        )
        soup = BeautifulSoup(session.get(url).text, "html.parser")
        links = [a["href"] for a in soup.select(".title-news a[href]")] or [
            a["href"] for a in soup.select("a[href]")
        ]
        for link in links:
            link = link.split("?")[0].split("#")[0]
            if _VNE_ARTICLE.match(link):
                found.setdefault(news.article_id(link), Listed(link, category))
    return list(found.values())


def tuoitre_day(article_id: str) -> date:
    """Id bài Tuổi Trẻ dạng 100 + yymmddHHMMSS + 3 số, hoặc yyyymmddHHMMSS + 1..3 số (trước 17/06/2026)."""
    if len(article_id) == 18 and article_id.startswith("100"):
        return date(2000 + int(article_id[3:5]), int(article_id[5:7]), int(article_id[7:9]))
    if 15 <= len(article_id) <= 17 and article_id.startswith(("19", "20")):
        return date(int(article_id[:4]), int(article_id[4:6]), int(article_id[6:8]))
    raise ValueError(f"không đọc được ngày từ id Tuổi Trẻ: {article_id}")


_SITEMAP_NS = {"sm": "http://www.sitemaps.org/schemas/sitemap/0.9"}


def list_tuoitre_sitemaps(
    session: PoliteSession, since: date, until: date
) -> list[tuple[str, str, date, date]]:
    """Đọc `sitemaps/index.rss` (trong robots.txt) để lấy các sitemap 5 ngày giao với [since, until]."""
    xml = session.get("https://tuoitre.vn/sitemaps/index.rss").text.lstrip("\ufeff").strip()
    root = ET.fromstring(xml)
    selected: list[tuple[str, str, date, date]] = []
    for node in root.iter():
        if not (node.tag == "loc" or node.tag.endswith("}loc")):
            continue
        loc = (node.text or "").strip()
        match = _TT_SITEMAP.match(loc)
        if not match:
            continue
        year, month, d1, d2 = (int(g) for g in match.groups())
        try:
            start, end = date(year, month, d1), date(year, month, d2)
        except ValueError:
            continue
        if end < since or start > until:
            continue
        unit = f"sitemap-{year:04d}-{month:02d}-{d1:02d}-{d2:02d}"
        selected.append((unit, loc, start, end))
    selected.sort(key=lambda item: (item[3], item[2]), reverse=True)
    return selected


def list_tuoitre_sitemap_items(
    session: PoliteSession, sitemap_url: str, since: date, until: date
) -> list[Listed]:
    xml = session.get(sitemap_url).text.lstrip("\ufeff").strip()
    root = ET.fromstring(xml)
    found: dict[str, Listed] = {}
    for node in root.findall("sm:url", _SITEMAP_NS):
        loc = (node.findtext("sm:loc", "", _SITEMAP_NS) or "").strip()
        if not _TT_SITEMAP_URL.match(loc):
            continue
        aid = news.article_id(loc)
        try:
            day = tuoitre_day(aid)
        except ValueError:
            lastmod = (node.findtext("sm:lastmod", "", _SITEMAP_NS) or "").strip()
            try:
                day = vn_day(datetime.fromisoformat(lastmod))
            except ValueError:
                continue
        if since <= day <= until:
            found.setdefault(aid, Listed(loc, ""))
    return list(found.values())


def tuoitre_zone(session: PoliteSession, category: str) -> str:
    """Mã chuyên mục (zoneId) nằm trong thẻ ẩn `hdZoneId` của trang chuyên mục."""
    soup = BeautifulSoup(session.get(f"https://tuoitre.vn/{category}.htm").text, "html.parser")
    tag = soup.find("input", id="hdZoneId")
    if tag is None or not (tag.get("value") or "").isdigit():
        raise ValueError(f"không thấy hdZoneId của chuyên mục {category}")
    return tag["value"]


def list_tuoitre_page(
    session: PoliteSession, category: str, zone: str, page: int
) -> list[tuple[Listed, date]]:
    """Một trang danh sách bài theo thứ tự thời gian.

    `/{category}/trang-N.htm` luôn trả về trang đầu, nên dùng đường dẫn mà nút "Xem thêm" gọi:
    `/timeline/{zoneId}/trang-N.htm`.
    """
    url = f"https://tuoitre.vn/timeline/{zone}/trang-{page}.htm"
    found: dict[str, tuple[Listed, date]] = {}
    for anchor in BeautifulSoup(session.get(url).text, "html.parser").select("a[href]"):
        match = _TT_ARTICLE.match(anchor["href"])
        if match:
            try:
                day = tuoitre_day(match.group(1))
            except ValueError:
                continue
            found.setdefault(match.group(1), (Listed("https://tuoitre.vn" + anchor["href"], category), day))
    return list(found.values())


class Writer:
    """Ghi một đơn vị ra .part; chỉ đổi tên thành .jsonl khi xong, nên dừng giữa chừng không để file dở."""

    def __init__(self, folder: Path, unit: str) -> None:
        self.final = folder / f"{unit}.jsonl"
        self.part = folder / f"{unit}.jsonl.part"
        self.file = self.part.open("w", encoding="utf-8", newline="\n")
        self.count = 0

    def write(self, records) -> None:
        for record in records:
            self.file.write(json.dumps(record, ensure_ascii=False) + "\n")
            self.count += 1

    def commit(self) -> None:
        self.file.close()
        for delay in (0.1, 0.5, None):
            try:
                self.part.replace(self.final)
                break
            except PermissionError:
                if delay is None:
                    raise
                time.sleep(delay)

    def abort(self) -> None:
        self.file.close()


class Crawler:
    def __init__(self, site: str, out: Path, interval: float, comments: bool, log=print) -> None:
        self.site = site
        self.folder = out / site
        self.folder.mkdir(parents=True, exist_ok=True)
        self.session = PoliteSession(min_interval=interval)
        self.comments = comments
        self.log = log
        self.errors = 0
        self.seen = self._seen_articles()

    def _seen_articles(self) -> set[str]:
        seen = set()
        for path in self.folder.glob("*.jsonl"):
            with path.open(encoding="utf-8") as file:
                for line in file:
                    if '"source": "news_article"' in line:
                        seen.add(json.loads(line)["record_id"])
        return seen

    def done(self, unit: str) -> bool:
        return (self.folder / f"{unit}.jsonl").exists()

    def call(self, function, *args):
        """Gọi một request; lỗi lẻ thì bỏ qua bài đó, bị chặn hoặc lỗi liên tiếp thì dừng."""
        try:
            result = function(*args)
        except requests.HTTPError as error:
            status = error.response.status_code if error.response is not None else 0
            if status in (403, 429):
                raise Blocked(f"{self.site} trả HTTP {status}: dừng lại, thử lại sau vài giờ") from error
            return self._failed(error)
        except (
            requests.RequestException,
            PermissionError,
            ValueError,
            KeyError,
            TypeError,
            AttributeError,
        ) as error:
            return self._failed(error)
        self.errors = 0
        return result

    def _failed(self, error):
        self.errors += 1
        self.log(f"  bỏ qua: {type(error).__name__}: {str(error)[:120]}")
        if self.errors >= MAX_CONSECUTIVE_ERRORS:
            raise Blocked(f"{self.errors} lỗi liên tiếp ở {self.site}: dừng lại, kiểm tra mạng rồi chạy lại")
        return None

    def article_with_comments(self, listed: Listed, keep) -> list[dict[str, Any]]:
        record_id = f"{self.site}:{news.article_id(listed.url)}"
        if record_id in self.seen:
            return []
        record = self.call(article_record, self.session, self.site, listed)
        if record is None:
            return []
        if not keep(datetime.fromisoformat(record["event_time"].replace("Z", "+00:00"))):
            return []
        self.seen.add(record_id)
        records = [record]
        if self.comments:
            fetched = self.call(
                news.COMMENT_FETCHERS[self.site], self.session, record["payload"]["article_id"]
            )
            records.extend(fetched or [])
        return records

    def crawl_vnexpress(self, since: date, until: date) -> None:
        day = until
        while day >= since:
            unit = day.isoformat()
            if not self.done(unit):
                listed = self.call(list_vnexpress_day, self.session, day) or []
                self.log(f"{self.site} {unit}: {len(listed)} bài trong danh sách")
                writer = Writer(self.folder, unit)
                try:
                    for number, item in enumerate(listed, 1):
                        writer.write(self.article_with_comments(item, lambda t, d=day: vn_day(t) == d))
                        if number % 20 == 0:
                            self.log(f"  {number}/{len(listed)} bài, {writer.count} bản ghi")
                except BaseException:
                    writer.abort()
                    raise
                writer.commit()
                self.log(f"{self.site} {unit}: xong, {writer.count} bản ghi")
            day -= timedelta(days=1)

    def crawl_tuoitre(self, since: date, until: date, max_pages: int) -> None:
        if until >= _TT_TIMELINE_EPOCH:
            for category in CATEGORIES:
                zone = self.call(tuoitre_zone, self.session, category)
                if zone is None:
                    continue
                previous: set[str] = set()
                for page in range(1, max_pages + 1):
                    # Tiền tố "t" để không trùng tên với các file của bản cũ (phân trang sai, toàn 0 bản ghi).
                    unit = f"{category}-t{page:04d}"
                    if self.done(unit):
                        continue
                    listed = self.call(list_tuoitre_page, self.session, category, zone, page)
                    if listed is None:
                        continue
                    ids = {item.url for item, _ in listed}
                    if ids and ids == previous:
                        self.log(f"{self.site} {category}: trang {page} giống trang trước, dừng chuyên mục")
                        break
                    previous = ids
                    days = [day for _, day in listed]
                    older = sum(day < since for day in days)
                    newest = max(days).isoformat() if days else "-"
                    if all(day > until for day in days) and days:
                        self.log(f"{self.site} {unit} (bài cũ nhất {min(days)}): mới hơn --until, bỏ qua")
                        continue
                    wanted = [item for item, day in listed if since <= day <= until]
                    writer = Writer(self.folder, unit)
                    try:
                        for item in wanted:
                            writer.write(
                                self.article_with_comments(item, lambda t: since <= vn_day(t) <= until)
                            )
                    except BaseException:
                        writer.abort()
                        raise
                    writer.commit()
                    oldest = min(days).isoformat() if days else "-"
                    self.log(f"{self.site} {unit} ({oldest} → {newest}): {writer.count} bản ghi")
                    # Đa số bài trên trang đã cũ hơn `since`: sang chuyên mục sau.
                    if not days or older >= 0.8 * len(days):
                        break
        if since < _TT_TIMELINE_EPOCH:
            self.crawl_tuoitre_sitemaps(since, min(until, _TT_TIMELINE_EPOCH - timedelta(days=1)))

    def crawl_tuoitre_sitemaps(self, since: date, until: date) -> None:
        if since > until:
            return
        sitemaps = self.call(list_tuoitre_sitemaps, self.session, since, until) or []
        for unit, sitemap_url, start, end in sitemaps:
            if self.done(unit):
                continue
            listed = self.call(list_tuoitre_sitemap_items, self.session, sitemap_url, since, until)
            if listed is None:
                continue
            self.log(f"{self.site} {unit} ({start} → {end}): {len(listed)} bài trong sitemap")
            writer = Writer(self.folder, unit)
            try:
                for number, item in enumerate(listed, 1):
                    writer.write(self.article_with_comments(item, lambda t: since <= vn_day(t) <= until))
                    if number % 50 == 0:
                        self.log(f"  {unit}: {number}/{len(listed)} bài, {writer.count} bản ghi")
            except BaseException:
                writer.abort()
                raise
            writer.commit()
            self.log(f"{self.site} {unit}: xong, {writer.count} bản ghi")


def iter_records(out: Path):
    for path in sorted(out.glob("*/*.jsonl")):
        with path.open(encoding="utf-8") as file:
            for line in file:
                if line.strip():
                    yield json.loads(line)


def export(out: Path, stream) -> dict[str, int]:
    """Ghi `khóa<TAB>envelope` mỗi dòng; bỏ bản ghi sai hợp đồng, bản trùng giữ ingest_time mới nhất."""
    latest: dict[str, dict] = {}
    invalid = 0
    for record in iter_records(out):
        try:
            validate_envelope(record)
        except (EnvelopeError, ValueError):
            invalid += 1
            continue
        if record["record_id"].startswith("replay:"):
            invalid += 1
            continue
        key = kafka_key(record)
        if key not in latest or record["ingest_time"] > latest[key]["ingest_time"]:
            latest[key] = record
    for key, record in latest.items():
        stream.write(f"{key}\t{json.dumps(record, ensure_ascii=False)}\n")
    return {"exported": len(latest), "invalid": invalid}


def stats(out: Path) -> dict[str, Any]:
    by_source: dict[str, int] = {}
    days: dict[str, int] = {}
    for record in iter_records(out):
        try:
            validate_envelope(record)
        except (EnvelopeError, ValueError):
            continue
        by_source[record["source"]] = by_source.get(record["source"], 0) + 1
        day = vn_day(datetime.fromisoformat(record["event_time"].replace("Z", "+00:00"))).isoformat()
        days[day] = days.get(day, 0) + 1
    return {
        "records": sum(by_source.values()),
        "by_source": by_source,
        "first_day": min(days) if days else None,
        "last_day": max(days) if days else None,
        "days": len(days),
        "unfinished_units": len(list(out.glob("*/*.jsonl.part"))),
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    commands = parser.add_subparsers(dest="command", required=True)
    crawl = commands.add_parser("crawl", help="thu dữ liệu một trang ra file")
    crawl.add_argument("--site", choices=("vnexpress", "tuoitre", "voz"), required=True)
    crawl.add_argument("--since", type=date.fromisoformat, required=True, help="ngày đầu, giờ Việt Nam")
    crawl.add_argument(
        "--until", type=date.fromisoformat, default=date.today(), help="ngày cuối, tính cả ngày này"
    )
    crawl.add_argument("--out", type=Path, default=Path("backfill"))
    crawl.add_argument("--interval", type=float, default=3.0, help="giây giữa hai request tới cùng một host")
    crawl.add_argument("--no-comments", action="store_true")
    crawl.add_argument("--max-pages", type=int, default=400, help="Tuổi Trẻ: số trang tối đa mỗi chuyên mục")
    for name, help_text in (("stats", "đếm bản ghi đã thu"), ("export", "in khóa<TAB>envelope để nạp Kafka")):
        command = commands.add_parser(name, help=help_text)
        command.add_argument("--out", type=Path, default=Path("backfill"))
    args = parser.parse_args(argv)
    # Console Windows có thể không dùng UTF-8: thay ký tự không in được thay vì dừng chương trình.
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(errors="backslashreplace")
    if args.command == "stats":
        print(json.dumps(stats(args.out), ensure_ascii=False, indent=2))
        return 0
    if args.command == "export":
        sys.stdout.reconfigure(encoding="utf-8", newline="\n")
        result = export(args.out, sys.stdout)
        print(json.dumps(result), file=sys.stderr)
        return 0
    if args.site == "voz":
        parser.error("VOZ đang chặn bot bằng thử thách Cloudflare; công cụ này không vượt chặn")
    if args.interval < 3 or args.since > args.until or args.max_pages < 1:
        parser.error("cần --interval >= 3, --since <= --until và --max-pages >= 1")
    crawler = Crawler(args.site, args.out, args.interval, not args.no_comments)
    started = time.monotonic()
    try:
        if args.site == "vnexpress":
            crawler.crawl_vnexpress(args.since, args.until)
        else:
            crawler.crawl_tuoitre(args.since, args.until, args.max_pages)
    except Blocked as error:
        print(f"DỪNG: {error}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("Đã dừng theo yêu cầu; chạy lại cùng lệnh để làm tiếp.", file=sys.stderr)
        return 130
    print(f"Xong sau {(time.monotonic() - started) / 60:.0f} phút.")
    print(json.dumps(stats(args.out), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
