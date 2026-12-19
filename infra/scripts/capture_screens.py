"""Chụp màn hình Grafana và dashboard Streamlit trên cụm để làm bằng chứng cho báo cáo.

Chạy trên node 4 (cần Chromium và kubectl đọc được secret grafana-admin):

    DISABLE_HTTP2=true ~/.venvs/vietpulse/bin/python infra/scripts/capture_screens.py docs/evidence
    DISABLE_HTTP2=true ~/.venvs/vietpulse/bin/python infra/scripts/capture_screens.py docs/evidence topics gap

Không ghi tên trang thì chụp tất cả: grafana, timeline, topics, gap, search. Mật khẩu Grafana chỉ dùng
để lấy cookie phiên đăng nhập, không in ra.
"""

import argparse
import asyncio
import base64
import itertools
import json
import os
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

import httpx
import websockets

PORT = 9333


def pages(host: str, grafana_range: str, grafana_to: str = "now") -> dict[str, tuple[str, str, int, int]]:
    """Tên → (file, URL, chiều cao, số giây chờ trang tải)."""
    grafana = f"http://{host}:30300/d/vietpulse?orgId=1&from={grafana_range}&to={grafana_to}&kiosk"
    return {
        "grafana": ("grafana-k3s.png", grafana, 1500, 25),
        "timeline": ("dashboard-k3s-timeline.png", f"http://{host}/", 1300, 30),
        "topics": ("dashboard-k3s-topics.png", f"http://{host}/topics", 1300, 25),
        "gap": ("dashboard-k3s-gap.png", f"http://{host}/gap", 1300, 25),
        "search": ("dashboard-k3s-search.png", f"http://{host}/search", 1300, 25),
    }


def grafana_session(host: str) -> str:
    env = {**os.environ, "DISABLE_HTTP2": "true"}
    encoded = subprocess.run(
        ["kubectl", "-n", "monitoring", "get", "secret", "grafana-admin", "-o", "jsonpath={.data.password}"],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    ).stdout
    password = base64.b64decode(encoded).decode()
    login = {"user": "admin", "password": password}
    response = httpx.post(f"http://{host}:30300/login", json=login, timeout=30)
    response.raise_for_status()
    return response.cookies["grafana_session"]


def find_chromium() -> str:
    for name in ("chromium", "chromium-browser", "google-chrome", "google-chrome-stable"):
        if path := shutil.which(name):
            return path
    raise SystemExit("không tìm thấy Chromium")


async def capture(args) -> None:
    args.out.mkdir(parents=True, exist_ok=True)
    chromium = find_chromium()
    # Chromium bản snap không đọc được thư mục ẩn trong home hay /tmp của máy.
    if chromium.startswith("/snap/"):
        profile = Path.home() / "snap" / "chromium" / "common" / "vietpulse-capture"
    else:
        profile = Path(tempfile.mkdtemp(prefix="vietpulse-capture-"))
    profile.mkdir(parents=True, exist_ok=True)
    targets = pages(args.host, args.grafana_range, args.grafana_to)
    wanted = args.pages or list(targets)
    session = grafana_session(args.host) if "grafana" in wanted else ""
    browser = subprocess.Popen(
        [
            chromium,
            "--headless=new",
            "--no-sandbox",
            "--disable-gpu",
            "--hide-scrollbars",
            f"--remote-debugging-port={PORT}",
            f"--user-data-dir={profile}",
            "about:blank",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(60):
            try:
                tabs = httpx.get(f"http://127.0.0.1:{PORT}/json", timeout=2).json()
                tab = next(t for t in tabs if t["type"] == "page")
                break
            except (httpx.HTTPError, StopIteration):
                time.sleep(1)
        else:
            raise SystemExit("Chromium không mở cổng DevTools")
        ids = itertools.count(1)
        # Không đọc sự kiện trong lúc chờ trang tải nên tắt ping và bỏ giới hạn hàng đợi.
        async with websockets.connect(
            tab["webSocketDebuggerUrl"], max_size=64 * 1024 * 1024, ping_interval=None, max_queue=None
        ) as ws:

            async def call(method, **params):
                message_id = next(ids)
                await ws.send(json.dumps({"id": message_id, "method": method, "params": params}))
                while True:
                    message = json.loads(await ws.recv())
                    if message.get("id") == message_id:
                        if "error" in message:
                            raise RuntimeError(f"{method}: {message['error']}")
                        return message.get("result", {})

            await call("Page.enable")
            if session:
                cookie = {"name": "grafana_session", "value": session, "domain": args.host, "path": "/"}
                await call("Network.setCookie", **cookie)
            for name in wanted:
                filename, url, height, wait = targets[name]
                await call(
                    "Emulation.setDeviceMetricsOverride",
                    width=1600,
                    height=height,
                    deviceScaleFactor=1,
                    mobile=False,
                )
                await call("Page.navigate", url=url)
                await asyncio.sleep(wait)
                if name == "search":
                    focus = "document.querySelector('input[type=text]').focus()"
                    await call("Runtime.evaluate", expression=focus)
                    await call("Input.insertText", text=args.query)
                    await call(
                        "Input.dispatchKeyEvent",
                        type="keyDown",
                        key="Enter",
                        code="Enter",
                        windowsVirtualKeyCode=13,
                        text="\r",
                    )
                    await call(
                        "Input.dispatchKeyEvent",
                        type="keyUp",
                        key="Enter",
                        code="Enter",
                        windowsVirtualKeyCode=13,
                    )
                    await asyncio.sleep(15)
                shot = await call("Page.captureScreenshot", format="png")
                (args.out / filename).write_bytes(base64.b64decode(shot["data"]))
                print(f"đã lưu {args.out / filename}", flush=True)
    finally:
        browser.terminate()


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("out", type=Path)
    parser.add_argument("pages", nargs="*", help="grafana, timeline, topics, gap, search")
    parser.add_argument("--host", default="172.28.145.31", help="IP node 1")
    parser.add_argument("--query", default="học sinh", help="từ khóa cho trang tìm kiếm")
    parser.add_argument("--grafana-range", default="now-90m", help="khoảng thời gian của Grafana")
    parser.add_argument("--grafana-to", default="now", help="mốc cuối của Grafana, ví dụ epoch mili giây")
    args = parser.parse_args()
    unknown = set(args.pages) - set(pages(args.host, args.grafana_range, args.grafana_to))
    if unknown:
        parser.error(f"không có trang {', '.join(sorted(unknown))}")
    asyncio.run(capture(args))


if __name__ == "__main__":
    main()
