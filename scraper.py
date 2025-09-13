#!/usr/bin/env python3
import argparse
import asyncio
import csv
import hashlib
import json
import logging
import os
import random
import re
import ssl
import sys
import time
import urllib.parse
from collections import deque
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple
import aiofiles
import aiohttp
from aiohttp import ClientResponse, ClientSession
from bs4 import BeautifulSoup
from urllib import robotparser

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 13_4) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/16.4 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_4 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Mobile/15E148 Safari/605.1.15",
]

DEFAULT_HEADERS = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Connection": "keep-alive",
}

DEFAULT_TIMEOUT = 30
MAX_RETRIES = 5
BACKOFF_BASE = 1.5

class PolitenessController:
    def __init__(self, rate_limit: float = 1.0):
        self.rate_limit = rate_limit
        self.host_timestamps: Dict[str, float] = {}

    async def wait(self, url: str):
        host = urllib.parse.urlparse(url).netloc
        now = time.monotonic()
        last = self.host_timestamps.get(host, 0)
        wait_for = max(0, self.rate_limit - (now - last))
        if wait_for:
            await asyncio.sleep(wait_for + random.uniform(0, 0.3))
        self.host_timestamps[host] = time.monotonic()

class Storage:
    def __init__(self, out_dir: str = "output"):
        self.out_dir = out_dir
        os.makedirs(self.out_dir, exist_ok=True)
        self.json_path = os.path.join(self.out_dir, "results.jsonl")
        self.csv_path = os.path.join(self.out_dir, "results.csv")
        self._csv_file = None
        self._csv_writer = None
        self._init_csv = False

    async def append(self, item: Dict[str, Any]):
        async with aiofiles.open(self.json_path, "a", encoding="utf-8") as f:
            await f.write(json.dumps(item, ensure_ascii=False) + "\n")
        if not self._init_csv:
            self._init_csv = True
            header = list(item.keys())
            async with aiofiles.open(self.csv_path, "w", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(await f.__aenter__(), fieldnames=header)
                writer.writeheader()
                writer.writerow(item)
                await f.__aexit__(None, None, None)
        else:
            async with aiofiles.open(self.csv_path, "a", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(await f.__aenter__(), fieldnames=list(item.keys()))
                writer.writerow(item)
                await f.__aexit__(None, None, None)

class Robots:
    def __init__(self):
        self.parsers: Dict[str, robotparser.RobotFileParser] = {}

    def allowed(self, url: str, agent: str = "*") -> bool:
        parsed = urllib.parse.urlparse(url)
        base = f"{parsed.scheme}://{parsed.netloc}"
        if base not in self.parsers:
            rp = robotparser.RobotFileParser()
            robots_txt = urllib.parse.urljoin(base, "/robots.txt")
            try:
                rp.set_url(robots_txt)
                rp.read()
            except Exception:
                rp = robotparser.RobotFileParser()
                rp.parse([])
            self.parsers[base] = rp
        return self.parsers[base].can_fetch(agent, url)

class Fingerprint:
    @staticmethod
    def url_hash(url: str) -> str:
        h = hashlib.sha256()
        h.update(url.encode("utf-8"))
        return h.hexdigest()

class LinkExtractor:
    @staticmethod
    def extract_links(base: str, html: str) -> List[str]:
        soup = BeautifulSoup(html, "lxml")
        anchors = soup.find_all("a", href=True)
        out = set()
        for a in anchors:
            href = a.get("href").strip()
            if href.startswith("mailto:") or href.startswith("javascript:"):
                continue
            joined = urllib.parse.urljoin(base, href)
            out.add(joined.split("#")[0])
        return list(out)

class Parser:
    @staticmethod
    def parse(html: str, url: str) -> Dict[str, Any]:
        soup = BeautifulSoup(html, "lxml")
        title = soup.title.string.strip() if soup.title and soup.title.string else ""
        metas = {m.get("name") or m.get("property") or "": m.get("content", "") for m in soup.find_all("meta") if m.get("content")}
        text = soup.get_text(separator="\n", strip=True)
        return {"url": url, "title": title, "text_preview": text[:2000], "meta": metas, "scraped_at": datetime.utcnow().isoformat() + "Z"}

class AsyncScraper:
    def __init__(
        self,
        start_urls: Iterable[str],
        concurrency: int = 10,
        max_pages: Optional[int] = None,
        rate_limit: float = 1.0,
        allowed_domains: Optional[Iterable[str]] = None,
        output_dir: str = "output",
        render_js: bool = False,
        session_headers: Optional[Dict[str, str]] = None,
        proxies: Optional[List[str]] = None,
        timeout: int = DEFAULT_TIMEOUT,
    ):
        self.queue = deque(start_urls)
        self.seen: Set[str] = set()
        self.session: Optional[ClientSession] = None
        self.concurrency = concurrency
        self.max_pages = max_pages
        self.polite = PolitenessController(rate_limit=rate_limit)
        self.robots = Robots()
        self.storage = Storage(output_dir)
        self.allowed_domains = set(allowed_domains) if allowed_domains else None
        self.render_js = render_js
        self.proxies = proxies or []
        self.timeout = timeout
        self.session_headers = session_headers or DEFAULT_HEADERS
        self.tasks_active = 0
        self.finished = asyncio.Event()
        self.stats = {"fetched": 0, "errors": 0}

    async def _create_session(self):
        conn = aiohttp.TCPConnector(limit=0, ssl=ssl.create_default_context())
        timeout = aiohttp.ClientTimeout(total=self.timeout)
        self.session = aiohttp.ClientSession(connector=conn, timeout=timeout, headers=self.session_headers)

    async def _close_session(self):
        if self.session:
            await self.session.close()

    async def _render_with_playwright(self, url: str) -> Optional[str]:
        try:
            from playwright.async_api import async_playwright
        except Exception:
            return None
        try:
            async with async_playwright() as p:
                browser = await p.chromium.launch()
                page = await browser.new_page()
                await page.goto(url, timeout=self.timeout * 1000)
                content = await page.content()
                await browser.close()
                return content
        except Exception:
            return None

    async def fetch(self, url: str) -> Tuple[Optional[str], Optional[ClientResponse]]:
        for attempt in range(1, MAX_RETRIES + 1):
            if not self.robots.allowed(url, agent="*"):
                return None, None
            await self.polite.wait(url)
            headers = {"User-Agent": random.choice(USER_AGENTS)}
            headers.update(self.session_headers)
            proxy = random.choice(self.proxies) if self.proxies else None
            try:
                async with self.session.get(url, headers=headers, proxy=proxy) as resp:
                    if resp.status >= 500:
                        raise aiohttp.ClientResponseError(request_info=resp.request_info, history=resp.history, status=resp.status)
                    ct = resp.headers.get("Content-Type", "")
                    if "text/html" in ct or "application/xhtml+xml" in ct or resp.status == 200:
                        text = await resp.text(errors="ignore")
                        return text, resp
                    else:
                        return None, resp
            except asyncio.TimeoutError:
                await asyncio.sleep(BACKOFF_BASE ** attempt)
            except aiohttp.ClientResponseError:
                await asyncio.sleep(BACKOFF_BASE ** attempt)
            except Exception:
                await asyncio.sleep(BACKOFF_BASE ** attempt)
        return None, None

    async def worker(self, semaphore: asyncio.Semaphore):
        async with semaphore:
            while True:
                try:
                    url = None
                    while self.queue:
                        candidate = self.queue.popleft()
                        h = Fingerprint.url_hash(candidate)
                        if h not in self.seen:
                            url = candidate
                            self.seen.add(h)
                            break
                    if not url:
                        return
                    if self.allowed_domains:
                        parsed = urllib.parse.urlparse(url)
                        if parsed.netloc not in self.allowed_domains:
                            continue
                    content, resp = await self.fetch(url)
                    if content is None:
                        self.stats["errors"] += 1
                        continue
                    if self.render_js:
                        rendered = await self._render_with_playwright(url)
                        if rendered:
                            content = rendered
                    parsed_item = Parser.parse(content, url)
                    await self.storage.append(parsed_item)
                    self.stats["fetched"] += 1
                    links = LinkExtractor.extract_links(url, content)
                    for l in links:
                        if self.max_pages and self.stats["fetched"] >= self.max_pages:
                            break
                        if l.startswith("mailto:") or l.startswith("javascript:"):
                            continue
                        if self.allowed_domains:
                            if urllib.parse.urlparse(l).netloc not in self.allowed_domains:
                                continue
                        if Fingerprint.url_hash(l) not in self.seen:
                            self.queue.append(l)
                    if self.max_pages and self.stats["fetched"] >= self.max_pages:
                        return
                except Exception:
                    self.stats["errors"] += 1
                    continue

    async def run(self):
        await self._create_session()
        sem = asyncio.Semaphore(self.concurrency)
        workers = [asyncio.create_task(self.worker(sem)) for _ in range(self.concurrency)]
        await asyncio.gather(*workers)
        await self._close_session()

def normalize_start_urls(urls: Iterable[str]) -> List[str]:
    out = []
    for u in urls:
        p = urllib.parse.urlparse(u)
        if not p.scheme:
            u = "http://" + u
        out.append(u)
    return out

def configure_logging(level: str = "INFO"):
    numeric = getattr(logging, level.upper(), logging.INFO)
    logging.basicConfig(
        level=numeric,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.StreamHandler(sys.stdout)],
    )

def parse_args():
    p = argparse.ArgumentParser(prog="async-scraper", description="High-quality async web scraper")
    p.add_argument("--start", "-s", nargs="+", required=True)
    p.add_argument("--concurrency", "-c", type=int, default=8)
    p.add_argument("--max-pages", type=int, default=None)
    p.add_argument("--rate", type=float, default=1.0)
    p.add_argument("--output", "-o", default="output")
    p.add_argument("--domains", "-d", nargs="*", default=None)
    p.add_argument("--render", action="store_true")
    p.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT)
    p.add_argument("--ua", nargs="*", default=None)
    p.add_argument("--proxies", nargs="*", default=None)
    p.add_argument("--log", default="INFO")
    return p.parse_args()

def main():
    args = parse_args()
    configure_logging(args.log)
    start = normalize_start_urls(args.start)
    allowed = set(args.domains) if args.domains else None
    headers = DEFAULT_HEADERS.copy()
    if args.ua:
        headers["User-Agent"] = random.choice(args.ua)
    scraper = AsyncScraper(
        start_urls=start,
        concurrency=args.concurrency,
        max_pages=args.max_pages,
        rate_limit=args.rate,
        allowed_domains=allowed,
        output_dir=args.output,
        render_js=args.render,
        session_headers=headers,
        proxies=args.proxies,
        timeout=args.timeout,
    )
    loop = asyncio.get_event_loop()
    try:
        loop.run_until_complete(scraper.run())
    finally:
        loop.run_until_complete(loop.shutdown_asyncgens())
    logging.getLogger().info("finished. fetched=%d errors=%d seen=%d", scraper.stats["fetched"], scraper.stats["errors"], len(scraper.seen))

if __name__ == "__main__":
    main()
