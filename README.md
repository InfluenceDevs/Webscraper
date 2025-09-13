# Async Web Scraper

A high-quality, production-ready, asynchronous web scraper built with Python.  
It’s fast, polite, configurable, and can scale from small crawls to large data collection tasks.  

Features:
- 🚀 **Asynchronous** — powered by `aiohttp` and `asyncio` for high concurrency.
- 🕊️ **Polite crawling** — respects `robots.txt`, rate limits, and random delays.
- 🔍 **Smart link discovery** — auto-extracts links and follows them.
- 🎭 **Optional JS rendering** — Playwright integration for modern, dynamic sites.
- 📦 **Output formats** — saves results as JSON Lines and CSV.
- 🛡️ **Retries & backoff** — resilient against timeouts and server errors.
- 🧭 **Domain restrictions** — stay within target sites.
- 🧾 **Structured parsing** — extracts title, metadata, and a text preview.
- 📊 **Logging & stats** — detailed progress, errors, and summary.

---

## Installation

```bash
git clone https://github.com/influencesdev/webscraper.git
cd webscraper
pip install -r requirements.txt
````

Requirements:

* Python 3.9+
* aiohttp
* aiofiles
* beautifulsoup4
* lxml
* playwright *(optional, for JS rendering)*

To enable Playwright:

```bash
pip install playwright
playwright install
```

---

## Usage

Basic crawl:

```bash
python scraper.py --start https://example.com
```

Limit pages:

```bash
python scraper.py --start https://example.com --max-pages 100
```

Restrict to domains:

```bash
python scraper.py --start https://example.com --domains example.com
```

Crawl with concurrency:

```bash
python scraper.py --start https://example.com --concurrency 20
```

Enable JS rendering:

```bash
python scraper.py --start https://example.com --render
```

Full options:

```bash
python scraper.py --help
```

---

## Output

Results are stored in the `output/` directory:

* `results.jsonl` — newline-delimited JSON
* `results.csv` — structured tabular format

Each record includes:

```json
{
  "url": "https://example.com/page",
  "title": "Example Title",
  "text_preview": "First 2000 chars of visible text...",
  "meta": { "description": "meta description...", "og:title": "OpenGraph title..." },
  "scraped_at": "2025-09-13T14:00:00Z"
}
```

---

## Example Run

```bash
python scraper.py \
  --start https://example.com \
  --domains example.com \
  --concurrency 8 \
  --rate 1.5 \
  --max-pages 50
```

---

## Notes

* Be respectful when scraping. Follow target sites’ `robots.txt` and terms of service.
* For heavy crawls, adjust `--rate` to avoid overwhelming servers.
* JS rendering (`--render`) is slower and heavier; use only when needed.

---

## License

MIT License

