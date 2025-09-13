import asyncio
import pytest
from scraper import fetch, parse

@pytest.mark.asyncio
async def test_fetch():
    html = await fetch("https://example.com")
    assert "<title>" in html

def test_parse():
    html = "<html><head><title>Test</title></head><body>Hello</body></html>"
    result = parse(html, "https://example.com")
    assert result["title"] == "Test"
    assert "Hello" in result["text"]
