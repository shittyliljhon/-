from __future__ import annotations

import asyncio

from imgspider.parser import parse_image_urls
from imgspider.storage import make_file_name
from imgspider.robots import RobotsCache


def test_parse_image_urls_resolves_absolute():
    html = """
    <html><body>
    <img src="/images/a.jpg" />
    <img srcset="/img/large.jpg 2x, /img/small.jpg 1x" />
    </body></html>
    """
    urls = parse_image_urls(html, "https://example.com/page", True)
    assert "https://example.com/images/a.jpg" in urls
    assert urls[1] == "https://example.com/img/large.jpg"


def test_make_file_name_uses_hash_prefix():
    file_name, _ = make_file_name("https://example.com/path/photo.png", "abcd1234efgh", "photo.png")
    assert file_name.startswith("example.com/")
    assert "abcd1234ef" in file_name


def test_robots_disallow_rule():
    class FakeResponse:
        status = 200
        headers = {}

        def __init__(self, text: str) -> None:
            self._text = text

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def text(self):
            return self._text

    class FakeSession:
        def __init__(self, text: str) -> None:
            self._text = text

        def get(self, url: str, timeout: int = 30):  # type: ignore[override]
            return FakeResponse(self._text)

    async def run() -> bool:
        robots = RobotsCache(ttl=60)
        session = FakeSession("User-agent: *\nDisallow: /private")
        return await robots.allowed(session, "imgspider", "https://example.com/private/photo.jpg")

    allowed = asyncio.run(run())
    assert allowed is False
