from __future__ import annotations

import logging
from html.parser import HTMLParser
from typing import List, Tuple
from urllib.parse import urljoin

logger = logging.getLogger(__name__)

class ImgExtractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.images: List[Tuple[str | None, str | None]] = []

    def handle_starttag(self, tag: str, attrs):
        if tag.lower() != "img":
            return
        attr_dict = {k.lower(): v for k, v in attrs}
        src = attr_dict.get("src")
        srcset = attr_dict.get("srcset")
        self.images.append((src, srcset))


def parse_image_urls(html: str, base_url: str, prefer_largest: bool = True) -> List[str]:
    parser = ImgExtractor()
    parser.feed(html)
    results: List[str] = []
    for src, srcset in parser.images:
        if srcset:
            url = pick_from_srcset(srcset, base_url, prefer_largest)
            if url:
                results.append(url)
                continue
        if src:
            results.append(urljoin(base_url, src))
    return results


def pick_from_srcset(srcset: str, base_url: str, prefer_largest: bool) -> str | None:
    candidates: List[Tuple[float, str]] = []
    for part in srcset.split(","):
        chunk = part.strip()
        if not chunk:
            continue
        if " " in chunk:
            url, size = chunk.rsplit(" ", 1)
            try:
                if size.endswith("w"):
                    weight = float(size[:-1])
                elif size.endswith("x"):
                    weight = float(size[:-1])
                else:
                    weight = 0.0
            except ValueError:
                weight = 0.0
        else:
            url = chunk
            weight = 0.0
        candidates.append((weight, urljoin(base_url, url)))
    if not candidates:
        return None
    candidates.sort(key=lambda x: x[0], reverse=prefer_largest)
    return candidates[0][1]


__all__ = ["parse_image_urls", "pick_from_srcset"]
