from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Dict
from urllib.parse import urlparse

import aiohttp

logger = logging.getLogger(__name__)


@dataclass
class RobotsRule:
    fetched_at: float
    ttl: int
    parser: "RobotsParser"


class RobotsParser:
    def __init__(self, text: str) -> None:
        from urllib.robotparser import RobotFileParser

        self._parser = RobotFileParser()
        self._parser.parse(text.splitlines())

    def allowed(self, user_agent: str, url: str) -> bool:
        return self._parser.can_fetch(user_agent, url)


class RobotsCache:
    def __init__(self, ttl: int) -> None:
        self.ttl = ttl
        self._rules: Dict[str, RobotsRule] = {}
        self._lock = asyncio.Lock()

    async def allowed(self, session: aiohttp.ClientSession, user_agent: str, url: str) -> bool:
        parsed = urlparse(url)
        key = f"{parsed.scheme}://{parsed.netloc}"
        async with self._lock:
            rule = self._rules.get(key)
            now = asyncio.get_running_loop().time()
            if rule and now - rule.fetched_at < rule.ttl:
                return rule.parser.allowed(user_agent, url)

        robots_url = f"{key}/robots.txt"
        try:
            async with session.get(robots_url, timeout=30) as resp:
                if resp.status >= 400:
                    logger.info("No robots.txt or inaccessible for %s (status %s)", robots_url, resp.status)
                    parser = RobotsParser("User-agent: *\nAllow: /")
                else:
                    text = await resp.text()
                    parser = RobotsParser(text)
        except aiohttp.ClientError as exc:
            logger.warning("Failed to fetch robots.txt from %s: %s", robots_url, exc)
            parser = RobotsParser("User-agent: *\nAllow: /")

        async with self._lock:
            self._rules[key] = RobotsRule(asyncio.get_running_loop().time(), self.ttl, parser)
        return parser.allowed(user_agent, url)


__all__ = ["RobotsCache"]
