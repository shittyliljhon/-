from __future__ import annotations

import asyncio
import logging
import os
import time
from pathlib import Path
from typing import Iterable, Optional
from urllib.parse import urlparse

import aiohttp
from aiohttp import ClientError, ClientResponseError

from .config import Config
from .parser import parse_image_urls
from .rate_limiter import TokenBucket
from .robots import RobotsCache
from .storage import Manifest, ManifestEntry, make_file_name

logger = logging.getLogger(__name__)


class QPSMonitor:
    def __init__(self) -> None:
        self.count = 0
        self.start = time.monotonic()

    def mark(self) -> None:
        self.count += 1

    def qps(self) -> float:
        elapsed = time.monotonic() - self.start
        if elapsed <= 0:
            return 0.0
        return self.count / elapsed

    def reset(self) -> None:
        self.count = 0
        self.start = time.monotonic()


async def crawl(
    urls: Iterable[str],
    output_dir: Path,
    config: Config,
    s3_bucket: Optional[str] = None,
    proxy: Optional[str] = None,
) -> None:
    connector = aiohttp.TCPConnector(limit=config.max_concurrency * 2)
    timeout = aiohttp.ClientTimeout(
        total=config.total_timeout,
        sock_connect=config.connect_timeout,
        sock_read=config.read_timeout,
    )
    headers = {"User-Agent": config.user_agent}
    proxy_url = proxy or os.environ.get("HTTPS_PROXY") or os.environ.get("HTTP_PROXY")

    async with aiohttp.ClientSession(connector=connector, timeout=timeout, headers=headers) as session:
        robots = RobotsCache(config.robots_cache_ttl)
        manifest = Manifest(output_dir / "manifest.csv")
        manifest.open()
        rate_limiter = TokenBucket(config.rate_limit)
        qps_monitor = QPSMonitor()
        sem = asyncio.Semaphore(config.max_concurrency)
        last_qps_log = time.monotonic()

        async def handle_page(url: str) -> None:
            nonlocal last_qps_log
            if manifest.entries.get(url):
                logger.info("Skipping %s (already in manifest)", url)
                return
            await rate_limiter.acquire()
            qps_monitor.mark()
            async with sem:
                try:
                    allowed = await robots.allowed(session, config.user_agent, url)
                    if not allowed:
                        logger.warning("Blocked by robots.txt: %s", url)
                        manifest.add(
                            ManifestEntry(url=url, local_path="", status_code=0, file_size=0, sha256="")
                        )
                        return
                    async with session.get(url, proxy=proxy_url) as resp:
                        if resp.status >= 400:
                            logger.warning("Failed to fetch %s status=%s", url, resp.status)
                            manifest.add(
                                ManifestEntry(url=url, local_path="", status_code=resp.status, file_size=0, sha256="")
                            )
                            return
                        content_type = resp.headers.get("Content-Type", "")
                        if "text/html" not in content_type:
                            logger.info("Skipping non-HTML %s (%s)", url, content_type)
                            manifest.add(
                                ManifestEntry(url=url, local_path="", status_code=resp.status, file_size=0, sha256="")
                            )
                            return
                        html = await resp.text()
                except ClientError as exc:
                    logger.error("Error fetching %s: %s", url, exc)
                    manifest.add(
                        ManifestEntry(url=url, local_path="", status_code=0, file_size=0, sha256="")
                    )
                    return

            image_urls = parse_image_urls(html, url, config.prefer_largest_srcset)
            tasks = [
                download_image(
                    session,
                    robots,
                    img_url,
                    output_dir,
                    config,
                    manifest,
                    s3_bucket,
                    proxy_url,
                )
                for img_url in image_urls
            ]
            if tasks:
                await asyncio.gather(*tasks)

            now = time.monotonic()
            if now - last_qps_log >= config.qps_log_interval:
                logger.info("Average QPS: %.2f", qps_monitor.qps())
                qps_monitor.reset()
                last_qps_log = time.monotonic()

        await asyncio.gather(*(handle_page(url) for url in urls if url))

        manifest.close()


async def download_image(
    session: aiohttp.ClientSession,
    robots: RobotsCache,
    url: str,
    output_dir: Path,
    config: Config,
    manifest: Manifest,
    s3_bucket: Optional[str],
    proxy: Optional[str],
) -> None:
    parsed = urlparse(url)
    if config.allowed_domains and parsed.netloc not in config.allowed_domains:
        logger.debug("Skipping %s not in allowed domains", url)
        return
    if any(parsed.path.lower().endswith(ext.lower()) for ext in config.ignored_extensions):
        logger.debug("Skipping %s due to ignored extension", url)
        return
    if url in manifest.entries:
        logger.debug("Skipping %s already processed", url)
        return

    allowed = await robots.allowed(session, config.user_agent, url)
    if not allowed:
        logger.info("Robots disallow image %s", url)
        manifest.add(ManifestEntry(url=url, local_path="", status_code=0, file_size=0, sha256=""))
        return

    retries = config.retries
    backoff = config.backoff_base
    attempt = 0
    data: bytes | None = None
    status: int = 0

    while attempt < retries:
        attempt += 1
        try:
            async with session.get(url, proxy=proxy) as resp:
                status = resp.status
                if status in {429, 503}:
                    raise ClientResponseError(
                        request_info=resp.request_info,
                        history=resp.history,
                        status=status,
                        message="Rate limited",
                        headers=resp.headers,
                    )
                if status >= 400:
                    logger.warning("Failed to download %s status=%s", url, status)
                    manifest.add(
                        ManifestEntry(url=url, local_path="", status_code=status, file_size=0, sha256="")
                    )
                    return
                content_type = resp.headers.get("Content-Type", "")
                if not content_type.startswith("image/"):
                    logger.info("Skipping non-image %s content-type=%s", url, content_type)
                    manifest.add(
                        ManifestEntry(url=url, local_path="", status_code=status, file_size=0, sha256="")
                    )
                    return
                data = await resp.read()
        except ClientResponseError as exc:
            if attempt < retries:
                delay = backoff ** attempt
                logger.info("Retrying %s after %ss due to %s", url, delay, exc.status)
                await asyncio.sleep(delay)
                continue
            logger.error("Response error %s: %s", url, exc)
            manifest.add(ManifestEntry(url=url, local_path="", status_code=exc.status or 0, file_size=0, sha256=""))
            return
        except ClientError as exc:
            if attempt < retries:
                delay = backoff ** attempt
                logger.info("Retrying %s after %ss due to %s", url, delay, exc)
                await asyncio.sleep(delay)
                continue
            logger.error("Network error %s: %s", url, exc)
            manifest.add(ManifestEntry(url=url, local_path="", status_code=status, file_size=0, sha256=""))
            return
        break

    if data is None:
        return

    sha256 = hashlib_sha256(data)
    existing = manifest.hashes.get(sha256)
    if existing:
        logger.info("Duplicate by hash %s -> %s", url, existing.local_path)
        manifest.add(
            ManifestEntry(
                url=url,
                local_path=existing.local_path,
                status_code=existing.status_code,
                file_size=existing.file_size,
                sha256=sha256,
            )
        )
        return

    original_name = Path(parsed.path).name or "img"
    file_name, _ = make_file_name(url, sha256, original_name)
    file_path = output_dir / file_name
    file_path.parent.mkdir(parents=True, exist_ok=True)
    with file_path.open("wb") as fh:
        fh.write(data)
    size = file_path.stat().st_size

    if s3_bucket:
        await upload_s3(file_path, file_name, s3_bucket)

    manifest.add(
        ManifestEntry(
            url=url,
            local_path=str(file_path.relative_to(output_dir)),
            status_code=200,
            file_size=size,
            sha256=sha256,
        )
    )


def hashlib_sha256(data: bytes) -> str:
    import hashlib

    h = hashlib.sha256()
    h.update(data)
    return h.hexdigest()


async def upload_s3(file_path: Path, key: str, bucket: str) -> None:
    import boto3
    from botocore.exceptions import BotoCoreError, ClientError as BotoClientError

    s3 = boto3.client("s3")
    try:
        s3.upload_file(str(file_path), bucket, key)
        logger.info("Uploaded %s to s3://%s/%s", file_path, bucket, key)
    except (BotoCoreError, BotoClientError) as exc:
        logger.error("Failed to upload %s to S3: %s", file_path, exc)


__all__ = ["crawl", "hashlib_sha256", "upload_s3"]
