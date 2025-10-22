# 合法与伦理使用
- 遵守目标站点的 robots.txt、服务条款与 API 约束。
- 仅用于科研、教学或已获明确授权的数据来源。
- 尊重版权与隐私，不抓取或扩散个人敏感信息。
- 默认速率限制与并发已设置为安全值，可按需在配置文件中调整。
- 通过 `config.yaml` 或 `--only-domains` 维护允许抓取的来源清单。

# imgspider

`imgspider` 是一个基于 Python 3.11 的图片采集 MVP，支持并发抓取、robots.txt 合规检测、断点续爬、内容哈希去重、S3 上传以及代理访问。核心目标是从给定 URL 列表中解析 `<img>` 标签，下载图片到本地目录，生成 `output/manifest.csv` 记录抓取结果。

## 功能特性
- ✅ robots.txt 检查（含示例代码与单测）
- ✅ 自定义 User-Agent、全局限速（令牌桶）、并发上限
- ✅ 失败重试（指数退避，针对 429/503 等可重试错误）
- ✅ 仅下载 `Content-Type: image/*`
- ✅ 内容哈希优先的去重策略，命名格式 `{domain}/{yyyy-mm-dd}/{sha256[:10]}_{orig_name}.{ext}`
- ✅ 断点续爬：根据 manifest.csv 跳过已完成项
- ✅ 输出日志到终端与文件
- ✅ 可选 S3 上传与代理（`HTTP(S)_PROXY` 或 `--proxy`）
- ✅ CI (GitHub Actions) + Docker 镜像构建示例

## 项目结构
```
imgspider/
  __init__.py
  __main__.py
  cli.py
  config.py
  crawl.py
  logging.py
  parser.py
  rate_limiter.py
  robots.py
  storage.py
examples/
  urls.txt
.github/workflows/
  ci.yml
config.yaml
requirements.txt
README.md
tests/
  conftest.py
  test_basic.py
Dockerfile
```

## 安装与运行
```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 根据需要编辑 config.yaml 与 examples/urls.txt
python -m imgspider crawl --urls examples/urls.txt --out output --config config.yaml --max-concurrency 10 --rate 2 --only-domains pexels.com,images.nasa.gov
```

### 最小示例
`examples/urls.txt` 提供了 3 个可公开访问的演示页面：
1. https://www.pexels.com/zh-cn/search/nature/
2. https://www.pexels.com/zh-cn/photo/2698519/
3. https://www.nasa.gov/multimedia/imagegallery/iotd.html

运行前请确认这些站点允许被抓取，并在 `config.yaml` 中设置 `allowed_domains` 或通过 `--only-domains` 白名单限制来源。

成功运行后，`output/manifest.csv` 会包含 `url,local_path,status_code,file_size,sha256` 字段，图片文件按照域名/日期/哈希命名保存。

## 关键模块
以下为经过优化后的关键模块全文，便于代码審阅：

### `imgspider/crawl.py`

````python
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

````

### `imgspider/parser.py`

````python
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

````

### `imgspider/rate_limiter.py`

````python
from __future__ import annotations

import asyncio
import time
from typing import Optional


class TokenBucket:
    def __init__(self, rate: float, capacity: Optional[float] = None) -> None:
        self.rate = rate
        self.capacity = capacity or max(rate, 1.0)
        self.tokens = self.capacity
        self.updated_at = time.monotonic()
        self.lock = asyncio.Lock()

    async def acquire(self) -> None:
        while True:
            async with self.lock:
                await self._refill()
                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return
                need = 1.0 - self.tokens
                wait_time = need / self.rate
            await asyncio.sleep(wait_time)

    async def _refill(self) -> None:
        now = time.monotonic()
        elapsed = now - self.updated_at
        self.updated_at = now
        self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)


__all__ = ["TokenBucket"]

````

### `imgspider/robots.py`

````python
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

````

### `imgspider/storage.py`

````python
from __future__ import annotations

import csv
import hashlib
import logging
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Dict, Optional, Tuple
from urllib.parse import urlparse

logger = logging.getLogger(__name__)

MANIFEST_HEADER = ["url", "local_path", "status_code", "file_size", "sha256"]


@dataclass
class ManifestEntry:
    url: str
    local_path: str
    status_code: int
    file_size: int
    sha256: str


class Manifest:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._file = None
        self._writer = None
        self.entries: Dict[str, ManifestEntry] = {}
        self.hashes: Dict[str, ManifestEntry] = {}
        if path.exists():
            self._load()

    def _load(self) -> None:
        with self.path.open("r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            for row in reader:
                entry = ManifestEntry(
                    url=row["url"],
                    local_path=row["local_path"],
                    status_code=int(row["status_code"]),
                    file_size=int(row["file_size"]),
                    sha256=row["sha256"],
                )
                self.entries[entry.url] = entry
                self.hashes[entry.sha256] = entry

    def open(self) -> None:
        exists = self.path.exists()
        self._file = self.path.open("a", encoding="utf-8", newline="")
        self._writer = csv.DictWriter(self._file, fieldnames=MANIFEST_HEADER)
        if not exists:
            self._writer.writeheader()

    def close(self) -> None:
        if self._file:
            self._file.close()
            self._file = None
            self._writer = None

    def add(self, entry: ManifestEntry) -> None:
        assert self._writer is not None
        self._writer.writerow(
            {
                "url": entry.url,
                "local_path": entry.local_path,
                "status_code": entry.status_code,
                "file_size": entry.file_size,
                "sha256": entry.sha256,
            }
        )
        self._file.flush()
        self.entries[entry.url] = entry
        self.hashes[entry.sha256] = entry


def make_file_name(url: str, sha256: str, original_name: Optional[str] = None) -> Tuple[str, str]:
    parsed = urlparse(url)
    domain = parsed.netloc
    today = datetime.utcnow().strftime("%Y-%m-%d")
    ext = "bin"
    if original_name and "." in original_name:
        ext = original_name.rsplit(".", 1)[1]
    path = f"{domain}/{today}/{sha256[:10]}"
    if original_name:
        stem = original_name.rsplit("/", 1)[-1]
    else:
        stem = "img"
    filename = f"{path}_{stem}.{ext}"
    safe_filename = filename.replace("?", "_").replace(":", "_")
    return safe_filename, ext


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


__all__ = ["Manifest", "ManifestEntry", "make_file_name", "sha256_file", "MANIFEST_HEADER"]

````

## 性能优化与对比方法
- **优化点**：
  - 使用 `aiohttp` 连接池与全局 `TokenBucket` 令牌桶限速，减少连接建立开销。
  - HTML 解析采用轻量 HTML 解析器，并优先选择 `srcset` 中分辨率最高的资源。
  - 流式写盘与内容哈希去重，避免重复下载与写入。
  - QPS 监控日志，便于调整限速参数。

- **对比方法**：
  1. 准备 `bench_urls.txt`（含 20~30 个页面）。
  2. 运行基线脚本（关闭令牌桶、无并发控制）并记录总耗时与成功率。
  3. 运行当前版本：`python -m imgspider crawl --urls bench_urls.txt --out bench_output --rate 2 --max-concurrency 10`。
  4. 指标：抓取总耗时、平均 QPS（日志输出）、成功图片数、重复去重命中数。

## robots.txt 检查示例
```python
import asyncio
from imgspider.robots import RobotsCache

async def main():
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
        def get(self, url: str, timeout: int = 30):
            return FakeResponse(self._text)

    robots = RobotsCache(ttl=60)
    session = FakeSession("User-agent: *\nDisallow: /private")
    allowed = await robots.allowed(session, "imgspider", "https://example.com/private/photo.jpg")
    print("Allowed?", allowed)

asyncio.run(main())
```
对应的单测见 `tests/test_basic.py::test_robots_disallow_rule`。

## Docker 使用
```bash
docker build -t imgspider:latest .
docker run --rm -v $(pwd)/output:/app/output -v $(pwd)/examples:/app/examples imgspider:latest   python -m imgspider crawl --urls /app/examples/urls.txt --out /app/output --config /app/config.yaml
```

## CI
`.github/workflows/ci.yml` 提供了 GitHub Actions 配置，执行 lint（`python -m compileall`）与 `pytest` 用例，确保持续集成质量。

## 开发提示
- 如需启用 S3 上传，请设置 AWS 认证环境变量并传入 `--s3-bucket`。
- 通过 `--proxy` 或环境变量 `HTTP_PROXY`/`HTTPS_PROXY` 使用代理。
- 断点续爬：重复执行命令会读取 `manifest.csv` 并跳过已处理条目。
- 若需自定义限速策略，可调整 `config.yaml` 中的 `rate_limit` 与 `max_concurrency`。
