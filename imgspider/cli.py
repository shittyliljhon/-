from __future__ import annotations

import argparse
import asyncio
from pathlib import Path
from typing import Iterable, List, Optional

from .config import load_config
from .crawl import crawl
from .logging import setup_logging


def parse_args(argv: Optional[Iterable[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="imgspider")
    sub = parser.add_subparsers(dest="command", required=True)

    crawl_parser = sub.add_parser("crawl", help="Crawl images from URLs")
    crawl_parser.add_argument("--urls", required=True, type=Path, help="Path to file containing URLs")
    crawl_parser.add_argument("--out", required=True, type=Path, help="Output directory")
    crawl_parser.add_argument("--config", type=Path, default=Path("config.yaml"), help="Config file path")
    crawl_parser.add_argument("--max-concurrency", type=int, help="Override max concurrency")
    crawl_parser.add_argument("--rate", type=float, help="Override global rate limit (requests per second)")
    crawl_parser.add_argument("--s3-bucket", type=str, default=None, help="Optional S3 bucket for uploads")
    crawl_parser.add_argument("--proxy", type=str, default=None, help="Proxy URL (overrides environment variables)")
    crawl_parser.add_argument(
        "--only-domains",
        type=str,
        default=None,
        help="Comma separated list of allowed domains (additional to config)",
    )

    return parser.parse_args(argv)


def load_urls(path: Path) -> List[str]:
    with path.open("r", encoding="utf-8") as fh:
        return [line.strip() for line in fh if line.strip() and not line.strip().startswith("#")]


def main(argv: Optional[Iterable[str]] = None) -> None:
    args = parse_args(argv)

    if args.command == "crawl":
        urls = load_urls(args.urls)
        config = load_config(args.config)
        if args.max_concurrency:
            config.max_concurrency = args.max_concurrency
        if args.rate:
            config.rate_limit = args.rate
        if args.only_domains:
            extra_domains = {d.strip() for d in args.only_domains.split(",") if d.strip()}
            config.allowed_domains.update(extra_domains)

        args.out.mkdir(parents=True, exist_ok=True)
        log_file = args.out / "imgspider.log"
        setup_logging(log_file)

        asyncio.run(
            crawl(
                urls=urls,
                output_dir=args.out,
                config=config,
                s3_bucket=args.s3_bucket,
                proxy=args.proxy,
            )
        )


__all__ = ["main", "parse_args"]
