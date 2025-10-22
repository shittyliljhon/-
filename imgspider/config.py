from __future__ import annotations

import dataclasses
from pathlib import Path
from typing import Optional, Set

import yaml


@dataclasses.dataclass
class Config:
    user_agent: str = "imgspider/0.1 (+https://example.com/legal)"
    max_concurrency: int = 5
    rate_limit: float = 1.5
    connect_timeout: float = 10.0
    read_timeout: float = 30.0
    total_timeout: float = 60.0
    retries: int = 3
    backoff_base: float = 1.5
    allowed_domains: Set[str] = dataclasses.field(default_factory=set)
    ignored_extensions: Set[str] = dataclasses.field(default_factory=lambda: {"svg"})
    srcset_strategy: str = "max"
    prefer_largest_srcset: bool = True
    robots_cache_ttl: int = 3600
    qps_log_interval: float = 30.0

    @staticmethod
    def from_dict(data: dict) -> "Config":
        cfg = Config()
        for field in dataclasses.fields(Config):
            if field.name in data:
                value = data[field.name]
                if isinstance(field.type, type) and field.type is set:
                    value = set(value)
                setattr(cfg, field.name, value)
        if isinstance(cfg.allowed_domains, list):
            cfg.allowed_domains = set(cfg.allowed_domains)
        if isinstance(cfg.ignored_extensions, list):
            cfg.ignored_extensions = set(cfg.ignored_extensions)
        return cfg


def load_config(path: Path) -> Config:
    if not path.exists():
        return Config()
    with path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh) or {}
    return Config.from_dict(data)


__all__ = ["Config", "load_config"]
