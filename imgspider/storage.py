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
