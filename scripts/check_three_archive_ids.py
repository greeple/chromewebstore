#!/usr/bin/env python3
"""Compare primary Chrome extension IDs across three Archive.org collections.

The metadata TAR is streamed with a large TAR read buffer. Its member payloads
are drained explicitly so tarfile does not skip every small member using tiny
reads. No CRX/ZIP payload archive is downloaded or scanned here.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import re
import sys
import tarfile
import time
import zipfile
from collections import defaultdict
from pathlib import Path
from typing import Any, Iterable

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

API_METADATA_URL = "https://archive.org/download/chrome-webstore-extension-scrape/metadata.tar.gz"
SECOND_LIST_URL = "https://archive.org/download/every-chrome-extension/every-chrome-extension.txt"
PERSONAL_DATA_URL = "https://archive.org/download/chrome-webstore-archive/data.zip"

# Chrome extension IDs contain 32 characters from a through p.
ID_RE = re.compile(r"^[a-p]{32}$")
URL_ID_RE = re.compile(r"(?<![a-z0-9])([a-p]{32})(?![a-z0-9])", re.IGNORECASE)
USER_AGENT = "Mozilla/5.0 (compatible; ThreeArchiveIDChecker/2.0; +https://github.com/)"
TAR_BUFFER = 4 * 1024 * 1024
DRAIN_CHUNK = 4 * 1024 * 1024
EXPECTED_API_FILES = 169_368  # previous complete inventory; used only for a rough ETA


def log(message: str) -> None:
    print(message, flush=True)


def make_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=5,
        connect=5,
        read=5,
        status=5,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(("GET",)),
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=2, pool_maxsize=2)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({
        "User-Agent": USER_AGENT,
        "Accept": "*/*",
        "Accept-Encoding": "identity",
    })
    return session


class CountingReader:
    """Tiny adapter for counting bytes consumed by tarfile from HTTP response.raw."""
    def __init__(self, raw: Any):
        self.raw = raw
        self.bytes_read = 0

    def read(self, size: int = -1) -> bytes:
        data = self.raw.read(size)
        self.bytes_read += len(data)
        return data


def download_file(session: requests.Session, url: str, destination: Path) -> int:
    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp = destination.with_suffix(destination.suffix + ".part")
    log(f"[download] {url}")
    last_log = time.monotonic()
    done = 0
    with session.get(url, stream=True, timeout=(30, 240)) as response:
        response.raise_for_status()
        total = int(response.headers.get("Content-Length", "0") or 0)
        with tmp.open("wb") as out:
            for block in response.iter_content(chunk_size=1024 * 1024):
                if not block:
                    continue
                out.write(block)
                done += len(block)
                now = time.monotonic()
                if now - last_log >= 15:
                    suffix = f" / {total:,} bytes" if total else " bytes"
