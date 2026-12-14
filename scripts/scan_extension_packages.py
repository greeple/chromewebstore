#!/usr/bin/env python3
"""Inventory Chrome extension packages across three Archive.org collections.

The two giant TAR files are read sequentially in fixed-size chunks and are
never saved locally. Personal category ZIP files are inspected through HTTP
Range requests, so their contents are not downloaded wholesale. Package
manifest extraction uses bounded prefix/tail buffers (no package-sized RAM or
temporary files), including for multi-gigabyte members.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import csv
import hashlib
import io
import json
import lzma
import gzip
from datetime import datetime, timezone
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import zipfile
import zlib
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Iterable

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

SCRIPT_VERSION = "2026-12-14.2"
USER_AGENT = "Mozilla/5.0 (compatible; ChromeExtensionPackageInventory/1.0; +https://github.com/)"
ID_RE = re.compile(r"(?<![a-z0-9])([a-p]{32})(?![a-z0-9])", re.IGNORECASE)
STRICT_ID_RE = re.compile(r"^[a-p]{32}$")

FIRST_TAR_URL = "https://archive.org/download/chrome-webstore-extension-scrape/extensions.tar.gz"
SECOND_TAR_URL = "https://archive.org/download/every-chrome-extension/entries.tar.xz"
PERSONAL_DATA_URL = "https://archive.org/download/chrome-webstore-archive/data.zip"

PERSONAL_ZIPS = [
    "art.zip", "entertainment.zip", "fun.zip", "fun1.zip", "fun3.zip",
    "fun4.zip", "fun5.zip", "games.zip", "household.zip",
    "make_chrome_yours.zip", "news.zip", "productivity.zip", "shopping.zip",
    "social.zip", "tools.zip", "travel.zip", "well_being.zip",
    "workflow.zip", "workflow1.zip", "workflow2.zip", "workflow3.zip",
    "workflow4.zip",
]
PERSONAL_BASE = "https://archive.org/download/chrome-webstore-archive/"

CHUNK_SIZE = 4 * 1024 * 1024
ZIP_PREFIX_LIMIT = 4 * 1024 * 1024
ZIP_TAIL_LIMIT = 8 * 1024 * 1024
MAX_CENTRAL_DIRECTORY = 64 * 1024 * 1024
MAX_MANIFEST_COMPRESSED = 8 * 1024 * 1024
MAX_MANIFEST_UNCOMPRESSED = 4 * 1024 * 1024
MAX_PERSONAL_DATA_ZIP = 1024 * 1024 * 1024

PACKAGE_FIELDS = [
    "source", "id", "archive_file", "member_path", "package_format",
    "package_size_bytes", "zip_payload_size_bytes", "outer_zip_compressed_bytes",
    "tar_mtime", "member_timestamp", "filename_version", "filename_manifest_version",
    "name", "version", "version_name", "manifest_version",
    "minimum_chrome_version", "update_url", "manifest_status",
    "manifest_sha256", "description_sha256", "crx_format_version",
]
PERSONAL_FOLDER_FIELDS = [
    "id", "status", "folder_count", "folder_paths", "folder_modified_times", "category_archives",
    "crx_count", "crx_bytes", "zip_count", "zip_bytes", "jpg_count",
    "jpg_bytes", "other_image_count", "other_image_bytes", "other_file_count",
    "other_file_bytes",
]
METADATA_FIELDS = [
    "id", "source_json", "name", "version", "manifest_version",
    "minimum_chrome_version", "size", "update", "category_name", "author",
]


def log(message: str) -> None:
    print(message, flush=True)


def make_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=5,
        connect=5,
        read=5,
        status=5,
        backoff_factor=1.5,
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


def valid_id(value: str) -> bool:
    return bool(STRICT_ID_RE.fullmatch(value.lower()))


def ids_in_text(value: str) -> set[str]:
    return {match.lower() for match in ID_RE.findall(value)}


def load_ids(path: Path) -> set[str]:
    ids: set[str] = set()
    invalid = 0
    with path.open("r", encoding="ascii", errors="replace") as handle:
        for line in handle:
            value = line.strip().lower()
            if not value:
                continue
            if valid_id(value):
                ids.add(value)
            else:
                invalid += 1
    if not ids:
        raise RuntimeError(f"Список ID пуст или не содержит корректных ID: {path}")
    log(f"[IDs] Загружено уникальных ID: {len(ids):,}; некорректных строк пропущено: {invalid:,}")
    return ids


def write_csv(path: Path, fieldnames: list[str], rows: Iterable[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({key: csv_value(row.get(key)) for key in fieldnames})


def csv_value(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, (list, tuple, set)):
        return " | ".join(str(x) for x in sorted(value) if x is not None)
    if isinstance(value, dict):
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return value


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


class HTTPRangeFile:
    """Small seekable file backed by bounded HTTP Range requests and an LRU."""

    def __init__(self, url: str, block_size: int = CHUNK_SIZE, cache_blocks: int = 4):
        from collections import OrderedDict
        self.url = url
        self.block_size = block_size
        self.cache_blocks = cache_blocks
        self.cache: Any = OrderedDict()
        self.position = 0
        self.session = make_session()
        self.closed = False
        self.size = self._probe_size()

    def _probe_size(self) -> int:
        headers = {"Range": "bytes=0-0"}
        with self.session.get(self.url, headers=headers, stream=True, timeout=(30, 180), allow_redirects=True) as response:
            if response.status_code != 206:
                raise RuntimeError(
                    f"Archive.org не поддержал HTTP Range для {self.url} "
                    f"(HTTP {response.status_code}); полный ZIP скачивать не будем."
                )
            value = response.headers.get("Content-Range", "")
            match = re.fullmatch(r"bytes\s+0-0/(\d+)", value.strip(), re.IGNORECASE)
            if not match:
                raise RuntimeError(f"Не удалось определить размер ZIP по Content-Range: {value!r}")
            first = response.raw.read(1)
            if len(first) != 1:
                raise RuntimeError("Archive.org вернул пустой ответ на тестовый Range-запрос")
            return int(match.group(1))

    def _get_block(self, block_index: int) -> bytes:
        if block_index in self.cache:
            self.cache.move_to_end(block_index)
            return self.cache[block_index]
        start = block_index * self.block_size
        end = min(self.size, start + self.block_size) - 1
        headers = {"Range": f"bytes={start}-{end}"}
        with self.session.get(self.url, headers=headers, stream=True, timeout=(30, 240), allow_redirects=True) as response:
            if response.status_code != 206:
                raise RuntimeError(f"Range-запрос {start}-{end} вернул HTTP {response.status_code}")
            content_range = response.headers.get("Content-Range", "")
            expected_range = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", content_range.strip(), re.IGNORECASE)
            if not expected_range or tuple(map(int, expected_range.groups())) != (start, end, self.size):
                raise RuntimeError(f"Неверный Content-Range для блока: {content_range!r}; ожидалось bytes {start}-{end}/{self.size}")
            data = response.content
        expected_length = end - start + 1
        if len(data) != expected_length:
            raise RuntimeError(f"Неполный Range-блок: ожидалось {expected_length}, получено {len(data)}")
        self.cache[block_index] = data
        self.cache.move_to_end(block_index)
        while len(self.cache) > self.cache_blocks:
            self.cache.popitem(last=False)
        return data

    def read(self, size: int = -1) -> bytes:
        if self.closed:
            raise ValueError("I/O operation on closed file")
        if size is None or size < 0:
            size = self.size - self.position
        size = min(size, self.size - self.position)
        if size <= 0:
            return b""
        if size > MAX_CENTRAL_DIRECTORY + 2 * self.block_size:
            raise RuntimeError(f"ZIP запросил слишком большой блок данных: {size:,} bytes")
        output = bytearray()
        remaining = size
        while remaining:
            block_index = self.position // self.block_size
            within = self.position % self.block_size
            block = self._get_block(block_index)
            take = min(remaining, len(block) - within)
            if take <= 0:
                break
            output.extend(block[within:within + take])
            self.position += take
            remaining -= take
        return bytes(output)

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        if whence == io.SEEK_SET:
            new_position = offset
        elif whence == io.SEEK_CUR:
            new_position = self.position + offset
        elif whence == io.SEEK_END:
            new_position = self.size + offset
        else:
            raise ValueError(f"Invalid whence: {whence}")
        if new_position < 0:
            raise ValueError("negative seek position")
        self.position = min(new_position, self.size)
        return self.position

    def tell(self) -> int:
        return self.position

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def close(self) -> None:
        self.closed = True
        self.cache.clear()
        self.session.close()

    def __enter__(self) -> "HTTPRangeFile":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()


class CountingReader:
    """Count compressed bytes consumed by tarfile from a response stream."""
    def __init__(self, raw: Any):
        self.raw = raw
        self.bytes_read = 0

    def read(self, size: int = -1) -> bytes:
        data = self.raw.read(size)
        self.bytes_read += len(data)
        return data


class XZLimitedReader:
    """Incremental XZ decompressor with a hard dictionary-memory ceiling."""
    def __init__(self, raw: Any, memlimit: int = 512 * 1024 * 1024):
        self.raw = raw
        self.memlimit = memlimit
        self.decoder = lzma.LZMADecompressor(format=lzma.FORMAT_XZ, memlimit=memlimit)
        self.pending = b""
        self.finished = False

    def read(self, size: int = -1) -> bytes:
        if self.finished:
            return b""
        if size is None or size < 0:
            pieces = []
            while True:
                block = self.read(CHUNK_SIZE)
                if not block:
                    return b"".join(pieces)
                pieces.append(block)
        if size == 0:
            return b""
        output = bytearray()
        while len(output) < size and not self.finished:
            if self.decoder.needs_input:
                if self.pending:
                    data, self.pending = self.pending, b""
                else:
                    data = self.raw.read(CHUNK_SIZE)
                if not data:
                    if not self.decoder.eof:
                        raise EOFError("Поток XZ оборвался до конца архива")
                    self.finished = True
                    break
            else:
                data = b""
            try:
                piece = self.decoder.decompress(data, max_length=size - len(output))
            except lzma.LZMAError as exc:
                raise RuntimeError(f"Ошибка XZ или превышен лимит памяти декодера {self.memlimit:,} bytes: {exc}") from exc
            output.extend(piece)
            if self.decoder.eof:
                trailing = self.decoder.unused_data
                # Handle concatenated XZ streams; standard archive.org item uses one stream.
                if trailing.startswith(b"\xfd7zXZ\x00"):
                    self.decoder = lzma.LZMADecompressor(format=lzma.FORMAT_XZ, memlimit=self.memlimit)
                    self.pending = trailing
                elif trailing and not all(byte == 0 for byte in trailing):
                    raise RuntimeError("После XZ-потока обнаружены неожиданные байты")
                else:
                    self.finished = True
        return bytes(output)



def _read_http_range(session: requests.Session, url: str, start: int, end: int, total_size: int) -> bytes:
    headers = {"Range": f"bytes={start}-{end}"}
    with session.get(url, headers=headers, stream=True, timeout=(30, 180), allow_redirects=True) as response:
        if response.status_code != 206:
            raise RuntimeError(f"HTTP Range {start}-{end} вернул статус {response.status_code}")
        content_range = response.headers.get("Content-Range", "")
        expected = f"bytes {start}-{end}/{total_size}"
        if content_range.strip().lower() != expected.lower():
            raise RuntimeError(f"Неверный Content-Range: {content_range!r}; ожидалось {expected!r}")
        data = response.raw.read(end - start + 1)
    if len(data) != end - start + 1:
        raise RuntimeError(f"Неполный HTTP Range: {len(data)} bytes вместо {end - start + 1}")
    return data


def _read_xz_vli(data: bytes, offset: int) -> tuple[int, int]:
    value = 0
    shift = 0
    for _ in range(9):
        if offset >= len(data):
            raise ValueError("Оборванное VLI значение в XZ Index")
        byte = data[offset]
        offset += 1
        value |= (byte & 0x7F) << shift
        if (byte & 0x80) == 0:
            return value, offset
        shift += 7
    raise ValueError("Слишком длинное VLI значение в XZ Index")


def probe_xz_index(url: str = SECOND_TAR_URL) -> dict[str, Any]:
    """Inspect only the XZ footer and index through HTTP Range requests.

    This is a tiny preflight: it does not download or decompress the TAR.
    XZ Utils can parallel-decompress only XZ streams that contain independently
    compressed blocks with size information. The index tells us whether that
    is even possible before spending hours on another full scan.
    """
    session = make_session()
    result: dict[str, Any] = {"url": url, "range_supported": False, "parallel_decode_possible": False}
    try:
        with session.get(url, headers={"Range": "bytes=0-0"}, stream=True,
                         timeout=(30, 180), allow_redirects=True) as response:
            if response.status_code != 206:
                raise RuntimeError(f"Archive.org не поддержал HTTP Range (HTTP {response.status_code})")
            value = response.headers.get("Content-Range", "")
            match = re.fullmatch(r"bytes\s+0-0/(\d+)", value.strip(), re.IGNORECASE)
            if not match:
                raise RuntimeError(f"Не удалось определить размер файла: Content-Range={value!r}")
            total_size = int(match.group(1))
            response.raw.read(1)
            result.update({
                "range_supported": True,
                "remote_size_bytes": total_size,
                "resolved_host": response.url.split("/", 3)[2] if "://" in response.url else "",
                "resolved_url": response.url,
            })
        if total_size < 24:
            raise RuntimeError("Файл слишком мал для корректного XZ Stream")
        footer = _read_http_range(session, url, total_size - 12, total_size - 1, total_size)
        if footer[10:12] != b"YZ":
            raise RuntimeError(f"Не найдена сигнатура XZ Footer YZ: {footer[10:12].hex()}")
        stored_footer_crc = int.from_bytes(footer[0:4], "little")
        actual_footer_crc = zlib.crc32(footer[4:10]) & 0xFFFFFFFF
        if stored_footer_crc != actual_footer_crc:
            raise RuntimeError("CRC32 XZ Footer не совпал")
        backward_size = int.from_bytes(footer[4:8], "little")
        index_size = (backward_size + 1) * 4
        if index_size <= 0 or index_size > 64 * 1024 * 1024 or index_size + 12 > total_size:
            raise RuntimeError(f"Неправдоподобный размер XZ Index: {index_size:,} bytes")
        index_start = total_size - 12 - index_size
        index_data = _read_http_range(session, url, index_start, index_start + index_size - 1, total_size)
        if len(index_data) < 8 or index_data[0] != 0:
            raise RuntimeError("Некорректный XZ Index indicator")
        stored_index_crc = int.from_bytes(index_data[-4:], "little")
        actual_index_crc = zlib.crc32(index_data[:-4]) & 0xFFFFFFFF
        if stored_index_crc != actual_index_crc:
            raise RuntimeError("CRC32 XZ Index не совпал")
        body = index_data[:-4]
        offset = 1
        block_count, offset = _read_xz_vli(body, offset)
        total_uncompressed = 0
        total_unpadded = 0
        max_uncompressed = 0
        for _ in range(block_count):
            unpadded, offset = _read_xz_vli(body, offset)
            uncompressed, offset = _read_xz_vli(body, offset)
            total_unpadded += unpadded
            total_uncompressed += uncompressed
            max_uncompressed = max(max_uncompressed, uncompressed)
        if any(body[offset:]):
            raise RuntimeError("Ненулевые байты в padding XZ Index")
        stream_flags = footer[8:10]
        if stream_flags[0] != 0 or (stream_flags[1] & 0xF0):
            raise RuntimeError(f"Неизвестные/зарезервированные XZ Stream Flags: {stream_flags.hex()}")
        check_id = stream_flags[1] & 0x0F
        check_sizes = {0: 0, 1: 4, 4: 8, 10: 32}
        check_size = check_sizes.get(check_id, -1)
        result.update({
            "xz_footer_valid": True,
            "xz_index_valid": True,
            "index_bytes": index_size,
            "block_count": block_count,
            "total_uncompressed_tar_bytes": total_uncompressed,
            "max_uncompressed_block_bytes": max_uncompressed,
            "check_id": check_id,
            "check_bytes": check_size,
            "parallel_decode_possible": block_count > 1,
            "parallel_decode_note": (
                "XZ содержит несколько блоков; xz --threads=0 может распаковывать их параллельно."
                if block_count > 1 else
                "XZ содержит один блок; xz --threads=0 не сможет распараллелить распаковку."
            ),
        })
        return result
    except Exception as exc:
        result["probe_error"] = f"{type(exc).__name__}: {exc}"
        return result
    finally:
        session.close()


class ParallelHTTPRangeReader:
    """Fetch HTTP byte ranges concurrently but expose them in strict file order.

    This is useful for a single-block XZ stream: XZ decompression remains serial,
    but network transfer can use several Archive.org range connections. Only a
    bounded window of compressed chunks is buffered in memory.
    """

    def __init__(
        self,
        url: str,
        total_size: int,
        *,
        start_byte: int = 0,
        block_size: int = 8 * 1024 * 1024,
        workers: int = 8,
        window: int | None = None,
    ):
        if total_size <= 0 or start_byte < 0 or start_byte >= total_size:
            raise ValueError("Invalid HTTP Range source size/start byte")
        if block_size < 1024 * 1024 or workers < 1:
            raise ValueError("Invalid HTTP Range block size or worker count")
        self.url = url
        self.total_size = total_size
        self.start_byte = start_byte
        self.block_size = block_size
        self.workers = workers
        self.window = max(workers, window or workers * 2)
        self.expected_bytes = total_size - start_byte
        self.total_blocks = (self.expected_bytes + block_size - 1) // block_size
        self.executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="ia-range")
        self.local = threading.local()
        self.sessions: list[requests.Session] = []
        self.sessions_lock = threading.Lock()
        self.pending: dict[int, Any] = {}
        self.next_submit = 0
        self.next_consume = 0
        self.current = b""
        self.current_offset = 0
        self.position = 0
        self.bytes_downloaded = 0
        self.closed = False
        self._fill_window()
        log(
            f"[second] HTTP Range: workers={workers}; chunk={block_size // (1024*1024)} MiB; "
            f"prefetch={self.window} chunks (до {self.window * block_size // (1024*1024)} MiB в памяти)"
        )

    def _session(self) -> requests.Session:
        session = getattr(self.local, "session", None)
        if session is None:
            session = make_session()
            self.local.session = session
            with self.sessions_lock:
                self.sessions.append(session)
        return session

    def _fetch_block(self, block_index: int) -> bytes:
        start = self.start_byte + block_index * self.block_size
        end = min(self.total_size, start + self.block_size) - 1
        expected_len = end - start + 1
        headers = {
            "Range": f"bytes={start}-{end}",
            "Accept-Encoding": "identity",
            "Cache-Control": "no-cache",
        }
        last_error: BaseException | None = None
        for attempt in range(1, 5):
            try:
                session = self._session()
                with session.get(
                    self.url, headers=headers, stream=True,
                    timeout=(30, 90), allow_redirects=True,
                ) as response:
                    if response.status_code != 206:
                        raise RuntimeError(f"HTTP Range {start}-{end}: status {response.status_code}")
                    value = response.headers.get("Content-Range", "")
                    expected_header = f"bytes {start}-{end}/{self.total_size}"
                    if value.strip().lower() != expected_header.lower():
                        raise RuntimeError(
                            f"HTTP Range {start}-{end}: Content-Range {value!r}, expected {expected_header!r}"
                        )
                    chunks: list[bytes] = []
                    remaining = expected_len
                    while remaining:
                        data = response.raw.read(min(CHUNK_SIZE, remaining), decode_content=False)
                        if not data:
                            raise EOFError(f"Range {start}-{end} truncated; missing {remaining} bytes")
                        chunks.append(data)
                        remaining -= len(data)
                    block = b"".join(chunks)
                    if len(block) != expected_len:
                        raise RuntimeError(f"Range block length {len(block)} != {expected_len}")
                with self.sessions_lock:
                    self.bytes_downloaded += len(block)
                return block
            except BaseException as exc:  # noqa: BLE001 - retry one specific range
                last_error = exc
                if attempt < 4:
                    time.sleep(min(2 ** (attempt - 1), 8))
        raise RuntimeError(f"Не удалось загрузить HTTP Range {start}-{end}: {last_error}") from last_error

    def _fill_window(self) -> None:
        while self.next_submit < self.total_blocks and len(self.pending) < self.window:
            index = self.next_submit
            self.pending[index] = self.executor.submit(self._fetch_block, index)
            self.next_submit += 1

    def read(self, size: int = -1) -> bytes:
        if self.closed:
            raise ValueError("I/O operation on closed HTTP Range stream")
        if size is None or size < 0:
            chunks = []
            while True:
                block = self.read(CHUNK_SIZE)
                if not block:
                    return b"".join(chunks)
                chunks.append(block)
        if size == 0 or self.position >= self.expected_bytes:
            return b""
        wanted = min(size, self.expected_bytes - self.position)
        output = bytearray()
        while len(output) < wanted:
            if self.current_offset >= len(self.current):
                if self.next_consume >= self.total_blocks:
                    break
                future = self.pending.pop(self.next_consume)
                self.current = future.result()
                self.current_offset = 0
                self.next_consume += 1
                self._fill_window()
            take = min(wanted - len(output), len(self.current) - self.current_offset)
            if take <= 0:
                break
            output.extend(self.current[self.current_offset:self.current_offset + take])
            self.current_offset += take
            self.position += take
        return bytes(output)

    def tell(self) -> int:
        return self.position

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        self.executor.shutdown(wait=True, cancel_futures=True)
        with self.sessions_lock:
            sessions, self.sessions = self.sessions, []
        for session in sessions:
            try:
                session.close()
            except Exception:
                pass
        self.pending.clear()
        self.current = b""


def benchmark_http_ranges(url: str = SECOND_TAR_URL) -> dict[str, Any]:
    """Compare a small one-connection read with an ordered 8-connection read."""
    probe = probe_xz_index(url)
    result: dict[str, Any] = {
        "url": url,
        "xz_block_count": probe.get("block_count"),
        "remote_size_bytes": probe.get("remote_size_bytes"),
        "range_supported": probe.get("range_supported", False),
        "parallel_decode_possible": probe.get("parallel_decode_possible", False),
        "tests": [],
    }
    if not probe.get("xz_index_valid"):
        result["error"] = probe.get("probe_error", "XZ index probe failed")
        return result
    resolved_url = probe.get("resolved_url") or url
    total_size = int(probe["remote_size_bytes"])
    tests = [
        {"label": "single_connection", "workers": 1, "block_size": 8 * 1024 * 1024, "window": 1, "bytes": 8 * 1024 * 1024, "start": 0},
        {"label": "eight_parallel_connections", "workers": 8, "block_size": 8 * 1024 * 1024, "window": 8, "bytes": 64 * 1024 * 1024, "start": 16 * 1024 * 1024},
    ]
    for test in tests:
        if test["start"] + test["bytes"] > total_size:
            result["error"] = "Archive too small for the planned Range benchmark"
            return result
        reader = ParallelHTTPRangeReader(
            resolved_url, total_size,
            start_byte=test["start"], block_size=test["block_size"],
            workers=test["workers"], window=test["window"],
        )
        start_time = time.monotonic()
        received = 0
        try:
            while received < test["bytes"]:
                block = reader.read(min(CHUNK_SIZE, test["bytes"] - received))
                if not block:
                    break
                received += len(block)
        finally:
            reader.close()
        elapsed = max(0.001, time.monotonic() - start_time)
        test_result = {
            "label": test["label"],
            "workers": test["workers"],
            "bytes_requested": test["bytes"],
            "bytes_received": received,
            "elapsed_seconds": round(elapsed, 2),
            "throughput_mib_s": round(received / elapsed / (1024 * 1024), 3),
            "complete": received == test["bytes"],
        }
        result["tests"].append(test_result)
        log(
            f"[range benchmark] {test_result['label']}: {received:,} bytes in {elapsed:.1f}s; "
            f"{test_result['throughput_mib_s']:.2f} MiB/s"
        )
        if received != test["bytes"]:
            result["error"] = f"Incomplete benchmark read for {test['label']}"
            break
    if len(result["tests"]) == 2 and result["tests"][0]["throughput_mib_s"] > 0:
        result["speedup_vs_single"] = round(
            result["tests"][1]["throughput_mib_s"] / result["tests"][0]["throughput_mib_s"], 2
        )
    result["resolved_host"] = probe.get("resolved_host", "")
    result["xz_index_probe"] = probe
    return result


class XZProcessReader:
    """Pipe a streamed HTTP response through xz CLI, enabling MT decode if possible.

    xz itself detects whether the stream has independently encoded blocks. For
    a single-block XZ file it remains single-threaded; the separate index probe
    reports that limitation before the user elects to run a full scan.
    """
    def __init__(self, source: Any, memlimit: str = "3GiB", threads: int = 0):
        executable = shutil.which("xz")
        if not executable:
            raise RuntimeError("Не найден xz CLI. Установи пакет xz-utils на runner.")
        self.source = source
        self.stderr_file = tempfile.TemporaryFile()
        self.process = subprocess.Popen(
            [executable, "--decompress", "--stdout", f"--threads={threads}",
             f"--memlimit-decompress={memlimit}"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.stderr_file,
            bufsize=-1,
        )
        self.feed_error: BaseException | None = None
        self.finished = False
        self.feeder = threading.Thread(target=self._feed, name="xz-http-feeder", daemon=True)
        self.feeder.start()
        log(f"[second] XZ decoder: {executable}; threads={threads}; memlimit={memlimit}")

    def _feed(self) -> None:
        try:
            assert self.process.stdin is not None
            while True:
                block = self.source.read(CHUNK_SIZE)
                if not block:
                    break
                view = memoryview(block)
                while view:
                    written = self.process.stdin.write(view)
                    if not written:
                        raise BrokenPipeError("xz stdin unexpectedly closed")
                    view = view[written:]
        except BaseException as exc:  # noqa: BLE001 - delivered to the main thread
            self.feed_error = exc
        finally:
            try:
                if self.process.stdin:
                    self.process.stdin.close()
            except Exception:
                pass

    def _finish(self) -> None:
        if self.finished:
            return
        self.feeder.join(timeout=30)
        if self.feeder.is_alive():
            self.process.terminate()
            self.feeder.join(timeout=5)
            raise TimeoutError("Поток передачи данных в xz не завершился")
        return_code = self.process.wait(timeout=30)
        self.stderr_file.seek(0)
        stderr_text = self.stderr_file.read().decode("utf-8", errors="replace").strip()
        self.finished = True
        if self.feed_error is not None:
            raise RuntimeError(f"Ошибка чтения/передачи HTTP-потока в xz: {self.feed_error}") from self.feed_error
        if return_code != 0:
            raise RuntimeError(f"xz завершился с кодом {return_code}: {stderr_text or 'без диагностики'}")
        if stderr_text:
            log(f"[second] xz: {stderr_text[:1000]}")

    def read(self, size: int = -1) -> bytes:
        if self.finished:
            return b""
        if size is None or size < 0:
            pieces: list[bytes] = []
            while True:
                block = self.read(CHUNK_SIZE)
                if not block:
                    return b"".join(pieces)
                pieces.append(block)
        if size == 0:
            return b""
        assert self.process.stdout is not None
        data = self.process.stdout.read(size)
        if not data:
            self._finish()
        return data

    def finish(self) -> None:
        while self.read(CHUNK_SIZE):
            pass
        self._finish()

    def close(self) -> None:
        if not self.finished:
            try:
                self.process.terminate()
            except Exception:
                pass
            try:
                if self.process.stdout:
                    self.process.stdout.close()
            except Exception:
                pass
            self.feeder.join(timeout=2)
            try:
                self.process.wait(timeout=2)
            except Exception:
                try:
                    self.process.kill()
                except Exception:
                    pass
        try:
            self.stderr_file.close()
        except Exception:
            pass

def parse_zip64_extra(extra: bytes, uncomp: int, comp: int, local_offset: int) -> tuple[int, int, int]:
    cursor = 0
    while cursor + 4 <= len(extra):
        tag, length = int.from_bytes(extra[cursor:cursor + 2], "little"), int.from_bytes(extra[cursor + 2:cursor + 4], "little")
        payload = extra[cursor + 4:cursor + 4 + length]
        cursor += 4 + length
        if tag != 0x0001:
            continue
        pos = 0
        if uncomp == 0xFFFFFFFF and pos + 8 <= len(payload):
            uncomp = int.from_bytes(payload[pos:pos + 8], "little"); pos += 8
        if comp == 0xFFFFFFFF and pos + 8 <= len(payload):
            comp = int.from_bytes(payload[pos:pos + 8], "little"); pos += 8
        if local_offset == 0xFFFFFFFF and pos + 8 <= len(payload):
            local_offset = int.from_bytes(payload[pos:pos + 8], "little"); pos += 8
        return uncomp, comp, local_offset
    return uncomp, comp, local_offset


def crx_zip_offset(prefix: bytes) -> tuple[int, int | None, str]:
    if not prefix.startswith(b"Cr24"):
        return 0, None, "not_crx_or_plain_zip"
    if len(prefix) < 12:
        return 0, None, "crx_header_truncated"
    version = int.from_bytes(prefix[4:8], "little")
    if version == 2:
        if len(prefix) < 16:
            return 0, version, "crx2_header_truncated"
        public_key_len = int.from_bytes(prefix[8:12], "little")
        signature_len = int.from_bytes(prefix[12:16], "little")
        offset = 16 + public_key_len + signature_len
        return offset, version, "ok" if len(prefix) >= offset + 4 else "crx2_header_truncated"
    if version == 3:
        header_len = int.from_bytes(prefix[8:12], "little")
        offset = 12 + header_len
        return offset, version, "ok" if len(prefix) >= offset + 4 else "crx3_header_truncated"
    return 0, version, "unsupported_crx_version"


def read_manifest_from_capture(prefix: bytes, tail: bytes, package_size: int, is_crx: bool) -> dict[str, Any]:
    result: dict[str, Any] = {
        "name": "", "version": "", "version_name": "", "manifest_version": "",
        "minimum_chrome_version": "", "update_url": "", "manifest_status": "not_checked",
        "manifest_sha256": "", "description_sha256": "", "crx_format_version": "",
        "zip_payload_size_bytes": package_size,
    }
    zip_offset = 0
    if is_crx:
        zip_offset, crx_version, crx_status = crx_zip_offset(prefix)
        result["crx_format_version"] = crx_version or ""
        if crx_status != "ok":
            result["manifest_status"] = crx_status
            return result
    result["zip_payload_size_bytes"] = max(0, package_size - zip_offset)
    zip_size = max(0, package_size - zip_offset)
    if not tail:
        result["manifest_status"] = "zip_tail_unavailable"
        return result

    tail_start = package_size - len(tail)
    eocd_idx = tail.rfind(b"PK\x05\x06")
    if eocd_idx < 0 or eocd_idx + 22 > len(tail):
        result["manifest_status"] = "zip_eocd_not_found_in_tail"
        return result
    try:
        eocd = tail[eocd_idx:eocd_idx + 22]
        comment_length = int.from_bytes(eocd[20:22], "little")
        if eocd_idx + 22 + comment_length > len(tail):
            result["manifest_status"] = "zip_eocd_comment_truncated"
            return result
        disk_no = int.from_bytes(eocd[4:6], "little")
        cd_disk = int.from_bytes(eocd[6:8], "little")
        entries_total = int.from_bytes(eocd[10:12], "little")
        cd_size = int.from_bytes(eocd[12:16], "little")
        cd_offset = int.from_bytes(eocd[16:20], "little")
        if disk_no != 0 or cd_disk != 0:
            result["manifest_status"] = "multi_disk_zip_unsupported"
            return result

        if entries_total == 0xFFFF or cd_size == 0xFFFFFFFF or cd_offset == 0xFFFFFFFF:
            locator_idx = tail.rfind(b"PK\x06\x07", max(0, eocd_idx - 64), eocd_idx)
            if locator_idx < 0 or locator_idx + 20 > len(tail):
                result["manifest_status"] = "zip64_locator_not_found"
                return result
            zip64_eocd_abs = int.from_bytes(tail[locator_idx + 8:locator_idx + 16], "little") + zip_offset
            zip64_pos = zip64_eocd_abs - tail_start
            if zip64_pos < 0 or zip64_pos + 56 > len(tail) or tail[zip64_pos:zip64_pos + 4] != b"PK\x06\x06":
                result["manifest_status"] = "zip64_eocd_outside_tail"
                return result
            cd_size = int.from_bytes(tail[zip64_pos + 40:zip64_pos + 48], "little")
            cd_offset = int.from_bytes(tail[zip64_pos + 48:zip64_pos + 56], "little")

        if cd_size > MAX_CENTRAL_DIRECTORY:
            result["manifest_status"] = "central_directory_over_limit"
            return result
        cd_abs = zip_offset + cd_offset
        cd_end = cd_abs + cd_size
        if cd_abs < tail_start or cd_end > package_size:
            result["manifest_status"] = "central_directory_outside_tail"
            return result
        cd = tail[cd_abs - tail_start:cd_end - tail_start]
        if len(cd) != cd_size:
            result["manifest_status"] = "central_directory_truncated"
            return result

        cursor = 0
        manifest_entry: dict[str, int] | None = None
        while cursor + 46 <= len(cd):
            if cd[cursor:cursor + 4] != b"PK\x01\x02":
                break
            flags = int.from_bytes(cd[cursor + 8:cursor + 10], "little")
            method = int.from_bytes(cd[cursor + 10:cursor + 12], "little")
            comp_size = int.from_bytes(cd[cursor + 20:cursor + 24], "little")
            uncomp_size = int.from_bytes(cd[cursor + 24:cursor + 28], "little")
            name_len = int.from_bytes(cd[cursor + 28:cursor + 30], "little")
            extra_len = int.from_bytes(cd[cursor + 30:cursor + 32], "little")
            comment_len = int.from_bytes(cd[cursor + 32:cursor + 34], "little")
            local_offset = int.from_bytes(cd[cursor + 42:cursor + 46], "little")
            end = cursor + 46 + name_len + extra_len + comment_len
            if end > len(cd):
                break
            name_bytes = cd[cursor + 46:cursor + 46 + name_len]
            extra = cd[cursor + 46 + name_len:cursor + 46 + name_len + extra_len]
            try:
                filename = name_bytes.decode("utf-8" if flags & 0x800 else "cp437", errors="replace")
            except Exception:
                filename = name_bytes.decode("latin-1", errors="replace")
            uncomp_size, comp_size, local_offset = parse_zip64_extra(extra, uncomp_size, comp_size, local_offset)
            if filename.replace("\\", "/").lower().strip("/") == "manifest.json":
                manifest_entry = {
                    "flags": flags, "method": method, "comp_size": comp_size,
                    "uncomp_size": uncomp_size, "local_offset": local_offset,
                }
                break
            cursor = end

        if not manifest_entry:
            result["manifest_status"] = "manifest_entry_not_found"
            return result
        if manifest_entry["flags"] & 0x1:
            result["manifest_status"] = "manifest_encrypted"
            return result
        if manifest_entry["uncomp_size"] > MAX_MANIFEST_UNCOMPRESSED or manifest_entry["comp_size"] > MAX_MANIFEST_COMPRESSED:
            result["manifest_status"] = "manifest_over_limit"
            return result
        local_abs = zip_offset + manifest_entry["local_offset"]
        if local_abs < 0 or local_abs + 30 > len(prefix) or prefix[local_abs:local_abs + 4] != b"PK\x03\x04":
            result["manifest_status"] = "manifest_local_header_outside_prefix"
            return result
        local_name_len = int.from_bytes(prefix[local_abs + 26:local_abs + 28], "little")
        local_extra_len = int.from_bytes(prefix[local_abs + 28:local_abs + 30], "little")
        data_start = local_abs + 30 + local_name_len + local_extra_len
        data_end = data_start + manifest_entry["comp_size"]
        if data_end > len(prefix):
            result["manifest_status"] = "manifest_data_outside_prefix"
            return result
        compressed = prefix[data_start:data_end]
        method = manifest_entry["method"]
        if method == 0:
            raw_manifest = compressed
        elif method == 8:
            decomp = zlib.decompressobj(-15)
            raw_manifest = decomp.decompress(compressed, MAX_MANIFEST_UNCOMPRESSED + 1)
            if len(raw_manifest) > MAX_MANIFEST_UNCOMPRESSED or decomp.unconsumed_tail:
                result["manifest_status"] = "manifest_uncompressed_over_limit"
                return result
            raw_manifest += decomp.flush()
        else:
            result["manifest_status"] = f"manifest_compression_method_{method}_unsupported"
            return result
        if len(raw_manifest) > MAX_MANIFEST_UNCOMPRESSED:
            result["manifest_status"] = "manifest_uncompressed_over_limit"
            return result
        parsed = json.loads(raw_manifest.decode("utf-8-sig"))
        result["manifest_sha256"] = hashlib.sha256(raw_manifest).hexdigest()
        desc = parsed.get("description")
        if isinstance(desc, str):
            result["description_sha256"] = hashlib.sha256(desc.encode("utf-8")).hexdigest()
        for target, source_key in (
            ("name", "name"), ("version", "version"), ("version_name", "version_name"),
            ("manifest_version", "manifest_version"),
            ("minimum_chrome_version", "minimum_chrome_version"), ("update_url", "update_url"),
        ):
            value = parsed.get(source_key)
            if value is not None:
                result[target] = value if isinstance(value, (str, int, float)) else json.dumps(value, ensure_ascii=False)
        result["manifest_status"] = "ok"
        return result
    except (ValueError, IndexError, UnicodeDecodeError, json.JSONDecodeError, zlib.error, OverflowError) as exc:
        result["manifest_status"] = f"manifest_parse_error:{type(exc).__name__}"
        return result


def capture_package(
    stream: Any, package_size: int, is_crx: bool,
    deadline: float | None = None, member_path: str = "",
) -> dict[str, Any]:
    prefix = bytearray()
    tail_chunks: list[bytes] = []
    tail_length = 0
    read_bytes = 0
    started = time.monotonic()
    last_progress = started
    while True:
        now = time.monotonic()
        if deadline is not None and now >= deadline:
            raise TimeoutError(
                f"Достигнут внутренний лимит при чтении TAR member {member_path}: "
                f"прочитано {read_bytes:,} из {package_size:,} bytes"
            )
        block = stream.read(CHUNK_SIZE)
        if not block:
            break
        read_bytes += len(block)
        if now - last_progress >= 60:
            elapsed = max(1.0, now - started)
            rate = read_bytes / elapsed / (1024 * 1024)
            percent = (read_bytes / package_size * 100.0) if package_size else 100.0
            log(
                f"[member] {member_path}: {read_bytes:,}/{package_size:,} bytes "
                f"({percent:.1f}%; {rate:.2f} MiB/s; {elapsed/60:.1f} min)"
            )
            last_progress = now
        if len(prefix) < ZIP_PREFIX_LIMIT:
            need = ZIP_PREFIX_LIMIT - len(prefix)
            prefix.extend(block[:need])
        tail_chunks.append(block)
        tail_length += len(block)
        while tail_chunks and tail_length - len(tail_chunks[0]) >= ZIP_TAIL_LIMIT:
            tail_length -= len(tail_chunks.pop(0))
    tail = b"".join(tail_chunks)
    if len(tail) > ZIP_TAIL_LIMIT:
        tail = tail[-ZIP_TAIL_LIMIT:]
    result = read_manifest_from_capture(bytes(prefix), tail, package_size, is_crx)
    result["streamed_member_bytes"] = read_bytes
    return result


def filename_version(path: str) -> tuple[str, str]:
    base = path.replace("\\", "/").rsplit("/", 1)[-1]
    stem = re.sub(r"\.(?:crx|zip)$", "", base, flags=re.IGNORECASE)
    # Handles both name_mv2_1.2.3.crx and name_1.2.3_mv2.crx.
    match = re.search(
        r"(?:^|[_-])(?:mv[23][_-])?v?(\d+(?:\.\d+){1,4}(?:[-+][0-9A-Za-z.-]+)?)(?=$|[_-])",
        stem, re.IGNORECASE,
    )
    version = match.group(1) if match else ""
    manifest_match = re.search(r"(?:^|[_-])mv([23])(?:[_\-.]|$)", stem, re.IGNORECASE)
    manifest_version = manifest_match.group(1) if manifest_match else ""
    return version, manifest_version


def package_record(source: str, extension_id: str, archive_file: str, member_path: str,
                   package_format: str, package_size: int, parse_result: dict[str, Any],
                   tar_mtime: Any = "", outer_zip_compressed: Any = "") -> dict[str, Any]:
    fn_version, fn_mv = filename_version(member_path)
    row = {
        "source": source,
        "id": extension_id,
        "archive_file": archive_file,
        "member_path": member_path,
        "package_format": package_format,
        "package_size_bytes": package_size,
        "zip_payload_size_bytes": parse_result.get("zip_payload_size_bytes", package_size),
        "outer_zip_compressed_bytes": outer_zip_compressed,
        "tar_mtime": tar_mtime,
        "member_timestamp": datetime.fromtimestamp(float(tar_mtime), timezone.utc).isoformat() if tar_mtime not in ("", None) else "",
        "filename_version": fn_version,
        "filename_manifest_version": fn_mv,
    }
    row.update(parse_result)
    if not row.get("version"):
        row["version"] = fn_version
    if not row.get("manifest_version"):
        row["manifest_version"] = fn_mv
    return row


def scan_tar(source_key: str, ids_path: Path, output_dir: Path, max_minutes: int = 345) -> int:
    ids = load_ids(ids_path)
    if source_key == "first":
        url, archive_file, mode, ext, label = FIRST_TAR_URL, "extensions.tar.gz", "r|gz", ".crx", "первый архив CRX"
        is_crx = True
    elif source_key == "second":
        url, archive_file, mode, ext, label = SECOND_TAR_URL, "entries.tar.xz", "r|xz", ".zip", "второй архив ZIP"
        is_crx = False
    else:
        raise ValueError(source_key)

    output_dir.mkdir(parents=True, exist_ok=True)
    packages_path = output_dir / "packages.csv"
    summary: dict[str, Any] = {
        "source": source_key, "archive_file": archive_file, "url": url,
        "complete": False, "members_seen": 0, "regular_files": 0,
        "matched_package_files": 0, "matched_unique_ids": 0,
        "compressed_bytes_read": 0, "elapsed_seconds": 0.0, "errors": [],
    }
    matched_ids: set[str] = set()
    started = time.monotonic()
    last_log = started
    log(f"[{source_key}] Начато потоковое сканирование {archive_file}; TAR целиком на диск не сохраняется; внутренний лимит {max_minutes} мин")
    xz_info: dict[str, Any] | None = None
    if source_key == "second":
        xz_info = probe_xz_index(url)
        summary["xz_index_probe"] = xz_info
        if xz_info.get("parallel_decode_possible"):
            log(f"[second] XZ Index: {xz_info['block_count']:,} blocks; parallel decoder available")
        elif xz_info.get("block_count") == 1:
            log("[second] ВНИМАНИЕ: XZ состоит из одного блока; многопоточная распаковка не ускорит его.")
        else:
            log(f"[second] XZ Index не удалось проверить: {xz_info.get('probe_error', 'unknown error')}")
    with packages_path.open("w", encoding="utf-8-sig", newline="") as csv_handle:
        writer = csv.DictWriter(csv_handle, fieldnames=PACKAGE_FIELDS, extrasaction="ignore")
        writer.writeheader()
        try:
            with ExitStack() as stack:
                if source_key == "second":
                    assert xz_info is not None
                    total_size = int(xz_info.get("remote_size_bytes") or 0)
                    range_url = str(xz_info.get("resolved_url") or url)
                    if total_size <= 0:
                        raise RuntimeError("XZ preflight не вернул размер entries.tar.xz")
                    raw_source = ParallelHTTPRangeReader(
                        range_url, total_size,
                        block_size=8 * 1024 * 1024,
                        workers=8,
                        window=16,
                    )
                    stack.callback(raw_source.close)
                    remote_total = total_size
                    summary["download_mode"] = "parallel_http_ranges_ordered_single_xz_decoder"
                    summary["http_range_workers"] = 8
                    summary["http_range_block_bytes"] = 8 * 1024 * 1024
                    archive_stream = XZProcessReader(CountingReader(raw_source), memlimit="3GiB", threads=0)
                    stack.callback(archive_stream.close)
                else:
                    response = stack.enter_context(requests.get(
                        url, stream=True, timeout=(45, 300),
                        headers={"User-Agent": USER_AGENT, "Accept-Encoding": "identity"},
                    ))
                    response.raise_for_status()
                    content_length = response.headers.get("Content-Length")
                    remote_total = int(content_length) if content_length else 0
                    if remote_total:
                        summary["remote_compressed_bytes"] = remote_total
                        log(f"[{source_key}] Размер удалённого TAR: {remote_total:,} bytes")
                    counter = CountingReader(response.raw)
                    archive_stream = gzip.GzipFile(fileobj=counter, mode="rb")
                    stack.callback(archive_stream.close)

                if source_key == "second":
                    counter = archive_stream.source
                summary.setdefault("remote_compressed_bytes", remote_total)
                tar_mode = "r|"
                try:
                    with tarfile.open(fileobj=archive_stream, mode=tar_mode, bufsize=CHUNK_SIZE) as archive:
                        for member in archive:
                            summary["members_seen"] += 1
                            if not member.isfile():
                                continue
                            summary["regular_files"] += 1
                            member_path = member.name.replace("\\", "/")
                            candidates = ids_in_text(member_path)
                            candidates &= ids
                            suffix = Path(member_path).suffix.lower()
                            if candidates and suffix == ext:
                                extracted = archive.extractfile(member)
                                if extracted is None:
                                    summary["errors"].append(f"Не удалось прочитать TAR member: {member_path}")
                                else:
                                    if member.size >= 100 * 1024 * 1024:
                                        log(f"[{source_key}] Большой пакет: {member_path}; {member.size:,} bytes")
                                    parse_result = capture_package(
                                        extracted, member.size, is_crx,
                                        deadline=started + max_minutes * 60,
                                        member_path=member_path,
                                    )
                                    extracted.close()
                                    if parse_result.get("streamed_member_bytes") != member.size:
                                        mismatch = (
                                            f"Размер потока не совпал с TAR header для {member_path}: "
                                            f"{parse_result.get('streamed_member_bytes')} != {member.size}"
                                        )
                                        summary["errors"].append(mismatch)
                                        summary["complete"] = False
                                        parse_result["manifest_status"] = "member_stream_size_mismatch"
                                    for extension_id in sorted(candidates):
                                        writer.writerow(package_record(
                                            source_key, extension_id, archive_file, member_path,
                                            "CRX" if is_crx else "ZIP", member.size, parse_result,
                                            tar_mtime=member.mtime,
                                        ))
                                        summary["matched_package_files"] += 1
                                        matched_ids.add(extension_id)
                            else:
                                # Drain members explicitly in bounded blocks; this also handles
                                # 1–2 GiB files without buffering them in RAM or writing to disk.
                                extracted = archive.extractfile(member)
                                if extracted is not None:
                                    while True:
                                        block = extracted.read(CHUNK_SIZE)
                                        if not block:
                                            break
                                        if time.monotonic() >= started + max_minutes * 60:
                                            raise TimeoutError(
                                                f"Достигнут внутренний лимит {max_minutes} минут во время пропуска {member_path}"
                                            )
                                    extracted.close()
                            now = time.monotonic()
                            if now - started >= max_minutes * 60:
                                raise TimeoutError(
                                    f"Достигнут внутренний лимит {max_minutes} минут; частичный CSV сохранён "
                                    "до жёсткого лимита GitHub Actions, чтобы успеть загрузить артефакт."
                                )
                            if now - last_log >= 20:
                                elapsed = max(1.0, now - started)
                                read = counter.bytes_read
                                rate = read / elapsed / (1024 * 1024)
                                if remote_total and rate > 0:
                                    percent = min(100.0, read / remote_total * 100.0)
                                    remaining_seconds = max(0.0, remote_total - read) / (rate * 1024 * 1024)
                                    eta_text = f"; progress={percent:.1f}%; ETA={remaining_seconds/60:.1f} min"
                                else:
                                    eta_text = ""
                                downloaded_text = ""
                                if source_key == "second":
                                    fetched = raw_source.bytes_downloaded
                                    downloaded_text = f"; HTTP downloaded={fetched:,} bytes"
                                log(
                                    f"[{source_key}] members={summary['members_seen']:,}; "
                                    f"files={summary['regular_files']:,}; matches={summary['matched_package_files']:,}; "
                                    f"unique IDs={len(matched_ids):,}; TAR stream={read:,} bytes ({rate:.1f} MiB/s); "
                                    f"time={elapsed/60:.1f} min{eta_text}{downloaded_text}"
                                )
                                csv_handle.flush()
                                last_log = now
                    # Force the decompressor through its trailer so truncated/corrupt streams
                    # do not silently look like a complete TAR inventory.
                    while archive_stream.read(CHUNK_SIZE):
                        pass
                    if source_key == "second":
                        archive_stream.finish()
                    if source_key == "second":
                        summary["http_bytes_downloaded"] = raw_source.bytes_downloaded
                finally:
                    pass
            if not summary["errors"]:
                summary["complete"] = True
        except Exception as exc:  # noqa: BLE001 - keep partial inventory for merge/report
            message = f"{type(exc).__name__}: {exc}"
            summary["errors"].append(message)
            log(f"[{source_key}] ОШИБКА, сохранён частичный индекс: {message}")
        summary["compressed_bytes_read"] = counter.bytes_read if "counter" in locals() else 0
    summary["matched_unique_ids"] = len(matched_ids)
    summary["elapsed_seconds"] = round(time.monotonic() - started, 2)
    write_json(output_dir / "scan-summary.json", summary)
    log(f"[{source_key}] Завершено: complete={summary['complete']}; пакетов={summary['matched_package_files']:,}; ID={len(matched_ids):,}")
    return 0 if summary["complete"] else 1


def parse_personal_metadata(data_zip_path: Path, target_ids: set[str], output_dir: Path) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Read compact direct metadata records from data.json / combined.json files."""
    import zipfile as _zipfile
    metadata: dict[tuple[str, str], dict[str, Any]] = {}
    stats = {"json_files": 0, "records_with_id": 0, "unique_metadata_variants": 0, "parse_errors": []}

    def visit(value: Any, source_name: str):
        if isinstance(value, list):
            for item in value:
                yield from visit(item, source_name)
        elif isinstance(value, dict):
            extension_id = str(value.get("id", "")).strip().lower()
            if valid_id(extension_id):
                yield value, source_name
                # Related/recommended IDs are not independent primary records.
                return
            for key, child in value.items():
                if key.lower() in {"similar", "related", "recommended", "recommendations", "suggested"}:
                    continue
                if isinstance(child, (dict, list)):
                    yield from visit(child, source_name)

    try:
        with _zipfile.ZipFile(data_zip_path, "r") as bundle:
            infos = [i for i in bundle.infolist() if not i.is_dir() and i.filename.rsplit("/", 1)[-1].lower() in {"data.json", "combined.json"}]
            if not infos:
                stats["parse_errors"].append({"file": str(data_zip_path), "error": "В data.zip не найдено ни data.json, ни combined.json"})
            for info in infos:
                stats["json_files"] += 1
                try:
                    with bundle.open(info) as raw:
                        payload = json.load(io.TextIOWrapper(raw, encoding="utf-8-sig"))
                    for record, source_name in visit(payload, info.filename):
                        extension_id = str(record.get("id", "")).strip().lower()
                        if extension_id not in target_ids:
                            continue
                        stats["records_with_id"] += 1
                        row = {
                            "id": extension_id,
                            "source_json": source_name,
                            "name": record.get("name"),
                            "version": record.get("version"),
                            "manifest_version": record.get("manifestVer"),
                            "minimum_chrome_version": record.get("minChromeVer"),
                            "size": record.get("size"),
                            "update": record.get("update"),
                            "category_name": record.get("categoryName"),
                            "author": record.get("autor"),
                        }
                        signature = json.dumps({k: row[k] for k in row if k not in {"source_json"}}, ensure_ascii=False, sort_keys=True, default=str)
                        key = (extension_id, signature)
                        if key not in metadata:
                            metadata[key] = row
                        else:
                            old = metadata[key]
                            paths = set(str(old["source_json"]).split(" | "))
                            paths.add(source_name)
                            old["source_json"] = " | ".join(sorted(paths))
                except Exception as exc:  # noqa: BLE001
                    stats["parse_errors"].append({"file": info.filename, "error": f"{type(exc).__name__}: {exc}"})
    except Exception as exc:
        stats["parse_errors"].append({"file": str(data_zip_path), "error": f"{type(exc).__name__}: {exc}"})
    rows = list(metadata.values())
    stats["unique_metadata_variants"] = len(rows)
    write_csv(output_dir / "personal-metadata.csv", METADATA_FIELDS, rows)
    return rows, stats


def download_small_file(url: str, destination: Path, max_bytes: int) -> int:
    destination.parent.mkdir(parents=True, exist_ok=True)
    temp = destination.with_suffix(destination.suffix + ".part")
    total = 0
    with requests.get(url, stream=True, timeout=(45, 240), headers={"User-Agent": USER_AGENT}) as response:
        response.raise_for_status()
        content_length = int(response.headers.get("Content-Length", "0") or 0)
        if content_length and content_length > max_bytes:
            raise RuntimeError(f"Файл {url} больше лимита {max_bytes:,} bytes")
        with temp.open("wb") as handle:
            for block in response.iter_content(chunk_size=CHUNK_SIZE):
                if not block:
                    continue
                total += len(block)
                if total > max_bytes:
                    raise RuntimeError(f"Загрузка {url} превысила лимит {max_bytes:,} bytes")
                handle.write(block)
    temp.replace(destination)
    return total


def scan_personal(ids_path: Path, output_dir: Path, work_dir: Path) -> int:
    ids = load_ids(ids_path)
    output_dir.mkdir(parents=True, exist_ok=True)
    folder_data: dict[str, dict[str, Any]] = {}
    package_rows: list[dict[str, Any]] = []
    source_errors: list[str] = []
    source_stats: dict[str, Any] = {
        "source": "personal", "complete": True, "folder_scan_complete": True,
        "metadata_complete": True, "archives_scanned": 0, "archives_failed": 0,
        "remote_zip_bytes": {}, "errors": [],
    }
    started = time.monotonic()

    def get_rec(extension_id: str) -> dict[str, Any]:
        if extension_id not in folder_data:
            folder_data[extension_id] = {
                "id": extension_id, "folder_paths": set(), "folder_modified_times": {}, "category_archives": set(),
                "crx_count": 0, "crx_bytes": 0, "zip_count": 0, "zip_bytes": 0,
                "jpg_count": 0, "jpg_bytes": 0, "other_image_count": 0,
                "other_image_bytes": 0, "other_file_count": 0, "other_file_bytes": 0,
            }
        return folder_data[extension_id]

    for archive_name in PERSONAL_ZIPS:
        url = PERSONAL_BASE + archive_name
        log(f"[personal] Оглавление {archive_name}: чтение через HTTP Range (полный ZIP не скачивается)")
        try:
            with HTTPRangeFile(url) as remote:
                source_stats["remote_zip_bytes"][archive_name] = remote.size
                with zipfile.ZipFile(remote, "r", allowZip64=True) as bundle:
                    infos = bundle.infolist()
                    source_stats["archives_scanned"] += 1
                    source_stats.setdefault("entries_seen", 0)
                    for info in infos:
                        source_stats["entries_seen"] += 1
                        path = info.filename.replace("\\", "/")
                        segments = [p for p in path.split("/") if p]
                        path_ids: set[str] = set()
                        for segment in segments:
                            path_ids.update(ids_in_text(segment) & ids)
                        if not path_ids:
                            continue
                        parts = path.split("/")
                        is_dir = info.is_dir() or path.endswith("/")
                        parent_path = "/".join(parts[:-1])
                        filename = parts[-1] if parts else ""
                        suffix = Path(filename).suffix.lower()
                        for extension_id in path_ids:
                            rec = get_rec(extension_id)
                            rec["category_archives"].add(archive_name)
                            if is_dir:
                                folder_path = path.rstrip("/")
                                rec["folder_paths"].add(folder_path)
                                rec["folder_modified_times"][folder_path] = datetime(*info.date_time).isoformat(sep=" ")
                            elif parent_path:
                                rec["folder_paths"].add(parent_path)
                            if is_dir:
                                continue
                            file_size = int(info.file_size)
                            if suffix == ".crx":
                                rec["crx_count"] += 1
                                rec["crx_bytes"] += file_size
                                fn_version, fn_mv = filename_version(filename)
                                package_rows.append({
                                    "source": "personal", "id": extension_id, "archive_file": archive_name,
                                    "member_path": path, "package_format": "CRX",
                                    "package_size_bytes": file_size, "zip_payload_size_bytes": "",
                                    "outer_zip_compressed_bytes": int(info.compress_size), "tar_mtime": "",
                                    "member_timestamp": datetime(*info.date_time).isoformat(sep=" "),
                                    "filename_version": fn_version, "filename_manifest_version": fn_mv,
                                    "name": "", "version": fn_version, "version_name": "",
                                    "manifest_version": fn_mv, "minimum_chrome_version": "", "update_url": "",
                                    "manifest_status": "not_parsed_in_personal_zip", "manifest_sha256": "",
                                    "description_sha256": "", "crx_format_version": "",
                                })
                            elif suffix == ".zip":
                                rec["zip_count"] += 1
                                rec["zip_bytes"] += file_size
                                fn_version, fn_mv = filename_version(filename)
                                package_rows.append({
                                    "source": "personal", "id": extension_id, "archive_file": archive_name,
                                    "member_path": path, "package_format": "ZIP",
                                    "package_size_bytes": file_size, "zip_payload_size_bytes": file_size,
                                    "outer_zip_compressed_bytes": int(info.compress_size), "tar_mtime": "",
                                    "member_timestamp": datetime(*info.date_time).isoformat(sep=" "),
                                    "filename_version": fn_version, "filename_manifest_version": fn_mv,
                                    "name": "", "version": fn_version, "version_name": "",
                                    "manifest_version": fn_mv, "minimum_chrome_version": "", "update_url": "",
                                    "manifest_status": "not_parsed_in_personal_zip", "manifest_sha256": "",
                                    "description_sha256": "", "crx_format_version": "",
                                })
                            elif suffix in {".jpg", ".jpeg"}:
                                rec["jpg_count"] += 1
                                rec["jpg_bytes"] += file_size
                            elif suffix in {".png", ".webp", ".gif", ".bmp", ".avif"}:
                                rec["other_image_count"] += 1
                                rec["other_image_bytes"] += file_size
                            else:
                                rec["other_file_count"] += 1
                                rec["other_file_bytes"] += file_size
                    log(f"[personal] {archive_name}: entries={len(infos):,}; ZIP size={remote.size:,} bytes")
        except Exception as exc:  # noqa: BLE001
            source_stats["archives_failed"] += 1
            source_stats["folder_scan_complete"] = False
            source_stats["complete"] = False
            message = f"{archive_name}: {type(exc).__name__}: {exc}"
            source_stats["errors"].append(message)
            log(f"[personal] Ошибка {message}")

    folder_rows: list[dict[str, Any]] = []
    for extension_id, rec in folder_data.items():
        if rec["crx_count"]:
            status = "crx_present"
        elif rec["zip_count"]:
            status = "zip_present_no_crx"
        elif rec["jpg_count"] and not rec["other_file_count"] and not rec["other_image_count"]:
            status = "jpg_only"
        elif rec["jpg_count"] or rec["other_image_count"]:
            status = "images_and_other_files" if rec["other_file_count"] else "images_only_no_package"
        elif rec["other_file_count"]:
            status = "other_files_only"
        else:
            status = "empty_folder"
        modified_times = [f"{path} = {stamp}" for path, stamp in sorted(rec["folder_modified_times"].items())]
        folder_rows.append({**rec, "folder_count": len(rec["folder_paths"]), "folder_paths": rec["folder_paths"],
                            "folder_modified_times": modified_times, "status": status})

    write_csv(output_dir / "packages.csv", PACKAGE_FIELDS, package_rows)
    write_csv(output_dir / "personal-folders.csv", PERSONAL_FOLDER_FIELDS, folder_rows)
    source_stats["unique_ids_with_any_archive_entry"] = len(folder_data)
    source_stats["ids_with_crx"] = sum(1 for row in folder_rows if row["crx_count"])
    source_stats["ids_with_jpg_only"] = sum(1 for row in folder_rows if row["status"] == "jpg_only")
    source_stats["ids_with_empty_folder"] = sum(1 for row in folder_rows if row["status"] == "empty_folder")
    source_stats["package_files"] = len(package_rows)
    source_stats["elapsed_seconds"] = round(time.monotonic() - started, 2)

    # The small metadata ZIP contributes versions/name even where package files
    # were deleted from a personal category ZIP. These are catalogue metadata,
    # not proof that a package file is present.
    data_zip_path = work_dir / "personal-data.zip"
    try:
        log("[personal metadata] Скачивание компактного data.zip для версий и метаданных (не CRX-пакетов)")
        data_size = download_small_file(PERSONAL_DATA_URL, data_zip_path, MAX_PERSONAL_DATA_ZIP)
        _, metadata_stats = parse_personal_metadata(data_zip_path, ids, output_dir)
        source_stats["personal_data_zip_bytes"] = data_size
        source_stats["personal_metadata"] = metadata_stats
        if metadata_stats["parse_errors"]:
            source_stats["metadata_complete"] = False
            source_stats["complete"] = False
            source_stats["errors"].extend(metadata_stats["parse_errors"])
    except Exception as exc:  # noqa: BLE001
        source_stats["metadata_complete"] = False
        source_stats["complete"] = False
        source_stats["personal_metadata"] = {"error": f"{type(exc).__name__}: {exc}"}
        source_stats["errors"].append(source_stats["personal_metadata"]["error"])

    write_json(output_dir / "scan-summary.json", source_stats)
    log(f"[personal] Готово: complete={source_stats['complete']}; папок/ID={len(folder_rows):,}; CRX/ZIP={len(package_rows):,}")
    return 0 if source_stats["complete"] else 1


def read_csv_rows(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def read_summary(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"complete": False, "errors": [f"Не найден файл {path}"]}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        return {"complete": False, "errors": [f"Не удалось прочитать {path}: {exc}"]}


def parse_int(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def distinct_values(rows: list[dict[str, Any]], field: str) -> list[str]:
    values = {str(row.get(field, "")).strip() for row in rows if str(row.get(field, "")).strip()}
    return sorted(values, key=lambda x: (not x[:1].isdigit(), x.lower()))


def merge_results(ids_path: Path, personal_dir: Path, first_dir: Path, second_dir: Path,
                  output_dir: Path) -> int:
    ids = sorted(load_ids(ids_path))
    output_dir.mkdir(parents=True, exist_ok=True)
    personal_packages = read_csv_rows(personal_dir / "packages.csv")
    first_packages = read_csv_rows(first_dir / "packages.csv")
    second_packages = read_csv_rows(second_dir / "packages.csv")
    personal_folders = {row["id"]: row for row in read_csv_rows(personal_dir / "personal-folders.csv") if row.get("id")}
    personal_metadata = read_csv_rows(personal_dir / "personal-metadata.csv")
    summaries = {
        "personal": read_summary(personal_dir / "scan-summary.json"),
        "first": read_summary(first_dir / "scan-summary.json"),
        "second": read_summary(second_dir / "scan-summary.json"),
    }
    all_packages = personal_packages + first_packages + second_packages
    by_id: dict[str, dict[str, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    for row in all_packages:
        extension_id = row.get("id", "")
        if extension_id in ids:
            by_id[extension_id][row.get("source", "unknown")].append(row)
    metadata_by_id: dict[str, list[dict[str, str]]] = defaultdict(list)
    for row in personal_metadata:
        if row.get("id") in ids:
            metadata_by_id[row["id"]].append(row)

    id_rows: list[dict[str, Any]] = []
    version_difference_rows: list[dict[str, Any]] = []
    version_difference_ids: set[str] = set()
    conflict_field_counts: Counter[str] = Counter()
    large_rows: list[dict[str, Any]] = []
    conflict_fields = [
        "version", "manifest_version", "version_name", "minimum_chrome_version",
        "name", "update_url", "manifest_sha256", "description_sha256",
        "package_size_bytes", "size", "update", "category_name", "author",
    ]

    for extension_id in ids:
        packages = by_id.get(extension_id, {})
        p = packages.get("personal", [])
        a = packages.get("first", [])
        b = packages.get("second", [])
        folder = personal_folders.get(extension_id, {})
        metadata = metadata_by_id.get(extension_id, [])
        meta_versions = sorted({str(row.get("version", "")).strip() for row in metadata if row.get("version")})
        meta_mvs = sorted({str(row.get("manifest_version", "")).strip() for row in metadata if row.get("manifest_version")})
        meta_min = sorted({str(row.get("minimum_chrome_version", "")).strip() for row in metadata if row.get("minimum_chrome_version")})
        meta_names = sorted({str(row.get("name", "")).strip() for row in metadata if row.get("name")})
        meta_sizes = sorted({str(row.get("size", "")).strip() for row in metadata if row.get("size")})
        meta_categories = sorted({str(row.get("category_name", "")).strip() for row in metadata if row.get("category_name")})
        meta_authors = sorted({str(row.get("author", "")).strip() for row in metadata if row.get("author")})
        meta_updates = sorted({str(row.get("update", "")).strip() for row in metadata if row.get("update")})
        meta_sources = sorted({path for row in metadata for path in str(row.get("source_json", "")).split(" | ") if path})

        def totals(rows: list[dict[str, Any]]) -> tuple[int, int, list[str]]:
            sizes = [parse_int(row.get("package_size_bytes")) for row in rows]
            return len(rows), sum(sizes), sorted({str(x) for x in sizes})

        p_count, p_bytes, p_sizes = totals(p)
        a_count, a_bytes, a_sizes = totals(a)
        b_count, b_bytes, b_sizes = totals(b)
        p_versions = distinct_values(p, "version")
        a_versions = distinct_values(a, "version")
        b_versions = distinct_values(b, "version")
        personal_scan_complete = bool(summaries["personal"].get("folder_scan_complete", summaries["personal"].get("complete")))
        personal_metadata_complete = bool(summaries["personal"].get("metadata_complete", summaries["personal"].get("complete")))
        first_scan_complete = bool(summaries["first"].get("complete"))
        second_scan_complete = bool(summaries["second"].get("complete"))
        folder_status = folder.get("status", "not_found" if personal_scan_complete else "unknown_scan_incomplete")

        id_rows.append({
            "id": extension_id,
            "personal_folder_status": folder_status,
            "personal_scan_complete": personal_scan_complete,
            "personal_metadata_complete": personal_metadata_complete,
            "first_scan_complete": first_scan_complete,
            "second_scan_complete": second_scan_complete,
            "personal_folder_count": parse_int(folder.get("folder_count")),
            "personal_folder_paths": folder.get("folder_paths", ""),
            "personal_folder_modified_times": folder.get("folder_modified_times", ""),
            "personal_category_archives": folder.get("category_archives", ""),
            "personal_crx_count": p_count,
            "personal_crx_total_bytes": p_bytes,
            "personal_crx_sizes_bytes": " | ".join(p_sizes),
            "personal_zip_count": parse_int(folder.get("zip_count")),
            "personal_zip_total_bytes": parse_int(folder.get("zip_bytes")),
            "personal_jpg_count": parse_int(folder.get("jpg_count")),
            "personal_jpg_total_bytes": parse_int(folder.get("jpg_bytes")),
            "personal_other_file_count": parse_int(folder.get("other_file_count")) + parse_int(folder.get("other_image_count")),
            "personal_data_json_names": " | ".join(meta_names),
            "personal_data_json_versions": " | ".join(meta_versions),
            "personal_data_json_manifest_versions": " | ".join(meta_mvs),
            "personal_data_json_min_chrome_versions": " | ".join(meta_min),
            "personal_data_json_store_sizes": " | ".join(meta_sizes),
            "personal_data_json_categories": " | ".join(meta_categories),
            "personal_data_json_authors": " | ".join(meta_authors),
            "personal_data_json_updates": " | ".join(meta_updates),
            "personal_data_json_source_paths": " | ".join(meta_sources),
            "personal_package_versions": " | ".join(p_versions),
            "first_crx_count": a_count,
            "first_crx_total_bytes": a_bytes,
            "first_crx_sizes_bytes": " | ".join(a_sizes),
            "first_crx_versions": " | ".join(a_versions),
            "second_zip_count": b_count,
            "second_zip_total_bytes": b_bytes,
            "second_zip_sizes_bytes": " | ".join(b_sizes),
            "second_zip_versions": " | ".join(b_versions),
            "present_in_personal_archive_entry": folder_status not in {"not_found", "unknown_scan_incomplete"},
            "present_in_personal_package_file": bool(p_count or parse_int(folder.get("zip_count"))),
            "present_in_first_package_archive": bool(a_count),
            "present_in_second_package_archive": bool(b_count),
            "package_occurrences_all_sources": p_count + a_count + b_count,
        })

        # Collect values together with their origin. The normalized CSV below
        # emits one row per (ID, differing field, source, value), which is much
        # easier to filter/sort than JSON blobs inside a single CSV cell.
        source_values: dict[str, set[tuple[str, str]]] = defaultdict(set)
        all_values: dict[str, set[str]] = defaultdict(set)
        for src, rows in (("Личный CRX/ZIP", p), ("Первый архив CRX", a), ("Второй архив ZIP", b)):
            for row in rows:
                for field in conflict_fields:
                    raw_value = row.get(field, "")
                    value = str(raw_value).strip() if raw_value is not None else ""
                    if value:
                        source_values[field].add((src, value))
                        all_values[field].add(value)

        meta_field_map = {
            "version": meta_versions,
            "manifest_version": meta_mvs,
            "minimum_chrome_version": meta_min,
            "name": meta_names,
            "size": meta_sizes,
            "category_name": meta_categories,
            "author": meta_authors,
            "update": meta_updates,
        }
        for field, values in meta_field_map.items():
            for value in values:
                value = str(value).strip()
                if value:
                    source_values[field].add(("Личный data.zip", value))
                    all_values[field].add(value)

        for field in conflict_fields:
            values = all_values.get(field, set())
            if len(values) <= 1:
                continue
            version_difference_ids.add(extension_id)
            conflict_field_counts[field] += 1
            for source, value in sorted(source_values[field], key=lambda item: (item[0].casefold(), item[1].casefold(), item[1])):
                version_difference_rows.append({
                    "id": extension_id,
                    "field": field,
                    "source": source,
                    "value": value,
                })

    package_rows = sorted(all_packages, key=lambda x: (x.get("id", ""), x.get("source", ""), x.get("member_path", "")))
    for row in package_rows:
        size = parse_int(row.get("package_size_bytes"))
        if size >= 100 * 1024 * 1024:
            large_rows.append({
                "id": row.get("id"), "source": row.get("source"), "archive_file": row.get("archive_file"),
                "member_path": row.get("member_path"), "package_size_bytes": size,
                "size_mib": round(size / (1024 * 1024), 2),
                "version": row.get("version"), "manifest_version": row.get("manifest_version"),
                "name": row.get("name"), "member_timestamp": row.get("member_timestamp"),
                "manifest_status": row.get("manifest_status"),
            })
    large_rows.sort(key=lambda x: x["package_size_bytes"], reverse=True)

    ID_FIELDS = [
        "id", "personal_folder_status", "personal_scan_complete", "personal_metadata_complete",
        "first_scan_complete",
        "second_scan_complete", "personal_folder_paths", "personal_folder_modified_times",
        "personal_category_archives",
        "personal_folder_count", "personal_crx_count", "personal_crx_total_bytes", "personal_crx_sizes_bytes",
        "personal_zip_count", "personal_zip_total_bytes", "personal_jpg_count", "personal_jpg_total_bytes",
        "personal_other_file_count", "personal_data_json_names", "personal_data_json_versions",
        "personal_data_json_manifest_versions", "personal_data_json_min_chrome_versions",
        "personal_data_json_store_sizes", "personal_data_json_categories", "personal_data_json_authors",
        "personal_data_json_updates", "personal_data_json_source_paths", "personal_package_versions",
        "first_crx_count", "first_crx_total_bytes", "first_crx_sizes_bytes", "first_crx_versions",
        "second_zip_count", "second_zip_total_bytes", "second_zip_sizes_bytes", "second_zip_versions",
        "present_in_personal_archive_entry", "present_in_personal_package_file",
        "present_in_first_package_archive",
        "present_in_second_package_archive", "package_occurrences_all_sources",
    ]
    write_csv(output_dir / "id-size-summary.csv", ID_FIELDS, id_rows)
    write_csv(output_dir / "package-inventory.csv", PACKAGE_FIELDS, package_rows)
    write_csv(output_dir / "version-differences.csv",
              ["id", "field", "source", "value"], version_difference_rows)
    write_csv(output_dir / "large-packages-over-100MiB.csv",
              ["id", "source", "archive_file", "member_path", "package_size_bytes", "size_mib", "version", "manifest_version", "name", "member_timestamp", "manifest_status"],
              large_rows)

    source_id_sets: dict[str, set[str]] = {
        "personal": {row.get("id", "") for row in personal_packages if row.get("id")},
        "first": {row.get("id", "") for row in first_packages if row.get("id")},
        "second": {row.get("id", "") for row in second_packages if row.get("id")},
    }
    folder_ids = set(personal_folders)
    states = Counter(row.get("personal_folder_status", "not_found") for row in id_rows)
    large_thresholds = {
        "100 MiB": sum(1 for row in large_rows if row["package_size_bytes"] >= 100 * 1024 * 1024),
        "500 MiB": sum(1 for row in large_rows if row["package_size_bytes"] >= 500 * 1024 * 1024),
        "1 GiB": sum(1 for row in large_rows if row["package_size_bytes"] >= 1024 ** 3),
        "2 GiB": sum(1 for row in large_rows if row["package_size_bytes"] >= 2 * 1024 ** 3),
    }
    complete = {key: bool(value.get("complete")) for key, value in summaries.items()}
    all_complete = all(complete.values())
    lines = [
        "# Инвентаризация CRX/ZIP расширений Chrome",
        "",
        f"**ID в исходном объединённом списке:** {len(ids):,}".replace(",", " "),
        "",
        "## Результаты по трём архивам",
        "",
        "| Источник | ID с пакетами | Файлов пакетов | Суммарный размер пакетов | Сканирование |",
        "|---|---:|---:|---:|---|",
    ]
    labels = {"personal": "Личные 22 ZIP-архива", "first": "Первый архив: CRX", "second": "Второй архив: ZIP"}
    for key in ("personal", "first", "second"):
        rows_for_source = personal_packages if key == "personal" else first_packages if key == "first" else second_packages
        files = len(rows_for_source)
        total_bytes = sum(parse_int(row.get("package_size_bytes")) for row in rows_for_source)
        total_text = f"{total_bytes:,} bytes".replace(",", " ")
        lines.append(f"| {labels[key]} | {len(source_id_sets[key]):,} | {files:,} | {total_text} | {'полностью' if complete[key] else 'НЕПОЛНО / ОШИБКА'} |".replace(",", " "))
    lines.extend([
        "",
        "## Личный архив: состояние папок",
        "",
        "| Состояние | ID |",
        "|---|---:|",
    ])
    state_labels = {
        "crx_present": "Есть CRX",
        "zip_present_no_crx": "Есть ZIP, но нет CRX",
        "jpg_only": "Только JPG",
        "images_only_no_package": "Только изображения",
        "images_and_other_files": "Изображения и другие файлы",
        "other_files_only": "Только другие файлы",
        "empty_folder": "Пустая папка",
        "not_found": "Папка/файл не найден",
        "unknown_scan_incomplete": "Не проверено из-за неполного сканирования",
    }
    for key, label in state_labels.items():
        lines.append(f"| {label} | {states.get(key, 0):,} |".replace(",", " "))
    lines.extend([
        "",
        "## Различия версий и манифестов",
        "",
        f"ID, у которых различаются версии или выбранные поля: **{len(version_difference_ids):,}**".replace(",", " "),
        "",
        "CSV содержит отдельную строку для каждого различающегося поля, источника и значения. Сравниваются версии, manifest_version, minimum_chrome_version, version_name, name, update_url, размеры пакетов и SHA-256 манифеста/описания.",
        "Различие SHA-256 при одинаковой версии означает, что соответствующее содержимое манифеста или описания различается.",
        "",
        "| Поле | ID с различиями |",
        "|---|---:|",
    ])
    for field, count in sorted(conflict_field_counts.items(), key=lambda item: (-item[1], item[0])):
        lines.append(f"| `{field}` | {count:,} |".replace(",", " "))
    lines.extend([
        "",
        "## Крупные пакеты",
        "",
        "| Порог | Количество пакетов |",
        "|---|---:|",
    ])
    for label, count in large_thresholds.items():
        lines.append(f"| Не меньше {label} | {count:,} |".replace(",", " "))
    if large_rows:
        lines.extend(["", "### Самые большие пакеты", "", "| ID | Источник | Размер | Версия | Путь |", "|---|---|---:|---|---|"])
        for row in large_rows[:15]:
            path = str(row.get("member_path", "")).replace("|", "\\|")
            size = f"{row['package_size_bytes']:,} bytes".replace(",", " ")
            lines.append(f"| `{row['id']}` | {row['source']} | {size} | {row.get('version') or '—'} | `{path}` |")
    lines.extend([
        "",
        "## Статус полного сканирования",
        "",
    ])
    for key in ("personal", "first", "second"):
        s = summaries[key]
        state = "полностью" if s.get("complete") else "НЕПОЛНО"
        lines.append(f"- **{labels[key]}:** {state}; время: {s.get('elapsed_seconds', 0):.1f} с.")
        for error in s.get("errors", [])[:3]:
            if isinstance(error, dict):
                detail = f"{error.get('file')}: {error.get('error')}"
            else:
                detail = str(error)
            lines.append(f"  - Ошибка: {detail[:300]}")
    lines.extend([
        "",
        "## Файлы результатов",
        "",
        "- `id-size-summary.csv` — одна строка на каждый ID из общего списка; размеры и наличие пакетов во всех трёх источниках, состояние личной папки и версии из личных JSON.",
        "- `package-inventory.csv` — отдельная строка на каждую найденную копию CRX/ZIP с путём, размером, версией и данными manifest.json, если удалось прочитать.",
        "- `version-differences.csv` — нормализованная таблица: ID, поле, источник и отличающееся значение; удобно фильтровать в Excel/LibreOffice.",
        "- `large-packages-over-100MiB.csv` — пакеты от 100 MiB для дальнейшей очистки.",
        "",
        "Размеры CRX/ZIP указаны в байтах самого пакета (TAR member size или ZIP central directory file_size). Для личных ZIP дополнительно записан размер сжатого элемента внутри категории.",
        "Большие TAR-файлы читались последовательно блоками по 4 MiB; пакеты целиком не скачивались и не помещались в память. Личные ZIP исследовались через HTTP Range только по оглавлению.",
        "Проверка manifest.json ограничена первыми 4 MiB и последними 8 MiB каждого пакета. Если структура пакета необычная или центральный каталог слишком велик, размер и ID всё равно сохраняются, а причина неполучения версии указывается в manifest_status.",
    ])
    report_md = "\n".join(lines) + "\n"
    (output_dir / "report-ru.md").write_text(report_md, encoding="utf-8")
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as handle:
            handle.write(report_md + "\n")
    log(f"[merge] ID summary: {output_dir / 'id-size-summary.csv'} ({len(id_rows):,} rows)")
    log(f"[merge] Package inventory: {len(package_rows):,} rows; IDs with differences: {len(version_difference_ids):,}; difference rows: {len(version_difference_rows):,}")
    return 0 if all_complete else 1


def main() -> int:
    parser = argparse.ArgumentParser(description="Поточная инвентаризация CRX/ZIP архивов Chrome")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("scan-first", "scan-second"):
        p = sub.add_parser(name)
        p.add_argument("--ids", required=True, type=Path)
        p.add_argument("--output", required=True, type=Path)
        p.add_argument("--max-minutes", type=int, default=345)
    p = sub.add_parser("probe-second")
    p.add_argument("--output", required=True, type=Path)
    p.add_argument("--github-output", type=Path)
    p = sub.add_parser("benchmark-second-ranges")
    p.add_argument("--output", required=True, type=Path)
    p.add_argument("--github-output", type=Path)
    p = sub.add_parser("scan-personal")
    p.add_argument("--ids", required=True, type=Path)
    p.add_argument("--output", required=True, type=Path)
    p.add_argument("--work-dir", required=True, type=Path)
    p = sub.add_parser("merge")
    p.add_argument("--ids", required=True, type=Path)
    p.add_argument("--personal", required=True, type=Path)
    p.add_argument("--first", required=True, type=Path)
    p.add_argument("--second", required=True, type=Path)
    p.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()

    if args.command == "scan-first":
        return scan_tar("first", args.ids, args.output, args.max_minutes)
    if args.command == "scan-second":
        return scan_tar("second", args.ids, args.output, args.max_minutes)
    if args.command == "benchmark-second-ranges":
        info = benchmark_http_ranges()
        write_json(args.output, info)
        log(json.dumps(info, ensure_ascii=False, indent=2))
        if args.github_output:
            args.github_output.parent.mkdir(parents=True, exist_ok=True)
            with args.github_output.open("a", encoding="utf-8") as handle:
                handle.write(f"range_benchmark_ok={'true' if all(x.get('complete') for x in info.get('tests', [])) else 'false'}\n")
                handle.write(f"range_workers=8\n")
                handle.write(f"range_speedup={info.get('speedup_vs_single', 0)}\n")
        return 0 if all(x.get("complete") for x in info.get("tests", [])) else 1
    if args.command == "probe-second":
        info = probe_xz_index()
        write_json(args.output, info)
        log(json.dumps(info, ensure_ascii=False, indent=2))
        if args.github_output:
            args.github_output.parent.mkdir(parents=True, exist_ok=True)
            with args.github_output.open("a", encoding="utf-8") as handle:
                handle.write(f"block_count={info.get('block_count', 0)}\n")
                handle.write(f"parallel_decode_possible={'true' if info.get('parallel_decode_possible') else 'false'}\n")
                handle.write(f"probe_ok={'true' if info.get('xz_index_valid') else 'false'}\n")
        if not info.get("xz_index_valid"):
            return 1
        return 0
    if args.command == "scan-personal":
        return scan_personal(args.ids, args.output, args.work_dir)
    if args.command == "merge":
        return merge_results(args.ids, args.personal, args.first, args.second, args.output)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
