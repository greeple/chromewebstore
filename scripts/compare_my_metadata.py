#!/usr/bin/env python3
"""Compare a personal Chrome Web Store data.zip with the scraped metadata.tar.gz.

The large TAR.GZ is read sequentially from the network and is never saved as a
complete file. data.zip is downloaded to the runner (about a few hundred MiB).
The script stores temporary indexes in SQLite and writes small JSONL parts.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import html
import json
import os
import re
import sqlite3
import tarfile
import time
import unicodedata
import zipfile
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, BinaryIO, Iterator

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

DEFAULT_DATA_ZIP_URL = "https://archive.org/download/chrome-webstore-archive/data.zip"
DEFAULT_METADATA_TAR_URL = "https://archive.org/download/chrome-webstore-extension-scrape/metadata.tar.gz"
ID_RE = re.compile(r"^[a-z]{32}$")
MAX_PREVIEW_CHARS = 420
MAX_MEMBER_BYTES = 16 * 1024 * 1024


def log(message: str) -> None:
    print(message, flush=True)


def make_session() -> requests.Session:
    session = requests.Session()
    retries = Retry(
        total=5,
        connect=5,
        read=5,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(("GET",)),
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retries, pool_connections=4, pool_maxsize=4)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": "ChromeArchiveMetadataComparator/1.0 (GitHub Actions)"})
    return session


def download_file(url: str, destination: Path) -> None:
    """Download the smaller data.zip with restart-on-failure retries."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    session = make_session()
    last_error: Exception | None = None
    for attempt in range(1, 6):
        try:
            if destination.exists():
                destination.unlink()
            log(f"[download] {url}")
            with session.get(url, stream=True, timeout=(30, 180)) as response:
                response.raise_for_status()
                total = int(response.headers.get("Content-Length", "0") or 0)
                done = 0
                last_report = time.monotonic()
                with destination.open("wb") as out:
                    for block in response.iter_content(chunk_size=1024 * 1024):
                        if not block:
                            continue
                        out.write(block)
                        done += len(block)
                        now = time.monotonic()
                        if now - last_report >= 15:
                            suffix = f" / {total:,}" if total else ""
                            log(f"[download] {done:,} bytes{suffix}")
                            last_report = now
            log(f"[download] finished: {destination.stat().st_size:,} bytes")
            return
        except Exception as exc:  # noqa: BLE001 - retry the whole small file
            last_error = exc
            log(f"[download] attempt {attempt}/5 failed: {exc}")
            try:
                destination.unlink(missing_ok=True)
            except OSError:
                pass
            if attempt < 5:
                time.sleep(min(30, attempt * 5))
    raise RuntimeError(f"Could not download {url}: {last_error}")


def text_normal_form(value: Any) -> str:
    if value is None:
        return ""
    if not isinstance(value, str):
        value = str(value)
    value = html.unescape(value)
    value = unicodedata.normalize("NFC", value)
    return " ".join(value.split())


def text_info(value: Any) -> dict[str, Any]:
    """Keep a short preview plus length/hash, not megabytes of descriptions."""
    if value is None:
        raw_type = "null"
        raw = ""
    elif isinstance(value, str):
        raw_type = "empty_string" if value == "" else "text"
        raw = value
    else:
        raw_type = type(value).__name__
        raw = str(value)

    normalized = text_normal_form(raw)
    digest = hashlib.sha256(normalized.encode("utf-8")).hexdigest()
    preview = raw.strip().replace("\r\n", "\n").replace("\r", "\n")[:MAX_PREVIEW_CHARS]
    if len(raw.strip()) > MAX_PREVIEW_CHARS:
        preview += "…"
    return {
        "preview": preview,
        "raw_chars": len(raw),
        "normalized_chars": len(normalized),
        "sha256_normalized": digest,
        "value_type": raw_type,
        "is_empty": normalized == "",
    }



def compact_user_record(record: dict[str, Any], source_entry: str) -> dict[str, Any]:
    """Project a personal data.json object to fields useful for later decisions."""
    compact: dict[str, Any] = {
        "id": str(record.get("id", "")).strip(),
        "name": record.get("name"),
        "linkName": record.get("linkName"),
        "namelocale": record.get("namelocale"),
        "shortDesc": text_info(record.get("shortDesc")),
        "descLocale": text_info(record.get("descLocale")),
        "desc": text_info(record.get("desc")),
        "version": record.get("version"),
        "update": record.get("update"),
        "updateText": record.get("updateText"),
        "size": record.get("size"),
        "minChromeVer": record.get("minChromeVer"),
        "manifestVer": record.get("manifestVer"),
        "offline": record.get("offline"),
        "rating": record.get("rating"),
        "ratingCount": record.get("ratingCount"),
        "installs": record.get("installs"),
        "categoryOldStoreLink": record.get("categoryOldStoreLink"),
        "categoryName": record.get("categoryName"),
        "categoryNewStoreLink": record.get("categoryNewStoreLink"),
        "autor": record.get("autor"),
        "nameAutorLink": record.get("nameAutorLink"),
        "site": record.get("site"),
        "mail": record.get("mail"),
        "privacy": record.get("privacy"),
        "price": record.get("price"),
        "os": record.get("os"),
        "icon": record.get("icon"),
        "thumb440x280": record.get("thumb440x280"),
        "thumbBig": record.get("thumbBig"),
        "similar": _bounded_list(record.get("similar"), 20),
        "screenshots": _screenshot_urls(record.get("screenshots"), 5),
        "source_entry": source_entry,
    }
    # Remove optional empty values while keeping the three description fields,
    # because null versus empty string is one of the things being investigated.
    for key in list(compact):
        if key in {"id", "shortDesc", "descLocale", "desc", "source_entry"}:
            continue
        if compact[key] is None or compact[key] == "" or compact[key] == []:
            compact.pop(key, None)
    return compact


def _bounded_list(value: Any, limit: int) -> list[Any] | None:
    if not isinstance(value, list):
        return None
    return value[:limit]


def _screenshot_urls(value: Any, limit: int) -> list[str] | None:
    if not isinstance(value, list):
        return None
    urls: list[str] = []
    for item in value:
        if isinstance(item, (list, tuple)) and len(item) > 1 and isinstance(item[1], str):
            urls.append(item[1])
        elif isinstance(item, str):
            urls.append(item)
    return urls[:limit] or None


class JsonlChunkWriter:
    """Write multiple small UTF-8 JSONL parts with record and byte caps."""

    def __init__(self, directory: Path, prefix: str, max_records: int, max_bytes: int):
        self.directory = directory
        self.prefix = prefix
        self.max_records = max_records
        self.max_bytes = max_bytes
        self.directory.mkdir(parents=True, exist_ok=True)
        self.file: Any = None
        self.part = 0
        self.records = 0
        self.bytes = 0
        self.total_records = 0

    def _open(self) -> None:
        self.part += 1
        path = self.directory / f"{self.prefix}-{self.part:04d}.jsonl"
        self.file = path.open("w", encoding="utf-8", newline="\n")
        self.records = 0
        self.bytes = 0

    def write(self, obj: Any) -> None:
        line = json.dumps(obj, ensure_ascii=False, separators=(",", ":"), default=str) + "\n"
        encoded_size = len(line.encode("utf-8"))
        if self.file is None or (
            self.records and (self.records >= self.max_records or self.bytes + encoded_size > self.max_bytes)
        ):
            self.close_current()
            self._open()
        self.file.write(line)
        self.records += 1
        self.bytes += encoded_size
        self.total_records += 1

    def close_current(self) -> None:
        if self.file is not None:
            self.file.close()
            self.file = None

    def close(self) -> None:
        self.close_current()


def iter_json_array(stream: BinaryIO, source_name: str) -> Iterator[Any]:
    """Stream a top-level JSON array using only the Python standard library."""
    text = io.TextIOWrapper(stream, encoding="utf-8", errors="strict")
    first = ""
    while True:
        char = text.read(1)
        if not char:
            break
        if char not in " \t\r\n":
            first = char
            break

    if first == "[":
        decoder = json.JSONDecoder()
        buffer = text.read(64 * 1024)
        pos = 0
        while True:
            while pos < len(buffer) and buffer[pos] in " \t\r\n,":
                pos += 1
            if pos < len(buffer) and buffer[pos] == "]":
                return
            if pos >= len(buffer):
                more = text.read(64 * 1024)
                if not more:
                    raise ValueError(f"Unexpected EOF in JSON array: {source_name}")
                buffer = buffer[pos:] + more
                pos = 0
                continue
            try:
                item, end = decoder.raw_decode(buffer, pos)
            except json.JSONDecodeError:
                more = text.read(64 * 1024)
                if not more:
                    raise ValueError(f"Invalid or truncated JSON array in {source_name}")
                if pos:
                    buffer = buffer[pos:]
                    pos = 0
                buffer += more
                continue
            yield item
            pos = end
            if pos >= 1024 * 1024:
                buffer = buffer[pos:]
                pos = 0
        return

    if first == "{":
        # The published personal exports are arrays. This fallback covers a
        # single object or a wrapper object if the source format changes.
        parsed = json.loads(first + text.read())
        if isinstance(parsed, dict):
            if isinstance(parsed.get("items"), list):
                yield from parsed["items"]
            elif "id" in parsed:
                yield parsed
            else:
                list_values = [value for value in parsed.values() if isinstance(value, list)]
                if len(list_values) == 1:
                    yield from list_values[0]
                else:
                    raise ValueError(f"Unsupported JSON object wrapper in {source_name}")
        elif isinstance(parsed, list):
            yield from parsed
        return
    raise ValueError(f"Expected a JSON array/object in {source_name}; first character={first!r}")


def make_database(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA temp_store=FILE")
    conn.execute(
        "CREATE TABLE user_items (id TEXT PRIMARY KEY, data_json TEXT NOT NULL, score INTEGER NOT NULL, source_entries TEXT NOT NULL)"
    )
    conn.execute("CREATE TABLE api_items (id TEXT PRIMARY KEY, data_json TEXT NOT NULL, parse_status TEXT NOT NULL)")
    conn.execute("CREATE TABLE productivity_shard_ids (id TEXT PRIMARY KEY)")
    conn.execute("CREATE TABLE productivity_combined_ids (id TEXT PRIMARY KEY)")
    return conn


def record_score(data: dict[str, Any]) -> int:
    score = 0
    for key, value in data.items():
        if key in {"id", "source_entry"}:
            continue
        if isinstance(value, dict) and "is_empty" in value:
            score += 1 if not value["is_empty"] else 0
        elif value not in (None, "", [], {}):
            score += 1
    return score


def import_user_data(
    data_zip_path: Path,
    conn: sqlite3.Connection,
    output: Path,
    max_records: int,
    max_bytes: int,
) -> dict[str, Any]:
    log("[data.zip] opening and scanning personal JSON files")
    stats: dict[str, Any] = {
        "json_files": [],
        "records_seen": 0,
        "records_with_valid_id": 0,
        "records_without_id": 0,
        "duplicate_records": 0,
        "combined_records": 0,
        "combined_missing_in_shards": 0,
        "shards_missing_in_combined": 0,
        "file_errors": [],
    }
    duplicate_writer = JsonlChunkWriter(output / "diagnostics" / "duplicate-user-records", "duplicates", max_records, max_bytes)
    seen_unique = 0

    with zipfile.ZipFile(data_zip_path, "r") as archive:
        json_names = sorted(
            name for name in archive.namelist()
            if not name.endswith("/") and name.lower().endswith(".json")
        )
        stats["json_files"] = json_names
        if not json_names:
            raise RuntimeError("No .json files were found inside data.zip")

        for name in json_names:
            is_combined = name.lower().endswith("/combined.json") or name.lower() == "combined.json"
            is_productivity_part = "7-productivity/" in name.replace("\\", "/") and not is_combined
            category = str(Path(name).parent).replace("\\", "/")
            log(f"[data.zip] {name}")
            file_count = 0
            try:
                with archive.open(name, "r") as stream:
                    for record in iter_json_array(stream, name):
                        if not isinstance(record, dict):
                            continue
                        stats["records_seen"] += 1
                        extension_id = str(record.get("id", "")).strip().lower()
                        if not ID_RE.fullmatch(extension_id):
                            stats["records_without_id"] += 1
                            continue
                        stats["records_with_valid_id"] += 1
                        file_count += 1

                        if is_combined:
                            conn.execute("INSERT OR IGNORE INTO productivity_combined_ids(id) VALUES (?)", (extension_id,))
                            stats["combined_records"] += 1
                            continue
                        if is_productivity_part:
                            conn.execute("INSERT OR IGNORE INTO productivity_shard_ids(id) VALUES (?)", (extension_id,))

                        compact = compact_user_record(record, name)
                        compact["source_category"] = category
                        encoded = json.dumps(compact, ensure_ascii=False, separators=(",", ":"))
                        score = record_score(compact)
                        row = conn.execute(
                            "SELECT data_json, score, source_entries FROM user_items WHERE id=?",
                            (extension_id,),
                        ).fetchone()
                        if row is None:
                            conn.execute(
                                "INSERT INTO user_items(id,data_json,score,source_entries) VALUES(?,?,?,?)",
                                (extension_id, encoded, score, json.dumps([name], ensure_ascii=False)),
                            )
                            seen_unique += 1
                        else:
                            stats["duplicate_records"] += 1
                            prior_data = json.loads(row[0])
                            prior_entries = json.loads(row[2])
                            if name not in prior_entries:
                                prior_entries.append(name)
                            duplicate_writer.write({
                                "id": extension_id,
                                "previous_selected_entry": prior_data.get("source_entry"),
                                "duplicate_entry": name,
                                "same_compact_record": _comparable_user(prior_data) == _comparable_user(compact),
                                "selected_record_replaced": score > int(row[1]),
                            })
                            if score > int(row[1]):
                                conn.execute(
                                    "UPDATE user_items SET data_json=?,score=?,source_entries=? WHERE id=?",
                                    (encoded, score, json.dumps(prior_entries, ensure_ascii=False), extension_id),
                                )
                            else:
                                conn.execute(
                                    "UPDATE user_items SET source_entries=? WHERE id=?",
                                    (json.dumps(prior_entries, ensure_ascii=False), extension_id),
                                )
                        if stats["records_seen"] % 10000 == 0:
                            conn.commit()
                            log(f"[data.zip] records seen: {stats['records_seen']:,}; unique: {seen_unique:,}")
                log(f"[data.zip] {name}: {file_count:,} valid IDs")
            except Exception as exc:  # noqa: BLE001 - keep other categories inspectable
                stats["file_errors"].append({"file": name, "error": str(exc)})
                log(f"[data.zip] ERROR in {name}: {exc}")

    conn.commit()
    duplicate_writer.close()
    stats["unique_user_ids"] = conn.execute("SELECT COUNT(*) FROM user_items").fetchone()[0]
    stats["productivity_shard_unique_ids"] = conn.execute("SELECT COUNT(*) FROM productivity_shard_ids").fetchone()[0]
    stats["productivity_combined_unique_ids"] = conn.execute("SELECT COUNT(*) FROM productivity_combined_ids").fetchone()[0]
    stats["productivity_combined_only_ids"] = conn.execute(
        "SELECT COUNT(*) FROM productivity_combined_ids c LEFT JOIN productivity_shard_ids s USING(id) WHERE s.id IS NULL"
    ).fetchone()[0]
    stats["productivity_shards_only_ids"] = conn.execute(
        "SELECT COUNT(*) FROM productivity_shard_ids s LEFT JOIN productivity_combined_ids c USING(id) WHERE c.id IS NULL"
    ).fetchone()[0]
    return stats


def _comparable_user(data: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in data.items() if key not in {"source_entry", "source_category"}}


def write_user_chunks(conn: sqlite3.Connection, output: Path, max_records: int, max_bytes: int) -> int:
    """Write the selected (most complete) unique personal records after deduplication."""
    writer = JsonlChunkWriter(output / "my-data-chunks", "my-data", max_records, max_bytes)
    count = 0
    for extension_id, data_json, entries_json in conn.execute(
        "SELECT id, data_json, source_entries FROM user_items ORDER BY id"
    ):
        item = json.loads(data_json)
        entries = json.loads(entries_json)
        item["source_entries"] = entries
        item["source_categories"] = sorted({str(Path(entry).parent).replace("\\", "/") for entry in entries})
        writer.write(item)
        count += 1
    writer.close()
    return count


def _find_detail_payload(value: Any) -> Any | None:
    """Find ["getitemdetailresponse", payload] anywhere in the API response."""
    stack = [value]
    while stack:
        current = stack.pop()
        if isinstance(current, list):
            if len(current) >= 2 and current[0] == "getitemdetailresponse":
                return current[1]
            stack.extend(reversed(current))
        elif isinstance(current, dict):
            stack.extend(current.values())
    return None


def _find_primary_row(value: Any, extension_id: str) -> list[Any] | None:
    stack = [value]
    while stack:
        current = stack.pop()
        if isinstance(current, list):
            if len(current) >= 7 and current[0] == extension_id:
                return current
            stack.extend(reversed(current))
        elif isinstance(current, dict):
            stack.extend(current.values())
    return None


def _first_manifest(value: Any) -> dict[str, Any] | None:
    stack = [value]
    while stack:
        current = stack.pop()
        if isinstance(current, str):
            candidate = current.strip()
            if candidate.startswith("{") and "manifest_version" in candidate:
                try:
                    parsed = json.loads(candidate)
                    if isinstance(parsed, dict):
                        return parsed
                except json.JSONDecodeError:
                    pass
        elif isinstance(current, list):
            stack.extend(reversed(current))
        elif isinstance(current, dict):
            stack.extend(current.values())
    return None


def parse_api_payload(raw: bytes, extension_id: str) -> tuple[dict[str, Any], str]:
    """Extract primary-item fields from one raw Chrome Web Store API response."""
    try:
        text = raw.decode("utf-8-sig", errors="replace")
        stripped = text.lstrip()
        if stripped.startswith(")]}'"):
            newline = stripped.find("\n")
            text = stripped[newline + 1:] if newline >= 0 else ""
        parsed = json.loads(text)
    except Exception as exc:  # noqa: BLE001
        return {"id": extension_id}, f"json_error: {exc}"

    detail_payload = _find_detail_payload(parsed)
    if detail_payload is None:
        return {"id": extension_id}, "getitemdetailresponse_not_found"
    row = _find_primary_row(detail_payload, extension_id)
    if row is None:
        return {"id": extension_id}, "primary_row_not_found"

    def at(index: int) -> Any:
        return row[index] if len(row) > index else None

    full_description = detail_payload[1] if isinstance(detail_payload, list) and len(detail_payload) > 1 else None
    manifest_container = detail_payload[9] if isinstance(detail_payload, list) and len(detail_payload) > 9 else None
    manifest = _first_manifest(manifest_container)
    api: dict[str, Any] = {
        "id": extension_id,
        "name": at(1),
        "author": at(2),
        "icon_url": at(3),
        "thumbnail_url": at(4),
        "short_description": text_info(at(6)),
        "full_description": text_info(full_description),
        "category_path": at(9),
        "category_name": at(10),
        "permalink": at(11),
        "rating": at(12),
        "version": detail_payload[6] if isinstance(detail_payload, list) and len(detail_payload) > 6 else None,
        "update_date": detail_payload[7] if isinstance(detail_payload, list) and len(detail_payload) > 7 else None,
        "store_language_list": detail_payload[8] if isinstance(detail_payload, list) and len(detail_payload) > 8 else None,
    }
    if isinstance(manifest, dict):
        api["manifest"] = {
            key: manifest.get(key)
            for key in ("name", "description", "version", "manifest_version", "minimum_chrome_version")
            if manifest.get(key) is not None
        }
    # Trim null/empty non-description values but retain text slots to distinguish
    # absent data from empty strings in the raw response.
    for key in list(api):
        if key in {"id", "short_description", "full_description"}:
            continue
        if api[key] is None or api[key] == "":
            api.pop(key, None)
    return api, "ok"


def compare_text_values(left: Any, right: Any) -> str:
    left_info = left if isinstance(left, dict) and "sha256_normalized" in left else text_info(left)
    right_info = right if isinstance(right, dict) and "sha256_normalized" in right else text_info(right)
    left_empty = bool(left_info.get("is_empty"))
    right_empty = bool(right_info.get("is_empty"))
    if left_info.get("sha256_normalized") == right_info.get("sha256_normalized"):
        return "equal" if not left_empty else "both_empty"
    if left_empty and right_empty:
        return "both_empty"
    if left_empty:
        return "user_empty_api_has_text"
    if right_empty:
        return "user_has_text_api_empty"
    return "different_text"


def build_field_comparison(user: dict[str, Any], api: dict[str, Any]) -> tuple[dict[str, str], dict[str, Any]]:
    api_manifest = api.get("manifest") if isinstance(api.get("manifest"), dict) else {}
    fields: dict[str, tuple[Any, Any]] = {
        "name": (user.get("name"), api.get("name")),
        "author": (user.get("autor"), api.get("author")),
        "version": (user.get("version"), api.get("version")),
        "manifestVer": (user.get("manifestVer"), api_manifest.get("manifest_version")),
        "minChromeVer": (user.get("minChromeVer"), api_manifest.get("minimum_chrome_version")),
        "categoryOldStoreLink": (user.get("categoryOldStoreLink"), api.get("category_path")),
        "categoryName": (user.get("categoryName"), api.get("category_name")),
        "rating": (user.get("rating"), api.get("rating")),
        "shortDesc_vs_api_short": (user.get("shortDesc"), api.get("short_description")),
        "descLocale_vs_api_full": (user.get("descLocale"), api.get("full_description")),
        "desc_vs_api_full": (user.get("desc"), api.get("full_description")),
    }
    statuses: dict[str, str] = {}
    details: dict[str, Any] = {}
    for field, (left, right) in fields.items():
        status = compare_text_values(left, right)
        statuses[field] = status
        left_info = left if isinstance(left, dict) and "sha256_normalized" in left else text_info(left)
        right_info = right if isinstance(right, dict) and "sha256_normalized" in right else text_info(right)
        details[field] = {
            "status": status,
            "user_value": left_info,
            "api_value": right_info,
            "null_empty_type_mismatch": (
                left_info.get("is_empty") and right_info.get("is_empty")
                and left_info.get("value_type") != right_info.get("value_type")
            ),
        }
    return statuses, details


def process_metadata_tar(
    url: str,
    conn: sqlite3.Connection,
    output: Path,
    max_records: int,
    max_bytes: int,
    limit: int = 0,
) -> dict[str, Any]:
    log(f"[metadata.tar.gz] streaming full archive: {url}")
    stats: dict[str, Any] = {
        "metadata_scan_limit": limit,
        "tar_members": 0,
        "metadata_files": 0,
        "metadata_ids": 0,
        "metadata_parse_ok": 0,
        "metadata_parse_errors": 0,
        "oversized_metadata_files": 0,
        "non_metadata_files": 0,
    }
    api_writer = JsonlChunkWriter(output / "api-metadata-chunks", "api-metadata", max_records, max_bytes)
    errors_writer = JsonlChunkWriter(output / "diagnostics" / "metadata-parse-errors", "parse-errors", max_records, max_bytes)
    diff_writer = JsonlChunkWriter(output / "field-differences", "field-differences", max_records, max_bytes)
    field_counts: dict[str, Counter[str]] = defaultdict(Counter)
    status_examples: dict[str, list[dict[str, Any]]] = defaultdict(list)
    session = make_session()
    started = time.monotonic()
    last_log = started

    try:
        with session.get(url, stream=True, timeout=(30, 240)) as response:
            response.raise_for_status()
            response.raw.decode_content = True
            with tarfile.open(fileobj=response.raw, mode="r|gz") as archive:
                for member in archive:
                    stats["tar_members"] += 1
                    if not member.isfile():
                        continue
                    normalized_name = member.name.replace("\\", "/")
                    if not normalized_name.startswith("metadata/"):
                        stats["non_metadata_files"] += 1
                        continue
                    extension_id = normalized_name.split("/", 1)[1].strip("/")
                    if "/" in extension_id or not ID_RE.fullmatch(extension_id):
                        stats["non_metadata_files"] += 1
                        continue
                    if limit and stats["metadata_files"] >= limit:
                        break
                    stats["metadata_files"] += 1
                    stats["metadata_ids"] += 1
                    if member.size > MAX_MEMBER_BYTES:
                        stats["oversized_metadata_files"] += 1
                        api_compact = {"id": extension_id}
                        parse_status = f"skipped_oversize_{member.size}"
                    else:
                        source = archive.extractfile(member)
                        if source is None:
                            api_compact = {"id": extension_id}
                            parse_status = "extractfile_failed"
                        else:
                            raw = source.read(MAX_MEMBER_BYTES + 1)
                            api_compact, parse_status = parse_api_payload(raw, extension_id)
                    if parse_status == "ok":
                        stats["metadata_parse_ok"] += 1
                    else:
                        stats["metadata_parse_errors"] += 1
                        errors_writer.write({"id": extension_id, "member": member.name, "status": parse_status})

                    if parse_status != "ok":
                        api_compact["parse_status"] = parse_status
                    api_json = json.dumps(api_compact, ensure_ascii=False, separators=(",", ":"))
                    conn.execute(
                        "INSERT OR REPLACE INTO api_items(id,data_json,parse_status) VALUES(?,?,?)",
                        (extension_id, api_json, parse_status),
                    )
                    api_writer.write(api_compact)

                    user_row = conn.execute("SELECT data_json FROM user_items WHERE id=?", (extension_id,)).fetchone()
                    if user_row is not None and parse_status == "ok":
                        user_compact = json.loads(user_row[0])
                        statuses, details = build_field_comparison(user_compact, api_compact)
                        for field, status in statuses.items():
                            field_counts[field][status] += 1
                        interesting = {
                            field: detail for field, detail in details.items()
                            if detail["status"] not in {"equal", "both_empty"}
                            or detail["null_empty_type_mismatch"]
                        }
                        if interesting:
                            diff_writer.write({"id": extension_id, "fields": interesting})
                            for field in interesting:
                                if len(status_examples[field]) < 8:
                                    status_examples[field].append({"id": extension_id, **interesting[field]})

                    if stats["metadata_files"] % 1000 == 0:
                        conn.commit()
                    now = time.monotonic()
                    if now - last_log >= 20:
                        elapsed = now - started
                        rate = stats["metadata_files"] / max(elapsed, 1)
                        log(
                            f"[metadata.tar.gz] {stats['metadata_files']:,} metadata files; "
                            f"{rate:.1f}/sec; parse ok {stats['metadata_parse_ok']:,}; "
                            f"errors {stats['metadata_parse_errors']:,}"
                        )
                        last_log = now
    finally:
        conn.commit()
        api_writer.close()
        errors_writer.close()
        diff_writer.close()

    stats["unique_api_ids"] = conn.execute("SELECT COUNT(*) FROM api_items").fetchone()[0]
    stats["unique_user_ids"] = conn.execute("SELECT COUNT(*) FROM user_items").fetchone()[0]
    stats["intersection_ids"] = conn.execute(
        "SELECT COUNT(*) FROM user_items u INNER JOIN api_items a USING(id)"
    ).fetchone()[0]
    stats["only_user_ids"] = conn.execute(
        "SELECT COUNT(*) FROM user_items u LEFT JOIN api_items a USING(id) WHERE a.id IS NULL"
    ).fetchone()[0]
    stats["only_api_ids"] = conn.execute(
        "SELECT COUNT(*) FROM api_items a LEFT JOIN user_items u USING(id) WHERE u.id IS NULL"
    ).fetchone()[0]
    stats["field_comparison_counts"] = {key: dict(value) for key, value in field_counts.items()}
    stats["field_comparison_examples"] = dict(status_examples)
    return stats


def write_ids_and_merged(
    conn: sqlite3.Connection,
    output: Path,
    max_records: int,
    max_bytes: int,
) -> dict[str, int]:
    log("[output] writing merged compact union in small JSONL parts")
    writer = JsonlChunkWriter(output / "merged-compact-chunks", "merged", max_records, max_bytes)
    # A UNION + LEFT JOIN gives a stable, sorted union without materializing all
    # IDs in Python memory.
    query = """
        SELECT u.id, u.data_json, a.data_json
        FROM user_items u LEFT JOIN api_items a ON a.id=u.id
        UNION ALL
        SELECT a.id, NULL, a.data_json
        FROM api_items a LEFT JOIN user_items u ON u.id=a.id
        WHERE u.id IS NULL
        ORDER BY 1
    """
    count = 0
    with (output / "ids" / "ids-in-both.txt").open("w", encoding="utf-8", newline="\n") as both_file, \
         (output / "ids" / "only-in-my-data.txt").open("w", encoding="utf-8", newline="\n") as my_only_file, \
         (output / "ids" / "only-in-api-metadata.txt").open("w", encoding="utf-8", newline="\n") as api_only_file:
        # Re-write these lists deterministically from the completed indexes.
        for (extension_id,) in conn.execute(
            "SELECT u.id FROM user_items u INNER JOIN api_items a USING(id) ORDER BY u.id"
        ):
            both_file.write(extension_id + "\n")
        for (extension_id,) in conn.execute(
            "SELECT u.id FROM user_items u LEFT JOIN api_items a USING(id) WHERE a.id IS NULL ORDER BY u.id"
        ):
            my_only_file.write(extension_id + "\n")
        for (extension_id,) in conn.execute(
            "SELECT a.id FROM api_items a LEFT JOIN user_items u USING(id) WHERE u.id IS NULL ORDER BY a.id"
        ):
            api_only_file.write(extension_id + "\n")

    for extension_id, user_json, api_json in conn.execute(query):
        writer.write({
            "id": extension_id,
            "my_data": json.loads(user_json) if user_json else None,
            "api_metadata": json.loads(api_json) if api_json else None,
        })
        count += 1
    writer.close()

    combined_only = output / "diagnostics" / "productivity-combined-only-ids.txt"
    shards_only = output / "diagnostics" / "productivity-parts-only-ids.txt"
    combined_only.parent.mkdir(parents=True, exist_ok=True)
    with combined_only.open("w", encoding="utf-8", newline="\n") as f:
        for (extension_id,) in conn.execute(
            "SELECT c.id FROM productivity_combined_ids c LEFT JOIN productivity_shard_ids s USING(id) WHERE s.id IS NULL ORDER BY c.id"
        ):
            f.write(extension_id + "\n")
    with shards_only.open("w", encoding="utf-8", newline="\n") as f:
        for (extension_id,) in conn.execute(
            "SELECT s.id FROM productivity_shard_ids s LEFT JOIN productivity_combined_ids c USING(id) WHERE c.id IS NULL ORDER BY s.id"
        ):
            f.write(extension_id + "\n")

    return {"merged_union_records": count}


def write_reports(output: Path, user_stats: dict[str, Any], api_stats: dict[str, Any], merged_stats: dict[str, int]) -> None:
    summary = {
        "data_source": "chrome-webstore-archive/data.zip",
        "api_source": "chrome-webstore-extension-scrape/metadata.tar.gz",
        "user": user_stats,
        "api": api_stats,
        "merged": merged_stats,
        "notes": [
            "Only metadata/<ID> TAR paths count as primary API IDs; IDs mentioned inside related/recommended items are not counted as primary records.",
            "7-productivity/combined.json is checked against productivity/1..5 and is not double-counted in the personal catalog.",
            "Description comparisons are text-level comparisons: shortDesc vs API short description; descLocale and desc vs API full description.",
            "Text previews are capped. Full description text remains in the original Internet Archive data.zip / metadata.tar.gz, not copied into these compact outputs.",
            "store_language_list is kept as returned by the API; it is not treated as the language of the actual description text.",
        ],
    }
    (output / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")

    field_rows = []
    for field, counts in sorted(api_stats.get("field_comparison_counts", {}).items()):
        for status, count in sorted(counts.items()):
            field_rows.append((field, status, count))
    with (output / "field-comparison-counts.csv").open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["field", "status", "count"])
        writer.writerows(field_rows)

    readme_lines = [
        "# Chrome archive metadata comparison",
        "",
        "## Sources",
        "- Personal data: `chrome-webstore-archive/data.zip`.",
        "- API scrape: `chrome-webstore-extension-scrape/metadata.tar.gz`.",
        "",
        "## ID comparison",
        f"- Unique IDs in personal JSON: **{api_stats.get('unique_user_ids', user_stats.get('unique_user_ids', 0)):,}**",
        f"- Unique primary metadata IDs: **{api_stats.get('unique_api_ids', 0):,}**",
        f"- In both: **{api_stats.get('intersection_ids', 0):,}**",
        f"- Only in personal JSON: **{api_stats.get('only_user_ids', 0):,}**",
        f"- Only in API metadata: **{api_stats.get('only_api_ids', 0):,}**",
        "",
        "## Personal JSON import",
        f"- JSON files: **{len(user_stats.get('json_files', []))}**",
        f"- Records with valid IDs (including duplicate appearances): **{user_stats.get('records_with_valid_id', 0):,}**",
        f"- Unique personal IDs: **{user_stats.get('unique_user_ids', 0):,}**",
        f"- Duplicate appearances: **{user_stats.get('duplicate_records', 0):,}**",
        f"- Records without a valid 32-letter ID: **{user_stats.get('records_without_id', 0):,}**",
        "",
        "## API TAR scan",
        f"- Scan limit: **{api_stats.get('metadata_scan_limit', 0) or 'full archive'}**",
        f"- Metadata files: **{api_stats.get('metadata_files', 0):,}**",
        f"- Parsed successfully: **{api_stats.get('metadata_parse_ok', 0):,}**",
        f"- Parse errors / skipped: **{api_stats.get('metadata_parse_errors', 0):,}**",
        "",
        "## Productivity combined.json check",
        f"- Unique IDs in folders 1..5: **{user_stats.get('productivity_shard_unique_ids', 0):,}**",
        f"- Unique IDs in combined.json: **{user_stats.get('productivity_combined_unique_ids', 0):,}**",
        f"- Only in combined.json: **{user_stats.get('productivity_combined_only_ids', 0):,}**",
        f"- Only in folders 1..5: **{user_stats.get('productivity_shards_only_ids', 0):,}**",
        "",
        "## Files",
        "- `ids/ids-in-both.txt`, `ids/only-in-my-data.txt`, `ids/only-in-api-metadata.txt`: ID comparison.",
        "- `my-data-chunks/`: compact personal records, split into small JSONL files.",
        "- `api-metadata-chunks/`: compact primary API records, split into small JSONL files.",
        "- `merged-compact-chunks/`: union of both sources, one compact JSON object per ID.",
        "- `field-differences/`: only records where compared values differ or have a null/empty distinction.",
        "- `field-comparison-counts.csv`: aggregate comparison counts.",
        "- `diagnostics/`: duplicate personal records, malformed API responses, productivity set differences.",
        "",
        "## Description comparison rules",
        "- Names, author, version, manifest version, minimum Chrome version, old category path/name and rating are compared where both sources provide a value.",
        "- `shortDesc` ↔ API short description.",
        "- `descLocale` ↔ API full description (candidate comparison; field name does not prove a locale).",
        "- `desc` ↔ API full description.",
        "- `null`, empty string, and non-empty text are retained as distinct source states. Equality ignores repeated whitespace and Unicode normalization differences.",
        "- Full text is not copied into these compact reports. Previews are capped at 420 characters; normalized SHA-256 and character counts are included.",
        "",
        "## Caveats",
        "- API related/recommended extension IDs are not counted as primary IDs. Only the `metadata/<ID>` member path is used as the primary identifier.",
        "- Failed parsing does not mean the extension was absent; the member path still counts as a primary ID.",
        "- `store_language_list` is not interpreted as the language of the description itself.",
    ]
    (output / "README.md").write_text("\n".join(readme_lines) + "\n", encoding="utf-8")

    # Small GitHub Actions summary with counts plus examples.
    gh_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if gh_summary:
        with open(gh_summary, "a", encoding="utf-8") as f:
            f.write("\n## Chrome archive comparison\n\n")
            f.write("| Metric | Count |\n|---|---:|\n")
            rows = [
                ("Personal unique IDs", api_stats.get("unique_user_ids", 0)),
                ("Primary API metadata IDs", api_stats.get("unique_api_ids", 0)),
                ("IDs in both", api_stats.get("intersection_ids", 0)),
                ("Only in personal data", api_stats.get("only_user_ids", 0)),
                ("Only in API metadata", api_stats.get("only_api_ids", 0)),
                ("API parse errors", api_stats.get("metadata_parse_errors", 0)),
            ]
            for label, value in rows:
                f.write(f"| {label} | {value:,} |\n")
            f.write("\n### Description comparison counts\n\n")
            f.write("| Field | Status | Count |\n|---|---|---:|\n")
            for field, counts in sorted(api_stats.get("field_comparison_counts", {}).items()):
                for status, count in sorted(counts.items()):
                    f.write(f"| `{field}` | `{status}` | {count:,} |\n")
            f.write("\nThe full compact outputs are in the workflow artifact `chrome-metadata-comparison`.\n")
            if api_stats.get("metadata_scan_limit", 0):
                f.write("\n**Warning:** this run used a metadata scan limit; ID differences and field counts cover only the scanned prefix of the TAR.\n")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-zip-url", default=DEFAULT_DATA_ZIP_URL)
    parser.add_argument("--metadata-tar-url", default=DEFAULT_METADATA_TAR_URL)
    parser.add_argument("--output", type=Path, default=Path("comparison-output"))
    parser.add_argument("--work", type=Path, default=Path("work"))
    parser.add_argument("--records-per-part", type=int, default=1000)
    parser.add_argument("--max-part-mb", type=int, default=4)
    parser.add_argument("--metadata-limit", type=int, default=0, help="Test mode: stop after N metadata members; 0 means all")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.records_per_part < 1 or args.max_part_mb < 1:
        raise SystemExit("records-per-part and max-part-mb must be positive")

    output = args.output
    work = args.work
    output.mkdir(parents=True, exist_ok=True)
    work.mkdir(parents=True, exist_ok=True)
    for directory in ("ids", "diagnostics"):
        (output / directory).mkdir(parents=True, exist_ok=True)

    data_zip_path = work / "personal-data.zip"
    download_file(args.data_zip_url, data_zip_path)

    database_path = work / "comparison.sqlite3"
    database_path.unlink(missing_ok=True)
    conn = make_database(database_path)
    max_bytes = args.max_part_mb * 1024 * 1024

    try:
        user_stats = import_user_data(data_zip_path, conn, output, args.records_per_part, max_bytes)
        user_stats["compact_chunks_written"] = write_user_chunks(conn, output, args.records_per_part, max_bytes)
        api_stats = process_metadata_tar(
            args.metadata_tar_url,
            conn,
            output,
            args.records_per_part,
            max_bytes,
            args.metadata_limit,
        )
        merged_stats = write_ids_and_merged(conn, output, args.records_per_part, max_bytes)
        write_reports(output, user_stats, api_stats, merged_stats)
    finally:
        conn.close()

    log("[done] comparison completed")
    log(f"[done] results: {output.resolve()}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        log("[interrupted] stopped by user/runner")
        raise SystemExit(130)
