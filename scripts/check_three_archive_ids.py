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

SCRIPT_VERSION = "2026-12-13.3"
PERSONAL_JSON_BASENAMES = frozenset({"data.json", "combined.json"})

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
                    log(f"[download] {done:,}{suffix}")
                    last_log = now
    tmp.replace(destination)
    log(f"[download] complete: {done:,} bytes")
    return done


def write_ids(path: Path, ids: set[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="ascii", newline="\n") as handle:
        for extension_id in sorted(ids):
            handle.write(extension_id + "\n")


def save_progress_ids(path: Path, ids: set[str], already_written: set[str]) -> None:
    """Append only newly discovered IDs, so a timed-out run still leaves a checkpoint."""
    new_ids = ids - already_written
    if not new_ids:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="ascii", newline="\n") as handle:
        for extension_id in sorted(new_ids):
            handle.write(extension_id + "\n")
    already_written.update(new_ids)


def load_api_metadata_cache(cache_dir: Path) -> tuple[set[str], dict[str, Any]] | None:
    """Load a previously completed API ID scan; reject incomplete or malformed caches."""
    ids_path = cache_dir / "api-metadata-ids.txt"
    stats_path = cache_dir / "api-metadata-stats.json"
    if not ids_path.is_file() or not stats_path.is_file():
        return None
    try:
        with ids_path.open("r", encoding="ascii") as handle:
            ids = {line.strip().lower() for line in handle if line.strip()}
        stats = json.loads(stats_path.read_text(encoding="utf-8"))
        if not ids or any(not ID_RE.fullmatch(value) for value in ids):
            raise ValueError("cached ID list is empty or contains invalid IDs")
        if not isinstance(stats, dict) or stats.get("complete") is not True:
            raise ValueError("cached scan statistics do not mark the scan complete")
        if stats.get("unique_primary_ids") != len(ids):
            raise ValueError("cached ID count does not match cached statistics")
        stats["cache_used"] = True
        return ids, stats
    except (OSError, UnicodeError, json.JSONDecodeError, TypeError, ValueError) as exc:
        log(f"[metadata cache] Ignoring invalid cache: {exc}")
        return None


def save_api_metadata_cache(cache_dir: Path, ids: set[str], stats: dict[str, Any]) -> None:
    """Persist only a fully completed API ID scan for reuse by later workflow runs."""
    cache_dir.mkdir(parents=True, exist_ok=True)
    write_ids(cache_dir / "api-metadata-ids.txt", ids)
    cached_stats = dict(stats)
    cached_stats["cache_used"] = False
    (cache_dir / "api-metadata-stats.json").write_text(
        json.dumps(cached_stats, ensure_ascii=False, indent=2), encoding="utf-8"
    )


def get_api_metadata_ids(
    session: requests.Session, output_dir: Path, cache_dir: Path
) -> tuple[set[str], dict[str, Any]]:
    """Read cached primary IDs or scan metadata/<id> paths from the streamed TAR."""
    checkpoint_path = output_dir / "source-id-lists" / "api-metadata-ids-progress.txt"
    final_path = output_dir / "source-id-lists" / "api-metadata-ids.txt"

    cached = load_api_metadata_cache(cache_dir)
    if cached is not None:
        ids, stats = cached
        write_ids(final_path, ids)
        checkpoint_path.unlink(missing_ok=True)
        log(
            f"\n[1/3] Reusing cached API metadata ID list: {len(ids):,} IDs "
            f"(original scan: {stats.get('elapsed_seconds', 0) / 60:.1f} min)"
        )
        return ids, stats

    checkpoint_path.unlink(missing_ok=True)
    final_path.unlink(missing_ok=True)
    ids: set[str] = set()
    progress_written: set[str] = set()
    stats: dict[str, Any] = {
        "tar_members": 0,
        "metadata_files": 0,
        "directories": 0,
        "invalid_metadata_paths": 0,
        "unique_primary_ids": 0,
        "compressed_bytes_read": 0,
        "elapsed_seconds": 0,
        "complete": False,
        "cache_used": False,
    }

    log("\n[1/3] Scanning primary IDs from metadata.tar.gz")
    log(f"[metadata] using {TAR_BUFFER // (1024 * 1024)} MiB TAR buffer; explicitly draining member payloads")
    started = time.monotonic()
    last_report = started
    last_members = 0
    last_bytes = 0

    with session.get(API_METADATA_URL, stream=True, timeout=(30, 300)) as response:
        response.raise_for_status()
        content_length = int(response.headers.get("Content-Length", "0") or 0)
        if content_length:
            log(f"[metadata] remote compressed size: {content_length / (1024**3):.2f} GiB")
        response.raw.decode_content = True
        counted = CountingReader(response.raw)
        with tarfile.open(fileobj=counted, mode="r|gz", bufsize=TAR_BUFFER) as archive:
            for member in archive:
                stats["tar_members"] += 1
                name = member.name.replace("\\", "/").lstrip("./")

                if member.isdir():
                    stats["directories"] += 1
                elif member.isfile():
                    if name.startswith("metadata/"):
                        relative = name[len("metadata/"):].strip("/")
                        if "/" not in relative and ID_RE.fullmatch(relative):
                            ids.add(relative.lower())
                            stats["metadata_files"] += 1
                        else:
                            stats["invalid_metadata_paths"] += 1

                    # Explicitly drain every file member in large chunks. In stream
                    # mode this is much faster than tarfile's tiny default skip reads.
                    extracted = archive.extractfile(member)
                    if extracted is not None:
                        while extracted.read(DRAIN_CHUNK):
                            pass
                        extracted.close()
                # Other TAR member types are uncommon; the next() call handles them.

                now = time.monotonic()
                if stats["tar_members"] % 10_000 == 0 or now - last_report >= 30:
                    elapsed = max(0.1, now - started)
                    total_rate = stats["metadata_files"] / elapsed
                    interval = max(0.1, now - last_report)
                    interval_rate = (stats["tar_members"] - last_members) / interval
                    bytes_mib = counted.bytes_read / (1024 * 1024)
                    speed_mib = (counted.bytes_read - last_bytes) / (1024 * 1024) / interval
                    remaining = max(0, EXPECTED_API_FILES - stats["metadata_files"])
                    eta_min = remaining / total_rate / 60 if total_rate else 0
                    log(
                        f"[metadata] members={stats['tar_members']:,}; "
                        f"metadata files={stats['metadata_files']:,}; IDs={len(ids):,}; "
                        f"read={bytes_mib:,.0f} MiB; speed={speed_mib:,.1f} MiB/s; "
                        f"rate={interval_rate:,.0f} members/s; rough ETA={eta_min:.1f} min"
                    )
                    save_progress_ids(checkpoint_path, ids, progress_written)
                    last_report = now
                    last_members = stats["tar_members"]
                    last_bytes = counted.bytes_read

        stats["compressed_bytes_read"] = counted.bytes_read

    stats["unique_primary_ids"] = len(ids)
    stats["elapsed_seconds"] = round(time.monotonic() - started, 2)
    stats["complete"] = True
    if not ids:
        raise RuntimeError("metadata.tar.gz scan completed but found no valid metadata/<id> paths")
    write_ids(final_path, ids)
    checkpoint_path.unlink(missing_ok=True)
    save_api_metadata_cache(cache_dir, ids, stats)
    log(
        f"[metadata] COMPLETE: {len(ids):,} IDs from {stats['metadata_files']:,} metadata files; "
        f"{stats['compressed_bytes_read'] / (1024**3):.2f} GiB read in {stats['elapsed_seconds'] / 60:.1f} min"
    )
    log(f"[metadata cache] Saved completed ID scan to {cache_dir}")
    return ids, stats


def get_second_txt_ids(session: requests.Session, output_dir: Path) -> tuple[set[str], dict[str, Any]]:
    ids: set[str] = set()
    stats = {"lines": 0, "lines_with_id": 0, "lines_without_id": 0, "multiple_id_lines": 0}
    log("\n[2/3] Reading every-chrome-extension.txt")
    with session.get(SECOND_LIST_URL, stream=True, timeout=(30, 120)) as response:
        response.raise_for_status()
        for raw_line in response.iter_lines(decode_unicode=True):
            if raw_line is None:
                continue
            line = raw_line if isinstance(raw_line, str) else raw_line.decode("utf-8", errors="replace")
            stats["lines"] += 1
            found = {m.group(1).lower() for m in URL_ID_RE.finditer(line)}
            if found:
                stats["lines_with_id"] += 1
                ids.update(found)
                if len(found) > 1:
                    stats["multiple_id_lines"] += 1
            else:
                stats["lines_without_id"] += 1
    stats["unique_ids"] = len(ids)
    write_ids(output_dir / "source-id-lists" / "second-collection-txt-ids.txt", ids)
    log(f"[second TXT] {stats['lines']:,} lines; {len(ids):,} unique IDs")
    return ids, stats


def iter_primary_records(value: Any) -> Iterable[dict[str, Any]]:
    """Yield extension records with their own direct `id`; ignore nested related IDs."""
    if isinstance(value, dict):
        candidate = value.get("id")
        if isinstance(candidate, str) and ID_RE.fullmatch(candidate.strip().lower()):
            yield value
            return
        for child in value.values():
            yield from iter_primary_records(child)
    elif isinstance(value, list):
        for child in value:
            yield from iter_primary_records(child)


def get_personal_data_ids(
    session: requests.Session, zip_path: Path, output_dir: Path, include_mapping: bool
) -> tuple[set[str], dict[str, Any], dict[str, set[str]]]:
    if not zip_path.exists():
        download_file(session, PERSONAL_DATA_URL, zip_path)

    ids: set[str] = set()
    ids_by_json: dict[str, set[str]] = defaultdict(set)
    stats: dict[str, Any] = {
        "json_files": 0,
        "json_parse_errors": 0,
        "json_files_without_ids": 0,
        "records_with_id_before_dedup": 0,
        "duplicate_ids_across_json_files": 0,
        "parse_errors": [],
    }
    log("\n[3/3] Reading personal data.zip JSON records")
    with zipfile.ZipFile(zip_path, "r") as bundle:
        json_infos = [
            info for info in bundle.infolist()
            if not info.is_dir()
            and info.filename.replace("\\", "/").rsplit("/", 1)[-1].lower()
            in PERSONAL_JSON_BASENAMES
        ]
        json_infos.sort(key=lambda info: info.filename.lower())
        if not json_infos:
            archive_json = [
                info.filename for info in bundle.infolist()
                if not info.is_dir() and info.filename.lower().endswith(".json")
            ]
            preview = ", ".join(archive_json[:20]) if archive_json else "(no JSON files in ZIP)"
            raise RuntimeError(
                "No personal JSON files named data.json or combined.json were found. "
                f"JSON files present: {preview}"
            )
        log(f"[personal data] JSON files to inspect: {len(json_infos)}")
        for info in json_infos:
            log(f"[personal data] selected: {info.filename}")
        for index, info in enumerate(json_infos, start=1):
            stats["json_files"] += 1
            try:
                with bundle.open(info, "r") as member:
                    value = json.load(io.TextIOWrapper(member, encoding="utf-8-sig"))
                file_ids: set[str] = set()
                for record in iter_primary_records(value):
                    extension_id = str(record["id"]).strip().lower()
                    file_ids.add(extension_id)
                    stats["records_with_id_before_dedup"] += 1
                if not file_ids:
                    stats["json_files_without_ids"] += 1
                new_ids = file_ids - ids
                stats["duplicate_ids_across_json_files"] += len(file_ids) - len(new_ids)
                ids.update(file_ids)
                ids_by_json[info.filename] = file_ids
            except (UnicodeDecodeError, json.JSONDecodeError, OSError, RuntimeError) as exc:
                stats["json_parse_errors"] += 1
                stats["parse_errors"].append({"file": info.filename, "error": str(exc)[:500]})
                log(f"[personal data] JSON parse error: {info.filename}: {exc}")
            if index % 5 == 0 or index == len(json_infos):
                log(f"[personal data] files={index}/{len(json_infos)}; unique IDs={len(ids):,}")
    stats["unique_ids"] = len(ids)
    if not ids:
        raise RuntimeError(
            "The selected personal JSON files were read, but no valid 32-character extension IDs were found."
        )
    if stats["json_parse_errors"]:
        raise RuntimeError(
            f"Could not parse {stats['json_parse_errors']} of {stats['json_files']} selected personal JSON files; "
            "refusing to compare an incomplete personal ID set."
        )
    write_ids(output_dir / "source-id-lists" / "personal-data-zip-ids.txt", ids)

    if include_mapping:
        path = output_dir / "personal-json-mapping" / "personal-id-json-paths.csv"
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8-sig", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(["id", "json_paths"])
            for extension_id in sorted(ids):
                paths = sorted(json_path for json_path, file_ids in ids_by_json.items() if extension_id in file_ids)
                writer.writerow([extension_id, " | ".join(paths)])
    return ids, stats, ids_by_json


def write_csv(path: Path, header: list[str], rows: Iterable[Iterable[Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(header)
        writer.writerows(rows)


def compare_and_write(
    personal_ids: set[str], api_ids: set[str], second_ids: set[str], output_dir: Path,
    personal_stats: dict[str, Any], api_stats: dict[str, Any], second_stats: dict[str, Any],
    started: float, include_presence: bool,
) -> dict[str, Any]:
    source_sets = {
        "personal_data_zip": personal_ids,
        "api_metadata_tar_gz": api_ids,
        "second_collection_txt": second_ids,
    }
    all_ids = set().union(*source_sets.values())
    list_dir = output_dir / "source-id-lists"
    group_dir = output_dir / "membership-groups"
    list_dir.mkdir(parents=True, exist_ok=True)
    group_dir.mkdir(parents=True, exist_ok=True)
    write_ids(list_dir / "all-unique-ids.txt", all_ids)

    groups: dict[str, set[str]] = {
        "in_all_three": set(),
        "personal_and_api_only": set(),
        "personal_and_second_only": set(),
        "api_and_second_only": set(),
        "personal_only": set(),
        "api_only": set(),
        "second_only": set(),
    }
    for extension_id in all_ids:
        present = (extension_id in personal_ids, extension_id in api_ids, extension_id in second_ids)
        if present == (True, True, True):
            groups["in_all_three"].add(extension_id)
        elif present == (True, True, False):
            groups["personal_and_api_only"].add(extension_id)
        elif present == (True, False, True):
            groups["personal_and_second_only"].add(extension_id)
        elif present == (False, True, True):
            groups["api_and_second_only"].add(extension_id)
        elif present == (True, False, False):
            groups["personal_only"].add(extension_id)
        elif present == (False, True, False):
            groups["api_only"].add(extension_id)
        elif present == (False, False, True):
            groups["second_only"].add(extension_id)
    for name, group_ids in groups.items():
        write_ids(group_dir / f"{name}.txt", group_ids)

    intersections = {
        "personal_and_api_inclusive": personal_ids & api_ids,
        "personal_and_second_inclusive": personal_ids & second_ids,
        "api_and_second_inclusive": api_ids & second_ids,
    }
    summary: dict[str, Any] = {
        "sources": {name: {"unique_ids": len(values)} for name, values in source_sets.items()},
        "all_unique_ids": len(all_ids),
        "groups": {name: len(values) for name, values in groups.items()},
        "pairwise_intersections_inclusive": {name: len(values) for name, values in intersections.items()},
        "personal_data_zip_stats": personal_stats,
        "api_metadata_tar_gz_stats": api_stats,
        "second_collection_txt_stats": second_stats,
        "elapsed_seconds": round(time.monotonic() - started, 2),
    }
    summary_dir = output_dir / "summary"
    summary_dir.mkdir(parents=True, exist_ok=True)
    (summary_dir / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")

    report = [
        "# Three-source Chrome extension ID comparison", "",
        "Only primary IDs were counted:",
        "- Personal archive: direct `id` fields in JSON extension records inside data.zip.",
        "- First collection: TAR member paths `metadata/<id>` only.",
        "- Second collection: IDs extracted from every-chrome-extension.txt URLs.",
        "- Nested similar/recommended IDs are not treated as primary records.",
        "- CRX/ZIP payload archives were not scanned.", "",
        "## Unique IDs by source", "", "| Source | Unique IDs |", "|---|---:|",
    ]
    report.extend(f"| `{name}` | {len(values):,} |" for name, values in source_sets.items())
    report.extend(["", f"**All unique IDs:** {len(all_ids):,}", "", "## Exact membership groups", "", "| Group | Count |", "|---|---:|"])
    report.extend(f"| `{name}` | {len(values):,} |" for name, values in groups.items())
    report.extend([
        "", "## Processing details", "",
        f"- API TAR members: {api_stats['tar_members']:,}",
        f"- API metadata files: {api_stats['metadata_files']:,}",
        f"- API compressed bytes read: {api_stats['compressed_bytes_read']:,}",
        f"- API scan time: {api_stats['elapsed_seconds'] / 60:.1f} minutes",
        f"- API ID cache used: {'yes' if api_stats.get('cache_used') else 'no'}",
        f"- Personal JSON files: {personal_stats['json_files']:,}",
        f"- Personal JSON parse errors: {personal_stats['json_parse_errors']:,}",
        f"- Second TXT lines: {second_stats['lines']:,}",
        "", "## Downloadable artifacts", "",
        "- `id-check-summary`: report and summary.",
        "- `id-check-source-lists`: one ID list per source and the union.",
        "- `id-check-membership-groups`: IDs grouped by exact source presence.",
        "- `id-check-personal-json-mapping`: source JSON path for each personal ID (optional).",
        "- `id-check-presence-matrix`: per-ID source flags (optional).",
    ])
    (summary_dir / "report.md").write_text("\n".join(report) + "\n", encoding="utf-8")

    if include_presence:
        presence_path = output_dir / "presence-matrix" / "id-source-presence.csv"
        write_csv(
            presence_path,
            ["id", "personal_data_zip", "api_metadata_tar_gz", "second_collection_txt"],
            ((x, int(x in personal_ids), int(x in api_ids), int(x in second_ids)) for x in sorted(all_ids)),
        )
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", default="results")
    parser.add_argument("--work-dir", default="work")
    parser.add_argument("--presence-csv", action="store_true")
    parser.add_argument("--no-personal-mapping", action="store_true")
    args = parser.parse_args()

    output_dir = Path(args.output_dir)
    work_dir = Path(args.work_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    work_dir.mkdir(parents=True, exist_ok=True)
    for folder in ("summary", "source-id-lists", "membership-groups"):
        (output_dir / folder).mkdir(parents=True, exist_ok=True)
    log(f"[startup] Three-source ID checker {SCRIPT_VERSION}")
    log(f"[startup] output directory: {output_dir.resolve()}")
    log(f"[startup] work directory: {work_dir.resolve()}")
    started = time.monotonic()
    session = make_session()
    try:
        api_ids, api_stats = get_api_metadata_ids(session, output_dir, work_dir / "api-metadata-cache")
        second_ids, second_stats = get_second_txt_ids(session, output_dir)
        personal_ids, personal_stats, _ = get_personal_data_ids(
            session, work_dir / "personal-data.zip", output_dir, include_mapping=not args.no_personal_mapping
        )
        summary = compare_and_write(
            personal_ids, api_ids, second_ids, output_dir,
            personal_stats, api_stats, second_stats, started, include_presence=args.presence_csv,
        )
        log("\n[done] Three-source ID comparison complete")
        log(f"[done] Personal IDs: {len(personal_ids):,}")
        log(f"[done] API metadata primary IDs: {len(api_ids):,}")
        log(f"[done] Second TXT IDs: {len(second_ids):,}")
        log(f"[done] Union: {summary['all_unique_ids']:,}")
        return 0
    finally:
        session.close()


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        log("Interrupted")
        raise SystemExit(130)
    except Exception as exc:
        log(f"FATAL: {type(exc).__name__}: {exc}")
        raise
