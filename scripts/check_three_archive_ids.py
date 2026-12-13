#!/usr/bin/env python3
"""Compare primary extension IDs across three Internet Archive datasets.

Sources:
  1. chrome-webstore-extension-scrape/metadata.tar.gz: IDs from metadata/<id> paths only.
  2. every-chrome-extension/every-chrome-extension.txt: IDs in store URLs.
  3. chrome-webstore-archive/data.zip: IDs in records' top-level `id` fields.

No CRX/ZIP payload archives are downloaded or scanned by this workflow.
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
import urllib.error
import urllib.request
import zipfile
from collections import defaultdict
from pathlib import Path
from typing import Any, BinaryIO, Iterable

API_METADATA_URL = (
    "https://archive.org/download/chrome-webstore-extension-scrape/metadata.tar.gz"
)
SECOND_LIST_URL = (
    "https://archive.org/download/every-chrome-extension/every-chrome-extension.txt"
)
PERSONAL_DATA_URL = "https://archive.org/download/chrome-webstore-archive/data.zip"

# Chrome extension IDs use exactly 32 characters from a through p.
ID_RE = re.compile(r"(?<![a-z0-9])([a-p]{32})(?![a-z0-9])", re.IGNORECASE)

USER_AGENT = "Mozilla/5.0 (compatible; ThreeArchiveIDChecker/1.0; +https://github.com/)"


def log(message: str) -> None:
    print(message, flush=True)


def request(url: str) -> urllib.request.Request:
    return urllib.request.Request(
        url,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "*/*",
            "Accept-Encoding": "identity",
        },
    )


def open_url(url: str, attempts: int = 5):
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            return urllib.request.urlopen(request(url), timeout=90)
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_error = exc
            wait = min(5 * attempt, 30)
            log(f"[retry] {url}: {exc}; retry {attempt}/{attempts} in {wait}s")
            time.sleep(wait)
    raise RuntimeError(f"Could not open {url}: {last_error}")


def download_to_file(url: str, destination: Path) -> int:
    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp = destination.with_suffix(destination.suffix + ".part")
    total = 0
    log(f"[download] {url}")
    with open_url(url) as response, tmp.open("wb") as out:
        while True:
            chunk = response.read(1024 * 1024)
            if not chunk:
                break
            out.write(chunk)
            total += len(chunk)
            if total and total % (32 * 1024 * 1024) < len(chunk):
                log(f"[download] {total / (1024 * 1024):,.1f} MiB")
    tmp.replace(destination)
    log(f"[download] complete: {total:,} bytes")
    return total


def write_ids(path: Path, ids: set[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for extension_id in sorted(ids):
            handle.write(extension_id + "\n")


def get_api_metadata_ids() -> tuple[set[str], dict[str, int]]:
    """Stream metadata.tar.gz; take IDs only from metadata/<id> member paths."""
    ids: set[str] = set()
    counters = {
        "tar_members": 0,
        "metadata_files": 0,
        "metadata_directories": 0,
        "invalid_metadata_paths": 0,
    }
    log("\n[1/3] Scanning primary IDs from metadata.tar.gz (streaming; no archive file saved)")
    with open_url(API_METADATA_URL) as response:
        # Stream mode avoids downloading/storing the multi-GB compressed TAR.
        with tarfile.open(fileobj=response, mode="r|gz") as archive:
            for member in archive:
                counters["tar_members"] += 1
                name = member.name.replace("\\", "/").lstrip("./")
                if member.isdir():
                    if name.rstrip("/") == "metadata":
                        counters["metadata_directories"] += 1
                    continue
                if not member.isfile():
                    continue
                if not name.startswith("metadata/"):
                    continue
                counters["metadata_files"] += 1
                relative = name[len("metadata/"):].strip("/")
                # The intended layout is metadata/<32-character-id>, without a suffix.
                if "/" in relative or not relative:
                    counters["invalid_metadata_paths"] += 1
                    continue
                match = ID_RE.fullmatch(relative)
                if match:
                    ids.add(match.group(1).lower())
                else:
                    counters["invalid_metadata_paths"] += 1
                if counters["tar_members"] % 10000 == 0:
                    log(
                        f"[metadata] members={counters['tar_members']:,}; "
                        f"metadata files={counters['metadata_files']:,}; IDs={len(ids):,}"
                    )
    log(f"[metadata] complete: {len(ids):,} unique primary IDs")
    return ids, counters


def get_second_txt_ids() -> tuple[set[str], dict[str, int]]:
    """Read the 16 MB text URL list and extract IDs from each line."""
    ids: set[str] = set()
    counters = {"lines": 0, "lines_with_id": 0, "lines_without_id": 0, "multiple_id_lines": 0}
    log("\n[2/3] Reading every-chrome-extension.txt")
    with open_url(SECOND_LIST_URL) as response:
        for raw_line in response:
            counters["lines"] += 1
            line = raw_line.decode("utf-8", errors="replace").strip()
            found = {match.group(1).lower() for match in ID_RE.finditer(line)}
            if found:
                counters["lines_with_id"] += 1
                ids.update(found)
                if len(found) > 1:
                    counters["multiple_id_lines"] += 1
            else:
                counters["lines_without_id"] += 1
    log(
        f"[second TXT] {counters['lines']:,} lines; "
        f"{len(ids):,} unique IDs"
    )
    return ids, counters


def iter_primary_records(value: Any) -> Iterable[dict[str, Any]]:
    """Find records with a direct valid `id` property, without following related IDs.

    If an object itself is an extension record, yield it and do not recurse into it.
    This intentionally avoids IDs in `similar`, recommendations, or other nested fields.
    """
    if isinstance(value, dict):
        candidate = value.get("id")
        if isinstance(candidate, str) and ID_RE.fullmatch(candidate.strip()):
            yield value
            return
        for child in value.values():
            yield from iter_primary_records(child)
    elif isinstance(value, list):
        for child in value:
            yield from iter_primary_records(child)


def get_personal_data_ids(zip_path: Path, work_dir: Path) -> tuple[set[str], dict[str, Any], dict[str, set[str]]]:
    """Download data.zip and read only data JSON files from it."""
    if not zip_path.exists():
        download_to_file(PERSONAL_DATA_URL, zip_path)

    ids: set[str] = set()
    ids_by_json: dict[str, set[str]] = defaultdict(set)
    counters: dict[str, Any] = {
        "json_files": 0,
        "json_parse_errors": 0,
        "json_files_without_ids": 0,
        "records_with_id_before_dedup": 0,
        "duplicate_ids_across_json_files": 0,
        "ignored_non_data_json": 0,
        "parse_errors": [],
    }
    log("\n[3/3] Reading personal data.zip JSON records")
    with zipfile.ZipFile(zip_path, "r") as bundle:
        json_infos = [
            info for info in bundle.infolist()
            if not info.is_dir()
            and info.filename.lower().endswith(".json")
            and "/data/" in ("/" + info.filename.replace("\\", "/").lower())
        ]
        # Fallback for archives whose root entry is exactly data/<category>/...
        if not json_infos:
            json_infos = [
                info for info in bundle.infolist()
                if not info.is_dir()
                and info.filename.lower().endswith(".json")
                and info.filename.replace("\\", "/").lower().startswith("data/")
            ]
        log(f"[personal data] JSON files to inspect: {len(json_infos)}")
        for index, info in enumerate(json_infos, start=1):
            counters["json_files"] += 1
            try:
                with bundle.open(info, "r") as member:
                    # data.zip contains JSON records; read one JSON document at a time.
                    value = json.load(io.TextIOWrapper(member, encoding="utf-8-sig"))
                file_ids: set[str] = set()
                for record in iter_primary_records(value):
                    extension_id = str(record["id"]).strip().lower()
                    file_ids.add(extension_id)
                    counters["records_with_id_before_dedup"] += 1
                if not file_ids:
                    counters["json_files_without_ids"] += 1
                new_ids = file_ids - ids
                counters["duplicate_ids_across_json_files"] += len(file_ids) - len(new_ids)
                ids.update(file_ids)
                ids_by_json[info.filename] = file_ids
            except (UnicodeDecodeError, json.JSONDecodeError, OSError, RuntimeError) as exc:
                counters["json_parse_errors"] += 1
                counters["parse_errors"].append({"file": info.filename, "error": str(exc)[:500]})
                log(f"[personal data] JSON parse error: {info.filename}: {exc}")
            if index % 5 == 0 or index == len(json_infos):
                log(f"[personal data] files={index}/{len(json_infos)}; unique IDs={len(ids):,}")
    log(f"[personal data] complete: {len(ids):,} unique primary IDs")
    return ids, counters, ids_by_json


def write_csv(path: Path, header: list[str], rows: Iterable[Iterable[Any]]) -> None:
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(header)
        writer.writerows(rows)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", default="results", help="Output directory")
    parser.add_argument("--work-dir", default="work", help="Temporary download directory")
    parser.add_argument("--presence-csv", action="store_true", help="Write ID/source presence matrix CSV")
    args = parser.parse_args()

    output_dir = Path(args.output_dir)
    work_dir = Path(args.work_dir)
    ids_dir = output_dir / "ids"
    output_dir.mkdir(parents=True, exist_ok=True)
    work_dir.mkdir(parents=True, exist_ok=True)

    started = time.time()
    personal_zip = work_dir / "personal-data.zip"

    api_ids, api_stats = get_api_metadata_ids()
    second_ids, second_stats = get_second_txt_ids()
    personal_ids, personal_stats, personal_by_json = get_personal_data_ids(personal_zip, work_dir)

    source_sets = {
        "personal_data_zip": personal_ids,
        "api_metadata_tar_gz": api_ids,
        "second_collection_txt": second_ids,
    }
    all_ids = set().union(*source_sets.values())

    # Write exact source lists.
    write_ids(ids_dir / "personal-data-zip.txt", personal_ids)
    write_ids(ids_dir / "api-metadata-tar-gz.txt", api_ids)
    write_ids(ids_dir / "second-collection-txt.txt", second_ids)
    write_ids(ids_dir / "all-unique-ids.txt", all_ids)

    # Eight exact membership groups, useful for subsequent CRX/ZIP availability checks.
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
        present = (
            extension_id in personal_ids,
            extension_id in api_ids,
            extension_id in second_ids,
        )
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
        write_ids(ids_dir / f"{name}.txt", group_ids)

    # Pairwise intersections (inclusive) and set differences.
    intersections = {
        "personal_and_api_inclusive": personal_ids & api_ids,
        "personal_and_second_inclusive": personal_ids & second_ids,
        "api_and_second_inclusive": api_ids & second_ids,
    }
    summary: dict[str, Any] = {
        "sources": {
            name: {"unique_ids": len(values)} for name, values in source_sets.items()
        },
        "all_unique_ids": len(all_ids),
        "groups": {name: len(values) for name, values in groups.items()},
        "pairwise_intersections_inclusive": {
            name: len(values) for name, values in intersections.items()
        },
        "personal_data_zip_stats": personal_stats,
        "api_metadata_tar_gz_stats": api_stats,
        "second_collection_txt_stats": second_stats,
        "elapsed_seconds": round(time.time() - started, 2),
    }

    # ID -> JSON path(s) mapping lets us preserve which personal category supplied an ID.
    path_rows = []
    id_to_paths: dict[str, list[str]] = defaultdict(list)
    for json_path, file_ids in personal_by_json.items():
        for extension_id in file_ids:
            id_to_paths[extension_id].append(json_path)
    for extension_id in sorted(id_to_paths):
        path_rows.append((extension_id, " | ".join(sorted(id_to_paths[extension_id]))))
    write_csv(output_dir / "personal-id-json-paths.csv", ["id", "json_paths"], path_rows)

    if args.presence_csv:
        presence_rows = (
            (
                extension_id,
                int(extension_id in personal_ids),
                int(extension_id in api_ids),
                int(extension_id in second_ids),
            )
            for extension_id in sorted(all_ids)
        )
        write_csv(
            output_dir / "id-source-presence.csv",
            ["id", "personal_data_zip", "api_metadata_tar_gz", "second_collection_txt"],
            presence_rows,
        )

    (output_dir / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    lines = [
        "# Three-source Chrome extension ID comparison",
        "",
        "Only primary IDs were counted:",
        "- Personal archive: direct `id` fields in JSON records inside data.zip.",
        "- First collection: member paths `metadata/<id>` in metadata.tar.gz.",
        "- Second collection: IDs extracted from every-chrome-extension.txt URLs.",
        "",
        "Related/recommended extension IDs nested inside records are not counted as primary IDs.",
        "CRX/ZIP payload archives were not scanned in this workflow.",
        "",
        "## Unique IDs by source",
        "",
        "| Source | Unique IDs |",
        "|---|---:|",
    ]
    for name, values in source_sets.items():
        lines.append(f"| `{name}` | {len(values):,} |")
    lines.extend([
        "",
        f"**All unique IDs across sources:** {len(all_ids):,}",
        "",
        "## Exact membership groups",
        "",
        "| Group | Count |",
        "|---|---:|",
    ])
    for name, values in groups.items():
        lines.append(f"| `{name}` | {len(values):,} |")
    lines.extend([
        "",
        "## Pairwise intersections (inclusive)",
        "",
        "| Pair | Count |",
        "|---|---:|",
    ])
    for name, values in intersections.items():
        lines.append(f"| `{name}` | {len(values):,} |")
    lines.extend([
        "",
        "## Personal data.zip parsing",
        "",
        f"- JSON files inspected: {personal_stats['json_files']:,}",
        f"- JSON parse errors: {personal_stats['json_parse_errors']:,}",
        f"- JSON files without primary IDs: {personal_stats['json_files_without_ids']:,}",
        f"- Repeated IDs across JSON files: {personal_stats['duplicate_ids_across_json_files']:,}",
        "",
        "## Second TXT parsing",
        "",
        f"- Lines: {second_stats['lines']:,}",
        f"- Lines with IDs: {second_stats['lines_with_id']:,}",
        f"- Lines without IDs: {second_stats['lines_without_id']:,}",
        "",
        "## First metadata TAR inventory",
        "",
        f"- TAR members visited: {api_stats['tar_members']:,}",
        f"- Files under metadata/: {api_stats['metadata_files']:,}",
        f"- Invalid metadata paths: {api_stats['invalid_metadata_paths']:,}",
        "",
        "## Files",
        "",
        "- `ids/`: source lists, all IDs, and exact membership groups.",
        "- `personal-id-json-paths.csv`: which JSON file(s) in your data.zip contain each personal ID.",
        "- `id-source-presence.csv`: complete source-membership matrix (when enabled).",
        "- `summary.json`: machine-readable counts and parsing stats.",
        "",
        "The next phase can compare these ID sets with actual CRX/ZIP file inventories.",
    ])
    (output_dir / "report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

    log("\n[done] ID comparison finished")
    log(f"[done] Personal data.zip IDs: {len(personal_ids):,}")
    log(f"[done] API metadata IDs: {len(api_ids):,}")
    log(f"[done] Second TXT IDs: {len(second_ids):,}")
    log(f"[done] All unique IDs: {len(all_ids):,}")
    log(f"[done] Results: {output_dir.resolve()}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        log("Interrupted")
        raise SystemExit(130)
    except Exception as exc:
        log(f"FATAL: {type(exc).__name__}: {exc}")
        raise
