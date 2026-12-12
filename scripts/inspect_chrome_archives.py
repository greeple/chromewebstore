#!/usr/bin/env python3
"""Stream-inspect the two Internet Archive Chrome extension collections.

The large TAR files are never saved locally. Samples are extracted from a
stream, and optional inventory scans only write compact CSV/ID files.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import io
import json
import lzma
import os
import re
import sys
import tarfile
import time
import urllib.error
import urllib.request
from collections import Counter
from pathlib import Path
from typing import BinaryIO, Iterable

BASE = Path("archive-inspection")
SAMPLES = BASE / "samples"
CATALOG = BASE / "catalog"
REPORT = BASE / "report.md"
USER_AGENT = "Mozilla/5.0 (compatible; ChromeExtensionArchiveInspector/1.0; +https://github.com/)"
CHUNK = 1024 * 1024
ID_RE = re.compile(rb"(?<![a-z])([a-p]{32})(?![a-z])")

SOURCES = [
    {
        "key": "extensions",
        "item": "chrome-webstore-extension-scrape",
        "file": "extensions.tar.gz",
        "url": "https://archive.org/download/chrome-webstore-extension-scrape/extensions.tar.gz",
        "mode": "r|gz",
        "description": "Original CRX extension archive (very large).",
    },
    {
        "key": "metadata",
        "item": "chrome-webstore-extension-scrape",
        "file": "metadata.tar.gz",
        "url": "https://archive.org/download/chrome-webstore-extension-scrape/metadata.tar.gz",
        "mode": "r|gz",
        "description": "Raw Chrome Web Store API metadata archive.",
    },
    {
        "key": "entries",
        "item": "every-chrome-extension",
        "file": "entries.tar.xz",
        "url": "https://archive.org/download/every-chrome-extension/entries.tar.xz",
        "mode": "r|xz",
        "description": "Extension ZIP entries in an XZ-compressed TAR archive.",
    },
]


def log(message: str) -> None:
    print(message, flush=True)


def request(url: str, headers: dict[str, str] | None = None, timeout: int = 90):
    hdrs = {"User-Agent": USER_AGENT, "Accept": "*/*"}
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, headers=hdrs)
    return urllib.request.urlopen(req, timeout=timeout)


def open_with_retries(url: str, headers: dict[str, str] | None = None, attempts: int = 3):
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            return request(url, headers=headers)
        except Exception as exc:  # noqa: BLE001 - include HTTP/network errors in report
            last_error = exc
            if attempt < attempts:
                delay = min(10 * attempt, 30)
                log(f"[retry {attempt}/{attempts}] {url}: {exc}; sleeping {delay}s")
                time.sleep(delay)
    assert last_error is not None
    raise last_error


def safe_stem(value: str, max_len: int = 100) -> str:
    value = value.replace("\\", "/").split("/")[-1]
    value = re.sub(r"[^A-Za-z0-9._-]+", "_", value).strip("._")
    return (value or "unnamed")[:max_len]


def write_prefix(url: str, destination: Path, limit: int) -> dict:
    """Save at most `limit` raw bytes from the start of a remote file."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    headers = {"Range": f"bytes=0-{limit - 1}"}
    result = {"url": url, "saved_bytes": 0, "http_status": None, "content_length": None, "content_range": None}
    with open_with_retries(url, headers=headers) as response, destination.open("wb") as out:
        result["http_status"] = getattr(response, "status", None)
        result["content_length"] = response.headers.get("Content-Length")
        result["content_range"] = response.headers.get("Content-Range")
        while result["saved_bytes"] < limit:
            chunk = response.read(min(CHUNK, limit - result["saved_bytes"]))
            if not chunk:
                break
            out.write(chunk)
            result["saved_bytes"] += len(chunk)
    result["range_honored"] = result["http_status"] == 206
    return result


def fetch_small(url: str, destination: Path, max_bytes: int = 64 * 1024 * 1024) -> dict:
    """Download a deliberately small standalone file, aborting above the cap."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    result = {"url": url, "saved_bytes": 0, "http_status": None, "content_length": None}
    with open_with_retries(url) as response, destination.open("wb") as out:
        result["http_status"] = getattr(response, "status", None)
        result["content_length"] = response.headers.get("Content-Length")
        while True:
            chunk = response.read(CHUNK)
            if not chunk:
                break
            result["saved_bytes"] += len(chunk)
            if result["saved_bytes"] > max_bytes:
                raise RuntimeError(f"Refusing to download {url}: exceeded {max_bytes} byte safety limit")
            out.write(chunk)
    return result


def fetch_item_manifest(identifier: str) -> dict | None:
    url = f"https://archive.org/metadata/{identifier}"
    dest = BASE / "manifests" / f"{identifier}.json"
    try:
        info = fetch_small(url, dest, max_bytes=32 * 1024 * 1024)
        data = json.loads(dest.read_text(encoding="utf-8"))
        files = []
        for entry in data.get("files", []):
            files.append({
                "name": entry.get("name"),
                "size": entry.get("size"),
                "format": entry.get("format"),
                "source": entry.get("source"),
                "md5": entry.get("md5"),
                "sha1": entry.get("sha1"),
            })
        slim = {
            "identifier": identifier,
            "title": data.get("metadata", {}).get("title"),
            "description": data.get("metadata", {}).get("description"),
            "server": data.get("server"),
            "dir": data.get("dir"),
            "files": files,
            "download_response": info,
        }
        (BASE / "manifests" / f"{identifier}-summary.json").write_text(
            json.dumps(slim, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        return slim
    except Exception as exc:  # noqa: BLE001
        log(f"[warning] Could not fetch IA item manifest for {identifier}: {exc}")
        return None


def write_sample_tar(source: dict, sample_limit: int) -> dict:
    """Extract up to sample_limit uncompressed payload bytes from a TAR stream."""
    key = source["key"]
    out_dir = SAMPLES / key
    out_dir.mkdir(parents=True, exist_ok=True)
    index_path = out_dir / "first-members.csv"
    sample_bytes = 0
    rows = 0
    errors: list[str] = []
    start = time.time()
    log(f"[sample] Streaming first members from {source['file']} ...")

    with index_path.open("w", encoding="utf-8", newline="") as index_file:
        writer = csv.DictWriter(index_file, fieldnames=["member_number", "path", "size", "type", "mtime", "sample_file", "sample_bytes"])
        writer.writeheader()
        try:
            with open_with_retries(source["url"]) as response:
                with tarfile.open(fileobj=response, mode=source["mode"]) as archive:
                    for member in archive:
                        rows += 1
                        member_type = "file" if member.isfile() else "directory" if member.isdir() else "other"
                        sample_name = ""
                        sampled = 0
                        if member.isfile() and member.size > 0 and sample_bytes < sample_limit:
                            extracted = archive.extractfile(member)
                            if extracted is not None:
                                sample_name = f"{rows:06d}__{safe_stem(member.name)}.sample"
                                dest = out_dir / "payload" / sample_name
                                dest.parent.mkdir(parents=True, exist_ok=True)
                                with dest.open("wb") as out:
                                    remaining = sample_limit - sample_bytes
                                    while remaining > 0:
                                        chunk = extracted.read(min(CHUNK, remaining))
                                        if not chunk:
                                            break
                                        out.write(chunk)
                                        sampled += len(chunk)
                                        sample_bytes += len(chunk)
                                        remaining -= len(chunk)
                                extracted.close()
                        writer.writerow({
                            "member_number": rows,
                            "path": member.name,
                            "size": member.size,
                            "type": member_type,
                            "mtime": member.mtime,
                            "sample_file": sample_name,
                            "sample_bytes": sampled,
                        })
                        if rows <= 12:
                            log(f"  {rows:>4}: {member.name} ({member.size:,} bytes; {member_type})")
                        if sample_bytes >= sample_limit:
                            break
        except (tarfile.TarError, EOFError, OSError, lzma.LZMAError, gzip.BadGzipFile) as exc:
            errors.append(f"{type(exc).__name__}: {exc}")
            log(f"[warning] Sample ended early for {source['file']}: {errors[-1]}")

    result = {
        "archive": source["file"],
        "sample_uncompressed_bytes": sample_bytes,
        "sample_limit_bytes": sample_limit,
        "members_seen": rows,
        "members_csv": str(index_path),
        "elapsed_seconds": round(time.time() - start, 1),
        "errors": errors,
    }
    (out_dir / "sample-summary.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


def extract_ids(data: bytes) -> set[str]:
    return {match.decode("ascii") for match in ID_RE.findall(data)}


def inventory_tar(source: dict, scan_payload_for_ids: bool = False) -> dict:
    """Stream an entire TAR file and write member inventory without storing it."""
    key = source["key"]
    CATALOG.mkdir(parents=True, exist_ok=True)
    csv_path = CATALOG / f"{key}-members.csv"
    ids: set[str] = set()
    members = 0
    file_members = 0
    directories = 0
    total_uncompressed_size = 0
    errors: list[str] = []
    start = time.time()
    log(f"[inventory] FULL sequential scan starting: {source['file']}")
    log("[inventory] The TAR itself is streamed; it is not saved to runner disk.")

    with csv_path.open("w", encoding="utf-8", newline="") as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=["member_number", "path", "size", "type", "mtime", "extension_id"])
        writer.writeheader()
        try:
            with open_with_retries(source["url"]) as response:
                content_length = response.headers.get("Content-Length")
                if content_length:
                    log(f"[inventory] Remote Content-Length: {int(content_length):,} bytes")
                with tarfile.open(fileobj=response, mode=source["mode"]) as archive:
                    for member in archive:
                        members += 1
                        total_uncompressed_size += max(0, member.size)
                        if member.isfile():
                            file_members += 1
                            member_type = "file"
                        elif member.isdir():
                            directories += 1
                            member_type = "directory"
                        else:
                            member_type = "other"
                        name_bytes = member.name.encode("utf-8", errors="replace")
                        ids.update(extract_ids(name_bytes))
                        if scan_payload_for_ids and member.isfile() and member.size:
                            extracted = archive.extractfile(member)
                            if extracted is not None:
                                carry = b""
                                while True:
                                    chunk = extracted.read(CHUNK)
                                    if not chunk:
                                        break
                                    combined = carry + chunk
                                    ids.update(extract_ids(combined))
                                    carry = combined[-64:]
                                extracted.close()
                        writer.writerow({
                            "member_number": members,
                            "path": member.name,
                            "size": member.size,
                            "type": member_type,
                            "mtime": member.mtime,
                            "extension_id": next(iter(extract_ids(name_bytes)), ""),
                        })
                        if members % 5000 == 0:
                            csv_file.flush()
                            elapsed = max(1.0, time.time() - start)
                            log(f"[inventory] {source['file']}: {members:,} members; {file_members:,} files; {len(ids):,} unique IDs; {elapsed/60:.1f} min")
        except Exception as exc:  # noqa: BLE001 - retain partial CSV if remote stream breaks
            errors.append(f"{type(exc).__name__}: {exc}")
            log(f"[error] Full inventory stopped for {source['file']}: {errors[-1]}")

    ids_path = CATALOG / f"{key}-extension-ids.txt"
    ids_path.write_text("".join(f"{value}\n" for value in sorted(ids)), encoding="ascii")
    result = {
        "archive": source["file"],
        "complete": not errors,
        "members": members,
        "files": file_members,
        "directories": directories,
        "declared_uncompressed_member_bytes": total_uncompressed_size,
        "unique_extension_ids": len(ids),
        "members_csv": str(csv_path),
        "ids_file": str(ids_path),
        "elapsed_seconds": round(time.time() - start, 1),
        "errors": errors,
    }
    (CATALOG / f"{key}-inventory-summary.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


def inspect_extension_url_list(sample_limit: int) -> dict:
    url = "https://archive.org/download/every-chrome-extension/every-chrome-extension.txt"
    dest = BASE / "source-files" / "every-chrome-extension.txt"
    log("[download] Fetching the standalone extension URL list (small file, full download) ...")
    info = fetch_small(url, dest, max_bytes=64 * 1024 * 1024)
    raw = dest.read_bytes()
    ids = extract_ids(raw)
    lines = raw.decode("utf-8", errors="replace").splitlines()
    id_path = CATALOG / "every-chrome-extension-ids.txt"
    CATALOG.mkdir(parents=True, exist_ok=True)
    id_path.write_text("".join(f"{value}\n" for value in sorted(ids)), encoding="ascii")
    (SAMPLES / "every-chrome-extension-first-10MiB.txt").write_bytes(raw[:sample_limit])
    report = {
        "url": url,
        "download": info,
        "line_count": len(lines),
        "unique_extension_ids": len(ids),
        "ids_file": str(id_path),
        "full_text_file": str(dest),
        "sample_file": str(SAMPLES / "every-chrome-extension-first-10MiB.txt"),
        "first_10_lines": lines[:10],
    }
    (CATALOG / "every-chrome-extension-list-summary.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    log(f"[download] TXT: {len(raw):,} bytes, {len(lines):,} lines, {len(ids):,} unique Chrome extension IDs")
    return report


def compare_ids(first_ids: set[str], second_ids: set[str], first_label: str) -> dict:
    only_second = sorted(second_ids - first_ids)
    only_first = sorted(first_ids - second_ids)
    CATALOG.mkdir(parents=True, exist_ok=True)
    only_second_path = CATALOG / "ids-in-every-list-not-in-first-catalog.txt"
    only_first_path = CATALOG / "ids-in-first-catalog-not-in-every-list.txt"
    only_second_path.write_text("".join(f"{v}\n" for v in only_second), encoding="ascii")
    only_first_path.write_text("".join(f"{v}\n" for v in only_first), encoding="ascii")
    result = {
        "first_catalog_source": first_label,
        "first_unique_ids": len(first_ids),
        "second_txt_unique_ids": len(second_ids),
        "intersection": len(first_ids & second_ids),
        "only_in_second_txt": len(only_second),
        "only_in_first_catalog": len(only_first),
        "only_in_second_file": str(only_second_path),
        "only_in_first_file": str(only_first_path),
        "note": "IDs absent from the metadata catalog are candidates only; confirm against the extensions TAR inventory before treating them as definitely absent from the CRX archive.",
    }
    (CATALOG / "id-comparison.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


def build_sample_previews(sample_results: dict) -> list[str]:
    """Create short human-readable previews for the Actions job summary."""
    preview_lines = ["## Sample structure and payload previews", ""]
    preview_file = SAMPLES / "sample-previews.txt"
    for key in ("metadata", "extensions", "entries"):
        info = sample_results.get(key)
        if not info:
            continue
        csv_path = Path(info.get("tar_sample", {}).get("members_csv", ""))
        preview_lines.append(f"### {key}: first TAR members")
        if csv_path.is_file():
            with csv_path.open("r", encoding="utf-8", newline="") as handle:
                reader = csv.DictReader(handle)
                for row in list(reader)[:15]:
                    preview_lines.append(
                        f"- `{row.get('path', '')}` — {int(row.get('size') or 0):,} bytes; "
                        f"{row.get('type', '')}; sample `{row.get('sample_file', '')}`"
                    )
        payload_dir = SAMPLES / key / "payload"
        payload_files = sorted(payload_dir.glob("*.sample")) if payload_dir.exists() else []
        for payload in payload_files[:2]:
            raw = payload.read_bytes()[:8192]
            if not raw:
                continue
            binary_ratio = sum(byte == 0 for byte in raw) / len(raw)
            preview_lines.append(f"\n#### Payload: `{payload.name}` ({payload.stat().st_size:,} bytes saved)")
            if binary_ratio > 0.02:
                preview_lines.append("Binary-looking data; first 64 bytes (hex):")
                preview_lines.append("`" + raw[:64].hex(" ") + "`")
            else:
                decoded = raw.decode("utf-8", errors="replace")
                preview_lines.append("Text preview (first 8 KiB; may end mid-record):")
                preview_lines.append("```text")
                preview_lines.append(decoded[:6000].rstrip())
                preview_lines.append("```")
        preview_lines.append("")
    preview_text = "\n".join(preview_lines) + "\n"
    preview_file.write_text(preview_text, encoding="utf-8")
    return preview_lines


def append_summary(markdown: str) -> None:
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as summary:
            summary.write(markdown + "\n")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--mode",
        choices=["samples_only", "metadata_only", "extensions_only", "entries_only", "all_archives"],
        default="metadata_only",
    )
    parser.add_argument("--sample-mib", type=int, default=10)
    args = parser.parse_args()
    if not 1 <= args.sample_mib <= 50:
        parser.error("--sample-mib must be between 1 and 50")

    sample_limit = args.sample_mib * 1024 * 1024
    BASE.mkdir(exist_ok=True)
    SAMPLES.mkdir(exist_ok=True)
    CATALOG.mkdir(exist_ok=True)
    results: dict[str, object] = {"mode": args.mode, "sample_mib": args.sample_mib, "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    failures: list[str] = []

    log("=== Chrome extension archive inspection ===")
    log(f"Mode: {args.mode}; extracted sample target: {args.sample_mib} MiB per TAR")
    log("No complete TAR archive will be stored on the runner disk.")

    for identifier in ["chrome-webstore-extension-scrape", "every-chrome-extension"]:
        manifest = fetch_item_manifest(identifier)
        if manifest:
            results[f"manifest_{identifier}"] = manifest

    sample_results = {}
    for source in SOURCES:
        try:
            raw_path = SAMPLES / "raw-prefixes" / f"{source['file']}.first-{args.sample_mib}MiB.bin"
            raw_info = write_prefix(source["url"], raw_path, sample_limit)
            sample_info = write_sample_tar(source, sample_limit)
            sample_results[source["key"]] = {"raw_prefix": raw_info, "tar_sample": sample_info}
        except Exception as exc:  # noqa: BLE001
            failures.append(f"sample {source['file']}: {type(exc).__name__}: {exc}")
            log(f"[error] Sample failed for {source['file']}: {exc}")
    results["samples"] = sample_results
    sample_preview_lines = build_sample_previews(sample_results)

    try:
        txt_result = inspect_extension_url_list(sample_limit)
        results["second_collection_txt"] = txt_result
    except Exception as exc:  # noqa: BLE001
        txt_result = None
        failures.append(f"TXT list: {type(exc).__name__}: {exc}")
        log(f"[error] Could not fetch/parse TXT list: {exc}")

    inventory_results = {}
    if args.mode in ("metadata_only", "all_archives"):
        try:
            metadata_result = inventory_tar(SOURCES[1], scan_payload_for_ids=True)
            inventory_results["metadata"] = metadata_result
            if metadata_result.get("errors"):
                failures.append("metadata.tar.gz inventory incomplete: " + "; ".join(metadata_result["errors"]))
        except Exception as exc:  # noqa: BLE001
            failures.append(f"metadata inventory: {type(exc).__name__}: {exc}")
            log(f"[error] Metadata inventory failed: {exc}")

    selected_large_archives = []
    if args.mode in ("extensions_only", "all_archives"):
        selected_large_archives.append(SOURCES[0])
    if args.mode in ("entries_only", "all_archives"):
        selected_large_archives.append(SOURCES[2])
    for source in selected_large_archives:
        try:
            scan_result = inventory_tar(source, scan_payload_for_ids=False)
            inventory_results[source["key"]] = scan_result
            if scan_result.get("errors"):
                failures.append(f"{source['file']} inventory incomplete: " + "; ".join(scan_result["errors"]))
        except Exception as exc:  # noqa: BLE001
            failures.append(f"{source['file']} inventory: {type(exc).__name__}: {exc}")
            log(f"[error] Inventory failed for {source['file']}: {exc}")
    results["inventories"] = inventory_results

    if txt_result:
        second_ids = set((CATALOG / "every-chrome-extension-ids.txt").read_text(encoding="ascii").splitlines())
        first_ids: set[str] = set()
        first_label = ""
        if "extensions" in inventory_results:
            first_ids = set((CATALOG / "extensions-extension-ids.txt").read_text(encoding="ascii").splitlines())
            first_label = "extensions.tar.gz member paths"
        elif "metadata" in inventory_results:
            first_ids = set((CATALOG / "metadata-extension-ids.txt").read_text(encoding="ascii").splitlines())
            first_label = "metadata.tar.gz member paths + payload text"
        elif "entries" in inventory_results:
            first_ids = set((CATALOG / "entries-extension-ids.txt").read_text(encoding="ascii").splitlines())
            first_label = "entries.tar.xz member paths"
        if first_ids:
            comparison = compare_ids(first_ids, second_ids, first_label)
            results["id_comparison"] = comparison
        else:
            results["id_comparison"] = {"status": "not available", "reason": "No IDs were found in a completed first-collection inventory."}

    results["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    results["failures"] = failures
    (BASE / "run-summary.json").write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")

    lines = [
        "# Chrome extension archive inspection",
        "",
        f"- Mode: `{args.mode}`",
        f"- Sample target: {args.sample_mib} MiB of extracted TAR payload per archive, plus raw compressed prefixes.",
        "- The large remote TAR files were streamed; they were not stored as complete files on the runner.",
        "",
        "## TAR samples",
    ]
    for key, info in sample_results.items():
        sample = info.get("tar_sample", {})
        lines.append(f"- **{key}**: {sample.get('members_seen', 0)} members inspected, {sample.get('sample_uncompressed_bytes', 0):,} extracted bytes; `{sample.get('members_csv', '')}`")
    if txt_result:
        lines.extend([
            "",
            "## Second collection TXT",
            f"- {txt_result['download']['saved_bytes']:,} bytes; {txt_result['line_count']:,} lines; {txt_result['unique_extension_ids']:,} unique IDs.",
            f"- Full TXT: `{txt_result['full_text_file']}`",
            "- First lines:",
        ])
        lines.extend(f"  - `{line[:300]}`" for line in txt_result.get("first_10_lines", []))
    lines.extend(["", *sample_preview_lines])
    if inventory_results:
        lines.extend(["", "## Full TAR inventories"])
        for key, info in inventory_results.items():
            lines.append(f"- **{key}**: {'complete' if info.get('complete') else 'INCOMPLETE'}; {info.get('members', 0):,} members; {info.get('files', 0):,} files; {info.get('unique_extension_ids', 0):,} unique IDs; `{info.get('members_csv', '')}`")
    comparison = results.get("id_comparison")
    if isinstance(comparison, dict):
        lines.extend(["", "## ID comparison"])
        if "intersection" in comparison:
            lines.extend([
                f"- First catalog IDs: {comparison['first_unique_ids']:,} ({comparison['first_catalog_source']})",
                f"- Second TXT IDs: {comparison['second_txt_unique_ids']:,}",
                f"- Intersection: {comparison['intersection']:,}",
                f"- In second TXT but not in first catalog: {comparison['only_in_second_txt']:,}",
                f"- In first catalog but not in second TXT: {comparison['only_in_first_catalog']:,}",
                f"- Candidate missing IDs: `{comparison['only_in_second_file']}`",
                "- Note: absence from metadata is a candidate result, not proof that the CRX is absent from extensions.tar.gz.",
            ])
        else:
            lines.append(f"- Not available: {comparison.get('reason', 'unknown reason')}")
    if failures:
        lines.extend(["", "## Warnings / errors"])
        lines.extend(f"- {failure}" for failure in failures)
    lines.extend([
        "",
        "## Output files",
        "- `manifests/`: Internet Archive item metadata and file sizes/checksums.",
        "- `samples/`: raw compressed prefixes and extracted sample payloads/member indexes.",
        "- `source-files/`: full small TXT list.",
        "- `catalog/`: inventories, unique ID lists, and comparison files.",
        "- `run-summary.json`: machine-readable run summary.",
    ])
    report_text = "\n".join(lines) + "\n"
    REPORT.write_text(report_text, encoding="utf-8")
    append_summary(report_text)

    log("=== Finished ===")
    log(f"Report: {REPORT}")
    log(f"Failures/warnings: {len(failures)}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
