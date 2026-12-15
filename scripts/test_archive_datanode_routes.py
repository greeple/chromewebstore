#!/usr/bin/env python3
"""Compare archive.org/download with the item's direct Archive.org datanodes.

Downloads the same bounded HTTP Range from each route sequentially, hashes the
sample, and discards it immediately. No archive bytes are written to disk.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

ITEM = "every-chrome-extension"
FILENAME = "entries.tar.xz"
DOWNLOAD_URL = f"https://archive.org/download/{ITEM}/{FILENAME}"
METADATA_URL = f"https://archive.org/metadata/{ITEM}"
MIB = 1024 * 1024


def log(message: str) -> None:
    print(message, flush=True)


def make_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=2,
        connect=2,
        read=0,
        status=2,
        backoff_factor=1.0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET"}),
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=4, pool_maxsize=4)
    session.mount("https://", adapter)
    session.headers.update({
        "User-Agent": "Mozilla/5.0 (compatible; ArchiveDatanodeRouteTest/1.0)",
        "Accept": "*/*",
        "Accept-Encoding": "identity",
    })
    return session


def get_metadata(session: requests.Session) -> dict[str, Any]:
    response = session.get(METADATA_URL, timeout=(30, 90))
    response.raise_for_status()
    data = response.json()
    if not isinstance(data, dict):
        raise RuntimeError("Metadata API вернул не JSON-объект")
    return data


def find_file(metadata: dict[str, Any]) -> dict[str, Any]:
    files = metadata.get("files") or []
    for item in files:
        if isinstance(item, dict) and item.get("name") == FILENAME:
            return item
    raise RuntimeError(f"Файл {FILENAME} не найден в Metadata API для {ITEM}")


def valid_host(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    host = value.strip().lower().rstrip(".")
    if not re.fullmatch(r"[a-z0-9.-]+\.archive\.org", host):
        return None
    return host


def build_routes(metadata: dict[str, Any]) -> list[dict[str, str]]:
    directory = metadata.get("dir")
    if not isinstance(directory, str) or not directory.startswith("/") or ".." in directory.split("/"):
        raise RuntimeError(f"Некорректное поле dir в Metadata API: {directory!r}")
    encoded_name = quote(FILENAME, safe="")
    routes: list[dict[str, str]] = [{"label": "archive.org/download (redirect)", "url": DOWNLOAD_URL, "kind": "redirect"}]

    candidates: list[tuple[str, Any]] = []
    candidates.extend([("d1", metadata.get("d1")), ("d2", metadata.get("d2")), ("server", metadata.get("server"))])
    workable = metadata.get("workable_servers") or []
    if isinstance(workable, list):
        candidates.extend((f"workable_servers[{index}]", host) for index, host in enumerate(workable))

    seen: set[str] = set()
    for source, raw_host in candidates:
        host = valid_host(raw_host)
        if not host or host in seen:
            continue
        seen.add(host)
        routes.append({
            "label": f"{source}: {host}",
            "url": f"https://{host}{directory}/{encoded_name}",
            "kind": "direct_datanode",
        })
    return routes


def download_sample(
    session: requests.Session,
    route: dict[str, str],
    file_size: int,
    start: int,
    sample_bytes: int,
    index: int,
    total: int,
) -> dict[str, Any]:
    end = start + sample_bytes - 1
    headers = {"Range": f"bytes={start}-{end}"}
    result: dict[str, Any] = {
        "route": route["label"],
        "kind": route["kind"],
        "requested_url": route["url"],
        "status": "failed",
        "requested_start": start,
        "requested_end": end,
        "expected_bytes": sample_bytes,
    }
    log(f"\n[{index}/{total}] Проверка: {route['label']}")
    log(f"Диапазон: bytes={start}-{end} ({sample_bytes:,} bytes)")
    started = time.monotonic()
    digest = hashlib.sha256()
    received = 0
    last_log = started
    try:
        with session.get(
            route["url"],
            headers=headers,
            stream=True,
            timeout=(30, 240),
            allow_redirects=True,
        ) as response:
            result["http_status"] = response.status_code
            result["resolved_url"] = response.url
            result["resolved_host"] = urlparse(response.url).hostname or ""
            result["content_range"] = response.headers.get("Content-Range", "")
            result["content_length"] = response.headers.get("Content-Length", "")
            if response.status_code != 206:
                raise RuntimeError(
                    f"Ожидался HTTP 206 для Range, получен HTTP {response.status_code}; "
                    "полный файл не скачивался"
                )
            expected_range = f"bytes {start}-{end}/{file_size}"
            actual_range = response.headers.get("Content-Range", "").strip()
            if actual_range != expected_range:
                raise RuntimeError(
                    f"Неверный Content-Range: {actual_range!r}; ожидался {expected_range!r}"
                )
            for block in response.iter_content(chunk_size=1024 * 1024):
                if not block:
                    continue
                received += len(block)
                if received > sample_bytes:
                    raise RuntimeError("Сервер передал больше байтов, чем запрошено")
                digest.update(block)
                now = time.monotonic()
                if now - last_log >= 20:
                    elapsed = max(0.001, now - started)
                    rate = received / elapsed / MIB
                    log(f"  Получено {received:,}/{sample_bytes:,} bytes; {rate:.2f} MiB/s")
                    last_log = now
        elapsed = max(0.001, time.monotonic() - started)
        if received != sample_bytes:
            raise RuntimeError(f"Неполный ответ: получено {received:,}, ожидалось {sample_bytes:,} bytes")
        result.update({
            "status": "ok",
            "bytes_received": received,
            "elapsed_seconds": round(elapsed, 3),
            "throughput_mib_s": round(received / elapsed / MIB, 3),
            "sha256": digest.hexdigest(),
        })
        log(
            f"  ГОТОВО: {received:,} bytes за {elapsed:.1f} s; "
            f"{result['throughput_mib_s']:.2f} MiB/s; "
            f"сервер ответа: {result['resolved_host']}"
        )
    except Exception as exc:  # noqa: BLE001 - preserve per-route failures in report
        elapsed = max(0.0, time.monotonic() - started)
        result.update({
            "bytes_received": received,
            "elapsed_seconds": round(elapsed, 3),
            "throughput_mib_s": round(received / elapsed / MIB, 3) if elapsed else 0.0,
            "error": f"{type(exc).__name__}: {exc}",
        })
        log(f"  ОШИБКА: {result['error']}; получено {received:,} bytes")
    return result


def write_github_summary(report: dict[str, Any]) -> None:
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not path:
        return
    lines = [
        "# Тест прямых серверов Archive.org",
        "",
        f"Файл: `{ITEM}/{FILENAME}`  ",
        f"Полный размер: **{report['archive_size_bytes']:,} bytes**  ",
        f"Тестовый диапазон: `{report['range_start']:,}–{report['range_end']:,}` "
        f"({report['sample_bytes']:,} bytes на маршрут)",
        "",
        "Маршруты проверялись последовательно с одного runner. Байты не сохранялись на диск.",
        "",
        "| Маршрут | Фактический сервер | Результат | Время | Скорость |",
        "|---|---|---:|---:|---:|",
    ]
    for item in report.get("routes", []):
        status = "OK" if item.get("status") == "ok" else "ОШИБКА"
        seconds = f"{item.get('elapsed_seconds', 0):.1f} s"
        rate = f"{item.get('throughput_mib_s', 0):.2f} MiB/s"
        host = item.get("resolved_host") or "—"
        lines.append(f"| {item.get('route', '')} | `{host}` | {status} | {seconds} | {rate} |")
        if item.get("error"):
            lines.append(f"\nОшибка `{item.get('route', '')}`: {item['error']}\n")
    hashes = [item.get("sha256") for item in report.get("routes", []) if item.get("status") == "ok"]
    match_label = "да" if len(hashes) >= 2 and len(set(hashes)) == 1 else ("нет" if len(hashes) >= 2 else "недостаточно успешных маршрутов")
    lines.extend(["", f"Совпадение SHA-256 у успешных маршрутов: **{match_label}**."])
    if report.get("best_route"):
        lines.append(f"\nСамый быстрый проверенный маршрут: **{report['best_route']}** "
                     f"({report['best_rate_mib_s']:.2f} MiB/s).")
    lines.append("\nПолный JSON-отчёт находится в artifact `archive-datanode-route-test`.")
    with open(path, "a", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample-gib", type=float, default=1.0, choices=(0.25, 0.5, 1.0))
    parser.add_argument("--output-dir", type=Path, default=Path("diagnostic-output"))
    args = parser.parse_args()

    sample_bytes = int(args.sample_gib * 1024 * MIB)
    session = make_session()
    started = time.monotonic()
    log(f"Metadata API: {METADATA_URL}")
    metadata = get_metadata(session)
    file_info = find_file(metadata)
    file_size = int(file_info.get("size") or 0)
    if file_size <= sample_bytes:
        raise RuntimeError(f"Размер файла ({file_size}) меньше тестового фрагмента ({sample_bytes})")
    # Use a middle range to avoid relying only on a possibly warm first-file cache.
    start = ((file_size - sample_bytes) // 2 // MIB) * MIB
    end = start + sample_bytes - 1
    routes = build_routes(metadata)
    log(f"Размер по Metadata API: {file_size:,} bytes")
    log(f"d1={metadata.get('d1')}; d2={metadata.get('d2')}; server={metadata.get('server')}")
    log(f"workable_servers={metadata.get('workable_servers')}")
    log(f"Маршрутов для проверки: {len(routes)}; размер каждого образца: {sample_bytes:,} bytes")

    results = [
        download_sample(session, route, file_size, start, sample_bytes, index, len(routes))
        for index, route in enumerate(routes, 1)
    ]
    good = [item for item in results if item.get("status") == "ok"]
    best = max(good, key=lambda x: x.get("throughput_mib_s", 0), default=None)
    hashes = [item.get("sha256") for item in good]
    report = {
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "item": ITEM,
        "filename": FILENAME,
        "metadata_url": METADATA_URL,
        "archive_size_bytes": file_size,
        "metadata_d1": metadata.get("d1"),
        "metadata_d2": metadata.get("d2"),
        "metadata_server": metadata.get("server"),
        "workable_servers": metadata.get("workable_servers"),
        "range_start": start,
        "range_end": end,
        "sample_bytes": sample_bytes,
        "route_count": len(routes),
        "successful_routes": len(good),
        "all_successful_sample_hashes_match": len(hashes) >= 2 and len(set(hashes)) == 1,
        "best_route": best.get("route") if best else None,
        "best_rate_mib_s": best.get("throughput_mib_s", 0) if best else 0,
        "elapsed_total_seconds": round(time.monotonic() - started, 3),
        "routes": results,
    }
    args.output_dir.mkdir(parents=True, exist_ok=True)
    report_path = args.output_dir / "archive-datanode-route-test.json"
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    write_github_summary(report)
    log("\nИтог:")
    for item in results:
        log(f"- {item['route']}: {item['status']}; {item.get('throughput_mib_s', 0):.2f} MiB/s")
    log(f"JSON: {report_path}")
    if not good:
        return 2
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:  # noqa: BLE001
        log(f"КРИТИЧЕСКАЯ ОШИБКА: {type(exc).__name__}: {exc}")
        raise
