#!/usr/bin/env python3
"""Measure whether concurrent GitHub-hosted runners get independent Archive.org throughput.

Each runner downloads one large, non-overlapping HTTP Range into a temporary file.
No Archive.org package contents are unpacked or retained after the test.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import requests

ARCHIVE_URL = "https://archive.org/download/every-chrome-extension/entries.tar.xz"
USER_AGENT = "Mozilla/5.0 (compatible; ChromeExtensionArchiveRangeBenchmark/1.0)"
EXPECTED_SIZE = 202_812_316_412
WORKERS = 3


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def write_result(path: Path, result: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")


def get_egress_ip(session: requests.Session) -> str:
    try:
        response = session.get("https://api.ipify.org", timeout=(8, 12))
        response.raise_for_status()
        return response.text.strip()[:80]
    except Exception as exc:  # noqa: BLE001 - IP lookup is diagnostic only
        return f"не определён ({type(exc).__name__})"


def probe_size(session: requests.Session) -> tuple[int, str]:
    headers = {"Range": "bytes=0-0"}
    with session.get(ARCHIVE_URL, headers=headers, stream=True, timeout=(20, 45), allow_redirects=True) as response:
        if response.status_code != 206:
            raise RuntimeError(f"Проверка размера: ожидался HTTP 206, получен {response.status_code}")
        value = response.headers.get("Content-Range", "")
        match = re.fullmatch(r"bytes\s+0-0/(\d+)", value.strip(), re.IGNORECASE)
        if not match:
            raise RuntimeError(f"Некорректный Content-Range при проверке размера: {value!r}")
        if len(response.raw.read(1)) != 1:
            raise RuntimeError("Archive.org вернул пустой байт при проверке размера")
        return int(match.group(1)), response.url


def run(worker: int, size_mib: int, output: Path) -> int:
    size_bytes = size_mib * 1024 * 1024
    result: dict = {
        "worker": worker,
        "workers": WORKERS,
        "size_mib_requested": size_mib,
        "archive_url": ARCHIVE_URL,
        "started_at": utc_now(),
        "status": "running",
    }
    session = requests.Session()
    session.headers.update({
        "User-Agent": USER_AGENT,
        "Accept": "*/*",
        "Accept-Encoding": "identity",
    })
    temp_path: Path | None = None

    try:
        result["egress_ip"] = get_egress_ip(session)
        archive_size, probe_url = probe_size(session)
        result["archive_size_bytes"] = archive_size
        result["probe_host"] = urlparse(probe_url).netloc
        if archive_size != EXPECTED_SIZE:
            print(
                f"ПРЕДУПРЕЖДЕНИЕ: размер архива изменился: {archive_size:,} вместо {EXPECTED_SIZE:,}",
                flush=True,
            )
        if size_bytes >= archive_size:
            raise RuntimeError("Размер тестового фрагмента не помещается в архив")

        # Place workers at the beginning, middle, and end of the XZ file.
        starts = [0, (archive_size - size_bytes) // 2, archive_size - size_bytes]
        start = starts[worker]
        end = start + size_bytes - 1
        result.update({"range_start": start, "range_end": end, "range_bytes": size_bytes})

        print(f"Runner {worker}: egress IP={result['egress_ip']}; range={start:,}-{end:,}", flush=True)
        print("Загрузка одним большим HTTP Range-запросом; дополнительных потоков нет.", flush=True)
        headers = {"Range": f"bytes={start}-{end}"}
        started = time.monotonic()
        result["download_started_at"] = utc_now()
        received = 0
        last_log = started

        with tempfile.NamedTemporaryFile(prefix=f"ia-range-{worker}-", suffix=".bin", delete=False) as handle:
            temp_path = Path(handle.name)
            with session.get(
                ARCHIVE_URL,
                headers=headers,
                stream=True,
                timeout=(30, 180),
                allow_redirects=True,
            ) as response:
                result["http_status"] = response.status_code
                result["resolved_url"] = response.url
                result["source_host"] = urlparse(response.url).netloc
                content_range = response.headers.get("Content-Range", "")
                result["content_range"] = content_range
                if response.status_code != 206:
                    raise RuntimeError(f"Большой Range вернул HTTP {response.status_code}, ожидался 206")
                expected = f"bytes {start}-{end}/{archive_size}"
                if content_range.strip().lower() != expected.lower():
                    raise RuntimeError(f"Content-Range не совпал: {content_range!r}; ожидался {expected!r}")

                for block in response.iter_content(chunk_size=1024 * 1024):
                    if not block:
                        continue
                    handle.write(block)
                    received += len(block)
                    now = time.monotonic()
                    if now - last_log >= 10:
                        elapsed = max(now - started, 0.001)
                        speed = received / (1024 * 1024) / elapsed
                        percent = received / size_bytes * 100
                        print(
                            f"Runner {worker}: {received:,}/{size_bytes:,} bytes "
                            f"({percent:.1f}%; {speed:.2f} MiB/s)",
                            flush=True,
                        )
                        last_log = now

        elapsed = max(time.monotonic() - started, 0.001)
        result.update({
            "bytes_received": received,
            "elapsed_seconds": round(elapsed, 3),
            "throughput_mib_s": round(received / (1024 * 1024) / elapsed, 3),
            "download_finished_at": utc_now(),
        })
        if received != size_bytes:
            raise RuntimeError(f"Получено {received:,} bytes вместо {size_bytes:,}")

        result["status"] = "ok"
        print(
            f"ГОТОВО: runner={worker}; bytes={received:,}; "
            f"time={elapsed:.1f}s; speed={result['throughput_mib_s']:.2f} MiB/s; "
            f"IP={result['egress_ip']}; host={result['source_host']}",
            flush=True,
        )
        return 0
    except Exception as exc:  # noqa: BLE001 - report failure for the final summary
        result["status"] = "error"
        result["error"] = f"{type(exc).__name__}: {exc}"
        print(f"ОШИБКА runner {worker}: {result['error']}", file=sys.stderr, flush=True)
        return 1
    finally:
        result["finished_at"] = utc_now()
        write_result(output, result)
        if temp_path is not None:
            try:
                temp_path.unlink(missing_ok=True)
            except OSError:
                pass
        session.close()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--worker", type=int, required=True, choices=range(WORKERS))
    parser.add_argument("--size-mib", type=int, required=True, choices=(512, 1024, 1900))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    return run(args.worker, args.size_mib, args.output)


if __name__ == "__main__":
    raise SystemExit(main())
