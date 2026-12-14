#!/usr/bin/env python3
"""Diagnose the entries.tar.xz bottleneck without scanning the full archive.

The workflow downloads a bounded compressed prefix using parallel HTTP Range,
then benchmarks (1) sustained network transfer, (2) xz decoding from local disk,
and (3) Python TAR walking/draining over that same decoded prefix.
The sample is intentionally truncated; a non-zero xz exit at EOF is expected.
"""
from __future__ import annotations

import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile
import threading
import time
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

URL = "https://archive.org/download/every-chrome-extension/entries.tar.xz"
USER_AGENT = "Mozilla/5.0 (compatible; ChromeArchiveSpeedDiagnostic/1.0)"
CHUNK_BYTES = 8 * 1024 * 1024
WORKERS = 8
READ_BYTES = 4 * 1024 * 1024


def make_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=3,
        connect=3,
        read=3,
        status=3,
        backoff_factor=1.0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET"}),
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=1, pool_maxsize=1)
    session.mount("https://", adapter)
    session.headers.update({
        "User-Agent": USER_AGENT,
        "Accept": "*/*",
        "Accept-Encoding": "identity",
    })
    return session


def probe_size(url: str) -> tuple[int, str]:
    session = make_session()
    try:
        with session.get(
            url,
            headers={"Range": "bytes=0-0", "Accept-Encoding": "identity"},
            stream=True,
            timeout=(30, 120),
            allow_redirects=True,
        ) as response:
            if response.status_code != 206:
                raise RuntimeError(f"Archive.org не поддержал HTTP Range: HTTP {response.status_code}")
            value = response.headers.get("Content-Range", "")
            match = re.fullmatch(r"bytes\s+0-0/(\d+)", value.strip(), re.IGNORECASE)
            if not match:
                raise RuntimeError(f"Некорректный Content-Range: {value!r}")
            response.raw.read(1)
            return int(match.group(1)), response.url
    finally:
        session.close()


_thread_local = threading.local()
_sessions: list[requests.Session] = []
_sessions_lock = threading.Lock()
_downloaded = 0
_downloaded_lock = threading.Lock()


def worker_session() -> requests.Session:
    session = getattr(_thread_local, "session", None)
    if session is None:
        session = make_session()
        _thread_local.session = session
        with _sessions_lock:
            _sessions.append(session)
    return session


def download_range(url: str, total_size: int, fd: int, start: int, end: int) -> int:
    global _downloaded
    expected_len = end - start + 1
    last_error: BaseException | None = None
    for attempt in range(1, 5):
        try:
            session = worker_session()
            with session.get(
                url,
                headers={
                    "Range": f"bytes={start}-{end}",
                    "Accept-Encoding": "identity",
                    "Cache-Control": "no-cache",
                },
                stream=True,
                timeout=(30, 120),
                allow_redirects=True,
            ) as response:
                if response.status_code != 206:
                    raise RuntimeError(f"Range {start}-{end}: HTTP {response.status_code}")
                expected_header = f"bytes {start}-{end}/{total_size}"
                value = response.headers.get("Content-Range", "").strip()
                if value.lower() != expected_header.lower():
                    raise RuntimeError(f"Range {start}-{end}: Content-Range {value!r}, ожидалось {expected_header!r}")
                offset = 0
                while offset < expected_len:
                    block = response.raw.read(min(READ_BYTES, expected_len - offset), decode_content=False)
                    if not block:
                        raise EOFError(f"Range {start}-{end}: недополучено {expected_len - offset} bytes")
                    written = 0
                    while written < len(block):
                        n = os.pwrite(fd, block[written:], start + offset + written)
                        if n <= 0:
                            raise OSError("os.pwrite не записал данные")
                        written += n
                    offset += len(block)
            with _downloaded_lock:
                _downloaded += expected_len
            return expected_len
        except BaseException as exc:  # noqa: BLE001
            last_error = exc
            if attempt < 4:
                time.sleep(min(2 ** (attempt - 1), 8))
    raise RuntimeError(f"Не удалось загрузить Range {start}-{end}: {last_error}") from last_error


def download_sample(url: str, total_size: int, output: Path, sample_bytes: int) -> dict[str, Any]:
    global _downloaded, _sessions
    _downloaded = 0
    _sessions = []
    sample_bytes = min(sample_bytes, total_size)
    output.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(output, os.O_CREAT | os.O_TRUNC | os.O_RDWR, 0o600)
    os.ftruncate(fd, sample_bytes)
    ranges = [
        (start, min(sample_bytes, start + CHUNK_BYTES) - 1)
        for start in range(0, sample_bytes, CHUNK_BYTES)
    ]
    started = time.monotonic()
    last_log = started
    pending = set()
    next_range = 0
    done_bytes = 0
    try:
        with ThreadPoolExecutor(max_workers=WORKERS, thread_name_prefix="ia-range") as pool:
            while next_range < len(ranges) or pending:
                while next_range < len(ranges) and len(pending) < WORKERS * 2:
                    start, end = ranges[next_range]
                    pending.add(pool.submit(download_range, url, total_size, fd, start, end))
                    next_range += 1
                completed, pending = wait(pending, timeout=5, return_when=FIRST_COMPLETED)
                for future in completed:
                    done_bytes += future.result()
                now = time.monotonic()
                if now - last_log >= 15:
                    rate = done_bytes / max(0.001, now - started) / (1024 * 1024)
                    print(
                        f"[download] {done_bytes:,}/{sample_bytes:,} bytes; "
                        f"{rate:.2f} MiB/s; elapsed={(now-started)/60:.1f} min",
                        flush=True,
                    )
                    last_log = now
        os.fsync(fd)
    finally:
        os.close(fd)
        with _sessions_lock:
            sessions, _sessions = _sessions, []
        for session in sessions:
            session.close()
    elapsed = max(0.001, time.monotonic() - started)
    return {
        "sample_bytes": sample_bytes,
        "elapsed_seconds": round(elapsed, 2),
        "throughput_mib_s": round(sample_bytes / elapsed / (1024 * 1024), 3),
        "range_requests": len(ranges),
        "connections": WORKERS,
    }


def run_xz_decode(sample: Path) -> dict[str, Any]:
    executable = "xz"
    started = time.monotonic()
    output_bytes = 0
    command = [executable, "--decompress", "--stdout", "--threads=1", "--memlimit-decompress=3GiB", str(sample)]
    process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0)
    assert process.stdout is not None
    try:
        while True:
            block = process.stdout.read(READ_BYTES)
            if not block:
                break
            output_bytes += len(block)
    finally:
        process.stdout.close()
    stderr = process.stderr.read().decode("utf-8", errors="replace") if process.stderr else ""
    return_code = process.wait()
    elapsed = max(0.001, time.monotonic() - started)
    # The sample ends before the XZ stream footer. xz should report truncation;
    # the partial decoded output and measured speed are still useful.
    return {
        "compressed_sample_bytes": sample.stat().st_size,
        "decompressed_output_bytes": output_bytes,
        "elapsed_seconds": round(elapsed, 2),
        "compressed_input_mib_s": round(sample.stat().st_size / elapsed / (1024 * 1024), 3),
        "decompressed_output_mib_s": round(output_bytes / elapsed / (1024 * 1024), 3),
        "xz_exit_code": return_code,
        "xz_stderr": stderr.strip()[:1200],
        "truncated_sample_expected": True,
    }


class CountingReader:
    def __init__(self, raw: Any):
        self.raw = raw
        self.bytes_read = 0

    def read(self, size: int = -1) -> bytes:
        data = self.raw.read(size)
        self.bytes_read += len(data)
        return data


def run_tar_walk(sample: Path) -> dict[str, Any]:
    started = time.monotonic()
    members = 0
    regular_files = 0
    member_data_bytes = 0
    error = ""
    command = ["xz", "--decompress", "--stdout", "--threads=1", "--memlimit-decompress=3GiB", str(sample)]
    process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0)
    assert process.stdout is not None
    counted = CountingReader(process.stdout)
    try:
        with tarfile.open(fileobj=counted, mode="r|", bufsize=READ_BYTES) as archive:
            for member in archive:
                members += 1
                if not member.isfile():
                    continue
                regular_files += 1
                extracted = archive.extractfile(member)
                if extracted is None:
                    continue
                try:
                    while True:
                        block = extracted.read(READ_BYTES)
                        if not block:
                            break
                        member_data_bytes += len(block)
                finally:
                    extracted.close()
    except (EOFError, tarfile.ReadError, OSError, ValueError) as exc:
        error = f"{type(exc).__name__}: {exc}"
        # Drain remaining decoder output to avoid leaving xz blocked on stdout.
        try:
            while process.stdout.read(READ_BYTES):
                pass
        except Exception:
            pass
    finally:
        try:
            process.stdout.close()
        except Exception:
            pass
    stderr = process.stderr.read().decode("utf-8", errors="replace") if process.stderr else ""
    return_code = process.wait()
    elapsed = max(0.001, time.monotonic() - started)
    return {
        "decompressed_bytes_consumed_by_tar": counted.bytes_read,
        "member_payload_bytes_drained": member_data_bytes,
        "members_seen": members,
        "regular_files_seen": regular_files,
        "elapsed_seconds": round(elapsed, 2),
        "tar_stream_mib_s": round(counted.bytes_read / elapsed / (1024 * 1024), 3),
        "member_payload_mib_s": round(member_data_bytes / elapsed / (1024 * 1024), 3),
        "xz_exit_code": return_code,
        "tar_end_error_expected_for_truncated_sample": error[:1200],
        "xz_stderr": stderr.strip()[:1200],
    }


def markdown_report(data: dict[str, Any]) -> str:
    net = data["network_test"]
    xz = data["xz_decode_test"]
    tar = data["tar_walk_test"]
    lines = [
        "## Диагностика скорости второго архива",
        "",
        f"- Размер полного `entries.tar.xz`: {data['remote_size_bytes']:,} bytes",
        f"- Размер тестового фрагмента: {net['sample_bytes']:,} bytes",
        "",
        "| Этап | Передано/обработано | Время | Скорость |",
        "|---|---:|---:|---:|",
        f"| HTTP Range, 8 подключений | {net['sample_bytes']:,} bytes | {net['elapsed_seconds']:.1f} s | {net['throughput_mib_s']:.2f} MiB/s |",
        f"| XZ с локального диска | {xz['decompressed_output_bytes']:,} output bytes | {xz['elapsed_seconds']:.1f} s | {xz['decompressed_output_mib_s']:.2f} MiB/s output |",
        f"| XZ + TAR walk без manifest | {tar['decompressed_bytes_consumed_by_tar']:,} output bytes | {tar['elapsed_seconds']:.1f} s | {tar['tar_stream_mib_s']:.2f} MiB/s output |",
        "",
        f"- Скорость подачи сжатых данных в XZ (локальный файл): {xz['compressed_input_mib_s']:.2f} MiB/s.",
        f"- TAR members: {tar['members_seen']:,}; regular files: {tar['regular_files_seen']:,}.",
        "- Фрагмент намеренно обрезан; ненулевой код XZ и EOF в конце TAR ожидаемы.",
        "- Полный `entries.tar.xz` не сканировался.",
        "",
        "### Как читать результат",
        "",
        "- Если HTTP Range заметно быстрее XZ с локального диска, ограничение — декодирование XZ.",
        "- Если XZ быстрее, но XZ + TAR walk значительно медленнее, ограничение — TAR/ Python-обработка.",
        "- Если уже HTTP Range даёт скорость около прежних 3–4 MiB/s, ограничение — длительная загрузка с Archive.org.",
    ]
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description="Короткая диагностика второго Archive.org TAR.XZ")
    parser.add_argument("--sample-gib", type=float, default=1.0)
    parser.add_argument("--output", type=Path, default=Path("diagnosis/second-archive-speed.json"))
    parser.add_argument("--summary-file", type=Path, default=None)
    args = parser.parse_args()
    if not (0.25 <= args.sample_gib <= 2.0):
        raise SystemExit("--sample-gib должен быть от 0.25 до 2.0")

    print("[probe] Проверка размера и конечного сервера Archive.org", flush=True)
    remote_size, resolved_url = probe_size(URL)
    print(f"[probe] remote_size={remote_size:,}; url={resolved_url}", flush=True)

    sample_path: Path | None = None
    try:
        with tempfile.TemporaryDirectory(prefix="entries-xz-diagnostic-") as temp_dir:
            sample_path = Path(temp_dir) / "entries-prefix.sample.xz"
            requested = int(args.sample_gib * 1024 ** 3)
            print(f"[1/3] Длительная HTTP Range загрузка {requested:,} bytes", flush=True)
            network = download_sample(resolved_url, remote_size, sample_path, requested)
            print(json.dumps(network, ensure_ascii=False), flush=True)

            print("[2/3] XZ-декодирование локального фрагмента (без TAR/Python parser)", flush=True)
            xz = run_xz_decode(sample_path)
            print(json.dumps(xz, ensure_ascii=False), flush=True)

            print("[3/3] TAR walk и пропуск содержимого файлов (без поиска/чтения manifest)", flush=True)
            tar = run_tar_walk(sample_path)
            print(json.dumps(tar, ensure_ascii=False), flush=True)

            data = {
                "url": URL,
                "resolved_url": resolved_url,
                "remote_size_bytes": remote_size,
                "sample_is_intentionally_truncated": True,
                "network_test": network,
                "xz_decode_test": xz,
                "tar_walk_test": tar,
            }
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
            report = markdown_report(data)
            print(report, flush=True)
            if args.summary_file:
                args.summary_file.parent.mkdir(parents=True, exist_ok=True)
                with args.summary_file.open("a", encoding="utf-8") as handle:
                    handle.write(report + "\n")
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] {type(exc).__name__}: {exc}", flush=True)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
