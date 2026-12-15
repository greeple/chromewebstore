#!/usr/bin/env python3
"""Sustained HTTP Range benchmark against the Internet Archive d2 data node.

Uses the same transfer shape as the package scanner: 8 workers, 8 MiB blocks,
16-block ordered prefetch window. Bytes are discarded after consumption; no
archive data is written to disk and no XZ/TAR processing is performed.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import threading
import time
from typing import Any
from urllib.parse import quote

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

ITEM_ID = "every-chrome-extension"
FILE_NAME = "entries.tar.xz"
METADATA_URL = f"https://archive.org/metadata/{ITEM_ID}"
BLOCK_SIZE = 8 * 1024 * 1024
WINDOW = 16
READ_SIZE = 1024 * 1024
USER_AGENT = "Mozilla/5.0 (compatible; ChromeExtensionPackageInventory/1.0; +https://github.com/)"


def make_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=3,
        connect=3,
        read=2,
        status=3,
        backoff_factor=1.0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(("GET",)),
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=1, pool_maxsize=2)
    session.mount("https://", adapter)
    session.headers.update({
        "User-Agent": USER_AGENT,
        "Accept": "*/*",
        "Accept-Encoding": "identity",
    })
    return session


def get_metadata() -> dict[str, Any]:
    with make_session() as session:
        response = session.get(METADATA_URL, timeout=(20, 90))
        response.raise_for_status()
        data = response.json()
    if data.get("error"):
        raise RuntimeError(f"Metadata API: {data['error']}")
    return data


class OrderedRangeBenchmark:
    def __init__(self, url: str, total_size: int, start_byte: int, sample_size: int,
                 workers: int = 8, block_size: int = BLOCK_SIZE, window: int = WINDOW):
        if start_byte < 0 or sample_size <= 0 or start_byte + sample_size > total_size:
            raise ValueError("Выбранный диапазон выходит за пределы файла")
        self.url = url
        self.total_size = total_size
        self.start_byte = start_byte
        self.sample_size = sample_size
        self.workers = workers
        self.block_size = block_size
        self.window = max(workers, window)
        self.total_blocks = (sample_size + block_size - 1) // block_size
        self.local = threading.local()
        self.sessions: list[requests.Session] = []
        self.sessions_lock = threading.Lock()
        self.executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="ia-d2-range")

    def _session(self) -> requests.Session:
        session = getattr(self.local, "session", None)
        if session is None:
            session = make_session()
            self.local.session = session
            with self.sessions_lock:
                self.sessions.append(session)
        return session

    def _fetch(self, block_index: int) -> bytes:
        start = self.start_byte + block_index * self.block_size
        end = min(self.start_byte + self.sample_size, start + self.block_size) - 1
        expected_size = end - start + 1
        headers = {
            "Range": f"bytes={start}-{end}",
            "Accept-Encoding": "identity",
            "Cache-Control": "no-cache",
        }
        last_error: BaseException | None = None
        for attempt in range(1, 4):
            try:
                with self._session().get(
                    self.url, headers=headers, stream=True,
                    timeout=(30, 180), allow_redirects=True,
                ) as response:
                    if response.status_code != 206:
                        raise RuntimeError(f"HTTP {response.status_code} для Range {start}-{end}")
                    actual = response.headers.get("Content-Range", "").strip()
                    expected = f"bytes {start}-{end}/{self.total_size}"
                    if actual.lower() != expected.lower():
                        raise RuntimeError(f"Content-Range {actual!r}, ожидалось {expected!r}")
                    data = bytearray()
                    while len(data) < expected_size:
                        part = response.raw.read(min(READ_SIZE, expected_size - len(data)), decode_content=False)
                        if not part:
                            raise EOFError(f"Range {start}-{end}: недополучено {expected_size-len(data)} bytes")
                        data.extend(part)
                    return bytes(data)
            except BaseException as exc:  # noqa: BLE001 - bounded retries for a single range
                last_error = exc
                if attempt < 3:
                    time.sleep(attempt * 2)
        raise RuntimeError(f"Не удалось загрузить Range {start}-{end}: {last_error}") from last_error

    def run(self, on_progress) -> dict[str, Any]:
        pending: dict[int, Any] = {}
        next_submit = 0
        next_consume = 0
        received = 0
        started = time.monotonic()
        last_report = started

        def fill_window() -> None:
            nonlocal next_submit
            while next_submit < self.total_blocks and len(pending) < self.window:
                pending[next_submit] = self.executor.submit(self._fetch, next_submit)
                next_submit += 1

        try:
            fill_window()
            while next_consume < self.total_blocks:
                block = pending.pop(next_consume).result()
                received += len(block)
                # Drop the block immediately after the ordered consumer accepts it.
                del block
                next_consume += 1
                fill_window()
                now = time.monotonic()
                if now - last_report >= 15:
                    elapsed = now - started
                    rate = received / (1024 * 1024) / max(elapsed, 0.001)
                    on_progress({
                        "received_bytes": received,
                        "sample_bytes": self.sample_size,
                        "progress_percent": received / self.sample_size * 100,
                        "elapsed_seconds": elapsed,
                        "average_mib_s": rate,
                        "remaining_seconds_estimate": (self.sample_size - received) / (1024 * 1024) / max(rate, 0.001),
                    })
                    last_report = now
            elapsed = time.monotonic() - started
            return {
                "status": "ok",
                "received_bytes": received,
                "elapsed_seconds": round(elapsed, 3),
                "average_mib_s": round(received / (1024 * 1024) / max(elapsed, 0.001), 3),
                "workers": self.workers,
                "block_size_bytes": self.block_size,
                "prefetch_window_blocks": self.window,
                "prefetch_window_mib": round(self.window * self.block_size / (1024 * 1024), 1),
                "blocks_completed": next_consume,
            }
        finally:
            self.executor.shutdown(wait=True, cancel_futures=True)
            with self.sessions_lock:
                sessions, self.sessions = self.sessions, []
            for session in sessions:
                try:
                    session.close()
                except Exception:
                    pass


def write_outputs(result: dict[str, Any]) -> None:
    out = Path("diagnostics")
    out.mkdir(parents=True, exist_ok=True)
    json_path = out / "d2-sustained-range-test.json"
    json_path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")

    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return
    lines = [
        "# Тест устойчивой скорости Archive.org d2",
        "",
        f"- Дата UTC: {result.get('finished_utc', 'не указана')}",
        f"- Файл: `{FILE_NAME}`; размер: **{result.get('file_size_bytes', 0):,} bytes**",
        f"- Прямой узел d2: `{result.get('d2_host', 'не определён')}`",
        f"- URL: `{result.get('direct_url', '')}`",
        f"- Тестовый диапазон: `{result.get('sample_start_byte', 0):,}–{result.get('sample_end_byte', 0):,}`",
        f"- Размер теста: **{result.get('sample_size_bytes', 0):,} bytes**",
        "",
    ]
    test = result.get("test", {})
    if test.get("status") == "ok":
        lines += [
            "## Результат",
            "",
            f"- Статус: **OK**",
            f"- Получено: {test.get('received_bytes', 0):,} bytes",
            f"- Время: {test.get('elapsed_seconds', 0)} s",
            f"- Средняя скорость: **{test.get('average_mib_s', 0)} MiB/s**",
            f"- Workers: {test.get('workers')}; блок: {test.get('block_size_bytes', 0)//(1024*1024)} MiB; окно: {test.get('prefetch_window_blocks')} блоков ({test.get('prefetch_window_mib')} MiB)",
        ]
    else:
        lines += ["## Ошибка", "", f"`{test.get('error', result.get('error', 'неизвестная ошибка'))}`"]
    lines += ["", "Архив не сохранялся на диск; содержимое не распаковывалось. JSON: `diagnostics/d2-sustained-range-test.json`."]
    Path(summary_path).write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample-gib", type=float, default=8.0, choices=(4.0, 8.0))
    parser.add_argument("--workers", type=int, default=8, choices=(8,))
    args = parser.parse_args()

    result: dict[str, Any] = {
        "item": ITEM_ID,
        "file": FILE_NAME,
        "sample_gib": args.sample_gib,
        "workers_requested": args.workers,
        "started_utc": datetime.now(timezone.utc).isoformat(),
        "test": {"status": "not_started"},
    }
    try:
        metadata = get_metadata()
        d2 = str(metadata.get("d2") or "").strip()
        directory = str(metadata.get("dir") or "").rstrip("/")
        file_entry = next((f for f in metadata.get("files", []) if f.get("name") == FILE_NAME), None)
        if not d2 or not re.fullmatch(r"[A-Za-z0-9.-]+", d2):
            raise RuntimeError(f"Metadata API не вернул корректный d2: {d2!r}")
        if not directory.startswith("/") or ".." in directory.split("/"):
            raise RuntimeError(f"Некорректное поле dir в Metadata API: {directory!r}")
        if not file_entry:
            raise RuntimeError(f"Metadata API не содержит файл {FILE_NAME}")
        metadata_size = int(file_entry.get("size") or 0)
        if metadata_size <= 0:
            raise RuntimeError("Metadata API не вернул размер entries.tar.xz")

        direct_url = f"https://{d2}{directory}/{quote(FILE_NAME)}"
        with make_session() as session:
            with session.get(direct_url, headers={"Range": "bytes=0-0"}, stream=True,
                             timeout=(30, 120), allow_redirects=True) as response:
                if response.status_code != 206:
                    raise RuntimeError(f"Проверочный Range на d2 вернул HTTP {response.status_code}")
                header = response.headers.get("Content-Range", "")
                match = re.fullmatch(r"bytes\s+0-0/(\d+)", header.strip(), re.IGNORECASE)
                if not match:
                    raise RuntimeError(f"Неверный Content-Range на d2: {header!r}")
                remote_size = int(match.group(1))
                response.raw.read(1)
                actual_host = response.url.split("/", 3)[2]
        if remote_size != metadata_size:
            raise RuntimeError(f"Размер по Metadata API ({metadata_size}) не совпал с d2 ({remote_size})")
        if actual_host.lower() != d2.lower():
            raise RuntimeError(f"Прямой URL d2 перенаправил на другой узел: {actual_host}")

        sample_size = int(args.sample_gib * 1024**3)
        # Test a middle section, away from the previous 1 GiB route comparison.
        sample_start = 110 * 1024**3
        if sample_start + sample_size > remote_size:
            sample_start = max(0, remote_size // 2 - sample_size // 2)
        sample_end = sample_start + sample_size - 1
        result.update({
            "d1_host": metadata.get("d1"),
            "d2_host": d2,
            "metadata_server": metadata.get("server"),
            "workable_servers": metadata.get("workable_servers"),
            "direct_url": direct_url,
            "actual_host": actual_host,
            "file_size_bytes": remote_size,
            "metadata_md5": file_entry.get("md5"),
            "sample_start_byte": sample_start,
            "sample_end_byte": sample_end,
            "sample_size_bytes": sample_size,
            "workers": args.workers,
            "block_size_bytes": BLOCK_SIZE,
            "prefetch_window_blocks": WINDOW,
        })
        print(f"d2={d2}; file={remote_size:,} bytes", flush=True)
        print(f"Range={sample_start:,}-{sample_end:,}; sample={sample_size:,} bytes", flush=True)
        print(f"workers={args.workers}; block=8 MiB; window={WINDOW} blocks (128 MiB)", flush=True)

        def progress(info: dict[str, Any]) -> None:
            print(
                f"Прогресс {info['progress_percent']:.1f}%: {info['received_bytes']:,}/{info['sample_bytes']:,} bytes; "
                f"{info['average_mib_s']:.2f} MiB/s average; осталось ~{info['remaining_seconds_estimate']/60:.1f} min",
                flush=True,
            )

        benchmark = OrderedRangeBenchmark(
            direct_url, remote_size, sample_start, sample_size,
            workers=args.workers, block_size=BLOCK_SIZE, window=WINDOW,
        )
        result["test"] = benchmark.run(progress)
        print(
            f"ИТОГ: {result['test']['average_mib_s']:.3f} MiB/s; "
            f"{result['test']['elapsed_seconds']} s; {result['test']['received_bytes']:,} bytes",
            flush=True,
        )
    except Exception as exc:  # noqa: BLE001 - persist diagnostics even on failure
        result["test"] = {"status": "error", "error": f"{type(exc).__name__}: {exc}"}
        print(f"ОШИБКА: {result['test']['error']}", flush=True)
    finally:
        result["finished_utc"] = datetime.now(timezone.utc).isoformat()
        write_outputs(result)
    return 0 if result.get("test", {}).get("status") == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
