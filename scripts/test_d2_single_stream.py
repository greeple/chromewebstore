#!/usr/bin/env python3
"""One-connection sustained Range test against Archive.org's d2 storage node.

The 8 GiB range is requested as one HTTP Range request. curl streams the response
straight to /dev/null, so no archive bytes are written to disk or retained in RAM.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

IDENTIFIER = "every-chrome-extension"
FILE_NAME = "entries.tar.xz"
EXPECTED_FILE_SIZE = 202_812_316_412
GIB = 1024 ** 3
MIB = 1024 ** 2

# Same 8 GiB area that was used by the failed 8-worker test. This makes the
# comparison useful: only the transfer strategy changes.
RANGE_START = 110 * GIB
SAMPLE_BYTES = 8 * GIB
RANGE_END = RANGE_START + SAMPLE_BYTES - 1

# Guardrails: a sustained rate below 5 MiB/s is already too slow to make the
# full scan fit the 345-minute job budget. Stop after 3 minutes below that rate.
MIN_SPEED_BYTES_PER_SECOND = 5 * MIB
MIN_SPEED_SECONDS = 180
MAX_TRANSFER_SECONDS = 30 * 60
CONNECT_TIMEOUT_SECONDS = 30

REPORT_PATH = Path("archive-d2-single-stream-report.json")


def log(message: str) -> None:
    print(message, flush=True)


def resolve_d2() -> tuple[str, str, int]:
    """Return direct d2 URL, d2 host, and file size from Archive.org metadata."""
    metadata_url = f"https://archive.org/metadata/{IDENTIFIER}"
    request = urllib.request.Request(
        metadata_url,
        headers={"User-Agent": "chromewebstore-archive-diagnostic/1.0"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        payload = json.loads(response.read().decode("utf-8"))

    host = payload.get("d2")
    directory = payload.get("dir")
    if not isinstance(host, str) or not host.endswith(".archive.org"):
        raise RuntimeError(f"Metadata API не вернул корректный d2: {host!r}")
    if not isinstance(directory, str) or not directory.startswith("/"):
        raise RuntimeError(f"Metadata API не вернул корректный dir: {directory!r}")

    file_size = EXPECTED_FILE_SIZE
    files = payload.get("files", [])
    if isinstance(files, list):
        for item in files:
            if isinstance(item, dict) and item.get("name") == FILE_NAME:
                try:
                    file_size = int(item.get("size", EXPECTED_FILE_SIZE))
                except (TypeError, ValueError):
                    file_size = EXPECTED_FILE_SIZE
                break

    url = f"https://{host}{directory.rstrip('/')}/{FILE_NAME}"
    return url, host, file_size


def parse_write_out(output: str) -> dict[str, str]:
    values: dict[str, str] = {}
    for line in output.splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip()
    return values


def parse_content_range(header_path: Path) -> str | None:
    if not header_path.exists():
        return None
    try:
        content = header_path.read_text(encoding="iso-8859-1", errors="replace")
    except OSError:
        return None
    matches = re.findall(r"(?im)^Content-Range:\s*(.+?)\s*$", content)
    return matches[-1].strip() if matches else None


def write_report(report: dict[str, Any]) -> None:
    REPORT_PATH.write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


def append_summary(report: dict[str, Any]) -> None:
    speed_mib = report.get("speed_mib_s")
    duration = report.get("time_seconds")
    downloaded = report.get("downloaded_bytes", 0)
    status = report.get("result", "unknown")

    required_speed_mib = EXPECTED_FILE_SIZE / (345 * 60) / MIB
    if isinstance(speed_mib, (int, float)) and speed_mib > 0:
        full_hours = EXPECTED_FILE_SIZE / MIB / speed_mib / 3600
        estimate = f"{full_hours:.1f} ч"
        enough_speed = "да" if speed_mib >= required_speed_mib else "нет"
    else:
        estimate = "не рассчитано"
        enough_speed = "не определено"

    if status == "complete":
        status_text = "Полный тестовый диапазон скачан"
    elif status == "aborted_low_speed":
        status_text = "Автоостановка: скорость ниже порога"
    elif status == "aborted_timeout":
        status_text = "Автоостановка: достигнут лимит времени"
    else:
        status_text = "Тест завершился с ошибкой или неполным ответом"

    lines = [
        "## Последний тест Archive.org d2: один большой Range-запрос",
        "",
        f"**Результат:** {status_text}",
        "",
        "| Показатель | Значение |",
        "|---|---:|",
        f"| Узел d2 | `{report.get('d2_host', 'не определён')}` |",
        f"| HTTP Range | `{RANGE_START:,}–{RANGE_END:,}` |",
        f"| Размер диапазона | {SAMPLE_BYTES:,} bytes (8 GiB) |",
        f"| Получено | {downloaded:,} bytes |",
        f"| Время | {duration if duration is not None else '—'} s |",
        f"| Средняя скорость | {f'{speed_mib:.2f} MiB/s' if isinstance(speed_mib, (int, float)) else '—'} |",
        f"| HTTP status | {report.get('http_code', '—')} |",
        f"| Content-Range | `{report.get('content_range') or 'не получен'}` |",
        f"| Redirects | {report.get('redirects', '—')} |",
        f"| Оценка загрузки полного архива | {estimate} |",
        f"| Требуемая скорость для 345 минут | {required_speed_mib:.2f} MiB/s |",
        f"| Достигнут требуемый порог | {enough_speed} |",
        "",
        f"Порог автоостановки: ниже 5 MiB/s в течение 180 секунд; общий предел передачи — 30 минут.",
        "Данные передавались одним запросом и отбрасывались в `/dev/null`; локальный файл архива не создавался.",
        "",
    ]
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as summary:
            summary.write("\n".join(lines))
    else:
        log("\n".join(lines))


def main() -> int:
    started_at = datetime.now(timezone.utc).isoformat()
    report: dict[str, Any] = {
        "started_at_utc": started_at,
        "archive_identifier": IDENTIFIER,
        "file_name": FILE_NAME,
        "expected_full_file_size_bytes": EXPECTED_FILE_SIZE,
        "range_start": RANGE_START,
        "range_end": RANGE_END,
        "sample_bytes": SAMPLE_BYTES,
        "connections": 1,
        "range_requests": 1,
        "speed_guard_bytes_per_second": MIN_SPEED_BYTES_PER_SECOND,
        "speed_guard_seconds": MIN_SPEED_SECONDS,
        "max_transfer_seconds": MAX_TRANSFER_SECONDS,
        "result": "error",
    }

    try:
        if not shutil.which("curl"):
            raise RuntimeError("curl не найден на runner")

        log("Запрашиваю Metadata API, чтобы получить текущий прямой d2...")
        url, host, file_size = resolve_d2()
        report["d2_host"] = host
        report["url"] = url
        report["metadata_file_size_bytes"] = file_size
        log(f"d2={host}; file={file_size:,} bytes")
        log(
            f"Один HTTP Range: {RANGE_START:,}-{RANGE_END:,}; "
            f"sample={SAMPLE_BYTES:,} bytes (8 GiB)"
        )
        log("Подключение: 1; параллельные запросы: 0; запись на диск: 0")
        log(
            "Автостоп: ниже 5 MiB/s в течение 180 s; "
            "общий лимит передачи: 30 min"
        )
        log("Ответ curl будет потоково отброшен в /dev/null. Начинаю загрузку...")

        header_path = Path(os.environ.get("RUNNER_TEMP", "/tmp")) / "archive-d2-single-stream-headers.txt"
        write_out = (
            "HTTP_CODE=%{http_code}\n"
            "SIZE_DOWNLOAD=%{size_download}\n"
            "TIME_TOTAL=%{time_total}\n"
            "SPEED_DOWNLOAD=%{speed_download}\n"
            "EFFECTIVE_URL=%{url_effective}\n"
            "REMOTE_IP=%{remote_ip}\n"
            "NUM_REDIRECTS=%{num_redirects}\n"
        )
        command = [
            "curl",
            "--location",
            "--max-redirs", "3",
            "--fail",
            "--show-error",
            "--progress-bar",
            "--connect-timeout", str(CONNECT_TIMEOUT_SECONDS),
            "--max-time", str(MAX_TRANSFER_SECONDS),
            "--speed-limit", str(MIN_SPEED_BYTES_PER_SECOND),
            "--speed-time", str(MIN_SPEED_SECONDS),
            "--range", f"{RANGE_START}-{RANGE_END}",
            "--header", "Accept-Encoding: identity",
            "--output", "/dev/null",
            "--dump-header", str(header_path),
            "--write-out", write_out,
            url,
        ]

        transfer_started = time.monotonic()
        try:
            # Progress stays visible in the Actions log; only curl's small final
            # metrics block is captured from stdout.
            completed = subprocess.run(
                command,
                stdout=subprocess.PIPE,
                stderr=None,
                text=True,
                encoding="utf-8",
                errors="replace",
                check=False,
            )
            parsed = parse_write_out(completed.stdout or "")
            elapsed_wall = round(time.monotonic() - transfer_started, 2)
            downloaded = int(float(parsed.get("SIZE_DOWNLOAD", "0") or 0))
            curl_time = float(parsed.get("TIME_TOTAL", "0") or 0)
            speed_bytes = float(parsed.get("SPEED_DOWNLOAD", "0") or 0)
            http_code = parsed.get("HTTP_CODE", "")
            content_range = parse_content_range(header_path)

            report.update(
                {
                    "curl_exit_code": completed.returncode,
                    "http_code": http_code,
                    "downloaded_bytes": downloaded,
                    "time_seconds": round(curl_time or elapsed_wall, 2),
                    "wall_time_seconds": elapsed_wall,
                    "speed_bytes_per_second": round(speed_bytes, 2),
                    "speed_mib_s": round(speed_bytes / MIB, 3) if speed_bytes else None,
                    "effective_url": parsed.get("EFFECTIVE_URL"),
                    "remote_ip": parsed.get("REMOTE_IP"),
                    "redirects": int(float(parsed.get("NUM_REDIRECTS", "0") or 0)),
                    "content_range": content_range,
                }
            )

            expected_content_range = f"bytes {RANGE_START}-{RANGE_END}/{file_size}"
            range_valid = content_range == expected_content_range
            full_transfer = downloaded == SAMPLE_BYTES and completed.returncode == 0

            if full_transfer and http_code == "206" and range_valid:
                report["result"] = "complete"
                report["message"] = "Полный диапазон получен; HTTP 206 и Content-Range совпали."
                log("Тестовый диапазон скачан полностью; HTTP Range подтверждён.")
            elif completed.returncode == 28 and downloaded < SAMPLE_BYTES:
                if curl_time >= MAX_TRANSFER_SECONDS - 5:
                    report["result"] = "aborted_timeout"
                    report["message"] = "Достигнут общий 30-минутный лимит передачи."
                    log("Передача остановлена: достигнут общий лимит 30 минут.")
                elif curl_time >= MIN_SPEED_SECONDS:
                    report["result"] = "aborted_low_speed"
                    report["message"] = "curl прервал передачу из-за устойчивой скорости ниже порога."
                    log("Автоостановка curl: скорость ниже 5 MiB/s в течение 180 секунд.")
                else:
                    report["result"] = "aborted_timeout"
                    report["message"] = "curl завершился по тайм-ауту до окончания диапазона."
                    log("Передача остановлена по тайм-ауту curl.")
            else:
                report["result"] = "incomplete_or_invalid"
                report["message"] = (
                    f"Неполный или некорректный ответ: curl={completed.returncode}, "
                    f"HTTP={http_code}, Content-Range={content_range!r}."
                )
                log(report["message"])

            if report.get("speed_mib_s"):
                speed = report["speed_mib_s"]
                full_hours = EXPECTED_FILE_SIZE / MIB / speed / 3600
                report["estimated_full_archive_transfer_hours"] = round(full_hours, 2)
                log(f"Средняя скорость: {speed:.2f} MiB/s")
                log(f"Оценка загрузки полного архива: {full_hours:.2f} часа")

            if report["result"] == "complete":
                log("Сравнение с требуемой скоростью: " + ("достаточно" if speed_bytes >= (EXPECTED_FILE_SIZE / (345 * 60)) else "недостаточно для 345 минут"))
            else:
                log("Полный проход второго архива этим способом запускать не будем, если скорость недостаточна.")

        except Exception as exc:  # Keep a diagnostic JSON even on unexpected failures.
            report["result"] = "error"
            report["error"] = f"{type(exc).__name__}: {exc}"
            log(f"ОШИБКА: {report['error']}")

    except Exception as exc:
        report["result"] = "error"
        report["error"] = f"{type(exc).__name__}: {exc}"
        log(f"ОШИБКА: {report['error']}")

    report["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
    write_report(report)
    append_summary(report)

    # A slow/aborted measurement is an expected diagnostic result, not a
    # workflow failure. Invalid metadata/HTTP responses remain visible in JSON.
    return 0


if __name__ == "__main__":
    sys.exit(main())
