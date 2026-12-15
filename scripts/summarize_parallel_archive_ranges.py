#!/usr/bin/env python3
from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path

files = sorted(Path("range-results").glob("worker-*.json"))
rows = []
for path in files:
    try:
        rows.append(json.loads(path.read_text(encoding="utf-8")))
    except Exception as exc:  # noqa: BLE001
        print(f"Не удалось прочитать {path}: {exc}")

lines = ["# Результат теста параллельных GitHub runners и Archive.org", ""]
if not rows:
    lines += ["Не получены JSON-результаты ни от одного runner.", ""]
else:
    lines += [
        "Каждый runner делал ровно один большой HTTP Range-запрос, без 8 параллельных потоков.",
        "Сами тестовые фрагменты удалены после замера; полная распаковка не запускалась.",
        "",
        "| Runner | Статус | IP выхода | Сервер Archive.org | Передано | Время | Скорость |",
        "|---:|---|---|---|---:|---:|---:|",
    ]
    for r in sorted(rows, key=lambda x: x.get("worker", 999)):
        lines.append(
            f"| {r.get('worker', '?')} | {r.get('status', '?')} | "
            f"{r.get('egress_ip', '?')} | {r.get('source_host', r.get('probe_host', '?'))} | "
            f"{r.get('bytes_received', 0):,} | {r.get('elapsed_seconds', 0)} s | "
            f"{r.get('throughput_mib_s', 0)} MiB/s |"
        )
    ips = sorted({str(r.get("egress_ip")) for r in rows if r.get("egress_ip") and not str(r.get("egress_ip")).startswith("не определён")})
    speeds = [float(r["throughput_mib_s"]) for r in rows if r.get("status") == "ok" and r.get("throughput_mib_s")]
    total_bytes = sum(int(r.get("bytes_received", 0)) for r in rows)
    lines += ["", f"Уникальных определённых внешних IP: **{len(ips)}**."]
    if speeds:
        lines.append(f"Сумма индивидуальных скоростей успешных runner: **{sum(speeds):.2f} MiB/s**.")
    timed = [r for r in rows if r.get("download_started_at") and (r.get("download_finished_at") or r.get("finished_at"))]
    if timed:
        starts = [datetime.fromisoformat(r["download_started_at"]) for r in timed]
        finishes = [datetime.fromisoformat(r.get("download_finished_at") or r["finished_at"]) for r in timed]
        wall_seconds = max((max(finishes) - min(starts)).total_seconds(), 0.001)
        aggregate = total_bytes / (1024 * 1024) / wall_seconds
        lines.append(f"Фактическая общая скорость за время параллельного теста: **{aggregate:.2f} MiB/s** ({wall_seconds:.1f} s).")
    lines.append(f"Суммарно скачано тестовых данных: **{total_bytes:,} bytes**.")
    if len(ips) == 1:
        lines.append("Все runner вышли в интернет с одного IP: тест не подтверждает распределение по разным IP.")
    elif len(ips) > 1:
        lines.append("Runner получили разные внешние IP; сравните их скорости, чтобы оценить масштабирование.")
    errors = [r for r in rows if r.get("status") != "ok"]
    if errors:
        lines += ["", "## Ошибки", ""]
        for r in errors:
            lines.append(f"- Runner {r.get('worker')}: {r.get('error', 'неизвестная ошибка')}")

content = "\n".join(lines) + "\n"
summary = os.environ.get("GITHUB_STEP_SUMMARY")
if summary:
    with open(summary, "a", encoding="utf-8") as handle:
        handle.write(content)
print(content)
