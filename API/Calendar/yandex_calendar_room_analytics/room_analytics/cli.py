from __future__ import annotations

import argparse
import json
import logging
import sys
from dataclasses import replace
from datetime import datetime
from pathlib import Path

from .collect import collect
from .config import email, load
from .demo import api_demo_snapshot
from .diagnostics import run_logging
from .report import write_report
from .transport import ApiError


log = logging.getLogger(__name__)


REPORT_FILES = ("snapshot.json", "metrics.json", "report.html", "events.csv", "rooms.csv", "daily.csv", "rest-light.json", "api-diagnostics.json")


def output_path(command: str) -> Path:
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    return Path("reports") / f"{command}-{stamp}"


def check_output(out: Path, overwrite: bool):
    if not overwrite and any((out / name).exists() for name in REPORT_FILES):
        raise ValueError("В папке уже есть отчёт. Выберите новый --out или явно добавьте --overwrite; история не объединяется")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Аналитика бронирований переговорок Яндекс 360")
    sub = parser.add_subparsers(dest="command", required=True)
    live = sub.add_parser("run", help="Получить данные Calendar API и построить отчёт")
    live.add_argument("--config", type=Path, default=Path("config.toml"))
    live.add_argument("--user", action="append", help="Опросить только этого сотрудника; можно повторять для нескольких")
    room_mode = live.add_mutually_exclusive_group()
    room_mode.add_argument("--room", action="append", help="Email комнаты; можно повторять. Заменяет список rooms")
    room_mode.add_argument("--all-rooms", action="store_true", help="Получить все переговорки из каталога организации")
    live.add_argument("--backend", choices=("API_FULL", "API_NO_EMPLOYESS"),
                      help="API_FULL: занятость и детали; API_NO_EMPLOYESS: только занятость комнат")
    demo = sub.add_parser("demo", help="Демонстрационный отчёт без сети и токенов")
    demo.add_argument("--backend", choices=("API_FULL", "API_NO_EMPLOYESS"), default="API_FULL")
    report = sub.add_parser("report", help="Перестроить отчёт по сохранённому снимку, без сети")
    report.add_argument("--snapshot", type=Path, required=True)
    for command in (live, demo, report):
        command.add_argument("--out", type=Path, help="Папка результата; по умолчанию новая папка с датой и временем")
        command.add_argument("--format", choices=("html", "csv", "both"), default="html",
                             help="html (по умолчанию), csv или оба; JSON-снимок сохраняется всегда")
        command.add_argument("--overwrite", action="store_true", help="Разрешить замену существующего отчёта в --out")
    args = parser.parse_args(argv)
    args.out = args.out or output_path(args.command)
    try:
        check_output(args.out, args.overwrite)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    try:
        with run_logging(args.out) as path:
            log.info('=== Начало запуска: %s; лог: %s ===', args.command, path.resolve())
            try:
                return execute(args)
            except (ApiError, ValueError, KeyError, OSError) as exc:
                log.error('Запуск не завершён: operation=%s; status=%s; %s',
                          getattr(exc, 'operation', None) or '-', getattr(exc, 'status', None), exc)
                return 1
            except KeyboardInterrupt:
                log.error('Запуск прерван; накопленные сообщения сохранены в run.log. Итоговый снимок не сформирован.')
                return 130
    except OSError as exc:
        print(f'Не удалось открыть журнал run.log: {type(exc).__name__}', file=sys.stderr)
        return 1


def execute(args):
    if args.command == "demo":
        snapshot = api_demo_snapshot(args.backend)
    elif args.command == "report":
        snapshot = json.loads(args.snapshot.read_text(encoding="utf-8"))
        if snapshot.get("schema_version") not in {1, 2}:
            raise ValueError("Неизвестная версия snapshot")
    else:
        settings = load(args.config, backend=args.backend,
                        room_selection="all" if args.all_rooms else None, room_emails=args.room)
        if args.user:
            if settings.collection.backend == "API_NO_EMPLOYESS":
                raise ValueError("--user не используется в API_NO_EMPLOYESS: этот режим не читает данные сотрудников")
            addresses = tuple(dict.fromkeys(email(value) for value in args.user))
            if any('@' not in value for value in addresses):
                raise ValueError('--user: нужен email сотрудника')
            settings = replace(settings, collection=replace(settings.collection, user_emails=addresses))
        log.info('Режим: %s; область: %s; период: %s — %s', settings.collection.backend,
                 'выбранные сотрудники' if settings.collection.user_emails else 'вся организация',
                 settings.start.isoformat(), settings.end.isoformat())
        log.info('Переговорки: %s; результат: %s', settings.room_selection, args.out.resolve())
        snapshot = collect(settings)
    formats = ("html", "csv") if args.format == "both" else (args.format,)
    write_report(snapshot, args.out, formats=formats)
    if "html" in formats:
        print(f"Отчёт: {(args.out / 'report.html').resolve()}")
    if "csv" in formats:
        print(f"CSV: {args.out.resolve()} (rooms.csv, daily.csv, events.csv)")
    if snapshot.get("backend") in {"API_FULL", "API_NO_EMPLOYESS", "rest", "rest_no_employee"}:
        print(f"Данные облегчённого REST-отчёта: {(args.out / 'rest-light.json').resolve()}")
    if snapshot.get("backend") in {"API_FULL", "API_NO_EMPLOYESS"}:
        print(f"Диагностика API: {(args.out / 'api-diagnostics.json').resolve()}")
    print(f"Снимок: {(args.out / 'snapshot.json').resolve()}")
    if snapshot["issues"]:
        print(f"ВНИМАНИЕ: нерешённых проблем данных — {len(snapshot['issues'])}; подробности в отчёте.")
        return 2
    mode_complete = snapshot["coverage"].get("collection_complete") if snapshot.get("backend") in {
        "API_FULL", "API_NO_EMPLOYESS", "rest", "rest_no_employee"} else snapshot["coverage"].get("complete")
    if not mode_complete:
        print("Полнота данных или сверки не подтверждена; подробности в отчёте.")
        return 2
    if snapshot.get("backend") in {"API_FULL", "API_NO_EMPLOYESS", "rest", "rest_no_employee"}:
        print("Сбор выбранного API-режима завершён.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
