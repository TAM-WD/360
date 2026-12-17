from __future__ import annotations

import logging
import os
import time
from datetime import datetime, timezone

from .clients import Directory, User
from .config import Settings
from .tokens import TokenManager
from .transport import Http

log = logging.getLogger(__name__)


def collect(settings: Settings) -> dict:
    names = ("YANDEX_DIRECTORY_TOKEN", "YANDEX_SERVICE_CLIENT_ID", "YANDEX_SERVICE_CLIENT_SECRET")
    secrets = {name: os.environ.get(name, "").strip() for name in names}
    missing = [name for name, value in secrets.items() if not value]
    if missing:
        raise ValueError("Не заданы переменные окружения: " + ", ".join(missing))
    if not settings.org_id.isdigit():
        raise ValueError("org_id должен быть числовым ID организации")
    c = settings.collection
    http = Http(c.requests_per_second, c.timeout_seconds, c.attempts, c.token_limit_per_hour)
    tokens = TokenManager(http, secrets[names[1]], secrets[names[2]])
    started = datetime.now(timezone.utc)
    started_clock = time.monotonic()
    try:
        directory = Directory(http, secrets[names[0]], settings)
        from .discovery import discover_rooms
        settings = discover_rooms(settings, directory)
        if c.backend == "API_NO_EMPLOYESS":
            if not c.rest_user_uid or not c.rest_user_email or c.user_emails:
                raise ValueError("API_NO_EMPLOYESS: задайте rest_user_uid и rest_user_email; список user_emails не используется")
            # A configured identity authorizes room free/busy. Never enumerate
            # Directory users or request a user's calendars/events in this mode.
            users = [User(c.rest_user_uid, c.rest_user_email)]
            filters = {"applied": False, "reason": "employee_data_not_requested"}
            log.info("REST без сотрудников: переговорок %s; используется один заданный контекст доступа", len(settings.rooms))
        else:
            users = directory.users()
            if not users:
                raise ValueError("Список сотрудников пуст; полноценный отчёт построить нельзя")
            log.info("Сотрудников для обхода: %s; переговорок: %s", len(users), len(settings.rooms))
            filters = getattr(directory, "user_filter_summary", {})
        if filters and c.backend != "API_NO_EMPLOYESS":
            log.info("Фильтры сотрудников: заблокированных исключено %s; внешних %s; уволенных %s",
                     filters.get("excluded_disabled", 0), filters.get("excluded_external", 0),
                     filters.get("excluded_dismissed", 0))
        from .rest import CalendarREST
        rest = CalendarREST(http, tokens, settings)
        if c.backend == "API_FULL":
            from .rest_only import collect_rest
            result = collect_rest(settings, users, rest, directory)
        elif c.backend == "API_NO_EMPLOYESS":
            from .rest_only import collect_occupancy
            result = collect_occupancy(settings, users, rest, directory)
        else:
            raise ValueError("backend: API_FULL или API_NO_EMPLOYESS")
        result["coverage"]["user_filters"] = filters
        result["warnings"].extend(getattr(directory, "discovery_warnings", []))
        result["coverage"]["room_selection"] = settings.room_selection
        result["coverage"]["room_catalog_source"] = "directory" if settings.room_selection == "all" else "config"
        log.info("Сбор завершён: событий %s; HTTP-запросов %s; нерешённых проблем %s; подготовка отчёта",
                 len(result["events"]), http.requests_count, len(result["issues"]))
        return {"schema_version": 2, "mode": "live", "backend": c.backend,
                "settings": settings.public(), "started_at": started.isoformat(),
                "finished_at": datetime.now(timezone.utc).isoformat(),
                "duration_seconds": time.monotonic() - started_clock,
                "http_requests": http.requests_count, **result}
    finally:
        tokens.clear()
        http.close()
