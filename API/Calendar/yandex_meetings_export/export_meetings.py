#!/usr/bin/env python3
"""Read Calendar events and export Telemost joins outside their time intervals.

Python 3.11+. Run: python export_meetings.py --config config.toml
Data is read with GET; service-app tokens are obtained with POST to Yandex OAuth.
Credentials never enter the exported files.
"""
from __future__ import annotations

import argparse
from bisect import bisect_right
import csv
from dataclasses import dataclass
from datetime import date, datetime, time as day_time, timedelta, timezone
from email.utils import parsedate_to_datetime
import getpass
import json
import math
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
import time
import tomllib
import unicodedata
from urllib.parse import quote, quote_plus, urlencode, urlsplit, urlunsplit
import uuid
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

try:
    import requests
except ImportError:
    raise SystemExit("Установите зависимости: python -m pip install -r requirements.txt")

UTC = timezone.utc
BASE_URL = "https://cloud-api.yandex.net/v1"
TOKEN_URL = "https://oauth.yandex.ru/token"
JOIN_TYPE = "telemost_conference.peer.joined"
VERSION = "1.1.2"
CALENDAR_FIELDS = ["event_id", "recurrence_id", "ical_uid", "title", "start", "end",
                   "time_zone", "all_day", "relation_type", "organizer",
                   "conference_url", "calendar_url"]
JOIN_FIELDS = ["joined_at", "user_uid", "conference_id", "conference_started_at",
               "audit_event_id"]


class ExportError(Exception):
    """An error safe to display without response bodies or credentials."""


class HttpError(ExportError):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status


def log(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


def text_field(value, name: str, *, optional: bool = False) -> str:
    if optional and value in (None, ""):
        return ""
    if not isinstance(value, str) or not value.strip():
        raise ExportError(f"Отсутствует или некорректно поле {name}.")
    return value


def identifier(value, name: str) -> str:
    if isinstance(value, int) and not isinstance(value, bool):
        value = str(value)
    return text_field(value, name)


def localize(value: datetime, zone: ZoneInfo) -> datetime:
    """Reject wall-clock timestamps that are ambiguous/nonexistent at DST changes."""
    candidates = set()
    for fold in (0, 1):
        candidate = value.replace(tzinfo=zone, fold=fold).astimezone(UTC)
        if candidate.astimezone(zone).replace(tzinfo=None) == value:
            candidates.add(candidate)
    if len(candidates) != 1:
        raise ExportError("Неоднозначное или несуществующее локальное время. Проверьте часовой пояс.")
    return candidates.pop()


def instant(value, name: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(text_field(value, name).replace("Z", "+00:00"))
        if parsed.utcoffset() is None:
            raise ValueError
        return parsed.astimezone(UTC)
    except (ValueError, OverflowError):
        raise ExportError(f"Некорректное время или отсутствует смещение в {name}.") from None


def zone(name: str) -> ZoneInfo:
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError, TypeError):
        raise ExportError("Неизвестный часовой пояс. Проверьте timezone и установку tzdata.") from None


def calendar_time(value, report_zone: ZoneInfo) -> tuple[datetime, bool]:
    if not isinstance(value, dict):
        raise ExportError("Некорректный объект времени Calendar API.")
    try:
        if "date" in value:
            if "date_time" in value or "time_zone" in value:
                raise ValueError
            day = date.fromisoformat(text_field(value["date"], "date"))
            if day.isoformat() != value["date"]:
                raise ValueError
            return localize(datetime.combine(day, day_time.min), report_zone), True
        raw = text_field(value.get("date_time"), "date_time")
        if "T" not in raw:
            raise ValueError
        event_zone = zone(text_field(value.get("time_zone"), "time_zone"))
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = localize(parsed, event_zone)
        return parsed.astimezone(UTC), False
    except (ValueError, OverflowError):
        raise ExportError("Некорректное время Calendar API.") from None


def utc_string(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class Settings:
    org_id: str
    user_uid: str
    start_date: date
    end_date: date
    report_zone: ZoneInfo
    start: datetime
    end: datetime
    tolerance: timedelta
    output_dir: Path
    generated_at: datetime


def load_settings(path: Path, now: datetime | None = None) -> Settings:
    try:
        with path.open("rb") as stream:
            data = tomllib.load(stream)
    except (OSError, tomllib.TOMLDecodeError):
        raise ExportError("Не удалось прочитать конфигурацию TOML. Проверьте файл --config.") from None
    allowed = {"org_id", "user_uid", "start_date", "end_date", "timezone",
               "tolerance_minutes", "output_dir"}
    if set(data) - allowed:
        raise ExportError("В конфигурации есть неизвестные параметры. Сверьте config.example.toml.")
    org_id = identifier(data.get("org_id"), "org_id")
    uid = identifier(data.get("user_uid"), "user_uid")
    if not org_id.isdecimal() or not uid.isdecimal():
        raise ExportError("org_id и user_uid должны быть числовыми идентификаторами.")
    report_zone = zone(text_field(data.get("timezone"), "timezone"))
    try:
        first = date.fromisoformat(text_field(data.get("start_date"), "start_date"))
        last = date.fromisoformat(text_field(data.get("end_date"), "end_date"))
        if first.isoformat() != data["start_date"] or last.isoformat() != data["end_date"]:
            raise ValueError
        start = localize(datetime.combine(first, day_time.min), report_zone)
        requested_end = localize(datetime.combine(last + timedelta(days=1), day_time.min), report_zone)
    except (ValueError, OverflowError):
        raise ExportError("Укажите start_date и end_date строками YYYY-MM-DD.") from None
    generated = (now or datetime.now(UTC)).astimezone(UTC)
    end = min(requested_end, generated)
    if last < first or start >= end:
        raise ExportError("Период пуст: проверьте порядок дат. Начало должно быть в прошлом.")
    minutes = data.get("tolerance_minutes", 0)
    if (isinstance(minutes, bool) or not isinstance(minutes, (int, float))
            or not math.isfinite(minutes) or not 0 <= minutes <= 1440):
        raise ExportError("tolerance_minutes должен быть числом от 0 до 1440.")
    output = Path(text_field(data.get("output_dir", "reports"), "output_dir")).expanduser()
    if not output.is_absolute():
        output = path.resolve().parent / output
    return Settings(org_id, uid, first, last, report_zone, start, end,
                    timedelta(minutes=minutes), output, generated)


def read_credential(variable: str, prompt: str) -> str:
    value = os.environ.get(variable, "").strip()
    if not value:
        if not sys.stdin.isatty():
            raise ExportError(f"Задайте переменную {variable} или запустите в интерактивном терминале.")
        value = getpass.getpass(prompt).strip()
    if not value or any(char.isspace() for char in value):
        raise ExportError(f"Некорректное значение {variable}: укажите только значение без пробелов и префиксов.")
    return value


def safe_oauth_description(value, sensitive_values=()) -> str:
    """Redact credentials before limiting a server-provided description to 100 chars."""
    if not isinstance(value, str):
        return ""
    description = value
    forms = set()
    for sensitive in sensitive_values:
        if isinstance(sensitive, str) and sensitive:
            forms.update((sensitive, quote(sensitive, safe=""), quote_plus(sensitive, safe="")))
    forms.update(re.sub(r"%[0-9A-F]{2}", lambda match: match[0].lower(), form)
                 for form in list(forms))
    for form in sorted(forms, key=len, reverse=True):
        description = description.replace(form, "[скрыто]")
    description = "".join(" " if char in "\r\n\t" else char
                          for char in description
                          if char in "\r\n\t" or not unicodedata.category(char).startswith("C"))
    # Do not expose a URL (including its signed parameters) or an email address.
    description = re.sub(r"https?://[^\s<>\"']+", "[URL скрыт]", description, flags=re.I)
    description = re.sub(r"[\w.+%\-]+@[\w.\-]+", "[email скрыт]", description)
    description = re.sub(r"\b(?:Bearer|OAuth|Api-Key)\s+[^\s,;]+", "[токен скрыт]", description, flags=re.I)
    description = re.sub(
        r"\b(?:client[_ -]?(?:id|secret)|(?:access|refresh|subject)[_ -]?token|password|secret|uid|user[_ -]?id)"
        r"\s*[:=]\s*(?:\"[^\"]*\"|'[^']*'|[^\s,;]+)",
        "[реквизиты скрыты]", description, flags=re.I)
    description = re.sub(r"\b(?:y[01]_|t[01][_.]|AQAD)[A-Za-z0-9._~+/%=\-]*",
                         "[токен скрыт]", description, flags=re.I)
    description = re.sub(r"\beyJ[A-Za-z0-9_\-]*\.[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+",
                         "[токен скрыт]", description)
    description = re.sub(r"\b[A-Fa-f0-9]{24,}\b", "[идентификатор скрыт]", description)
    description = re.sub(r"\b(?=[A-Za-z0-9_\-]{20,}\b)(?=[A-Za-z0-9_\-]*\d)[A-Za-z0-9_\-]+\b",
                         "[идентификатор скрыт]", description)
    description = re.sub(r"\b\d{6,}\b", "[идентификатор скрыт]", description)
    description = " ".join(description.split())
    return description if len(description) <= 100 else description[:99] + "…"


def oauth_failure_message(response, label: str, sensitive_values=()) -> str:
    """Show a known OAuth code and a short redacted description, never the raw body."""
    hints = {
        "invalid_client": "Проверьте Client ID и Client Secret одного сервисного приложения.",
        "invalid_grant": "Проверьте user_uid, принадлежность сотрудника организации и регистрацию сервисного приложения.",
        "invalid_request": "OAuth отклонил параметры запроса обмена токена; одного этого кода недостаточно для точной причины.",
        "unauthorized_client": "Проверьте включение сервисных приложений и регистрацию используемого Client ID в организации.",
        "unsupported_grant_type": "OAuth не принял grant_type обмена токена. Проверьте адрес OAuth и версию скрипта.",
        "invalid_scope": "Проверьте права OAuth-приложения и его регистрации в организации. Для чтения достаточно calendar:read_all.",
        "invalid_subject_token": "Проверьте user_uid сотрудника, в контексте которого запрашивается токен.",
        "access_denied": "OAuth отказал в обмене токена. Проверьте регистрацию приложения и доступ к сотруднику организации.",
        "invalid_token": "OAuth отклонил токен или идентификатор в запросе обмена; проверьте параметры сервисного приложения.",
    }
    try:
        payload = response.json()
    except (ValueError, TypeError, requests.RequestException):
        payload = None
    code = payload.get("error") if isinstance(payload, dict) else None
    description = safe_oauth_description(
        payload.get("error_description") if isinstance(payload, dict) else None, sensitive_values)
    detail = (f" Описание OAuth (маскировано): {description}" if description
              else " OAuth не вернул текстовое описание ошибки.")
    prefix = f"{label}: HTTP {response.status_code}. "
    if isinstance(code, str) and code in hints:
        return prefix + f"OAuth error={code}. " + hints[code] + detail
    return (prefix + "Код OAuth не распознан; точная причина не установлена. "
            "Проверьте Client ID, Client Secret, user_uid и регистрацию сервисного приложения. "
            "Полное тело ответа скрыто." + detail)


def request_json(session, url: str, label: str, *, method: str = "GET", **kwargs) -> dict:
    """Bounded retries; OAuth errors expose known codes and redacted descriptions."""
    send = session.get if method == "GET" else session.post
    for attempt in range(5):
        retry_after = None
        try:
            response = send(url, timeout=(10, 60), allow_redirects=False, **kwargs)
        except requests.RequestException:
            if attempt == 4:
                raise ExportError(f"{label}: ошибка сети после 5 попыток.") from None
        else:
            status = response.status_code
            if status == 200:
                try:
                    payload = response.json()
                except (ValueError, TypeError):
                    raise ExportError(f"{label}: ответ не является JSON.") from None
                finally:
                    response.close()
                if not isinstance(payload, dict):
                    raise ExportError(f"{label}: ожидался JSON-объект.")
                return payload
            retry_after = response.headers.get("Retry-After")
            if method == "POST" and url == TOKEN_URL and status in (400, 401, 403):
                try:
                    form = kwargs.get("data", {})
                    if not isinstance(form, dict):
                        form = {}
                    sensitive_values = [form.get(key) for key in ("client_id", "client_secret", "subject_token")]
                    message = oauth_failure_message(response, label, sensitive_values)
                finally:
                    response.close()
                raise HttpError(status, message)
            response.close()
            if status in (400, 401, 403):
                raise HttpError(status, f"{label}: HTTP {status}. Проверьте учётные данные, UID, права и тариф.")
            if status != 429 and not 500 <= status <= 599:
                raise HttpError(status, f"{label}: HTTP {status}. Выгрузка прервана.")
            if attempt == 4:
                raise HttpError(status, f"{label}: HTTP {status} после 5 попыток.")
        delay = 2 ** attempt
        if retry_after:
            try:
                requested_delay = float(retry_after)
            except ValueError:
                try:
                    requested_delay = (parsedate_to_datetime(retry_after) - datetime.now(UTC)).total_seconds()
                except (ValueError, TypeError, OverflowError):
                    requested_delay = 0
            if math.isfinite(requested_delay):
                delay = max(delay, requested_delay)
        if delay > 120:
            raise ExportError(f"{label}: сервер просит длительную паузу. Повторите запуск позже.")
        log(f"{label}: повтор запроса через {delay:.0f} с.")
        time.sleep(delay)
    raise ExportError(f"{label}: запрос не завершён.")


class ServiceTokenProvider:
    """Exchange the configured employee UID for a short-lived token; cache in memory."""
    def __init__(self, client_id: str, client_secret: str, user_uid: str):
        self._client_id = client_id
        self._client_secret = client_secret
        self._user_uid = user_uid
        self._value = None
        self._deadline = 0.0
        self.session = requests.Session()
        self.session.headers.update({"Accept": "application/json",
                                     "User-Agent": f"yandex-meetings-export/{VERSION}"})

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.invalidate()
        self._client_secret = ""
        self.session.close()

    def invalidate(self) -> None:
        self._value = None
        self._deadline = 0.0

    def get(self) -> str:
        if self._value is not None and time.monotonic() < self._deadline:
            return self._value
        self.invalidate()
        requested_at = time.monotonic()
        payload = request_json(self.session, TOKEN_URL, "Сервисное приложение / OAuth", method="POST", data={
            "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
            "client_id": self._client_id, "client_secret": self._client_secret,
            "subject_token": self._user_uid,
            "subject_token_type": "urn:yandex:params:oauth:token-type:uid",
        })
        try:
            value = payload["access_token"]
            raw_lifetime = payload["expires_in"]
            lifetime = float(raw_lifetime)
            if (not isinstance(value, str) or not value or any(char.isspace() for char in value)
                    or isinstance(raw_lifetime, bool) or not math.isfinite(lifetime) or lifetime <= 0):
                raise ValueError
        except (ValueError, KeyError, TypeError, OverflowError):
            raise ExportError("Сервисное приложение: некорректный access_token или expires_in в ответе OAuth.") from None
        deadline = requested_at + lifetime - min(60.0, lifetime * 0.1)
        if time.monotonic() >= deadline:
            raise ExportError("Сервисное приложение: полученный токен уже истёк. Повторите запуск.")
        self._value = value
        self._deadline = deadline
        return value


class ApiClient:
    def __init__(self, token: str | None, label: str, token_provider: ServiceTokenProvider | None = None):
        self.label = label
        self.token_provider = token_provider
        self.session = requests.Session()
        self.session.headers.update({"Accept": "application/json",
                                     "User-Agent": f"yandex-meetings-export/{VERSION}"})
        if token is not None:
            self.session.headers["Authorization"] = f"OAuth {token}"
        self.last_request = 0.0

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.session.close()

    def get(self, path: str, params: dict) -> dict:
        for refresh in range(2):
            if self.token_provider is not None:
                self.session.headers["Authorization"] = f"OAuth {self.token_provider.get()}"
            time.sleep(max(0.0, 0.26 - (time.monotonic() - self.last_request)))
            self.last_request = time.monotonic()
            try:
                return request_json(self.session, BASE_URL + path, self.label, params=params)
            except HttpError as exc:
                if exc.status != 401 or self.token_provider is None or refresh:
                    raise
                self.token_provider.invalidate()
                log(f"{self.label}: обновление временного токена после HTTP 401.")
        raise ExportError(f"{self.label}: авторизация не завершена.")

    def pages(self, path: str, params: dict):
        query = dict(params)
        seen_cursors = set()
        page_number = 0
        total = 0
        while True:
            data = self.get(path, query)
            items = data.get("items")
            if not isinstance(items, list) or any(not isinstance(item, dict) for item in items):
                raise ExportError(f"{self.label}: некорректная страница; выгрузка неполная.")
            page_number += 1
            total += len(items)
            if page_number == 1 or page_number % 10 == 0 or "iteration_key" not in data:
                log(f"{self.label}: страниц {page_number}, записей {total}.")
            yield from items
            if "iteration_key" not in data:
                return
            cursor = data["iteration_key"]
            if not isinstance(cursor, str) or not cursor or cursor in seen_cursors:
                raise ExportError(f"{self.label}: некорректный или повторный курсор; выгрузка неполная.")
            seen_cursors.add(cursor)
            query["iteration_key"] = cursor


def conference_url(event: dict) -> str:
    """Only known VIDEO URI fields; omit query/fragment and all conference passwords."""
    conference = event.get("conference")
    if conference is None:
        conference = {}
    if not isinstance(conference, dict):
        raise ExportError("Некорректное поле conference Calendar API.")
    details = conference.get("conference_data")
    if details is None:
        details = {}
    if not isinstance(details, dict):
        raise ExportError("Некорректные данные конференции Calendar API.")
    connections = details.get("connections", [])
    if not isinstance(connections, list):
        raise ExportError("Некорректный список подключений Calendar API.")
    for connection in connections:
        if not isinstance(connection, dict):
            raise ExportError("Некорректное подключение в Calendar API.")
        if connection.get("type") == "VIDEO":
            try:
                parts = urlsplit(text_field(connection.get("uri"), "conference URI"))
                if parts.scheme not in {"http", "https"} or not parts.hostname or parts.username or parts.password:
                    return ""
                return urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))
            except ValueError:
                raise ExportError("Некорректный URI конференции Calendar API.") from None
    return ""


@dataclass
class CalendarEvent:
    start: datetime
    end: datetime
    all_day: bool
    row: dict


def parse_calendar_event(raw: dict, settings: Settings) -> CalendarEvent | None:
    relation = raw.get("relation_type")
    if not isinstance(relation, str):
        raise ExportError("Calendar API: некорректная роль пользователя в событии.")
    if relation in {"NONE", "SUBSCRIBER"}:
        return None
    if relation not in {"ORGANIZER", "ATTENDEE", "OPTIONAL_ATTENDEE"}:
        raise ExportError("Calendar API: неизвестная роль пользователя в событии.")
    event_id = text_field(raw.get("event_id"), "event_id")
    recurrence_id = text_field(raw.get("recurrence_id"), "recurrence_id", optional=True)
    if raw.get("repetition") and not recurrence_id:
        raise ExportError("Calendar API вернул серию без ID конкретного повтора.")
    start, all_day = calendar_time(raw.get("start"), settings.report_zone)
    end, end_all_day = calendar_time(raw.get("end"), settings.report_zone)
    if all_day != end_all_day or end <= start:
        raise ExportError("Calendar API: некорректный интервал события.")
    link = "https://calendar.yandex.ru/event/" + quote(event_id, safe="")
    if recurrence_id:
        link += "?" + urlencode({"recurrenceId": recurrence_id})
    row = {
        "event_id": event_id, "recurrence_id": recurrence_id,
        "ical_uid": text_field(raw.get("ical_uid"), "ical_uid", optional=True),
        "title": text_field(raw.get("summary"), "summary", optional=True),
        "start": raw["start"]["date"] if all_day else start.astimezone(settings.report_zone).isoformat(),
        "end": raw["end"]["date"] if all_day else end.astimezone(settings.report_zone).isoformat(),
        "time_zone": settings.report_zone.key, "all_day": str(all_day).lower(),
        "relation_type": relation,
        "organizer": text_field(raw.get("organizer"), "organizer", optional=True),
        "conference_url": conference_url(raw), "calendar_url": link,
    }
    return CalendarEvent(start, end, all_day, row)


def collect_calendar(client: ApiClient, settings: Settings) -> tuple[list[CalendarEvent], dict]:
    # Context on both sides avoids losing meetings near a boundary or within the tolerance.
    padding = settings.tolerance + timedelta(days=1)
    params = {"from": utc_string(settings.start - padding), "to": utc_string(settings.end + padding),
              "limit": 100, "time_zone": settings.report_zone.key,
              "calendar_visibility": "ALL", "opacity": "ALL", "include_declined_events": "true"}
    unique = {}
    counts = {"received": 0, "duplicates": 0, "unrelated_or_subscribed": 0}
    for raw in client.pages("/calendar/events", params):
        counts["received"] += 1
        event = parse_calendar_event(raw, settings)
        if event is None:
            counts["unrelated_or_subscribed"] += 1
            continue
        key = (event.row["event_id"], event.row["recurrence_id"])
        if key in unique:
            if unique[key] != event:
                raise ExportError("Calendar API: один повтор вернулся с разными данными. Повторите выгрузку.")
            counts["duplicates"] += 1
        else:
            unique[key] = event
    return sorted(unique.values(), key=lambda event: (event.start, event.row["event_id"])), counts


def merge_intervals(events: list[CalendarEvent], tolerance: timedelta) -> list[tuple[datetime, datetime]]:
    intervals = sorted((event.start - tolerance, event.end + tolerance)
                       for event in events if not event.all_day)
    merged = []
    for start, end in intervals:
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(end, merged[-1][1]))
        else:
            merged.append((start, end))
    return merged


def parse_join(item: dict, settings: Settings) -> tuple[datetime, dict] | None:
    event = item.get("event")
    if not isinstance(event, dict):
        raise ExportError("Аудит: отсутствует объект event.")
    if event.get("type") != JOIN_TYPE:
        return None
    if identifier(event.get("uid"), "audit.uid") != settings.user_uid:
        return None
    if event.get("status") == "Error":
        return None
    if event.get("status") != "Success":
        raise ExportError("Аудит: неизвестный статус события подключения.")
    joined = instant(event.get("occurred_at"), "occurred_at")
    if not settings.start <= joined < settings.end:
        return None
    audit_id = text_field(event.get("idempotency_id"), "idempotency_id")
    meta = event.get("meta")
    if meta is None:
        meta = {}
    if not isinstance(meta, dict):
        raise ExportError("Аудит: некорректный объект meta.")
    conference_id = meta.get("conference_id")
    conference_id = "" if conference_id is None else identifier(conference_id, "conference_id")
    conference_started = ""
    if meta.get("conference_start") is not None:
        try:
            if isinstance(meta["conference_start"], bool):
                raise ValueError
            milliseconds = float(meta["conference_start"])
            value = datetime.fromtimestamp(milliseconds / 1000, UTC)
            conference_started = value.astimezone(settings.report_zone).isoformat()
        except (ValueError, TypeError, OverflowError, OSError):
            raise ExportError("Аудит: conference_start не является Unix-временем в миллисекундах.") from None
    return joined, {"joined_at": joined.astimezone(settings.report_zone).isoformat(),
                    "user_uid": settings.user_uid, "conference_id": conference_id,
                    "conference_started_at": conference_started, "audit_event_id": audit_id}


def collect_joins(client: ApiClient, settings: Settings, intervals: list) -> tuple[list[dict], dict]:
    params = {"started_at": utc_string(settings.start), "ended_at": utc_string(settings.end),
              "count": 100, "types": JOIN_TYPE, "include_uids": settings.user_uid}
    path = "/auditlog/organizations/" + quote(settings.org_id, safe="") + "/events"
    starts = [start for start, _ in intervals]
    seen = {}
    unmatched = []
    counts = {"received": 0, "duplicates": 0, "successful_joins": 0,
              "matched_joins": 0, "unmatched_joins": 0, "ignored": 0}
    for item in client.pages(path, params):
        counts["received"] += 1
        parsed = parse_join(item, settings)
        if parsed is None:
            counts["ignored"] += 1
            continue
        joined, row = parsed
        key = row["audit_event_id"]
        if key in seen:
            if seen[key] != row:
                raise ExportError("Аудит: один ID записи вернулся с разными данными.")
            counts["duplicates"] += 1
            continue
        seen[key] = row
        counts["successful_joins"] += 1
        index = bisect_right(starts, joined) - 1
        if index >= 0 and joined < intervals[index][1]:
            counts["matched_joins"] += 1
        else:
            unmatched.append((joined, row))
            counts["unmatched_joins"] += 1
    return [row for _, row in sorted(unmatched, key=lambda pair: (pair[0], pair[1]["audit_event_id"]))], counts


def csv_cell(value) -> str:
    text = "" if value is None else str(value)
    # A name/title from an API must not execute as an Excel formula.
    if text.lstrip(" \t\r\n").startswith(("=", "+", "-", "@")) or text.startswith(("\t", "\r", "\n")):
        return "'" + text
    # Excel rounds numbers longer than 15 digits (notably Yandex user UIDs).
    if text.isdecimal() and (len(text) > 15 or text.startswith("0")):
        return "'" + text
    return text


def write_csv(path: Path, fields: list[str], rows: list[dict]) -> None:
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields, delimiter=";", extrasaction="raise")
        writer.writeheader()
        for row in rows:
            writer.writerow({key: csv_cell(value) for key, value in row.items()})


def save_results(settings: Settings, events: list[CalendarEvent], joins: list[dict],
                 calendar_counts: dict, audit_counts: dict) -> Path:
    rows = [event.row for event in events if event.start < settings.end and event.end > settings.start]
    settings.output_dir.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".incomplete-", dir=settings.output_dir))
    destination = settings.output_dir / ("run-" + settings.generated_at.strftime("%Y%m%dT%H%M%SZ")
                                         + "-" + uuid.uuid4().hex[:8])
    try:
        write_csv(staging / "calendar_events.csv", CALENDAR_FIELDS, rows)
        write_csv(staging / "telemost_unmatched_joins.csv", JOIN_FIELDS, joins)
        info = {
            "script_version": VERSION, "generated_at": utc_string(settings.generated_at),
            "org_id": settings.org_id, "user_uid": settings.user_uid,
            "calendar_auth": "service_application_token_exchange_by_uid",
            "requested_start_date": settings.start_date.isoformat(),
            "requested_end_date_inclusive": settings.end_date.isoformat(),
            "effective_start_inclusive": utc_string(settings.start),
            "effective_end_exclusive": utc_string(settings.end), "timezone": settings.report_zone.key,
            "tolerance_minutes": settings.tolerance.total_seconds() / 60,
            "calendar": {**calendar_counts, "exported_events": len(rows)}, "audit": audit_counts,
            "api_pagination_complete": True, "historical_coverage_verified": False,
            "notes": [
                "Все страницы обоих API прочитаны; это не подтверждает сохранность логов за весь период.",
                "События на весь день не исключают подключения из второго CSV.",
                "Сравнение выполняется только по времени. Несовпадение не доказывает удаление встречи.",
                "Временной запас по краям используется для сравнения; CSV Календаря ограничен периодом.",
                "Параметры запроса и фрагменты URL конференций удалены из CSV, пароли не выгружаются.",
            ],
        }
        (staging / "run_info.json").write_text(json.dumps(info, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        staging.rename(destination)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return destination


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Два CSV: события Календаря и подключения Телемоста вне их интервалов.")
    parser.add_argument("--config", type=Path, default=Path("config.toml"), help="Файл настроек TOML")
    args = parser.parse_args(argv)
    try:
        log(f"Выгрузка встреч, версия {VERSION}.")
        settings = load_settings(args.config)
        log("Период: " + settings.start.astimezone(settings.report_zone).isoformat()
            + " — " + settings.end.astimezone(settings.report_zone).isoformat() + " (конец не включается).")
        client_id = read_credential("YANDEX_SERVICE_CLIENT_ID", "Client ID сервисного приложения: ")
        client_secret = read_credential("YANDEX_SERVICE_CLIENT_SECRET", "Client Secret сервисного приложения: ")
        audit_token = read_credential("YANDEX_AUDIT_TOKEN", "OAuth-токен администратора для аудита: ")
        with ServiceTokenProvider(client_id, client_secret, settings.user_uid) as tokens:
            with ApiClient(None, "Календарь", token_provider=tokens) as calendar:
                events, calendar_counts = collect_calendar(calendar, settings)
        intervals = merge_intervals(events, settings.tolerance)
        with ApiClient(audit_token, "Аудит Телемоста") as audit:
            joins, audit_counts = collect_joins(audit, settings, intervals)
        destination = save_results(settings, events, joins, calendar_counts, audit_counts)
        log(f"Готово: {destination}")
        log(f"Подключений вне интервалов Календаря: {len(joins)}.")
        log("Прочитаны все страницы API. Срок хранения и полноту исторических логов проверьте отдельно.")
        return 0
    except KeyboardInterrupt:
        log("Запуск прерван. Новая итоговая папка не создана.")
        return 130
    except (ExportError, OSError) as exc:
        message = str(exc) if isinstance(exc, ExportError) else "Ошибка записи или чтения локальных файлов."
        log("Ошибка: " + message)
        log("Новая итоговая папка не создана.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
