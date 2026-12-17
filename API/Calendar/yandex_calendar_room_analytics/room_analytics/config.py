from __future__ import annotations

import tomllib
import logging
import re
from dataclasses import dataclass, field
from datetime import date, datetime, time
from pathlib import Path
from urllib.parse import unquote
from zoneinfo import ZoneInfo


def email(value: object) -> str:
    value = str(value).strip()
    if value.lower().startswith("mailto:"):
        value = value[7:]
    return unquote(value).strip().casefold()


def local_datetime(value: str, zone: ZoneInfo) -> datetime:
    dt = datetime.fromisoformat(value)
    return dt.replace(tzinfo=zone) if dt.tzinfo is None else dt.astimezone(zone)


@dataclass(frozen=True)
class Room:
    email: str
    name: str = ""
    aliases: tuple[str, ...] = ()
    room_id: str = ""
    office_id: str = ""
    office_name: str = ""

    @property
    def addresses(self) -> set[str]:
        return {email(x) for x in (self.email, *self.aliases)}


@dataclass(frozen=True)
class Collection:
    requests_per_second: float = 4
    token_limit_per_hour: int = 1000
    timeout_seconds: float = 30
    attempts: int = 4
    query_chunk_days: int = 31
    page_size: int = 100
    user_emails: tuple[str, ...] = ()
    include_dismissed: bool = False
    include_disabled: bool = False
    exclude_external_users: bool = True
    organization_domains: tuple[str, ...] = ()
    backend: str = "API_FULL"
    detail_access_limit: int = 3
    rest_user_email: str = ""
    rest_user_uid: str = ""


@dataclass(frozen=True)
class Settings:
    start: datetime
    end: datetime
    timezone: str
    rooms: tuple[Room, ...]
    org_id: str = ""
    work_start: time = time(9)
    work_end: time = time(18)
    workdays: tuple[int, ...] = (0, 1, 2, 3, 4)
    excluded_dates: tuple[date, ...] = ()
    extra_work_dates: tuple[date, ...] = ()
    collection: Collection = field(default_factory=Collection)
    room_selection: str = "selected"

    @property
    def zone(self) -> ZoneInfo:
        return ZoneInfo(self.timezone)

    def public(self) -> dict:
        return {
            "start": self.start.isoformat(), "end": self.end.isoformat(),
            "timezone": self.timezone,
            "room_selection": self.room_selection,
            "rooms": [{"email": r.email, "name": r.name, "aliases": list(r.aliases),
                       "room_id": r.room_id,
                       "office_id": r.office_id, "office_name": r.office_name} for r in self.rooms],
            "work_start": self.work_start.isoformat(), "work_end": self.work_end.isoformat(),
            "workdays": list(self.workdays),
            "excluded_dates": [x.isoformat() for x in self.excluded_dates],
            "extra_work_dates": [x.isoformat() for x in self.extra_work_dates],
        }


def from_dict(data: dict) -> Settings:
    zone = ZoneInfo(data.get("timezone", "Europe/Moscow"))
    rooms = tuple(Room(email(r["email"]), r.get("name", r["email"]),
                       tuple(map(email, r.get("aliases", []))),
                       str(r.get("room_id", "")),
                       r.get("office_id", ""), r.get("office_name", "")) for r in data.get("rooms", []))
    collection_data = dict(data.get("collection", {}))
    for obsolete in ("auth_mode", "caldav_base", "calendar_home_template", "workers"):
        collection_data.pop(obsolete, None)
    if "user_emails" in collection_data:
        collection_data["user_emails"] = tuple(map(email, collection_data["user_emails"]))
    if "rest_user_email" in collection_data:
        collection_data["rest_user_email"] = email(collection_data["rest_user_email"])
    if "rest_user_uid" in collection_data:
        uid = collection_data["rest_user_uid"]
        if not isinstance(uid, (str, int)) or isinstance(uid, bool):
            raise ValueError("rest_user_uid: нужен числовой UID технического пользователя")
        collection_data["rest_user_uid"] = str(uid).strip()
    if "organization_domains" in collection_data:
        domains = collection_data["organization_domains"]
        if not isinstance(domains, (list, tuple)) or any(not isinstance(d, str) for d in domains):
            raise ValueError("organization_domains: нужен список доменов организации")
        try:
            domains = tuple(dict.fromkeys(d.strip().rstrip('.').encode('idna').decode('ascii').lower()
                                          for d in domains))
        except UnicodeError:
            raise ValueError("organization_domains: некорректное имя домена") from None
        if any(not d or '.' not in d or any(c.isspace() or c in '@/:*' for c in d) for d in domains):
            raise ValueError("organization_domains: укажите домены без @, протокола и масок")
        collection_data["organization_domains"] = domains
    collection = Collection(**collection_data)
    result = Settings(
        local_datetime(str(data["start"]), zone), local_datetime(str(data["end"]), zone),
        str(zone), rooms, str(data.get("org_id", "")),
        time.fromisoformat(data.get("work_start", "09:00")),
        time.fromisoformat(data.get("work_end", "18:00")),
        tuple(data.get("workdays", [0, 1, 2, 3, 4])),
        tuple(date.fromisoformat(str(x)) for x in data.get("excluded_dates", [])),
        tuple(date.fromisoformat(str(x)) for x in data.get("extra_work_dates", [])),
        collection,
        str(data.get("room_selection", "selected")),
    )
    if result.end <= result.start:
        raise ValueError("end должен быть позже start")
    if result.room_selection not in {"selected", "all"}:
        raise ValueError("room_selection: selected или all")
    if (not rooms and result.room_selection == "selected") or any("@" not in r.email for r in rooms):
        raise ValueError("Нужен хотя бы один корректный email комнаты")
    addresses = [a for r in rooms for a in r.addresses]
    if len(addresses) != len(set(addresses)):
        raise ValueError("Адреса/алиасы комнат пересекаются")
    if result.work_start >= result.work_end or result.work_start.tzinfo or result.work_end.tzinfo:
        raise ValueError("Рабочее окно должно быть внутри суток, начало < конец")
    if any(x not in range(7) for x in result.workdays):
        raise ValueError("workdays: допустимы значения 0..6")
    if collection.requests_per_second <= 0:
        raise ValueError("requests_per_second > 0")
    if min(collection.attempts, collection.query_chunk_days, collection.page_size, collection.token_limit_per_hour,
           collection.timeout_seconds) <= 0:
        raise ValueError("Лимиты запросов должны быть положительными")
    if collection.backend not in {"API_FULL", "API_NO_EMPLOYESS"}:
        raise ValueError("Доступны только backend API_FULL и API_NO_EMPLOYESS. CalDAV/hybrid удалены; "
                         "rest заменён на API_FULL, rest_no_employee — на API_NO_EMPLOYESS")
    if type(collection.detail_access_limit) is not int or not 1 <= collection.detail_access_limit <= 10:
        raise ValueError("detail_access_limit: целое число от 1 до 10")
    if collection.rest_user_uid and (not re.fullmatch(r"[0-9]+", collection.rest_user_uid)
                                    or int(collection.rest_user_uid) <= 0):
        raise ValueError("rest_user_uid: нужен положительный числовой UID технического пользователя")
    if collection.backend == "API_NO_EMPLOYESS":
        if not collection.rest_user_uid or not re.fullmatch(r"[^\s@<>]+@[^\s@<>]+\.[^\s@<>]+", collection.rest_user_email):
            raise ValueError("API_NO_EMPLOYESS: задайте collection.rest_user_uid и корректный rest_user_email "
                             "технического пользователя для доступа к Calendar API")
        if collection.user_emails:
            raise ValueError("API_NO_EMPLOYESS не обходит сотрудников: user_emails и --user в этом режиме не применяются")
    for name in ("include_dismissed", "include_disabled", "exclude_external_users"):
        if not isinstance(getattr(collection, name), bool):
            raise ValueError(f"{name}: нужно true или false")
    ids = [r.room_id for r in rooms if r.room_id]
    if len(ids) != len(set(ids)):
        raise ValueError("room_id переговорок должны различаться")
    if any(not isinstance(value, str) for room in rooms for value in (room.office_id, room.office_name)):
        raise ValueError("office_id и office_name переговорки должны быть строками")
    return result


def load(path: Path, *, backend: str | None = None, room_selection: str | None = None,
         room_emails: list[str] | None = None) -> Settings:
    with path.open("rb") as f:
        data = tomllib.load(f)
    obsolete = set(data.get("collection", {})) & {"auth_mode", "caldav_base", "calendar_home_template"}
    if obsolete:
        logging.getLogger(__name__).warning("Устаревшие настройки CalDAV игнорируются: %s", ", ".join(sorted(obsolete)))
    ignored = []
    if "workers" in data.get("collection", {}):
        ignored.append("collection.workers")
    if "analytics" in data:
        ignored.append("analytics")
    if any("location_names" in room for room in data.get("rooms", [])):
        ignored.append("rooms.location_names")
    if ignored:
        logging.getLogger(__name__).warning("Неиспользуемые настройки игнорируются: %s", ", ".join(ignored))
    # Apply explicit CLI scope before validation: a room list is unnecessary
    # when the caller supplied --all-rooms or one/more --room arguments.
    if backend is not None:
        data["collection"] = {**data.get("collection", {}), "backend": backend}
    if room_selection is not None:
        data["room_selection"] = room_selection
    if room_emails:
        selected = {}
        for value in room_emails:
            address = email(value)
            if '@' not in address:
                raise ValueError("Некорректный email переговорной")
            room = next((r for r in data.get("rooms", [])
                         if address in {email(r['email']), *map(email, r.get('aliases', []))}),
                        {"email": address, "name": address})
            selected[email(room['email'])] = room
        data["rooms"] = list(selected.values())
        data["room_selection"] = "selected"
    elif data.get("room_selection") == "all":
        # Manual entries do not constrain an organization catalog selection.
        # Resolved snapshot settings still retain their rooms in from_dict().
        data["rooms"] = []
    return from_dict(data)
