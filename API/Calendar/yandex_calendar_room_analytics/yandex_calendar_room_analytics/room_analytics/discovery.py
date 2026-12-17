"""Resolve an organization-wide room selection before collecting events."""
from __future__ import annotations

from dataclasses import replace
import logging
import re

from .clients import Directory
from .config import Room, Settings, email
from .transport import ApiError


log = logging.getLogger(__name__)


def _warn(directory, message: str, *, status=None):
    warnings = getattr(directory, "discovery_warnings", None)
    if warnings is None:
        warnings = []
        directory.discovery_warnings = warnings
    issue = {"stage": "office_lookup", "message": message}
    if status is not None:
        issue["status"] = status
    if issue not in warnings:
        warnings.append(issue)
        log.warning("Офисы: status=%s; %s", status if status is not None else "-", message)


def _office_id(item: dict) -> str:
    value = item.get("office_id")
    return value.strip() if isinstance(value, str) else ""


def _catalog_addresses(item: dict) -> set[str]:
    values = [item.get("email"), item.get("default_email")]
    aliases = item.get("emails", [])
    if isinstance(aliases, list):
        values.extend(a.get("email") if isinstance(a, dict) else a for a in aliases)
    return {email(value) for value in values if isinstance(value, str) and "@" in value}


def enrich_room_offices(settings: Settings, directory: Directory, *, room_items=None) -> Settings:
    """Best-effort office labels without changing the configured room selection.

    Missing catalog permissions must not suppress room occupancy collection.
    IDs remain useful for grouping even when office names cannot be retrieved.
    """
    rooms = list(settings.rooms)
    if any(not room.office_id for room in rooms):
        lookup = getattr(directory, "rooms", None)
        items = room_items
        if items is None and callable(lookup):
            try:
                items = lookup()
            except ApiError as exc:
                _warn(directory, "Каталог переговорок недоступен для определения офисов; "
                      "при необходимости добавьте directory:read_rooms. Сбор занятости продолжается.",
                      status=exc.status)
        if items is not None:
            for index, room in enumerate(rooms):
                if room.office_id:
                    continue
                matches = [item for item in items if isinstance(item, dict) and (
                    (room.room_id and room.room_id == item.get("id"))
                    or room.addresses & _catalog_addresses(item))]
                if len(matches) == 1:
                    rooms[index] = replace(room, office_id=_office_id(matches[0]))
                elif len(matches) > 1:
                    _warn(directory, "Неоднозначное соответствие переговорки офису; "
                          "неподтверждённая привязка к офису пропущена.")
    if any(room.office_id and not room.office_name for room in rooms):
        lookup = getattr(directory, "offices", None)
        offices = None
        if callable(lookup):
            try:
                offices = lookup()
            except ApiError as exc:
                _warn(directory, "Названия офисов недоступны; при необходимости добавьте directory:read_offices. "
                      "В отчёте сохранятся известные office_id; сбор занятости продолжается.", status=exc.status)
        if offices is not None:
            names, duplicate_ids = {}, set()
            for item in offices:
                if not isinstance(item, dict):
                    continue
                office_id, name = item.get("id"), item.get("name")
                if not isinstance(office_id, str) or not office_id or not isinstance(name, str) or not name.strip():
                    continue
                if office_id in names:
                    duplicate_ids.add(office_id)
                names[office_id] = name.strip()
            for office_id in duplicate_ids:
                names.pop(office_id, None)
            rooms = [replace(room, office_name=names.get(room.office_id, ""))
                     if room.office_id and not room.office_name else room for room in rooms]
    unknown = sum(not room.office_id or not room.office_name for room in rooms)
    if unknown:
        _warn(directory, f"Для {unknown} переговорок офис определён не полностью: "
              "используйте известный office_id или группу «Офис не определён».")
    resolved = tuple(rooms)
    return settings if resolved == settings.rooms else replace(settings, rooms=resolved)


def _address(value: object) -> str:
    address = email(value) if isinstance(value, str) else ""
    if not re.fullmatch(r"[^\s@<>]+@[^\s@<>]+\.[^\s@<>]+", address):
        raise ApiError(None, "В каталоге Directory отсутствует корректный email переговорки; "
                       "режим всех переговорок не может гарантировать полноту", operation="directory_rooms")
    return address


def discover_rooms(settings: Settings, directory: Directory) -> Settings:
    """Use Directory's full catalog, never a user's restricted Calendar catalog.

    Directory IDs are only candidates. The subsequent Calendar free/busy call
    validates access; an unverified ID never proves room coverage.
    """
    if settings.room_selection == "selected":
        return enrich_room_offices(settings, directory)
    if settings.room_selection != "all":
        raise ValueError("room_selection: selected или all")
    try:
        items = directory.rooms()
    except ApiError as exc:
        if exc.status in {401, 403}:
            raise ApiError(exc.status,
                "Режиму всех переговорок нужен каталог Directory: проверьте directory:read_rooms "
                "у YANDEX_DIRECTORY_TOKEN и роль администратора/менеджера пользователей. "
                "Для ручной выборки используйте room_selection = 'selected'",
                operation="directory_rooms") from None
        raise
    if not items:
        raise ApiError(None, "Directory не вернул ни одной переговорки организации",
                       operation="directory_rooms")
    rooms, seen_addresses, seen_ids = [], set(), set()
    for item in items:
        if not isinstance(item, dict):
            raise ApiError(None, "Некорректная запись переговорки Directory", operation="directory_rooms")
        primary = _address(item.get("email") or item.get("default_email"))
        name, room_id = item.get("name"), item.get("id")
        if not isinstance(name, str) or not name.strip() or not isinstance(room_id, str) or not room_id:
            raise ApiError(None, "Directory не вернул name/id переговорки", operation="directory_rooms")
        aliases = set()
        if item.get("default_email"):
            aliases.add(_address(item["default_email"]))
        emails = item.get("emails", [])
        if not isinstance(emails, list):
            raise ApiError(None, "Некорректные алиасы переговорки Directory", operation="directory_rooms")
        for alias in emails:
            aliases.add(_address(alias.get("email") if isinstance(alias, dict) else alias))
        addresses = aliases | {primary}
        if seen_addresses & addresses or room_id in seen_ids:
            raise ApiError(None, "В каталоге Directory пересекаются адреса или id переговорок; "
                           "автоматический выбор неоднозначен", operation="directory_rooms")
        seen_addresses.update(addresses)
        seen_ids.add(room_id)
        # can_book=False does not erase historical occupancy and is not a filter.
        rooms.append(Room(email=primary, name=name.strip(), aliases=tuple(sorted(aliases - {primary})),
                          room_id=room_id, office_id=_office_id(item)))
    return enrich_room_offices(replace(settings, rooms=tuple(sorted(rooms, key=lambda room: room.email))),
                               directory, room_items=items)
