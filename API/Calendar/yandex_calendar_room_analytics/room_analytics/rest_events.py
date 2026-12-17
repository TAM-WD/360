"""Normalize REST observations without replacing the authoritative busy interval."""
from __future__ import annotations

from copy import deepcopy
from datetime import date, datetime, time, timezone
from functools import wraps
import re
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .config import Settings, email


_DATE = re.compile(r"\d{4}-\d{2}-\d{2}\Z")
_LOCAL_TIME = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?\Z")
_RECURRENCE_TIME = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})?\Z")
_COUNTS = ("people_invited", "people_expected", "people_accepted")


class EventValidationError(ValueError):
    """A stable, non-sensitive category for collection diagnostics."""
    def __init__(self, message: str, *, category: str = "parse_error"):
        super().__init__(message)
        self.category = category


def _validated(function):
    @wraps(function)
    def wrapped(*args, **kwargs):
        try:
            return function(*args, **kwargs)
        except EventValidationError:
            raise
        except (ValueError, TypeError, KeyError):
            # Never include arbitrary server values from parser exceptions.
            raise EventValidationError("Некорректные поля события Calendar API") from None
    return wrapped


def _text(value, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise EventValidationError("Отсутствует или некорректно поле " + label)
    return value


def _zone(value) -> ZoneInfo:
    try:
        return ZoneInfo(_text(value, "time_zone"))
    except (ZoneInfoNotFoundError, TypeError, ValueError):
        raise EventValidationError("Неизвестный часовой пояс Calendar API") from None


def _localize(value: datetime, zone: ZoneInfo) -> datetime:
    # A local timestamp without an offset cannot identify an ambiguous DST instant.
    options = []
    for fold in (0, 1):
        candidate = value.replace(tzinfo=zone, fold=fold)
        restored = candidate.astimezone(timezone.utc).astimezone(zone).replace(tzinfo=None)
        if restored == value:
            options.append(candidate)
    if not options:
        raise EventValidationError("Несуществующее локальное время Calendar API")
    if len({candidate.utcoffset() for candidate in options}) != 1:
        raise EventValidationError("Неоднозначное локальное время Calendar API")
    return options[0]


def date_time(value: dict, settings: Settings) -> datetime:
    """Accept DATE or a local DATE-TIME with an explicit IANA time zone."""
    if not isinstance(value, dict):
        raise EventValidationError("Ожидался EventDateTime Calendar API")
    if "date" in value:
        if "date_time" in value or "time_zone" in value:
            raise EventValidationError("EventDateTime смешивает дату и время")
        day = _text(value["date"], "date")
        if not _DATE.fullmatch(day):
            raise EventValidationError("Некорректная дата Calendar API")
        return _localize(datetime.combine(date.fromisoformat(day), time.min), settings.zone)
    local = _text(value.get("date_time"), "date_time")
    if not _LOCAL_TIME.fullmatch(local):
        raise EventValidationError("date_time должен содержать локальное время без смещения")
    return _localize(datetime.fromisoformat(local), _zone(value.get("time_zone")))


def _recurrence_id(value, start: dict, settings: Settings) -> str:
    if value is None:
        return "single"
    text = _text(value, "recurrence_id")
    if _DATE.fullmatch(text):
        if not isinstance(start, dict) or "date" not in start:
            raise EventValidationError("Дата recurrence_id допустима только для события на весь день")
        instant = date_time({"date": text}, settings)
    else:
        if not _RECURRENCE_TIME.fullmatch(text):
            raise EventValidationError("Некорректный recurrence_id Calendar API")
        instant = datetime.fromisoformat(text)
        if instant.utcoffset() is None:
            if not isinstance(start, dict):
                raise EventValidationError("Для recurrence_id без смещения нужен часовой пояс события")
            if "date" in start:
                # The API documents recurrence_id as a local datetime, without an
                # all-day exception. Midnight carries exactly the same information
                # as DATE; use the same report timezone as the all-day interval.
                if instant.time() != time.min:
                    raise EventValidationError("Для события на весь день recurrence_id должен обозначать полночь")
                instant = _localize(instant, settings.zone)
            else:
                # Use the original recurrence timestamp, never the moved DTSTART.
                instant = _localize(instant, _zone(start.get("time_zone")))
    return instant.astimezone(timezone.utc).isoformat()


@_validated
def identity(metadata: dict, settings: Settings) -> tuple[str, str]:
    if not isinstance(metadata, dict):
        raise EventValidationError("Ожидался объект события Calendar API")
    event_id = _text(metadata.get("event_id"), "event_id")
    uid = _ical_uid(metadata) or "rest:" + event_id
    return uid, _recurrence_id(metadata.get("recurrence_id"), metadata.get("start"), settings)


def _ical_uid(metadata: dict) -> str | None:
    """Optional auxiliary ID; its absence never blocks API event enrichment."""
    value = metadata.get("ical_uid")
    return value if isinstance(value, str) and value.strip() else None


@_validated
def occurrence_key(metadata: dict, settings: Settings) -> tuple[str, str]:
    """Server event ID and recurrence identity; does not require an iCalendar UID.

    Offset-bearing recurrence values identify an instant directly. A naive value
    requires the supplied event timezone; never infer UTC or use the moved start.
    Original recurrence text remains the value sent in subsequent API requests.
    """
    if not isinstance(metadata, dict):
        raise EventValidationError("Ожидался объект события Calendar API")
    event_id = _text(metadata.get("event_id"), "event_id")
    return event_id, _recurrence_id(metadata.get("recurrence_id"), metadata.get("start"), settings)


def _time_context(raw: dict, settings: Settings) -> dict:
    """Only already-validated time fields, never descriptions or response bodies."""
    rid = raw.get("recurrence_id")
    start = raw["start"]
    if rid is None:
        basis, zone = "single", None
    elif "date" in start and (len(rid) == 10 or datetime.fromisoformat(rid).utcoffset() is None):
        basis, zone = "report_timezone_for_all_day", settings.timezone
    elif datetime.fromisoformat(rid).utcoffset() is not None:
        basis, zone = "explicit_offset", None
    else:
        basis, zone = "start.time_zone", start.get("time_zone")
    return {
        "start": {key: start[key] for key in ("date", "date_time", "time_zone") if key in start},
        "end": {key: raw["end"][key] for key in ("date", "date_time", "time_zone") if key in raw["end"]},
        "recurrence_id": rid, "recurrence_timezone_basis": basis, "recurrence_time_zone": zone,
    }


def _interval(raw: dict, settings: Settings) -> tuple[datetime, datetime, bool]:
    start = date_time(raw.get("start"), settings)
    end = date_time(raw.get("end"), settings)
    all_day = "date" in raw["start"]
    if all_day != ("date" in raw["end"]):
        raise EventValidationError("Начало и конец события должны использовать одинаковый формат")
    if end.astimezone(timezone.utc) <= start.astimezone(timezone.utc):
        raise EventValidationError("Длительность события Calendar API должна быть положительной")
    return start, end, all_day


def diagnostic_time_context(metadata: dict, settings: Settings) -> dict | None:
    """Return a safe temporal projection only when every selected field is valid."""
    if not isinstance(metadata, dict):
        return None
    try:
        _interval(metadata, settings)
        occurrence_key(metadata, settings)
        return _time_context(metadata, settings)
    except (ValueError, TypeError, KeyError):
        return None


@_validated
def busy_record(raw: dict, room_email: str, settings: Settings) -> dict:
    if not isinstance(raw, dict):
        raise EventValidationError("Ожидался объект интервала занятости Calendar API")
    event_id = _text(raw.get("event_id"), "event_id")
    start, end, all_day = _interval(raw, settings)
    rid = raw.get("recurrence_id")
    normalized_rid = _recurrence_id(rid, raw["start"], settings)
    address = _address(room_email)
    return {
        "uid": "rest:" + event_id, "recurrence_id": rid if rid is not None else "single",
        "ical_uid": None, "uid_source": "local_rest_event_id",
        "start": start.isoformat(), "end": end.isoformat(), "all_day": all_day,
        "summary": "Недоступное событие", "organizer": "(не указан)",
        "rooms": {address: {"match": "rest_freebusy", "status": "UNKNOWN", "included": None}},
        "people_invited": None, "people_expected": None, "people_accepted": None,
        "has_group_attendees": False, "people_count_basis": "calendar_participants",
        "participation_complete": False, "sources": ["rest_freebusy"],
        "rest_event_id": event_id, "rest_recurrence_id": rid,
        "rest_recurrence_identity": normalized_rid,
        "rest_time_context": _time_context(raw, settings),
    }


def _address(value) -> str:
    if not isinstance(value, str):
        raise EventValidationError("Некорректный email Calendar API")
    result = email(value)
    if (result.count("@") != 1 or any(character.isspace() for character in result)
            or not all(result.split("@"))):
        raise EventValidationError("Некорректный email Calendar API")
    return result


def _people(participants: list, organizer: str, settings: Settings) -> dict:
    unknown = dict.fromkeys(_COUNTS)
    if not isinstance(participants, list):
        raise EventValidationError("Ожидался список участников Calendar API")
    # Calendar's participant list does not guarantee inclusion of the organizer.
    # Without the organizer identity neither an empty list nor its length proves
    # the complete number of people (including the organizer).
    if organizer == "(не указан)":
        return unknown
    rooms = {address for room in settings.rooms for address in room.addresses}
    people: dict[str, str] = {}
    for item in participants:
        if not isinstance(item, dict):
            return unknown
        try:
            address = _address(item.get("email"))
        except ValueError:
            return unknown
        if address in rooms:
            continue
        kind = item.get("participation_type")
        if not isinstance(kind, str) or kind not in {"ATTENDEE", "OPTIONAL"}:
            return unknown
        decision = item.get("decision")
        if not isinstance(decision, str) or decision not in {"ACCEPTED", "DECLINED", "TENTATIVE", "NEEDS_ACTION"}:
            return unknown
        if address in people and people[address] != decision:
            return unknown
        people[address] = decision
    if organizer != "(не указан)" and organizer not in rooms:
        people.setdefault(organizer, "ACCEPTED")
    return {"people_invited": len(people),
            "people_expected": sum(value != "DECLINED" for value in people.values()),
            "people_accepted": sum(value == "ACCEPTED" for value in people.values())}


@_validated
def enrich_record(record: dict, metadata: dict, participants: list | None,
                  settings: Settings, *, allow_singleton_recurrence_alias: bool = False) -> dict:
    uid, rid = identity(metadata, settings)
    if metadata["event_id"] != record.get("rest_event_id"):
        raise EventValidationError("Идентификаторы события и интервала занятости не совпадают", category="identity_mismatch")
    busy_rid = record.get("rest_recurrence_identity")
    if busy_rid is None:
        busy_rid = _recurrence_id(record.get("rest_recurrence_id"), metadata.get("start"), settings)
    # A caller may verify a known event directly without recurrence_id after its
    # exact-repeat read failed. Accept only a proven non-series event with the
    # same API ID and exact interval; never turn a series master into an instance.
    singleton_alias = bool(allow_singleton_recurrence_alias
                           and record.get("rest_recurrence_id") is not None
                           and metadata.get("recurrence_id") is None
                           and metadata.get("repetition") is None)
    if metadata.get("recurrence_id") is None and metadata.get("repetition") is not None:
        raise EventValidationError("Описание серии не подтверждает отдельное вхождение",
                                   category="recurrence_mismatch")
    if busy_rid != rid and not singleton_alias:
        raise EventValidationError("Идентификаторы повторов события и занятости не совпадают", category="recurrence_mismatch")
    if record.get("identity_recurrence_id", rid) != rid and not singleton_alias:
        raise EventValidationError("Идентичность события изменилась при обогащении", category="identity_mismatch")
    start, end, all_day = _interval(metadata, settings)
    old_start = datetime.fromisoformat(record["start"])
    old_end = datetime.fromisoformat(record["end"])
    if (old_start.utcoffset() is None or old_end.utcoffset() is None
            or start.astimezone(timezone.utc) != old_start.astimezone(timezone.utc)
            or end.astimezone(timezone.utc) != old_end.astimezone(timezone.utc)
            or all_day != record["all_day"]):
        raise EventValidationError("Время события не совпадает с интервалом занятости", category="time_mismatch")
    organizer_value = metadata.get("organizer")
    organizer = _address(organizer_value) if organizer_value not in (None, "") else "(не указан)"
    summary = metadata.get("summary")
    if summary is not None and not isinstance(summary, str):
        raise EventValidationError("Некорректное название события Calendar API")
    result = deepcopy(record)
    ical_uid = _ical_uid(metadata)
    result.update(uid=uid, ical_uid=ical_uid,
                  uid_source="calendar_ical_uid" if ical_uid is not None else "local_rest_event_id",
                  identity_recurrence_id=rid, metadata_recurrence_id=metadata.get("recurrence_id"),
                  recurrence_match_basis=("single_event_verified_by_id_and_interval" if singleton_alias
                                          else "canonical_recurrence"),
                  metadata_time_context=_time_context(metadata, settings),
                  summary=summary or "Без названия", organizer=organizer,
                  people_count_basis="calendar_participants", has_group_attendees=False,
                  participation_complete=participants is not None)
    result.update(dict.fromkeys(_COUNTS) if participants is None else _people(participants, organizer, settings))
    result["participation_complete"] = participants is not None and all(
        result[key] is not None for key in _COUNTS)
    sources = list(result.get("sources", []))
    sources.append("rest_events")
    if participants is not None:
        sources.append("rest_participants")
    result["sources"] = list(dict.fromkeys(sources))
    return result
