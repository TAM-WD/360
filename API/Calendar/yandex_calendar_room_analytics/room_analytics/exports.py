"""Flat, Excel-safe exports and a versioned projection for the REST light report.

Unknown values remain unknown. REST free/busy metrics are separate from metrics
whose inclusion policy has been checked against event and room statuses.
"""
from __future__ import annotations

import csv
import json
import os
import unicodedata
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

from .analytics import known_organizer, participation_complete, seconds, union_seconds
from .config import from_dict


CSV_FILES = ("events.csv", "rooms.csv", "daily.csv")
API_MODES = {"API_FULL", "API_NO_EMPLOYESS"}
OCCUPANCY_MODES = API_MODES | {"rest", "rest_no_employee"}
COVERAGE_FIELDS = ("occupancy_complete", "enrichment_complete", "reconciliation_complete")
REST_METRIC_FIELDS = (
    "rest_busy_hours", "rest_busy_utilization_percent", "rest_busy_utilization_lower_bound",
    "rest_busy_utilization_upper_bound", "rest_occupancy_complete", "occupancy_basis", "policy_verified",
    "rest_meeting_count", "rest_overlap_hours", "rest_busiest_dates", "rest_status_now",
    "rest_organizers", "rest_top_organizers", "rest_unknown_organizer_count",
    "rest_people_unknown_meeting_count", "rest_people_complete_meeting_count",
)
EVENT_FIELDS = (
    "event_id", "ical_uid", "uid_source", "internal_record_id",
    "room_email", "room_name", "room_id", "office_id", "office_name", "uid", "recurrence_id", "rest_event_id", "rest_event_ids",
    "rest_recurrence_id", "start", "end", "duration_minutes", "all_day", "summary", "summary_available",
    "organizer", "organizer_available", "organizer_basis", "people_invited", "people_expected", "people_accepted",
    "participants_complete", "people_count_basis", "has_group_attendees", "room_status", "room_match",
    "included", "policy_verified", "sources", "copy_conflict", "data_conflict", *COVERAGE_FIELDS,
)
ROOM_FIELDS = (
    "room_email", "room_name", "room_id", "office_id", "office_name", "meeting_count", "unknown_meeting_count", "busy_hours",
    "uncertain_hours", "capacity_hours", "usage_percent", "usage_percent_lower_bound",
    "usage_percent_upper_bound", "overlap_hours", "busiest_dates", "top_organizers", "organizers",
    "unknown_organizer_count", "people_unknown_meeting_count", "people_complete_meeting_count",
    "participation_complete", "status_now", "checked_at", *COVERAGE_FIELDS, *REST_METRIC_FIELDS,
)
DAILY_FIELDS = (
    "room_email", "room_name", "room_id", "office_id", "office_name", "date", "capacity_hours", "busy_hours", "uncertain_hours",
    "usage_percent", "usage_percent_lower_bound", "usage_percent_upper_bound",
    "meeting_count_in_work_window", "unknown_meeting_count_in_work_window", "overlap_hours",
    "summed_meeting_hours", "rest_meeting_count_in_work_window", *COVERAGE_FIELDS, *REST_METRIC_FIELDS,
)
_BOOLEAN_FIELDS = {
    *COVERAGE_FIELDS, "all_day", "summary_available", "organizer_available", "participants_complete",
    "has_group_attendees", "included", "policy_verified", "copy_conflict", "data_conflict",
    "participation_complete", "rest_occupancy_complete",
}


def safe_csv_value(value):
    """Quote formula-like *text*, without changing numeric cells or JSON values."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, dict)):
        value = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    if isinstance(value, str):
        candidate = value
        while candidate and (candidate[0].isspace() or unicodedata.category(candidate[0]) in {"Cc", "Cf"}):
            candidate = candidate[1:]
        if candidate.startswith(("=", "+", "-", "@")):
            return "'" + value
    return value


def _write_csv(path: Path, fields: tuple[str, ...], rows: list[dict]):
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, delimiter=";", extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({key: "unknown" if key in _BOOLEAN_FIELDS and row.get(key) is None
                             else safe_csv_value(row.get(key)) for key in fields})
    os.replace(temporary, path)


def _coverage(snapshot: dict, address: str) -> dict:
    coverage = dict(snapshot.get("coverage", {}))
    coverage.update(coverage.get("per_room", {}).get(address, {}))
    return {key: coverage.get(key, coverage.get("complete")) for key in COVERAGE_FIELDS}


def _rooms(snapshot: dict) -> dict:
    return {room["email"]: room for room in snapshot["settings"]["rooms"]}


def _room_identity(room: dict, snapshot: dict) -> dict:
    address = room["email"]
    resolved = snapshot.get("coverage", {}).get("per_room", {}).get(address, {}).get("room_id")
    return {"room_email": address, "room_name": room.get("name") or address,
            "room_id": room.get("room_id") or resolved or None,
            "office_id": room.get("office_id") or None, "office_name": room.get("office_name") or None}


def _summary(event: dict):
    sources = event.get("sources", [])
    if "rest_freebusy" in sources and not {"rest_events", "caldav"}.intersection(sources):
        return None
    return event.get("summary")


def identifier_fields(event: dict) -> dict:
    """Never relabel a locally derived record key as a server iCalendar UID."""
    ical_uid = event.get("ical_uid")
    source = event.get("uid_source")
    if "ical_uid" not in event and {"rest_events", "caldav"}.intersection(event.get("sources", [])):
        ical_uid, source = event.get("uid"), "legacy_calendar_ical_uid"
    if not isinstance(ical_uid, str) or not ical_uid:
        ical_uid = None
    return {"event_id": event.get("rest_event_id"), "ical_uid": ical_uid,
            "uid_source": source or "legacy_unknown", "internal_record_id": event.get("uid")}


def event_rows(snapshot: dict) -> list[dict]:
    """One row per occurrence and room, including excluded and uncertain rows."""
    rooms, rows = _rooms(snapshot), []
    events = snapshot["events"]
    if snapshot.get("backend") in API_MODES:
        # The authoritative occupancy remains exportable even if enrichment has
        # no corresponding event record. Keep memberships scoped to this row.
        events = [{**event, "rooms": {address: event["rooms"][address]}}
                  for address in rooms for event in _api_visible_events(snapshot, address)]
    for event in events:
        for address, membership in event.get("rooms", {}).items():
            if address not in rooms:
                continue
            summary, organizer = _summary(event), known_organizer(event)
            included = membership.get("included", True)
            row = {key: event.get(key) for key in (
                "uid", "recurrence_id", "rest_event_id", "rest_event_ids", "rest_recurrence_id",
                "start", "end", "all_day", "people_invited", "people_expected", "people_accepted",
                "organizer_basis", "people_count_basis", "has_group_attendees", "sources", "copy_conflict", "data_conflict",
            )}
            row.update(_room_identity(rooms[address], snapshot))
            row.update(identifier_fields(event))
            row.update(_coverage(snapshot, address))
            row.update(duration_minutes=seconds(datetime.fromisoformat(event["start"]),
                                                datetime.fromisoformat(event["end"])) / 60,
                       summary=summary, summary_available=summary is not None,
                       organizer=organizer, organizer_available=organizer is not None,
                       participants_complete=participation_complete(event),
                       room_status=membership.get("status"), room_match=membership.get("match"),
                       included=included, policy_verified=included is not None)
            rows.append(row)
    return rows


def busy_intervals(snapshot: dict) -> tuple[list[dict], str]:
    """Use saved REST observations; do not infer booking identity from timestamps."""
    if "rest_observations" in snapshot:
        observations, source = snapshot["rest_observations"], "rest_observations"
    else:
        observations = [event for event in snapshot["events"] if "rest_freebusy" in event.get("sources", [])]
        source = "normalized_events" if observations else "unavailable"
    rooms, rows = _rooms(snapshot), []
    for observation in observations:
        for address in observation.get("rooms", {}):
            if address in rooms:
                rows.append({**_room_identity(rooms[address], snapshot),
                             "uid": observation.get("uid"),
                             "identity_recurrence_id": observation.get("identity_recurrence_id"),
                             "rest_recurrence_identity": observation.get("rest_recurrence_identity"),
                             "rest_event_id": observation.get("rest_event_id"),
                             "rest_recurrence_id": observation.get("rest_recurrence_id"),
                             "start": observation["start"], "end": observation["end"],
                             "all_day": observation.get("all_day")})
    return rows, source


def _rest_key(item, event_id=None):
    return (event_id or item.get("rest_event_id") or item.get("uid"),
            item.get("rest_recurrence_id") or "single")


def _api_rest_key(item):
    return (item.get("rest_event_id"), item.get("rest_recurrence_identity")
            or item.get("identity_recurrence_id") or item.get("rest_recurrence_id") or "single")


def _merged_spans(spans):
    result = []
    for start, end in sorted(spans):
        if result and start <= result[-1][1]:
            result[-1] = (result[-1][0], max(result[-1][1], end))
        else:
            result.append((start, end))
    return result


def _overlap_hours(spans):
    points = sorted([(a, 1) for a, _ in spans] + [(b, -1) for _, b in spans])
    previous, active, overlap = None, 0, 0
    for point, delta in points:
        if previous is not None and active >= 2:
            overlap += seconds(previous, point)
        previous, active = point, active + delta
    return overlap / 3600


def _same_rest_occurrence(observation, event):
    raw_identity = observation.get("rest_recurrence_identity") or observation.get("identity_recurrence_id")
    if (event.get("recurrence_match_basis") == "single_event_verified_by_id_and_interval"
            and event.get("identity_recurrence_id") == "single" and event.get("metadata_recurrence_id") is None):
        original = event.get("rest_recurrence_identity")
        return (raw_identity == original if raw_identity is not None and original is not None
                else _rest_key(observation)[1] == _rest_key(event)[1])
    if raw_identity is not None and event.get("identity_recurrence_id") is not None:
        return raw_identity == event["identity_recurrence_id"]
    return _rest_key(observation)[1] == _rest_key(event)[1]


def _same_busy_variant(observation, event):
    return (_same_rest_occurrence(observation, event)
            and all(datetime.fromisoformat(observation[key]) == datetime.fromisoformat(event[key])
                    for key in ("start", "end")))


def _canonical_busy_group(items, detail_index, address):
    """Merge REST-id aliases only when all their exact time variants agree.

    A shared time alone does not establish identity. Raw free/busy observations
    have synthetic UIDs and must be joined to an enriched event by its REST id,
    occurrence and complete interval before an iCalendar identity can be used.
    """
    signatures = set()
    for item in items:
        start, end = datetime.fromisoformat(item["start"]), datetime.fromisoformat(item["end"])
        identities = set()
        for event in detail_index.get((address, item.get("rest_event_id")), []):
            uid, recurrence = identifier_fields(event)["ical_uid"], event.get("identity_recurrence_id")
            if (not isinstance(uid, str) or not uid or not isinstance(recurrence, str) or not recurrence
                    or not {"rest_events", "caldav"}.intersection(event.get("sources", []))
                    or not _same_busy_variant(item, event)):
                continue
            identities.add((uid, recurrence))
        if len(identities) != 1:
            return None
        uid, recurrence = identities.pop()
        signatures.add((uid, recurrence, start.astimezone(timezone.utc).isoformat(),
                        end.astimezone(timezone.utc).isoformat()))
    if len({signature[:2] for signature in signatures}) != 1:
        return None
    return ("ical", tuple(sorted(signatures)))


def rest_metrics(snapshot: dict, metrics: list[dict]) -> dict:
    """Free/busy metrics independent of the optional CalDAV inclusion policy.

Counts and organizer rankings join observed REST identities only. Repeated pages
and conflicting time variants of one REST occurrence never count as two meetings.
Different REST ids merge only with a verified common UID/occurrence and exactly
the same complete set of observed intervals; unverified aliases stay separate.
"""
    if snapshot.get("backend") not in OCCUPANCY_MODES:
        return {}
    intervals, source = busy_intervals(snapshot)
    settings = from_dict(snapshot["settings"])
    now = datetime.fromisoformat(snapshot["finished_at"])
    detail_by_id = defaultdict(list)
    for event in snapshot["events"]:
        for event_id in set([event.get("rest_event_id"), *event.get("rest_event_ids", [])]) - {None}:
            for address in event.get("rooms", {}):
                detail_by_id[(address, event_id)].append(event)
    result = {}
    for room in metrics:
        address = room["room"]
        available = source != "unavailable"
        complete = _coverage(snapshot, address)["occupancy_complete"] is True and available
        raw_groups = defaultdict(list)
        for item in intervals:
            if item["room_email"] != address:
                continue
            start, end = datetime.fromisoformat(item["start"]), datetime.fromisoformat(item["end"])
            if start < settings.end and end > settings.start:
                raw_groups[_api_rest_key(item) if snapshot.get("backend") in API_MODES else _rest_key(item)].append(item)
        groups, group_details = defaultdict(list), defaultdict(list)
        for raw_key, items in raw_groups.items():
            canonical = None if snapshot.get("backend") in API_MODES else _canonical_busy_group(items, detail_by_id, address)
            key = canonical or ("rest", raw_key)
            groups[key].extend((datetime.fromisoformat(item["start"]), datetime.fromisoformat(item["end"]))
                               for item in items)
            # Include alias-specific recurrence spellings only after validating
            # normalized occurrence identity. Do not lose their known details.
            details = []
            for item in items:
                for event in detail_by_id.get((address, item.get("rest_event_id")), []):
                    if _same_busy_variant(item, event) and event not in details:
                        details.append(event)
            group_details[key].extend(details)
        groups = {key: _merged_spans(spans) for key, spans in groups.items()}
        spans = [span for values in groups.values() for span in values]
        daily = {}
        for day in room["daily"]:
            start = max(settings.start, datetime.combine(datetime.fromisoformat(day["date"]).date(),
                                                        settings.work_start, settings.zone))
            end = min(settings.end, datetime.combine(start.date(), settings.work_end, settings.zone))
            clipped = [(max(a, start), min(b, end)) for a, b in spans
                       if day["capacity_hours"] > 0 and a < end and b > start]
            hours = union_seconds(clipped) / 3600 if available else None
            count = sum(any(a < end and b > start for a, b in values) for values in groups.values()) if day["capacity_hours"] > 0 else 0
            daily[day["date"]] = {**_busy_metrics(hours, day["capacity_hours"], complete),
                                  "rest_meeting_count_in_work_window": count if available else None,
                                  "rest_summed_meeting_hours": sum(seconds(a, b) for a, b in clipped) / 3600 if available else None,
                                  "rest_overlap_hours": _overlap_hours(clipped) if available else None}
        hours = sum(item["rest_busy_hours"] for item in daily.values()) if available else None
        organizers, unknown, people_unknown = Counter(), 0, 0
        for key in groups:
            details = group_details[key]
            known = {value for event in details if (value := known_organizer(event))}
            if len(known) == 1:
                organizers[next(iter(known))] += 1
            else:
                unknown += 1
            counts = {tuple(event.get(k) for k in ("people_invited", "people_expected", "people_accepted"))
                      for event in details if participation_complete(event)}
            if len(counts) != 1:
                people_unknown += 1
        ranking = [{"email": email, "meetings": count} for email, count in sorted(organizers.items(), key=lambda item: (-item[1], item[0]))]
        peak = max((item["rest_busy_hours"] or 0 for item in daily.values()), default=0)
        status = ("busy" if any(a <= now < b for a, b in spans) else "free" if complete else "unknown") if settings.start <= now < settings.end else "outside_range"
        result[address] = {
            **_busy_metrics(hours, room["capacity_hours"], complete), "daily": daily,
            "rest_meeting_count": len(groups) if available else None,
            "rest_overlap_hours": sum(item["rest_overlap_hours"] for item in daily.values()) if available else None,
            "rest_busiest_dates": [day for day, item in daily.items() if peak > 0 and item["rest_busy_hours"] == peak],
            "rest_status_now": status, "rest_organizers": ranking,
            "rest_top_organizers": [item for item in ranking if item["meetings"] == ranking[0]["meetings"]],
            "rest_unknown_organizer_count": unknown if available else None,
            "rest_people_unknown_meeting_count": people_unknown if available else None,
            "rest_people_complete_meeting_count": len(groups) - people_unknown if available else None,
        }
    if snapshot.get("backend") in API_MODES:
        for value in result.values():
            value.pop("policy_verified", None)
            for day in value["daily"].values():
                day.pop("policy_verified", None)
    return result


def _busy_metrics(hours, capacity, complete):
    lower = 100 * hours / capacity if capacity and hours is not None else None
    return {"rest_busy_hours": hours, "rest_busy_utilization_percent": lower if complete else None,
            "rest_busy_utilization_lower_bound": lower,
            "rest_busy_utilization_upper_bound": (lower if complete else 100) if capacity else None,
            "rest_occupancy_complete": complete, "occupancy_basis": "calendar_free_busy",
            "policy_verified": False}


def _api_visible_events(snapshot, address):
    if "rest_observations" not in snapshot:
        return [event for event in snapshot["events"] if address in event.get("rooms", {})]
    details = defaultdict(list)
    for event in snapshot["events"]:
        if address in event.get("rooms", {}):
            for event_id in {event.get("rest_event_id"), *event.get("rest_event_ids", [])} - {None}:
                details[(address, event_id)].append(event)
    groups = defaultdict(list)
    for event in snapshot["rest_observations"]:
        if address in event.get("rooms", {}):
            groups[_api_rest_key(event)].append(event)
    visible = {}
    for key, observations in groups.items():
        identity = ("rest", key)
        for observed in observations:
            options = [event for event in details.get((address, observed.get("rest_event_id")), [])
                       if _same_busy_variant(observed, event)]
            options.sort(key=lambda event: (participation_complete(event), known_organizer(event) is not None,
                                             "rest_events" in event.get("sources", [])), reverse=True)
            value = {**observed, **(options[0] if options else {})}
            value.update(rest_event_id=observed.get("rest_event_id"),
                         rest_recurrence_id=observed.get("rest_recurrence_id"),
                         start=observed["start"], end=observed["end"])
            value["rooms"] = {room: {**{field: value for field, value in membership.items()
                                        if field not in {"included", "status", "match"}},
                                      "occupancy_basis": "calendar_free_busy"}
                              for room, membership in value.get("rooms", {}).items()}
            organizers = {organizer for event in options if (organizer := known_organizer(event))}
            if len(organizers) > 1:
                value.update(organizer=None, organizer_basis=None, data_conflict=True)
            occurrence = (identity, *(datetime.fromisoformat(observed[k]).astimezone(timezone.utc).isoformat()
                                     for k in ("start", "end")))
            visible.setdefault(occurrence, value)
    return sorted(visible.values(), key=lambda event: (event["start"], str(event.get("rest_event_id"))))


def _occupancy_fields(value):
    return {"busy_hours": value["rest_busy_hours"], "usage_percent": value["rest_busy_utilization_percent"],
            "usage_percent_lower_bound": value["rest_busy_utilization_lower_bound"],
            "usage_percent_upper_bound": value["rest_busy_utilization_upper_bound"], "uncertain_hours": 0}


def primary_metrics(snapshot: dict, metrics: list[dict]) -> list[dict]:
    """Use measured API occupancy; retain historical policy views only offline."""
    raw = rest_metrics(snapshot, metrics)
    result = []
    for metric in metrics:
        room = {**metric, "metric_basis": "legacy_booking_policy"}
        room_raw = raw.get(metric["room"])
        if room_raw is not None:
            room.update(_occupancy_fields(room_raw))
            room.update(metric_basis="calendar_free_busy", meeting_count=room_raw["rest_meeting_count"],
                        overlap_hours=room_raw["rest_overlap_hours"], organizers=room_raw["rest_organizers"],
                        top_organizers=room_raw["rest_top_organizers"], unknown_meeting_count=0,
                        unknown_organizer_count=room_raw["rest_unknown_organizer_count"],
                        people_unknown_meeting_count=room_raw["rest_people_unknown_meeting_count"],
                        people_complete_meeting_count=room_raw["rest_people_complete_meeting_count"],
                        participation_complete=room_raw["rest_people_unknown_meeting_count"] == 0,
                        busiest_dates=room_raw["rest_busiest_dates"], status_now=room_raw["rest_status_now"],
                        daily=[{**day, **_occupancy_fields(room_raw["daily"][day["date"]]),
                                "unknown_meeting_count_in_work_window": 0,
                                "meeting_count_in_work_window": room_raw["daily"][day["date"]]["rest_meeting_count_in_work_window"],
                                "summed_meeting_hours": room_raw["daily"][day["date"]]["rest_summed_meeting_hours"],
                                "overlap_hours": room_raw["daily"][day["date"]]["rest_overlap_hours"]}
                               for day in metric["daily"]])
            if snapshot.get("backend") in API_MODES:
                for obsolete in ("unknown_meeting_count", "uncertain_hours"):
                    room.pop(obsolete, None)
                for day in room["daily"]:
                    day.pop("unknown_meeting_count_in_work_window", None)
                    day.pop("uncertain_hours", None)
                room["events"] = _api_visible_events(snapshot, metric["room"])
                now = datetime.fromisoformat(snapshot["finished_at"])
                room["current_meetings"] = [event for event in room["events"]
                                            if datetime.fromisoformat(event["start"]) <= now < datetime.fromisoformat(event["end"])]
        result.append(room)
    return result


def metric_rows(snapshot: dict, metrics: list[dict]) -> tuple[list[dict], list[dict]]:
    rooms, rest = _rooms(snapshot), rest_metrics(snapshot, metrics)
    if snapshot.get("backend") in API_MODES:
        metrics = primary_metrics(snapshot, metrics)
    summaries, days = [], []
    for metric in metrics:
        address = metric["room"]
        common = {**_room_identity(rooms[address], snapshot), **_coverage(snapshot, address)}
        summary = {key: metric.get(key) for key in ROOM_FIELDS if key in metric}
        summary.update(common)
        summary.update({key: value for key, value in rest.get(address, {}).items() if key != "daily"})
        summaries.append(summary)
        for day in metric["daily"]:
            days.append({**day, **common, **rest.get(address, {}).get("daily", {}).get(day["date"], {})})
    return summaries, days


def write_csv_exports(snapshot: dict, metrics: list[dict], out: Path):
    summaries, days = metric_rows(snapshot, metrics)
    excluded = set()
    if snapshot.get("backend") in API_MODES:
        excluded = {"uid", "included", "policy_verified", "room_status", "room_match", "reconciliation_complete",
                    "unknown_meeting_count", "unknown_meeting_count_in_work_window", "uncertain_hours"}
        excluded.update(key for key in (*ROOM_FIELDS, *DAILY_FIELDS) if key.startswith("rest_"))
    _write_csv(out / "events.csv", tuple(key for key in EVENT_FIELDS if key not in excluded), event_rows(snapshot))
    _write_csv(out / "rooms.csv", tuple(key for key in ROOM_FIELDS if key not in excluded), summaries)
    _write_csv(out / "daily.csv", tuple(key for key in DAILY_FIELDS if key not in excluded), days)


def rest_light_snapshot(snapshot: dict, metrics: list[dict]) -> dict:
    """A compact review artifact, explicitly sampled rather than a full dataset."""
    intervals, source = busy_intervals(snapshot)
    summaries, _ = metric_rows(snapshot, metrics)
    compact_rooms = []
    room_fields = ("room_email", "room_name", "room_id", "office_id", "office_name", "capacity_hours",
                   "rest_meeting_count", "rest_busy_hours", "rest_busy_utilization_percent",
                   "rest_busy_utilization_lower_bound", "rest_busy_utilization_upper_bound",
                   "rest_occupancy_complete", "enrichment_complete", "rest_unknown_organizer_count",
                   "rest_people_unknown_meeting_count")
    for room in summaries:
        summary = {key: room.get(key) for key in room_fields}
        leaders = room.get("rest_top_organizers", [])
        summary["top_organizer"] = leaders[0] if leaders else None
        summary["top_organizer_ties"] = len(leaders)
        compact_rooms.append(summary)
    rows = event_rows(snapshot)
    by_room = defaultdict(list)
    for row in sorted(rows, key=lambda row: (row["start"], str(row["rest_event_id"]), str(row["uid"]))):
        by_room[row["room_email"]].append(row)
    sample_fields = (
        "room_email", "event_id", "ical_uid", "uid_source", "recurrence_id", "start", "end", "duration_minutes",
        "summary", "summary_available", "organizer", "organizer_available", "organizer_basis",
        "people_invited", "people_expected", "people_accepted", "participants_complete", "sources",
    )
    samples, sampled_rooms, clipped_text = [], 0, 0
    for room in summaries:
        candidates = by_room.get(room["room_email"], [])
        if not candidates or sampled_rooms >= 10:
            continue
        sampled_rooms += 1
        for row in candidates[:3]:
            sample = {key: row.get(key) for key in sample_fields}
            sample["recurrence_id"] = row.get("rest_recurrence_id")
            if isinstance(sample["summary"], str) and len(sample["summary"]) > 240:
                sample["summary"] = sample["summary"][:240] + "…"
                sample["summary_truncated"] = True
                clipped_text += 1
            samples.append(sample)
    settings = {key: snapshot["settings"][key] for key in (
        "start", "end", "timezone", "work_start", "work_end", "workdays", "excluded_dates",
        "extra_work_dates", "room_selection",
    ) if key in snapshot["settings"]}
    coverage = {key: snapshot.get("coverage", {})[key] for key in (
        "complete", "occupancy_complete", "enrichment_complete", "scope",
        "users_total", "users_ok", "users_failed", "rest_complete",
        "collection_complete", "enrichment_requested", "employee_data_requested", "metadata_search",
    ) if key in snapshot.get("coverage", {})}
    return {"schema": "yandex-room-analytics.rest-light", "schema_version": 3,
            "purpose": "compact_report_review_sample_not_full_dataset",
            "source_schema_version": snapshot.get("schema_version", 1), "backend": snapshot.get("backend"),
            "mode": snapshot.get("mode"), "started_at": snapshot["started_at"],
            "finished_at": snapshot["finished_at"], "duration_seconds": snapshot.get("duration_seconds"),
            "settings": settings, "coverage": coverage,
            "occupancy_basis": "calendar_free_busy",
            "busy_intervals_source": source,
            "totals": {"rooms": len(summaries), "event_records": len(snapshot["events"]),
                       "event_room_rows": len(rows), "rest_busy_interval_room_rows": len(intervals)},
            "rooms": compact_rooms,
            "event_sample": {"is_sample": True, "selection": "first_by_start_per_room",
                             "max_rooms": 10, "max_events_per_room": 3,
                             "rooms_with_events": len(by_room), "sampled_rooms": sampled_rooms,
                             "total_rows": len(rows), "returned_rows": len(samples),
                             "omitted_rows": len(rows) - len(samples),
                             "truncated": len(samples) < len(rows) or clipped_text > 0,
                             "summaries_truncated": clipped_text, "items": samples},
            "full_data": {"snapshot": "snapshot.json", "metrics": "metrics.json",
                          "optional_csv": {"requires_format": ["csv", "both"], "files": list(CSV_FILES)}},
            "warning_count": len(snapshot.get("warnings", [])), "issue_count": len(snapshot.get("issues", []))}
