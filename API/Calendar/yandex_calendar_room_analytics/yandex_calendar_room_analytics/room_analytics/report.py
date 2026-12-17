"""Standalone HTML report: no CDN, third-party scripts or network requests."""
from __future__ import annotations

import json
import os
from datetime import date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from .analytics import compute
from .diagnostics import api_diagnostics
from .config import from_dict
from .exports import (API_MODES, OCCUPANCY_MODES, CSV_FILES, primary_metrics,
                      rest_light_snapshot, rest_metrics, write_csv_exports)
from .report_full import HTML_FULL
from .report_occupancy import HTML_OCCUPANCY


def save_json(path: Path, value):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(temporary, path)


def write_report(snapshot: dict, out: Path, formats=("html",)):
    formats = {formats} if isinstance(formats, str) else set(formats)
    if not formats or formats - {"html", "csv"}:
        raise ValueError("Форматы отчёта: html и/или csv")
    out.mkdir(parents=True, exist_ok=True)
    settings = from_dict(snapshot["settings"])
    metrics = compute(settings, snapshot["events"], datetime.fromisoformat(snapshot["finished_at"]),
                      snapshot.get("coverage"))
    primary = primary_metrics(snapshot, metrics)
    save_json(out / "snapshot.json", snapshot)
    metric_data = {"schema_version": snapshot.get("schema_version", 1),
                   "rooms": primary if snapshot.get("backend") in API_MODES else metrics,
                   "coverage": snapshot.get("coverage", {})}
    if snapshot.get("backend") in API_MODES:
        metric_data.update(metric_basis="calendar_free_busy", api_occupancy=rest_metrics(snapshot, metrics))
    else:
        metric_data["rest_occupancy"] = rest_metrics(snapshot, metrics)
    save_json(out / "metrics.json", metric_data)
    if "csv" in formats:
        write_csv_exports(snapshot, metrics, out)
    if snapshot.get("backend") in OCCUPANCY_MODES:
        save_json(out / "rest-light.json", rest_light_snapshot(snapshot, metrics))
    if snapshot.get("backend") in API_MODES:
        save_json(out / "api-diagnostics.json", api_diagnostics(snapshot))
    if "html" in formats:
        occupancy_only = snapshot.get("backend") in {"API_NO_EMPLOYESS", "rest_no_employee"}
        data = html_payload(snapshot, primary, occupancy_only=occupancy_only)
        template = HTML_OCCUPANCY if occupancy_only else HTML_FULL
        serialized = json.dumps(data, ensure_ascii=False).replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")
        temporary = out / "report.html.tmp"
        temporary.write_text(template.replace("__REPORT_DATA__", serialized), encoding="utf-8")
        os.replace(temporary, out / "report.html")
    # Called only after successful generation: an explicit overwrite must not
    # leave an older report with another period or backend next to new exports.
    obsolete = ([] if "html" in formats else ["report.html"])
    obsolete += [] if "csv" in formats else list(CSV_FILES)
    obsolete += [] if snapshot.get("backend") in OCCUPANCY_MODES else ["rest-light.json"]
    obsolete += [] if snapshot.get("backend") in API_MODES else ["api-diagnostics.json"]
    for name in obsolete:
        (out / name).unlink(missing_ok=True)


def _project(record: dict, fields: tuple[str, ...]) -> dict:
    return {key: record[key] for key in fields if key in record}


def html_payload(snapshot: dict, rooms: list[dict], *, occupancy_only: bool) -> dict:
    """Keep the standalone page limited to fields actually displayed by its layout."""
    settings = _project(snapshot["settings"], ("start", "end", "timezone", "work_start", "work_end"))
    zone = ZoneInfo(settings["timezone"])
    work_start = time.fromisoformat(settings["work_start"])
    work_end = time.fromisoformat(settings["work_end"])
    visible_rooms = []
    for room in rooms:
        visible = _project(room, ("room", "name", "office_id", "office_name", "busy_hours",
                                 "capacity_hours", "meeting_count", "usage_percent",
                                 "usage_percent_lower_bound", "usage_percent_upper_bound"))
        visible["daily"] = []
        for day in room["daily"]:
            local_date = date.fromisoformat(day["date"])
            record = _project(day, ("date", "busy_hours", "capacity_hours", "usage_percent",
                                    "usage_percent_lower_bound", "usage_percent_upper_bound"))
            # Explicit zone-aware boundaries keep 23/25-hour days correct in
            # browsers, including events that cross a repeated local hour.
            record.update(day_start=datetime.combine(local_date, time.min, zone).isoformat(),
                          day_end=datetime.combine(local_date + timedelta(days=1), time.min, zone).isoformat(),
                          work_start=datetime.combine(local_date, work_start, zone).isoformat(),
                          work_end=datetime.combine(local_date, work_end, zone).isoformat())
            visible["daily"].append(record)
        visible["events"] = []
        for event in room["events"]:
            record = _project(event, ("start", "end"))
            if not occupancy_only:
                record.update(_project(event, ("summary", "organizer", "people_expected", "people_invited",
                                                "people_accepted", "all_day", "copy_conflict",
                                                "has_group_attendees", "participants_complete",
                                                "participation_complete")))
                if room.get("metric_basis") != "calendar_free_busy" and event.get("rooms", {}).get(
                        room["room"], {}).get("included") is None:
                    record["accounting_unknown"] = True
            visible["events"].append(record)
        if not occupancy_only:
            visible["organizers"] = [_project(item, ("email", "meetings"))
                                     for item in room.get("organizers", [])[:10]]
            visible["unknown_organizer_count"] = room.get("unknown_organizer_count")
            visible["busiest_dates"] = room.get("busiest_dates", [])
        visible_rooms.append(visible)
    return {"snapshot": {"settings": settings}, "rooms": visible_rooms}
