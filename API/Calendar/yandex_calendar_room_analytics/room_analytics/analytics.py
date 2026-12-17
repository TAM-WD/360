from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta, timezone

from .config import Settings


def seconds(start, end):
    return (end.astimezone(timezone.utc) - start.astimezone(timezone.utc)).total_seconds()


def union_seconds(intervals) -> float:
    intervals = sorted((a, b) for a, b in intervals if b > a)
    if not intervals:
        return 0.0
    start, end = intervals[0]
    total = 0.0
    for a, b in intervals[1:]:
        if a > end:
            total += seconds(start, end)
            start, end = a, b
        else:
            end = max(end, b)
    return total + seconds(start, end)


def included(event: dict, room_email: str) -> bool | None:
    """Legacy events are already filtered; new room memberships are tri-state."""
    return event["rooms"][room_email].get("included", True)


def known_organizer(event: dict) -> str | None:
    value = (event.get("organizer") or "").strip()
    return value if value and value != "(не указан)" else None


def participation_complete(event: dict) -> bool:
    return (event.get("participants_complete", True) is not False
            and event.get("participation_complete", True) is not False
            and not event.get("has_group_attendees", False)
            and all(event.get(key) is not None
                    for key in ("people_invited", "people_expected", "people_accepted")))


def compute(settings: Settings, events: list[dict], now: datetime | None = None,
            coverage: dict | None = None) -> list[dict]:
    now = now or datetime.now(settings.zone)
    results = []
    for room in settings.rooms:
        room_coverage = dict(coverage or {})
        room_coverage.update((coverage or {}).get("per_room", {}).get(room.email, {}))
        occupancy_incomplete = room_coverage.get("occupancy_complete", room_coverage.get("complete")) is False
        visible = [e for e in events if room.email in e["rooms"]
                   and included(e, room.email) is not False]
        selected = [e for e in visible if included(e, room.email) is True]
        unknown = [e for e in visible if included(e, room.email) is None]
        intervals = [(datetime.fromisoformat(e["start"]), datetime.fromisoformat(e["end"])) for e in selected]
        unknown_intervals = [(datetime.fromisoformat(e["start"]), datetime.fromisoformat(e["end"]))
                             for e in unknown]
        daily = []
        day = settings.start.date()
        while datetime.combine(day, datetime.min.time(), settings.zone) < settings.end:
            enabled = day in settings.extra_work_dates or (
                day.weekday() in settings.workdays and day not in settings.excluded_dates)
            start = max(settings.start, datetime.combine(day, settings.work_start, settings.zone))
            end = min(settings.end, datetime.combine(day, settings.work_end, settings.zone))
            capacity = seconds(start, end) if enabled and end > start else 0
            clipped = [(max(a, start), min(b, end)) for a, b in intervals
                       if capacity > 0 and a < end and b > start]
            busy = union_seconds(clipped)
            unknown_clipped = [(max(a, start), min(b, end)) for a, b in unknown_intervals
                               if capacity > 0 and a < end and b > start]
            # Unknown bookings contribute only the portion outside known occupancy.
            possible_busy = union_seconds(clipped + unknown_clipped)
            uncertain = max(0.0, possible_busy - busy)
            lower = 100 * busy / capacity if capacity else None
            upper = (100 if occupancy_incomplete else 100 * possible_busy / capacity) if capacity else None
            total_duration = sum(seconds(a, b) for a, b in clipped)
            # True overlapping time (concurrency >=2), separately from overbooking sum.
            points = sorted([(a, 1) for a, b in clipped] + [(b, -1) for a, b in clipped])
            active, overlap, previous = 0, 0.0, None
            for point, delta in points:
                if previous is not None and active >= 2:
                    overlap += seconds(previous, point)
                active += delta
                previous = point
            daily.append({"date": day.isoformat(), "capacity_hours": capacity / 3600,
                          "busy_hours": busy / 3600,
                          "uncertain_hours": uncertain / 3600,
                          "usage_percent": lower if not uncertain and not occupancy_incomplete else None,
                          "usage_percent_lower_bound": lower,
                          "usage_percent_upper_bound": upper,
                          "meeting_count_in_work_window": len(clipped),
                          "unknown_meeting_count_in_work_window": len(unknown_clipped),
                          "overlap_hours": overlap / 3600,
                          "summed_meeting_hours": total_duration / 3600})
            day += timedelta(days=1)
        capacity = sum(d["capacity_hours"] for d in daily)
        busy = sum(d["busy_hours"] for d in daily)
        uncertain = sum(d["uncertain_hours"] for d in daily)
        peak = max((d["busy_hours"] for d in daily), default=0)
        organizers = Counter(o for e in selected if (o := known_organizer(e)))
        ranking = [{"email": o, "meetings": n} for o, n in sorted(organizers.items(), key=lambda x: (-x[1], x[0]))]
        largest = ranking[0]["meetings"] if ranking else 0
        in_range = settings.start <= now < settings.end
        current = [e for e, (a, b) in zip(selected, intervals) if a <= now < b] if in_range else []
        current_unknown = [e for e, (a, b) in zip(unknown, unknown_intervals)
                           if a <= now < b] if in_range else []
        people_unknown = sum(not participation_complete(e) for e in visible)
        lower = 100 * busy / capacity if capacity else None
        upper = (100 if occupancy_incomplete else 100 * (busy + uncertain) / capacity) if capacity else None
        results.append({
            "room": room.email, "name": room.name or room.email,
            "office_id": getattr(room, "office_id", ""),
            "office_name": getattr(room, "office_name", ""),
            "meeting_count": len(selected), "busy_hours": busy, "capacity_hours": capacity,
            "unknown_meeting_count": len(unknown), "uncertain_hours": uncertain,
            "usage_percent": lower if not uncertain and not occupancy_incomplete else None,
            "usage_percent_lower_bound": lower, "usage_percent_upper_bound": upper,
            "busiest_dates": [d["date"] for d in daily if peak > 0 and d["busy_hours"] == peak],
            "top_organizers": [o for o in ranking if o["meetings"] == largest],
            "unknown_organizer_count": sum(known_organizer(e) is None for e in selected),
            "participation_complete": not people_unknown,
            "people_unknown_meeting_count": people_unknown,
            "people_complete_meeting_count": len(visible) - people_unknown,
            "organizers": ranking, "daily": daily,
            "overlap_hours": sum(d["overlap_hours"] for d in daily),
            "status_now": ("busy" if current else "unknown" if current_unknown or occupancy_incomplete else "free")
                          if in_range else "outside_range",
            "checked_at": now.isoformat(), "current_meetings": current + current_unknown,
            "events": visible,
        })
    return results
