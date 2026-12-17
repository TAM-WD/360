"""Synthetic Calendar API demos, without network or credentials."""
from .config import from_dict


def api_demo_snapshot(backend="API_FULL"):
    """Synthetic API records; no network, ICS parser or credentials."""
    from copy import deepcopy
    from .rest_events import busy_record, enrich_record
    if backend not in {"API_FULL", "API_NO_EMPLOYESS"}:
        raise ValueError("API_FULL или API_NO_EMPLOYESS")
    settings = from_dict({"start": "2026-10-05", "end": "2026-10-12", "timezone": "Europe/Moscow",
        "rooms": [{"email": "room@example.com", "name": "Орион · демонстрация", "office_id": "moscow",
                   "office_name": "Москва"}, {"email": "room2@example.com", "name": "Вега · демонстрация",
                   "office_id": "kazan", "office_name": "Казань"}]})
    intervals = [
        ("2026-10-05T10:00:00", "2026-10-05T10:30:00", "Планирование"),
        ("2026-10-06T10:00:00", "2026-10-06T10:30:00", "Планирование"),
        ("2026-10-08T10:00:00", "2026-10-08T10:30:00", "Планирование"),
        ("2026-10-05T09:30:00", "2026-10-05T11:30:00", "Обзор дизайна"),
        ("2026-10-06T14:00:00", "2026-10-06T16:00:00", "План продаж"),
        ("2026-10-07T09:00:00", "2026-10-07T13:00:00", "Рабочая сессия"),
        ("2026-10-08T15:30:00", "2026-10-08T16:30:00", "Собеседование"),
        ("2026-10-09", "2026-10-10", "Стратегическая сессия"),
        ("2026-10-10T12:00:00", "2026-10-10T13:30:00", "Встреча в выходной"),
    ]
    events, observations = [], []
    for i, (start, end, summary) in enumerate(intervals):
        def instant(value):
            return {"date": value} if len(value) == 10 else {"date_time": value, "time_zone": "Europe/Moscow"}
        raw_item = {"event_id": f"demo-event-{i}", "start": instant(start), "end": instant(end)}
        record = busy_record(raw_item, "room@example.com", settings)
        observations.append(deepcopy(record))
        if backend == "API_FULL":
            metadata = {**raw_item, "ical_uid": f"demo-uid-{i}", "summary": summary,
                        "organizer": "anna@example.com", "relation_type": "ORGANIZER"}
            participants = [{"email": address, "decision": "ACCEPTED", "participation_type": "ATTENDEE"}
                            for address in ("boris@example.com", "vera@example.com")]
            record = enrich_record(record, metadata, participants, settings)
            record["organizer_basis"] = "event_field"
        else:
            record["summary"] = "Бронирование (детали не запрашивались)"
        events.append(record)
    requested = backend == "API_FULL"
    return {"schema_version": 2, "mode": "demo", "backend": backend, "settings": settings.public(),
        "started_at": "2026-10-05T09:58:00+03:00", "finished_at": "2026-10-05T10:00:00+03:00",
        "duration_seconds": 0, "http_requests": 0, "events": events, "rest_observations": observations,
        "issues": [], "warnings": [], "coverage": {"complete": True, "collection_complete": True,
            "scope": "demo", "users_total": 1 if requested else 0, "occupancy_complete": True,
            "enrichment_complete": True if requested else None, "enrichment_requested": requested,
            "employee_data_requested": requested,
            "per_room": {r.email: {"occupancy_complete": True,
                         "enrichment_complete": True if requested else None} for r in settings.rooms}}}
