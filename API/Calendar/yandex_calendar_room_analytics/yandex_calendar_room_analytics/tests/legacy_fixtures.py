import json
from pathlib import Path


def demo_snapshot():
    """Historical JSON snapshot used only to verify offline compatibility."""
    return json.loads((Path(__file__).parent / 'fixtures' / 'legacy_snapshot.json').read_text(encoding='utf-8'))


def hybrid_demo_snapshot():
    """An offline example of a private REST booking whose details are unavailable."""
    snapshot = demo_snapshot()
    snapshot.update(schema_version=2, backend="hybrid", warnings=[])
    for event in snapshot["events"]:
        event["sources"] = ["rest_freebusy", "rest_events", "caldav"]
        for room in event["rooms"].values():
            room["included"] = True
    snapshot["events"].append({
        "uid": "rest:private-demo", "recurrence_id": "single",
        "summary": "Недоступное событие · демонстрация", "organizer": "(не указан)",
        "start": "2026-10-07T15:00:00+03:00", "end": "2026-10-07T16:00:00+03:00", "all_day": False,
        "rooms": {"room@example.com": {"match": "rest_freebusy", "status": "UNKNOWN", "included": None}},
        "people_expected": None, "people_invited": None, "people_accepted": None,
        "has_group_attendees": False, "participation_complete": False, "sources": ["rest_freebusy"],
    })
    snapshot["coverage"].update(complete=False, occupancy_complete=True, enrichment_complete=False,
                                reconciliation_complete=False)
    snapshot["issues"] = [{"stage": "demo", "message": "Демонстрация: интервал виден в REST, детали и статус переговорки недоступны"}]
    return snapshot


