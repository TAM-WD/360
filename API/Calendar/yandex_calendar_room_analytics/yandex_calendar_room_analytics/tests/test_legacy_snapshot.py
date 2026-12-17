import json
from datetime import datetime

import pytest

from room_analytics.analytics import compute
from room_analytics.config import from_dict
from room_analytics.report import write_report
from test_report_modes import check_node


ROOM = "room@example.com"
OTHER = "other@example.com"


@pytest.fixture
def settings():
    return from_dict({"start": "2026-10-05", "end": "2026-10-06",
                      "rooms": [{"email": ROOM}, {"email": OTHER}]})


def event(start=9, end=10, *, included=True, organizer="anna@example.com", **extra):
    return {"uid": f"{start}-{end}", "summary": "Встреча",
            "start": f"2026-10-05T{start:02d}:00:00+03:00",
            "end": f"2026-10-05T{end:02d}:00:00+03:00",
            "organizer": organizer,
            "rooms": {ROOM: {"included": included, "status": "ACCEPTED", "match": "attendee"}},
            "people_invited": 3, "people_expected": 2, "people_accepted": 1,
            "sources": ["calendar_api", "caldav"], **extra}


def test_unknown_intervals_extend_union_without_double_counting(settings):
    events = [event(9, 11), event(10, 12, included=None), event(11, 13, included=None)]
    result = compute(settings, events)[0]
    assert result["busy_hours"] == 2
    assert result["uncertain_hours"] == 2
    assert result["meeting_count"] == 1
    assert result["unknown_meeting_count"] == 2
    assert result["overlap_hours"] == 0
    assert result["usage_percent"] is None
    assert result["usage_percent_lower_bound"] == pytest.approx(200 / 9)
    assert result["usage_percent_upper_bound"] == pytest.approx(400 / 9)
    assert len(result["events"]) == 3
    assert result["daily"][0]["unknown_meeting_count_in_work_window"] == 2
    assert result["daily"][0]["uncertain_hours"] == 2


def test_unknown_nested_and_after_hours_do_not_make_known_union_uncertain(settings):
    result = compute(settings, [event(9, 12), event(10, 11, included=None),
                                event(20, 21, included=None)])[0]
    assert result["unknown_meeting_count"] == 2
    assert result["uncertain_hours"] == 0
    assert result["usage_percent"] == pytest.approx(100 / 3)
    assert result["usage_percent_lower_bound"] == result["usage_percent_upper_bound"]


def test_unknown_current_booking_never_appears_free(settings):
    now = datetime.fromisoformat("2026-10-05T09:30:00+03:00")
    unknown = event(included=None)
    result = compute(settings, [unknown], now)[0]
    assert result["status_now"] == "unknown"
    assert result["current_meetings"] == [unknown]
    assert compute(settings, [unknown, event()], now)[0]["status_now"] == "busy"
    assert compute(settings, [unknown], settings.end)[0]["status_now"] == "outside_range"


def test_excluded_room_does_not_inherit_other_room_inclusion(settings):
    shared = event(included=False)
    shared["rooms"][OTHER] = {"included": True, "status": "ACCEPTED"}
    first, second = compute(settings, [shared])
    assert first["events"] == []
    assert first["busy_hours"] == first["meeting_count"] == first["unknown_meeting_count"] == 0
    assert second["busy_hours"] == second["meeting_count"] == 1


def test_missing_people_are_not_zero_and_groups_are_incomplete(settings):
    unavailable = event(people_invited=None, people_expected=None, people_accepted=None)
    zero = event(10, 11, people_invited=0, people_expected=0, people_accepted=0)
    group = event(11, 12, has_group_attendees=True)
    partial = event(12, 13, participants_complete=False)
    result = compute(settings, [unavailable, zero, group, partial])[0]
    assert result["participation_complete"] is False
    assert result["people_unknown_meeting_count"] == 3
    assert result["people_complete_meeting_count"] == 1
    assert result["events"][0]["people_invited"] is None
    assert compute(settings, [zero])[0]["participation_complete"] is True


def test_unknown_organizers_never_win_ranking(settings):
    events = [event(organizer=None), event(10, 11, organizer="(не указан)"),
              event(11, 12, organizer=""), event(12, 13),
              event(13, 14, included=None, organizer="other@example.com")]
    result = compute(settings, events)[0]
    assert result["unknown_organizer_count"] == 3
    assert result["organizers"] == [{"email": "anna@example.com", "meetings": 1}]
    assert result["top_organizers"] == result["organizers"]


def test_legacy_membership_without_included_remains_counted(settings):
    legacy = event()
    del legacy["rooms"][ROOM]["included"]
    assert compute(settings, [legacy])[0]["busy_hours"] == 1


def test_incomplete_occupancy_widens_upper_bound_and_current_unknown(settings):
    coverage = {"occupancy_complete": False, "per_room": {OTHER: {"occupancy_complete": True}}}
    results = compute(settings, [event()], datetime.fromisoformat("2026-10-05T11:00:00+03:00"), coverage)
    first, second = results
    assert first["usage_percent"] is None
    assert first["usage_percent_lower_bound"] == pytest.approx(100 / 9)
    assert first["usage_percent_upper_bound"] == 100
    assert first["daily"][0]["usage_percent_upper_bound"] == 100
    assert first["status_now"] == "unknown"
    assert second["usage_percent"] == 0
    assert second["usage_percent_upper_bound"] == 0
    assert second["status_now"] == "free"


def test_archived_report_keeps_unknown_values_and_saves_warnings_outside_compact_ui(settings, tmp_path):
    snapshot = {
        "settings": settings.public(), "events": [event(included=None, organizer=None,
            people_invited=None, people_expected=None, people_accepted=None)],
        "started_at": "2026-10-05T09:00:00+03:00", "finished_at": "2026-10-05T09:30:00+03:00",
        "coverage": {"complete": False, "occupancy_complete": True,
                     "enrichment_complete": False, "reconciliation_complete": False,
                     "per_room": {OTHER: {"occupancy_complete": True, "enrichment_complete": True,
                                           "reconciliation_complete": True}}},
        "warnings": [{"stage": "rest", "message": "Восстановлено через CalDAV"}], "issues": [],
    }
    write_report(snapshot, tmp_path)
    metrics = json.loads((tmp_path / "metrics.json").read_text())
    assert metrics["rooms"][0]["usage_percent"] is None
    assert metrics["rooms"][0]["usage_percent_upper_bound"] == pytest.approx(100 / 9)
    assert metrics["rooms"][0]["events"][0]["people_expected"] is None
    saved = json.loads((tmp_path / "snapshot.json").read_text())
    assert saved["warnings"] == snapshot["warnings"]
    check_node(tmp_path / "report.html", r"""
checkLayout(report);
assert.match(get('cards').innerHTML,/0–11,1%/);
assert.match(get('timeline').innerHTML,/09:00\s*[–—→-]\s*10:00/);
assert.doesNotMatch(get('timeline').innerHTML,/Встреча|Организатор:|чел\./);
assert.match(get('events').innerHTML,/(?:—|\?) \/ (?:—|\?)/);
assert.doesNotMatch(get('events').innerHTML,/calendar_api|caldav|Источники:/);
get('room').value='1';get('room').handlers.change();
assert.match(get('cards').innerHTML,/0%/);
assert.match(get('timeline').innerHTML,/Нет бронирований/);
""")
