"""Interval arithmetic and historical JSON compatibility; no ICS parsing."""
from dataclasses import replace
from datetime import datetime, date

import pytest

from room_analytics.analytics import compute
from room_analytics.config import from_dict
from legacy_fixtures import demo_snapshot


@pytest.fixture
def settings():
    return from_dict({"start": "2026-10-05", "end": "2026-10-10",
                      "rooms": [{"email": "room@example.com"}]})


def event(start, end, uid='event-1', *, rooms=None, organizer='anna@example.com', included=True):
    return {'uid': uid, 'rest_event_id': uid, 'recurrence_id': 'single',
            'start': start, 'end': end, 'summary': 'Встреча', 'organizer': organizer,
            'rooms': {room: {'included': included} for room in (rooms or ['room@example.com'])},
            'all_day': False, 'people_invited': 3, 'people_expected': 3, 'people_accepted': 2}


def test_union_of_overlaps_and_work_capacity(settings):
    events = [event('2026-10-05T09:00:00+03:00', '2026-10-05T11:00:00+03:00'),
              event('2026-10-05T10:00:00+03:00', '2026-10-05T12:00:00+03:00', 'event-2')]
    result = compute(settings, events)[0]
    assert result['meeting_count'] == 2
    assert result['busy_hours'] == 3
    assert result['overlap_hours'] == 1
    assert result['capacity_hours'] == 45
    assert result['usage_percent'] == pytest.approx(100 * 3 / 45)


def test_full_day_and_exclusive_end(settings):
    events = [event('2026-10-05T00:00:00+03:00', '2026-10-07T00:00:00+03:00')]
    events[0]['all_day'] = True
    result = compute(settings, events)[0]
    assert result['busy_hours'] == 18
    assert result['daily'][2]['busy_hours'] == 0


def test_clip_work_hours_and_weekends(settings):
    settings = replace(settings, end=datetime(2026, 10, 12, tzinfo=settings.zone))
    events = [event('2026-10-04T23:00:00+03:00', '2026-10-05T10:00:00+03:00', 'night'),
              event('2026-10-05T17:30:00+03:00', '2026-10-05T21:00:00+03:00', 'evening'),
              event('2026-10-10T09:00:00+03:00', '2026-10-10T12:00:00+03:00', 'weekend')]
    result = compute(settings, events)[0]
    assert result['busy_hours'] == 1.5
    assert result['capacity_hours'] == 45
    assert result['meeting_count'] == 3


def test_partial_range_denominator(settings):
    settings = replace(settings, start=datetime(2026, 10, 5, 10, tzinfo=settings.zone),
                       end=datetime(2026, 10, 5, 12, tzinfo=settings.zone))
    result = compute(settings, [event('2026-10-05T09:00:00+03:00', '2026-10-05T11:00:00+03:00')])[0]
    assert result['capacity_hours'] == 2
    assert result['busy_hours'] == 1
    assert result['usage_percent'] == 50


def test_no_worktime_is_not_zero_percent(settings):
    settings = replace(settings, workdays=())
    assert compute(settings, [])[0]['usage_percent'] is None


def test_holidays_and_extra_workdays(settings):
    settings = replace(settings, excluded_dates=(date(2026, 10, 5),), extra_work_dates=(date(2026, 10, 5),))
    assert compute(settings, [])[0]['capacity_hours'] == 45
    settings = replace(settings, extra_work_dates=())
    assert compute(settings, [])[0]['capacity_hours'] == 36


def test_current_status_end_exclusive_preserved_in_export_data(settings):
    events = [event('2026-10-05T09:00:00+03:00', '2026-10-05T10:00:00+03:00')]
    assert compute(settings, events, datetime(2026, 10, 5, 9, 30, tzinfo=settings.zone))[0]['status_now'] == 'busy'
    assert compute(settings, events, datetime(2026, 10, 5, 10, tzinfo=settings.zone))[0]['status_now'] == 'free'
    assert compute(settings, events, settings.end)[0]['status_now'] == 'outside_range'


def test_multi_room_single_event(settings):
    settings = from_dict({'start': '2026-10-05', 'end': '2026-10-06', 'rooms': [
        {'email': 'room@example.com'}, {'email': 'second@example.com'}]})
    events = [event('2026-10-05T09:00:00+03:00', '2026-10-05T10:00:00+03:00',
                    rooms=['room@example.com', 'second@example.com'])]
    assert [r['busy_hours'] for r in compute(settings, events)] == [1, 1]


def test_unknown_booking_does_not_create_false_exact_usage(settings):
    events = [event('2026-10-05T09:00:00+03:00', '2026-10-05T10:00:00+03:00', included=None)]
    result = compute(settings, events)[0]
    assert result['usage_percent'] is None
    assert result['unknown_meeting_count'] == 1
    assert result['usage_percent_lower_bound'] == 0
    assert result['usage_percent_upper_bound'] == pytest.approx(100 / 45)


def test_incomplete_coverage_keeps_lower_bound_without_claiming_fullness(settings):
    events = [event('2026-10-05T09:00:00+03:00', '2026-10-05T10:00:00+03:00')]
    result = compute(settings, events, coverage={'occupancy_complete': False})[0]
    assert result['busy_hours'] == 1
    assert result['usage_percent'] is None
    assert result['usage_percent_lower_bound'] == pytest.approx(100 / 45)
    assert result['usage_percent_upper_bound'] == 100


def test_unknown_people_and_organizers_remain_unknown(settings):
    item = event('2026-10-05T09:00:00+03:00', '2026-10-05T10:00:00+03:00', organizer=None)
    item.update(people_invited=None, people_expected=None, people_accepted=None)
    result = compute(settings, [item])[0]
    assert result['organizers'] == []
    assert result['unknown_organizer_count'] == 1
    assert result['people_unknown_meeting_count'] == 1
    assert not result['participation_complete']


def test_historical_json_snapshot_remains_rebuildable_without_ics_parser():
    snapshot = demo_snapshot()
    result = compute(from_dict(snapshot['settings']), snapshot['events'])[0]
    assert (result['meeting_count'], result['busy_hours'], result['capacity_hours']) == (9, 19, 45)
    assert result['busiest_dates'] == ['2026-10-09']
