from copy import deepcopy
from datetime import datetime, timedelta, timezone

import pytest

from room_analytics.config import from_dict
from room_analytics.rest_events import (EventValidationError, busy_record, date_time,
                                       diagnostic_time_context, enrich_record, identity, occurrence_key)


def settings():
    return from_dict({"start": "2026-12-10", "end": "2026-12-12", "rooms": [
        {"email": "room@example.org", "aliases": ["alias@example.org"]}]})


def raw_event(**changes):
    result = {"event_id": "event-1",
              "start": {"date_time": "2026-12-10T11:30:00", "time_zone": "Europe/Moscow"},
              "end": {"date_time": "2026-12-10T12:30:00", "time_zone": "Europe/Moscow"}}
    result.update(changes)
    return result


def metadata(**changes):
    return raw_event(ical_uid="ical-uid@example.org", summary="Встреча",
                     organizer="organizer@example.org", **changes)


def participant(address, decision="ACCEPTED", kind="ATTENDEE"):
    return {"email": address, "decision": decision, "participation_type": kind}


def test_date_time_uses_explicit_event_timezone_and_all_day_uses_settings_timezone():
    instant = date_time({"date_time": "2026-12-10T11:30:00", "time_zone": "Asia/Tokyo"}, settings())
    assert instant.astimezone(timezone.utc).isoformat() == "2026-12-10T02:30:00+00:00"
    assert date_time({"date": "2026-12-10"}, settings()).isoformat() == "2026-12-10T00:00:00+03:00"


@pytest.mark.parametrize("value", [None, {}, {"date": None}, {"date": "20261210"},
    {"date": "2026-12-10T00:00:00"}, {"date": "2026-12-10", "time_zone": "Europe/Moscow"},
    {"date": "2026-12-10", "date_time": "2026-12-10T00:00:00", "time_zone": "UTC"},
    {"date_time": "2026-12-10T09:00:00"},
    {"date_time": "2026-12-10T09:00:00+03:00", "time_zone": "Europe/Moscow"},
    {"date_time": "2026-12-10T09:00:00Z", "time_zone": "UTC"},
    {"date_time": "2026-12-10", "time_zone": "UTC"},
    {"date_time": "2026-12-10T09:00:00", "time_zone": "Invalid/Zone"}])
def test_invalid_datetime_shapes_are_not_silently_assigned_the_host_timezone(value):
    with pytest.raises(ValueError):
        date_time(value, settings())


@pytest.mark.parametrize("local", ["2026-03-29T02:30:00", "2026-10-25T02:30:00"])
def test_dst_gap_and_ambiguous_time_require_an_unambiguous_instant(local):
    with pytest.raises(ValueError):
        date_time({"date_time": local, "time_zone": "Europe/Berlin"}, settings())


def test_moved_repeat_identity_uses_original_recurrence_not_actual_start():
    data = metadata(recurrence_id="2026-12-10T09:00:00")
    assert identity(data, settings()) == ("ical-uid@example.org", "2026-12-10T06:00:00+00:00")
    original = busy_record(data, "room@example.org", settings())
    enriched = enrich_record(original, data, None, settings())
    assert enriched["identity_recurrence_id"] == "2026-12-10T06:00:00+00:00"
    assert enriched["start"] == original["start"] == "2026-12-10T11:30:00+03:00"
    assert enriched["recurrence_id"] == enriched["rest_recurrence_id"] == "2026-12-10T09:00:00"


def test_aware_recurrence_identity_accepts_equivalent_precision_and_offsets():
    busy = busy_record(raw_event(recurrence_id="2026-12-10T06:00:00Z"), "room@example.org", settings())
    enriched = enrich_record(busy, metadata(recurrence_id="2026-12-10T09:00:00.000+03:00"), [], settings())
    assert enriched["identity_recurrence_id"] == "2026-12-10T06:00:00+00:00"


def test_naive_recurrence_without_event_timezone_fails_instead_of_guessing():
    data = metadata(recurrence_id="2026-12-10T09:00:00")
    data["start"].pop("time_zone")
    with pytest.raises(ValueError, match="часовой пояс"):
        identity(data, settings())


def test_all_day_repeat_identity_and_exclusive_end():
    data = metadata(start={"date": "2026-12-11"}, end={"date": "2026-12-12"}, recurrence_id="2026-12-10")
    record = busy_record(data, "room@example.org", settings())
    assert record["all_day"] is True
    assert datetime.fromisoformat(record["end"]) - datetime.fromisoformat(record["start"]) == timedelta(days=1)
    assert identity(data, settings())[1] == "2026-12-09T21:00:00+00:00"


def test_all_day_midnight_recurrence_datetime_matches_date_and_preserves_original_identifier():
    raw = raw_event(start={"date": "2026-12-11"}, end={"date": "2026-12-12"},
                    recurrence_id="2026-12-10T00:00:00")
    record = busy_record(raw, "room@example.org", settings())
    data = metadata(start={"date": "2026-12-11"}, end={"date": "2026-12-12"},
                    recurrence_id="2026-12-10")
    enriched = enrich_record(record, data, None, settings())
    assert enriched["identity_recurrence_id"] == "2026-12-09T21:00:00+00:00"
    assert enriched["rest_recurrence_id"] == "2026-12-10T00:00:00"
    assert enriched["start"] == "2026-12-11T00:00:00+03:00"


@pytest.mark.parametrize("rid", ["2026-12-10T00:00:01", "2026-12-10T12:00:00"])
def test_all_day_naive_nonmidnight_recurrence_is_not_guessed(rid):
    data = metadata(start={"date": "2026-12-11"}, end={"date": "2026-12-12"}, recurrence_id=rid)
    with pytest.raises(ValueError, match="полночь"):
        identity(data, settings())


def test_nonrecurring_identity_is_single():
    assert identity(metadata(), settings()) == ("ical-uid@example.org", "single")


def test_identity_requires_server_event_id():
    data = metadata()
    data.pop("event_id")
    with pytest.raises(ValueError):
        identity(data, settings())


@pytest.mark.parametrize("ical_uid", [None, "", "  ", 123, {}])
def test_ical_uid_is_optional_and_cannot_block_event_details_or_people(ical_uid):
    data = metadata()
    data["ical_uid"] = ical_uid
    original = busy_record(raw_event(), "room@example.org", settings())
    enriched = enrich_record(original, data, [participant("person@example.org")], settings())
    assert identity(data, settings()) == ("rest:event-1", "single")
    assert occurrence_key(data, settings()) == ("event-1", "single")
    assert enriched["uid"] == "rest:event-1"
    assert enriched["ical_uid"] is None
    assert enriched["uid_source"] == "local_rest_event_id"
    assert enriched["organizer"] == "organizer@example.org"
    assert enriched["people_invited"] == enriched["people_accepted"] == 2
    assert enriched["participation_complete"] is True
    assert "rest_events" in enriched["sources"]


def test_missing_ical_uid_is_not_a_missing_primary_identity():
    data = metadata()
    data.pop("ical_uid")
    enriched = enrich_record(busy_record(raw_event(), "room@example.org", settings()), data, [], settings())
    assert enriched["rest_event_id"] == "event-1"
    assert enriched["people_invited"] == 1
    assert enriched["ical_uid"] is None


def test_busy_only_stays_unknown_and_does_not_invent_zero_people():
    record = busy_record(raw_event(), "ROOM@example.org", settings())
    assert record["uid"] == "rest:event-1"
    assert record["ical_uid"] is None
    assert record["uid_source"] == "local_rest_event_id"
    assert record["organizer"] == "(не указан)"
    assert record["summary"] == "Недоступное событие"
    assert record["rooms"]["room@example.org"] == {
        "match": "rest_freebusy", "status": "UNKNOWN", "included": None}
    assert [record[key] for key in ("people_invited", "people_expected", "people_accepted")] == [None] * 3
    assert record["participation_complete"] is False
    assert record["sources"] == ["rest_freebusy"]
    assert record["rest_recurrence_id"] is None


@pytest.mark.parametrize("changes", [{"event_id": ""}, {"end": None},
    {"end": {"date_time": "2026-12-10T11:30:00", "time_zone": "Europe/Moscow"}},
    {"end": {"date_time": "2026-12-10T10:30:00", "time_zone": "Europe/Moscow"}},
    {"end": {"date": "2026-12-11"}}])
def test_busy_rejects_bad_ids_nonpositive_duration_and_mixed_date_types(changes):
    with pytest.raises(ValueError):
        busy_record(raw_event(**changes), "room@example.org", settings())


def test_enrichment_preserves_busy_record_and_keeps_sources_separate():
    config = settings()
    original = busy_record(raw_event(), "room@example.org", config)
    saved = deepcopy(original)
    result = enrich_record(original, metadata(), [], config)
    assert original == saved
    assert result["uid"] == "ical-uid@example.org"
    assert result["ical_uid"] == "ical-uid@example.org"
    assert result["uid_source"] == "calendar_ical_uid"
    assert result["identity_recurrence_id"] == "single"
    assert result["sources"] == ["rest_freebusy", "rest_events", "rest_participants"]
    assert result["rooms"] == original["rooms"]
    assert result["start"] == original["start"] and result["end"] == original["end"]
    result["rooms"]["room@example.org"]["status"] = "ACCEPTED"
    assert original["rooms"]["room@example.org"]["status"] == "UNKNOWN"


@pytest.mark.parametrize("changes", [{"event_id": "different"}, {"recurrence_id": "2026-12-10T09:00:00"},
    {"start": {"date_time": "2026-12-10T11:31:00", "time_zone": "Europe/Moscow"}},
    {"end": {"date_time": "2026-12-10T12:31:00", "time_zone": "Europe/Moscow"}}])
def test_conflicting_metadata_never_replaces_busy_interval(changes):
    original = busy_record(raw_event(), "room@example.org", settings())
    saved = deepcopy(original)
    with pytest.raises(ValueError):
        enrich_record(original, metadata(**changes), [], settings())
    assert original == saved


def test_timezone_change_cannot_reinterpret_original_naive_recurrence():
    original = busy_record(raw_event(recurrence_id="2026-12-10T09:00:00"), "room@example.org", settings())
    data = metadata(recurrence_id="2026-12-10T09:00:00",
                    start={"date_time": "2026-12-10T08:30:00", "time_zone": "UTC"},
                    end={"date_time": "2026-12-10T09:30:00", "time_zone": "UTC"})
    with pytest.raises(ValueError, match="повторов"):
        enrich_record(original, data, [], settings())


def test_participants_not_read_differs_from_an_empty_complete_list():
    original = busy_record(raw_event(), "room@example.org", settings())
    data = metadata()
    data["organizer"] = None
    unknown = enrich_record(original, data, None, settings())
    empty = enrich_record(original, data, [], settings())
    assert unknown["people_invited"] is None
    assert unknown["participation_complete"] is False
    assert "rest_participants" not in unknown["sources"]
    assert [empty[key] for key in ("people_invited", "people_expected", "people_accepted")] == [None] * 3
    assert empty["participation_complete"] is False


def test_unique_people_exclude_known_rooms_and_count_organizer_once():
    original = busy_record(raw_event(), "room@example.org", settings())
    people = [participant("mailto:PERSON@example.org"), participant("person@example.org"),
              participant("tentative@example.org", "TENTATIVE", "OPTIONAL"),
              participant("declined@example.org", "DECLINED"),
              participant("unanswered@example.org", "NEEDS_ACTION"),
              participant("alias@example.org", kind="UNKNOWN"),
              participant("room@example.org"), participant("organizer@example.org")]
    result = enrich_record(original, metadata(), people, settings())
    assert result["people_invited"] == 5
    assert result["people_expected"] == 4
    assert result["people_accepted"] == 2
    assert result["people_count_basis"] == "calendar_participants"
    assert result["has_group_attendees"] is False


def test_empty_participants_still_counts_known_organizer_and_declined_organizer_is_not_expected():
    original = busy_record(raw_event(), "room@example.org", settings())
    assumed = enrich_record(original, metadata(), [], settings())
    declined = enrich_record(original, metadata(), [participant("organizer@example.org", "DECLINED")], settings())
    assert [assumed[key] for key in ("people_invited", "people_expected", "people_accepted")] == [1, 1, 1]
    assert [declined[key] for key in ("people_invited", "people_expected", "people_accepted")] == [1, 0, 0]


@pytest.mark.parametrize("people", [[participant("person@example.org", kind="UNKNOWN")],
    [participant("person@example.org", kind=None)], [participant("person@example.org", decision="UNKNOWN")],
    [participant("person@example.org", decision={})], [{}], [None],
    [participant("person@example.org"), participant("person@example.org", "DECLINED")]])
def test_unknown_participant_semantics_cannot_produce_exact_counts(people):
    original = busy_record(raw_event(), "room@example.org", settings())
    result = enrich_record(original, metadata(), people, settings())
    assert [result[key] for key in ("people_invited", "people_expected", "people_accepted")] == [None] * 3
    assert result["participation_complete"] is False  # Fetch finished; complete people count is unconfirmed.


def test_server_uuid_is_preserved_and_local_uid_is_explicitly_separate():
    event_id = "33333333-3333-7333-8333-333333333333"
    data = raw_event(event_id=event_id, recurrence_id="2026-12-16T10:00:00",
                     start={"date_time": "2026-12-16T13:00:00", "time_zone": "Europe/Moscow"},
                     end={"date_time": "2026-12-16T13:30:00", "time_zone": "Europe/Moscow"})
    record = busy_record(data, "room@example.org", settings())
    assert record["rest_event_id"] == event_id
    assert record["uid"] == "rest:" + event_id
    assert record["ical_uid"] is None
    assert record["rest_recurrence_id"] == "2026-12-16T10:00:00"
    # There is no rule that recurrence_id equals the actual start of an instance.
    assert record["rest_recurrence_identity"] == "2026-12-16T07:00:00+00:00"
    assert record["start"] == "2026-12-16T13:00:00+03:00"


def test_temporal_diagnostics_preserve_only_validated_time_fields():
    data = raw_event(recurrence_id="2026-12-10T09:00:00", description="private body",
                     access_token="private token", conference={"password": "private password"})
    data["start"]["extra_private_field"] = "private start"
    record = busy_record(data, "room@example.org", settings())
    assert record["rest_time_context"] == {
        "start": {"date_time": "2026-12-10T11:30:00", "time_zone": "Europe/Moscow"},
        "end": {"date_time": "2026-12-10T12:30:00", "time_zone": "Europe/Moscow"},
        "recurrence_id": "2026-12-10T09:00:00",
        "recurrence_timezone_basis": "start.time_zone",
        "recurrence_time_zone": "Europe/Moscow",
    }
    assert "private" not in repr(record)
    enriched_data = metadata(recurrence_id="2026-12-10T06:00:00Z")
    enriched_data["description"] = "private description"
    enriched = enrich_record(record, enriched_data, None, settings())
    assert enriched["metadata_time_context"]["recurrence_timezone_basis"] == "explicit_offset"
    assert enriched["metadata_time_context"]["recurrence_time_zone"] is None
    assert "private" not in repr(enriched)
    assert diagnostic_time_context(data, settings()) == record["rest_time_context"]


@pytest.mark.parametrize("data", [None, "private invalid body", {},
    raw_event(start={"date_time": "private invalid date", "time_zone": "Europe/Moscow"}),
    raw_event(recurrence_id={"secret": "private invalid recurrence"}),
    raw_event(end={"date_time": "2026-12-10T10:30:00", "time_zone": "Europe/Moscow"})])
def test_invalid_temporal_diagnostics_are_omitted_without_leaking_server_values(data):
    assert diagnostic_time_context(data, settings()) is None


def test_occurrence_key_uses_server_id_and_original_recurrence_across_offsets():
    local = metadata(recurrence_id="2026-12-10T09:00:00.000+03:00")
    utc = metadata(recurrence_id="2026-12-10T06:00:00Z")
    utc.pop("ical_uid")
    expected = ("event-1", "2026-12-10T06:00:00+00:00")
    assert occurrence_key(local, settings()) == occurrence_key(utc, settings()) == expected
    assert expected[1] != datetime.fromisoformat(
        busy_record(local, "room@example.org", settings())["start"]).astimezone(timezone.utc).isoformat()


@pytest.mark.parametrize("changes,category", [
    ({"event_id": "another-event"}, "identity_mismatch"),
    ({"recurrence_id": "2026-12-10T09:00:00"}, "recurrence_mismatch"),
    ({"end": {"date_time": "2026-12-10T12:31:00", "time_zone": "Europe/Moscow"}}, "time_mismatch"),
    ({"start": {"date_time": "2026-12-35T11:30:00", "time_zone": "Europe/Moscow"}}, "parse_error"),
])
def test_validation_errors_expose_safe_structured_categories(changes, category):
    record = busy_record(raw_event(), "room@example.org", settings())
    with pytest.raises(EventValidationError) as caught:
        enrich_record(record, metadata(**changes), None, settings())
    assert caught.value.category == category
    assert "2026-12-35" not in str(caught.value)


def test_direct_single_event_fallback_requires_explicit_confirmation_and_preserves_raw_rid():
    record = busy_record(raw_event(recurrence_id="2026-12-10T08:30:00"), "room@example.org", settings())
    data = metadata()
    data.pop("ical_uid")
    with pytest.raises(EventValidationError) as caught:
        enrich_record(record, data, None, settings())
    assert caught.value.category == "recurrence_mismatch"
    result = enrich_record(record, data, [], settings(), allow_singleton_recurrence_alias=True)
    assert result["rest_recurrence_id"] == result["recurrence_id"] == "2026-12-10T08:30:00"
    assert result["identity_recurrence_id"] == "single"
    assert result["metadata_recurrence_id"] is None
    assert result["recurrence_match_basis"] == "single_event_verified_by_id_and_interval"
    assert result["start"] == record["start"] and result["end"] == record["end"]
    assert result["people_invited"] == 1
    assert result["ical_uid"] is None
    again = enrich_record(result, data, [participant("person@example.org")], settings(),
                          allow_singleton_recurrence_alias=True)
    assert again["people_invited"] == 2


@pytest.mark.parametrize("repetition", [{}, {"type": "DAILY"}, False, "invalid"])
@pytest.mark.parametrize("rid", [None, "2026-12-10T08:30:00"])
def test_singleton_fallback_never_accepts_series_master_or_unknown_repetition(repetition, rid):
    record = busy_record(raw_event(recurrence_id=rid), "room@example.org", settings())
    with pytest.raises(EventValidationError) as caught:
        enrich_record(record, metadata(repetition=repetition), None, settings(),
                      allow_singleton_recurrence_alias=True)
    assert caught.value.category == "recurrence_mismatch"


@pytest.mark.parametrize("changes,category", [
    ({"event_id": "another"}, "identity_mismatch"),
    ({"end": {"date_time": "2026-12-10T13:30:00", "time_zone": "Europe/Moscow"}}, "time_mismatch"),
    ({"start": {"date": "2026-12-10"}, "end": {"date": "2026-12-11"}}, "time_mismatch"),
    ({"recurrence_id": "2026-12-10T09:30:00"}, "recurrence_mismatch"),
])
def test_singleton_fallback_does_not_relax_server_id_exact_interval_or_repeat_checks(changes, category):
    record = busy_record(raw_event(recurrence_id="2026-12-10T08:30:00"), "room@example.org", settings())
    with pytest.raises(EventValidationError) as caught:
        enrich_record(record, metadata(**changes), [], settings(), allow_singleton_recurrence_alias=True)
    assert caught.value.category == category
