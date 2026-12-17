"""API-only collection, bounded access and preserved conflicting evidence."""
from copy import deepcopy
import logging

import pytest

from room_analytics.api_collection import MetadataCandidates, deduplicate_rest, enrich, metadata_candidates
from room_analytics.clients import User
from room_analytics.config import from_dict
from room_analytics.rest_events import busy_record, enrich_record
from room_analytics.rest_only import collect_rest
from room_analytics.transport import ApiError
from api_fixtures import (ANNA, BORIS, ROOM, ROOM_ID, USERS, FakeDirectory, FakeREST,
                          busy, config, metadata, participants)


def run(rest=None, settings=None, users=USERS, directory=None):
    return collect_rest(settings or config(), users, rest or FakeREST(), directory or FakeDirectory())


def test_catalog_tries_known_users_and_directory_alias_objects_when_needed():
    settings = config(room_id="")
    rest = FakeREST(overrides={("rooms", ANNA.email): []})
    directory = FakeDirectory()
    snapshot = run(rest, settings, directory=directory)
    assert [call[1] for call in rest.calls if call[0] == "rooms"] == [ANNA.email, BORIS.email]
    assert snapshot["coverage"]["per_room"][ROOM]["room_id"] == ROOM_ID
    assert directory.calls == 0
    directory = FakeDirectory([{"id": ROOM_ID, "email": "other@example.com",
                                "emails": [{"email": ROOM, "is_main": False}]}])
    snapshot = run(FakeREST(room_items=[]), settings, directory=directory)
    assert directory.calls == 1
    assert snapshot["coverage"]["per_room"][ROOM]["room_id"] == ROOM_ID


def test_stale_listing_falls_back_to_one_exact_read_from_known_reader():
    stale = metadata(start="2026-10-05T10:00:00", end="2026-10-05T11:00:00")
    rest = FakeREST(event_items=[stale])
    snapshot = run(rest)
    assert [call[1] for call in rest.calls if call[0] == "event"] == [ANNA.email]
    assert snapshot["coverage"]["complete"] is True
    assert snapshot["events"][0]["people_expected"] == 3
    assert any(item.get("category") == "time_mismatch" for item in snapshot["warnings"])


def test_repeated_chunks_and_employee_copies_are_idempotent():
    rest = FakeREST()
    snapshot = run(rest, config(end="2026-10-07", query_chunk_days=1))
    assert len([call for call in rest.calls if call[0] == "busy"]) == 2
    assert len(snapshot["events"]) == len(snapshot["rest_observations"]) == 1
    assert snapshot["issues"] == []


def test_moved_repeat_uses_original_recurrence_not_shifted_start():
    fields = {"start": "2026-10-06T12:00:00", "end": "2026-10-06T13:00:00", "rid": "2026-10-06T09:00:00"}
    rest = FakeREST(busy_items=[busy(**fields)], event_items=[metadata(**fields)],
                    details={"rest-event": metadata(**fields)})
    snapshot = run(rest, config(start="2026-10-06", end="2026-10-07"))
    event = snapshot["events"][0]
    assert event["identity_recurrence_id"] == "2026-10-06T06:00:00+00:00"
    assert event["rest_recurrence_id"] == "2026-10-06T09:00:00"
    assert event["start"] == "2026-10-06T12:00:00+03:00"
    assert snapshot["issues"] == []


def test_equivalent_recurrences_with_different_offsets_find_metadata():
    item = metadata(rid="2026-10-05T06:00:00Z")
    rest = FakeREST(busy_items=[busy(rid="2026-10-05T09:00:00")], event_items=[item], details={"rest-event": item})
    snapshot = run(rest)
    assert snapshot["coverage"]["complete"] is True
    assert snapshot["coverage"]["metadata_search"]["checked_users"] == 1
    assert next(call for call in rest.calls if call[0] == "event")[2][1] == "2026-10-05T09:00:00"


def test_single_event_with_busy_recurrence_requires_exact_proof_and_reuses_result():
    # This is a hypothesis covered by a fixture, not a claim about a live response.
    raw_rid = "2026-10-05T06:00:00"
    calls = []
    def exact(event_id, rid):
        calls.append(rid)
        if rid is not None:
            raise ApiError(404, "private upstream body")
        return metadata()
    rest = FakeREST(busy_items=[busy(rid=raw_rid)], overrides={("event", ANNA.email): exact})
    snapshot = run(rest)
    event = snapshot["events"][0]
    assert calls == [raw_rid, None]
    assert event["rest_recurrence_id"] == raw_rid
    assert event["identity_recurrence_id"] == "single"
    assert event["recurrence_match_basis"] == "single_event_verified_by_id_and_interval"
    assert event["metadata_request_recurrence_id"] is None
    assert event["people_expected"] == 3
    assert snapshot["coverage"]["metadata_search"]["checked_users"] == 1
    assert snapshot["coverage"]["complete"] is True
    assert [call[2][1] for call in rest.calls if call[0] == "participants"] == [None]
    assert snapshot["rest_observations"][0]["rest_recurrence_id"] == raw_rid


@pytest.mark.parametrize("repetition", [{}, {"frequency": "DAILY"}])
def test_get_without_recurrence_never_accepts_a_series(repetition):
    item = {**metadata(), "repetition": repetition}
    rest = FakeREST(busy_items=[busy(rid="2026-10-05T09:00:00")], event_items=[item],
                    overrides={("event", ANNA.email): lambda event_id, rid: ApiError(404, "HTTP 404") if rid else item})
    snapshot = run(rest)
    assert snapshot["events"][0]["people_expected"] is None
    assert snapshot["events"][0]["sources"] == ["rest_freebusy"]
    assert snapshot["coverage"]["complete"] is False
    assert not [call for call in rest.calls if call[0] == "participants"]


def test_missing_ical_uid_does_not_trigger_exact_reads_or_other_employee_scan():
    item = metadata()
    item.pop("ical_uid")
    rest = FakeREST(event_items=[item])
    snapshot = run(rest)
    assert snapshot["events"][0]["ical_uid"] is None
    assert snapshot["events"][0]["rest_event_id"] == "rest-event"
    assert snapshot["events"][0]["people_expected"] == 3
    assert snapshot["coverage"]["complete"] is True
    assert [call[1] for call in rest.calls if call[0] == "events"] == [ANNA.email]
    assert not [call for call in rest.calls if call[0] == "event"]


@pytest.mark.parametrize("status,category", [(401, "unauthorized"), (403, "forbidden"), (404, "not_found")])
def test_direct_fallback_with_758_users_tries_only_preferred_reader_and_logs_safe_reason(status, category, caplog):
    users = [ANNA] + [User(str(index + 10), f"user{index}@example.com") for index in range(757)]
    caplog.set_level(logging.WARNING)
    secret = "OAuth private-token-from-response"
    rest = FakeREST(event_items=[], details=ApiError(status, secret))
    snapshot = run(rest, users=users)
    assert len([call for call in rest.calls if call[0] == "events"]) == 758
    assert [call[1] for call in rest.calls if call[0] == "event"] == [ANNA.email]
    assert len(snapshot["events"]) == 1
    issue = next(item for item in snapshot["issues"] if item["stage"] == "rest_event_details")
    assert issue["category"] == category and issue["status"] == status
    assert issue["event_id"] == "rest-event" and issue["recurrence_id"] is None
    assert issue["detail_access_limit"] == 3
    assert secret not in caplog.text and secret not in str(snapshot)


def test_known_candidates_and_organizers_are_bounded_by_configured_access_limit():
    users = [ANNA, BORIS] + [User(str(i), f"user{i}@example.com") for i in range(3, 10)]
    item = {**metadata(rid="2026-10-05T09:00:00"), "organizer": "outside@example.org"}
    rest = FakeREST(event_items=[item], details=ApiError(403, "HTTP 403"),
                    busy_items=[busy(rid="2026-10-05T09:00:00")])
    snapshot = run(rest, config(detail_access_limit=3), users)
    attempts = [call for call in rest.calls if call[0] == "event"]
    assert len(attempts) == 3
    assert len({call[1] for call in attempts}) == 3
    assert snapshot["coverage"]["metadata_search"]["detail_budget_exhausted"] == 1
    assert snapshot["events"][0]["people_expected"] is None


def test_direct_validation_failure_stops_without_probing_other_known_accounts(caplog):
    caplog.set_level(logging.WARNING)
    item = {**metadata(rid="2026-10-05T09:00:00"), "organizer": "outside@example.org"}
    invalid = deepcopy(item)
    invalid["event_id"] = "different-event"
    rest = FakeREST(event_items=[item], details={"rest-event": invalid},
                    busy_items=[busy(rid="2026-10-05T09:00:00")])
    snapshot = run(rest)
    assert len([call for call in rest.calls if call[0] == "event"]) == 1
    assert any(issue.get("category") == "identity_mismatch" for issue in snapshot["issues"])
    assert "category=identity_mismatch" in caplog.text
    assert snapshot["events"][0]["rest_event_id"] == "rest-event"
    assert snapshot["events"][0]["sources"] == ["rest_freebusy"]


def test_participant_reads_have_same_known_reader_budget():
    users = [ANNA, BORIS] + [User(str(i), f"user{i}@example.com") for i in range(3, 10)]
    item = {**metadata(), "organizer": "outside@example.org"}
    rest = FakeREST(event_items=[item], participant_items=ApiError(403, "HTTP 403"))
    snapshot = run(rest, config(detail_access_limit=2), users)
    attempts = [call for call in rest.calls if call[0] == "participants"]
    assert len(attempts) == 2
    assert snapshot["events"][0]["people_expected"] is None
    assert snapshot["coverage"]["metadata_search"]["participant_requests"] == 2


def test_api_dedup_merges_same_server_occurrence_interval_and_retains_conflicts():
    settings = config()
    first = enrich_record(busy_record(busy(), ROOM, settings), metadata(), participants(), settings)
    other = deepcopy(first)
    other["rooms"] = {"second@example.com": other["rooms"].pop(ROOM)}
    shifted = deepcopy(first)
    shifted.update(start="2026-10-05T11:00:00+03:00", end="2026-10-05T12:00:00+03:00")
    result, issues = deduplicate_rest([first, other, shifted])
    assert len(result) == 2
    assert set(result[0]["rooms"]) == {ROOM, "second@example.com"}
    assert result[1]["start"] == shifted["start"]
    assert issues == []
    assert first["rooms"] == {ROOM: first["rooms"][ROOM]}


def test_disagreeing_people_counts_are_not_published_as_exact():
    settings = config()
    record = busy_record(busy(), ROOM, settings)
    a = enrich_record(record, metadata(), [], settings)
    b = enrich_record(record, metadata(), participants(), settings)
    result, issues = deduplicate_rest([a, b])
    assert len(result) == 1 and result[0]["people_expected"] is None
    assert result[0]["rest_participant_observations"][0]["people_expected"] == 1
    assert result[0]["rest_participant_observations"][1]["people_expected"] == 3
    assert result[0]["data_conflict"]
    assert issues[0]["category"] == "conflicting_participants"


def test_duplicate_keeps_counts_from_readable_copy():
    settings = config()
    record = busy_record(busy(), ROOM, settings)
    a = enrich_record(record, metadata(), None, settings)
    b = enrich_record(record, metadata(), [], settings)
    result, issues = deduplicate_rest([a, b])
    assert len(result) == 1 and result[0]["people_expected"] == 1
    assert result[0]["participation_complete"] and issues == []


def test_multiple_rooms_share_one_api_event_and_participant_read():
    settings = from_dict({"start": "2026-10-05", "end": "2026-10-06", "rooms": [
        {"email": ROOM, "room_id": "first"}, {"email": "second@example.com", "room_id": "second"}]})
    rest = FakeREST()
    snapshot = run(rest, settings)
    assert len(snapshot["events"]) == len(snapshot["rest_observations"]) == 1
    assert set(snapshot["events"][0]["rooms"]) == {ROOM, "second@example.com"}
    assert snapshot["coverage"]["complete"] is True
    assert len([call for call in rest.calls if call[0] == "participants"]) == 1


def test_invalid_metadata_item_does_not_discard_valid_later_items_in_same_page():
    invalid = metadata(event_id="broken", rid="bad-date")
    rest = FakeREST(busy_items=[busy(event_id="broken"), busy(event_id="valid")],
                    event_items=[invalid, metadata(event_id="valid")], details=ApiError(403, "HTTP 403"))
    snapshot = run(rest)
    results = {event["rest_event_id"]: event for event in snapshot["events"]}
    assert results["valid"]["people_expected"] == 3
    assert results["broken"]["people_expected"] is None
    assert all(call[2][0] != "valid" for call in rest.calls if call[0] == "event")
    calls = [call for call in rest.calls if call[0] == "events"]
    assert calls[1][2][2] == ["broken"]


def test_temporal_validation_diagnostic_keeps_only_validated_time_fields():
    invalid = metadata(start="2026-10-05T11:00:00", end="2026-10-05T12:00:00")
    invalid.update(description="private description", password="private password")
    rest = FakeREST(event_items=[], details={"rest-event": invalid})
    snapshot = run(rest)
    diagnostic = next(item for item in snapshot["warnings"] if item.get("category") == "time_mismatch")
    assert diagnostic["request_recurrence_id"] is None
    assert diagnostic["metadata_time_context"]["start"]["date_time"] == "2026-10-05T11:00:00"
    assert diagnostic["event_id"] == "rest-event"
    assert "private description" not in str(snapshot)
    assert "private password" not in str(snapshot)


def test_duplicate_recurring_candidates_do_not_repeat_definitive_access_denials():
    rid = "2026-10-05T09:00:00"
    item = metadata(rid=rid)
    rest = FakeREST(busy_items=[busy(rid=rid)], event_items=[item] * 10, details=ApiError(403, "HTTP 403"))
    snapshot = run(rest, config(detail_access_limit=1))
    assert len([call for call in rest.calls if call[0] == "event"]) == 1
    assert snapshot["coverage"]["metadata_search"]["detail_requests"] == 1
    assert snapshot["events"][0]["people_expected"] is None


def test_duplicate_recurring_candidates_probe_transient_failure_once_per_phase():
    rid = "2026-10-05T09:00:00"
    item = metadata(rid=rid)
    rest = FakeREST(busy_items=[busy(rid=rid)], event_items=[item] * 10, details=ApiError(503, "HTTP 503"))
    snapshot = run(rest, config(detail_access_limit=1))
    # One organizer probe, one enrichment retry; transient failures are not cached.
    assert len([call for call in rest.calls if call[0] == "event"]) == 2
    assert snapshot["coverage"]["metadata_search"]["detail_requests"] == 2
    assert snapshot["events"][0]["people_expected"] is None


def test_metadata_context_is_not_reused_for_another_failed_request():
    rid = "2026-10-05T09:00:00"
    wrong_occurrence = metadata(rid="2026-10-06T09:00:00")
    def detail(event_id, occurrence):
        if occurrence is None:
            raise ApiError(404, "HTTP 404")
        return wrong_occurrence
    rest = FakeREST(busy_items=[busy(rid=rid)], event_items=[], overrides={("event", ANNA.email): detail})
    snapshot = run(rest)
    failures = [item for item in snapshot["warnings"] if item["stage"] == "rest_event_details"]
    assert failures[0]["metadata_time_context"]["recurrence_id"] == "2026-10-06T09:00:00"
    assert failures[1]["request_recurrence_id"] is None
    assert failures[1]["metadata_time_context"] is None


def test_conflicting_organizers_stay_unknown_even_after_third_matching_copy():
    settings = config()
    record = busy_record(busy(), ROOM, settings)
    a = enrich_record(record, metadata(), [], settings)
    b = deepcopy(a)
    b["organizer"] = BORIS.email
    result, issues = deduplicate_rest([a, b, a])
    event = result[0]
    assert event["organizer"] == "(не указан)"
    assert event["people_expected"] is None
    assert event["organizer_conflict"] and event["data_conflict"]
    assert event["rest_organizer_observations"] == [ANNA.email, BORIS.email]
    assert [issue["category"] for issue in issues] == ["conflicting_organizers"]


def test_malformed_role_does_not_crash_otherwise_valid_metadata_collection():
    rest = FakeREST(event_items=[{**metadata(), "relation_type": {}}])
    snapshot = run(rest)
    assert snapshot["events"][0]["rest_event_id"] == "rest-event"
    assert snapshot["events"][0]["organizer"] == ANNA.email
    assert snapshot["events"][0]["people_expected"] == 3
    assert snapshot["coverage"]["metadata_search"]["checked_users"] == 2
