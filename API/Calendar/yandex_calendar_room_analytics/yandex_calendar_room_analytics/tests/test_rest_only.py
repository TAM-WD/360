"""REST-only collection retains both useful details and explicit limitations."""
import logging
from datetime import datetime

import pytest

from room_analytics.analytics import compute
from room_analytics.rest_only import collect_rest
from room_analytics.transport import ApiError
from api_fixtures import (ANNA, BORIS, ROOM, USERS, FakeDirectory, FakeREST,
                         busy, config, metadata)


def run(rest=None, settings=None):
    settings = settings or config(backend="API_FULL")
    result = collect_rest(settings, USERS, rest or FakeREST(), FakeDirectory())
    return result, compute(settings, result["events"], coverage=result["coverage"],
                           now=datetime(2026, 10, 5, 9, 30, tzinfo=settings.zone))[0]


def test_rest_only_never_uses_caldav_and_retains_rich_event_details(monkeypatch):
    rest = FakeREST()
    snapshot, metrics = run(rest)
    assert {call[0] for call in rest.calls} <= {"rooms", "busy", "events", "event", "participants"}
    assert len(snapshot["events"]) == 1
    event = snapshot["events"][0]
    assert event["summary"] == "Встреча"
    assert event["organizer"] == ANNA.email
    assert event["people_expected"] == 3
    assert event["people_accepted"] == 2
    assert event["rooms"][ROOM] == {"match": "rest_freebusy", "status": "UNKNOWN", "included": None}
    assert snapshot["coverage"]["collection_complete"] is True
    assert snapshot["coverage"]["occupancy_complete"] is True
    assert snapshot["coverage"]["enrichment_complete"] is True
    assert snapshot["coverage"]["complete"] is True
    assert "policy_verified" not in snapshot["coverage"]
    assert "reconciliation_complete" not in snapshot["coverage"]
    assert "comparison" not in snapshot
    assert not snapshot["warnings"]
    assert metrics["meeting_count"] == 0
    assert metrics["unknown_meeting_count"] == 1
    assert metrics["usage_percent"] is None
    assert metrics["usage_percent_upper_bound"] == pytest.approx(100 / 9)
    assert metrics["uncertain_hours"] == 1
    observation = snapshot["rest_observations"][0]
    assert observation["rest_event_id"] == event["rest_event_id"]
    assert observation["start"] == event["start"]
    assert observation["end"] == event["end"]
    assert observation["summary"] == "Недоступное событие"
    assert "rest_events" not in observation["sources"]


def test_rest_private_events_can_be_enriched_from_another_employee():
    rest = FakeREST(overrides={("events", ANNA.email): ApiError(403, "HTTP 403")})
    snapshot, _ = run(rest)
    assert snapshot["events"][0]["rest_source_user"] == BORIS.email
    assert snapshot["events"][0]["people_expected"] == 3
    assert snapshot["coverage"]["collection_complete"] is True


def test_unavailable_metadata_preserves_raw_busy_and_does_not_make_up_people():
    rest = FakeREST(event_items=ApiError(403, "HTTP 403"), details=ApiError(403, "HTTP 403"))
    snapshot, metrics = run(rest)
    assert len(snapshot["rest_observations"]) == len(snapshot["events"]) == 1
    assert snapshot["events"][0]["people_expected"] is None
    assert snapshot["events"][0]["organizer"] == "(не указан)"
    assert snapshot["coverage"]["occupancy_complete"] is True
    assert snapshot["coverage"]["enrichment_complete"] is False
    assert snapshot["coverage"]["collection_complete"] is False
    assert metrics["uncertain_hours"] == 1
    assert any(item["stage"] == "rest_event_details" for item in snapshot["issues"])


def test_participants_failure_is_not_reported_as_zero_people():
    snapshot, _ = run(FakeREST(participant_items=ApiError(403, "HTTP 403")))
    assert snapshot["events"][0]["people_expected"] is None
    assert snapshot["coverage"]["enrichment_complete"] is False
    assert snapshot["coverage"]["collection_complete"] is False
    assert any(item["stage"] == "rest_participants" for item in snapshot["warnings"])


def test_room_failure_is_incomplete_instead_of_an_empty_calendar():
    snapshot, metrics = run(FakeREST(busy_items=ApiError(503, "HTTP 503")))
    assert not snapshot["events"]
    assert snapshot["coverage"]["occupancy_complete"] is False
    assert snapshot["coverage"]["collection_complete"] is False
    assert metrics["usage_percent"] is None
    assert metrics["usage_percent_upper_bound"] == 100


def test_empty_successful_busy_is_distinguished_from_failed_busy():
    snapshot, metrics = run(FakeREST(busy_items=[]))
    assert not snapshot["events"]
    assert snapshot["coverage"]["collection_complete"] is True
    assert snapshot["coverage"]["complete"] is True
    assert metrics["usage_percent"] == 0


def test_rest_progress_covers_batches_and_enrichment(caplog):
    caplog.set_level(logging.INFO)
    run()
    output = caplog.text
    assert "занятость комнаты 1/1; период 1/1" in output
    assert "детали сотрудника 1/2; пакет 1/1; период 1/1" in output
    assert "проверены события сотрудника 1/2" in output
    assert "checked_users=1/2; list_requests=1; exact_probes=0; remaining_ids=0" in output
    assert "обогащение события 1/1" in output
    assert "участники события 1/1" in output
    assert "сбор завершён" in output


def test_rest_exact_fallback_logs_progress_and_never_tries_unknown_users(caplog):
    caplog.set_level(logging.INFO)
    rest = FakeREST(event_items=[], overrides={("event", ANNA.email): ApiError(404, "HTTP 404")})
    snapshot, _ = run(rest)
    assert snapshot["events"][0]["people_expected"] is None
    assert [call[1] for call in rest.calls if call[0] == "event"] == [ANNA.email]
    assert "прямой запрос деталей 1/1; известный доступ 1/1; лимит=3" in caplog.text
    assert "category=not_found; status=404" in caplog.text


def test_different_server_ids_are_preserved_even_if_auxiliary_uid_is_the_same():
    rest = FakeREST(busy_items=[busy(event_id="copy-a"), busy(event_id="copy-b")],
                    event_items=[metadata(event_id="copy-a"), metadata(event_id="copy-b")])
    snapshot, metrics = run(rest)
    assert len(snapshot["rest_observations"]) == 2
    assert len(snapshot["events"]) == 2
    assert {event["rest_event_id"] for event in snapshot["events"]} == {"copy-a", "copy-b"}
    assert metrics["uncertain_hours"] == 1


def test_accepted_only_policy_is_never_assumed_by_rest():
    snapshot, _ = run(settings=config(backend="API_FULL", policy="accepted"))
    assert snapshot["events"][0]["rooms"][ROOM]["included"] is None
    assert "policy_verified" not in snapshot["coverage"]


@pytest.mark.parametrize("participants", [[], [{"email": BORIS.email, "decision": "ACCEPTED",
                                                "participation_type": "ATTENDEE"}]])
def test_unknown_organizer_does_not_make_an_incomplete_people_count_look_complete(participants):
    item = metadata()
    item["organizer"] = None
    snapshot, _ = run(FakeREST(event_items=[item], participant_items=participants))
    event = snapshot["events"][0]
    assert event["people_expected"] is None
    assert event["people_invited"] is None
    assert event["participation_complete"] is False
    assert snapshot["coverage"]["enrichment_complete"] is False


@pytest.mark.parametrize("missing", [False, True])
def test_missing_organizer_can_use_authenticated_user_role_with_explicit_provenance(missing):
    organizer_view = metadata()
    organizer_view["relation_type"] = "ORGANIZER"
    if missing:
        organizer_view.pop("organizer")
    else:
        organizer_view["organizer"] = None
    attendee_view = metadata(summary="Older attendee copy")
    attendee_view["organizer"] = None
    attendee_view["relation_type"] = "ATTENDEE"
    rest = FakeREST(overrides={("events", ANNA.email): [organizer_view],
                               ("events", BORIS.email): [attendee_view]}, participant_items=[])
    snapshot, _ = run(rest)
    event = snapshot["events"][0]
    assert event["organizer"] == ANNA.email
    assert event["organizer_basis"] == "authenticated_user_role"
    assert event["people_expected"] == 1
    assert event["participation_complete"] is True
    assert snapshot["coverage"]["enrichment_complete"] is True


def test_explicit_organizer_email_is_not_replaced_by_source_role():
    item = metadata()
    item["organizer"] = "primary@example.com"
    item["relation_type"] = "ORGANIZER"
    snapshot, _ = run(FakeREST(event_items=[item]))
    assert snapshot["events"][0]["organizer"] == "primary@example.com"
    assert snapshot["events"][0]["organizer_basis"] == "event_field"


def test_explicit_empty_organizer_is_not_replaced_by_source_role():
    item = metadata()
    item["organizer"] = ""
    item["relation_type"] = "ORGANIZER"
    snapshot, _ = run(FakeREST(event_items=[item], participant_items=[]))
    assert snapshot["events"][0]["organizer"] == "(не указан)"
    assert snapshot["events"][0]["organizer_basis"] is None
    assert snapshot["events"][0]["people_expected"] is None


def test_direct_details_fallback_recovers_organizer_from_its_authenticated_role():
    item = metadata()
    item["organizer"] = None
    item["relation_type"] = "ORGANIZER"
    snapshot, _ = run(FakeREST(event_items=[], details={"rest-event": item}, participant_items=[]))
    event = snapshot["events"][0]
    assert event["organizer"] == ANNA.email
    assert event["organizer_basis"] == "authenticated_user_role"
    assert event["people_expected"] == 1
