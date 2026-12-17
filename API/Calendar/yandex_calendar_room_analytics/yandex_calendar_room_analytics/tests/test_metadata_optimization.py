"""Bounded REST search retains canonical data, fallback and conflicting evidence."""
from collections import defaultdict
from copy import deepcopy
import math

from room_analytics.clients import User
from room_analytics.api_collection import enrich, metadata_candidates
from room_analytics.rest_events import busy_record
from room_analytics.transport import ApiError
from api_fixtures import ANNA, BORIS, ROOM, USERS, FakeREST, busy, config, metadata


def observations(settings, *items):
    return [busy_record(item, ROOM, settings) for item in (items or (busy(),))]


def search(rest, users=USERS, items=None, settings=None, **options):
    settings = settings or config()
    records = observations(settings, *(items or [busy()]))
    warnings = []
    candidates = metadata_candidates(settings, users, rest, records, warnings, **options)
    return settings, records, candidates, warnings


def test_832_users_and_755_events_of_one_organizer_need_16_lists_not_13312():
    settings = config()
    users = [ANNA] + [User(str(index + 10), f"user-{index}@example.com") for index in range(831)]
    items = [busy(event_id=f"event-{index:04d}") for index in range(755)]
    class BulkREST(FakeREST):
        def events(self, user, start, end, event_ids):
            assert user == ANNA
            assert 0 < len(event_ids) <= 50
            self.calls.append(("events", user.email, tuple(event_ids)))
            return [metadata(event_id=value, uid="uid-" + value) for value in event_ids]
    rest = BulkREST()
    _, records, candidates, warnings = search(rest, users, items, settings)
    assert len(records) == len(candidates) == 755
    assert len(rest.calls) == math.ceil(755 / 50) == 16
    assert candidates.stats == {"strategy": "canonical_organizer", "users_total": 832,
                                "checked_users": 1, "list_requests": 16, "exact_probes": 0,
                                "remaining_ids": 0}
    assert not warnings


def test_next_user_gets_only_missing_event_ids():
    second = {**metadata(event_id="second", uid="second-uid"), "organizer": BORIS.email}
    rest = FakeREST(event_items=[], overrides={
        ("events", ANNA.email): [metadata()], ("events", BORIS.email): [second]})
    _, _, candidates, _ = search(rest, items=[busy(), busy(event_id="second")])
    calls = [call for call in rest.calls if call[0] == "events"]
    assert calls[0][2][2] == ["rest-event", "second"]
    assert calls[1][2][2] == ["second"]
    assert candidates.stats["remaining_ids"] == 0


def test_attendee_hint_prioritizes_organizer_without_accepting_attendee_copy():
    reader = User("10", "reader@example.com")
    unrelated = User("11", "unrelated@example.com")
    attendee = {**metadata(summary="Attendee copy", sequence=99), "organizer": BORIS.email,
                "relation_type": "ATTENDEE"}
    organizer = {**metadata(summary="Organizer copy", sequence=1), "organizer": BORIS.email,
                 "relation_type": "ORGANIZER"}
    rest = FakeREST(event_items=[], overrides={
        ("events", reader.email): [attendee], ("events", BORIS.email): [organizer]})
    users = [reader, unrelated, BORIS]
    settings, records, candidates, warnings = search(rest, users)
    assert [call[1] for call in rest.calls if call[0] == "events"] == [reader.email, BORIS.email]
    result = enrich(settings, users, rest, records, candidates, warnings, [])
    assert result[0]["summary"] == "Organizer copy"
    assert result[0]["rest_source_user"] == BORIS.email


def test_attendee_only_copy_keeps_all_users_and_prefers_newest_readable_metadata():
    external = "external@example.org"
    rest = FakeREST(overrides={
        ("events", ANNA.email): [{**metadata(summary="Old", sequence=1), "organizer": external}],
        ("events", BORIS.email): [{**metadata(summary="New", sequence=2), "organizer": external}]})
    settings, records, candidates, warnings = search(rest)
    assert candidates.stats["checked_users"] == 2
    assert candidates.stats["remaining_ids"] == 1
    result = enrich(settings, USERS, rest, records, candidates, warnings, [])
    assert result[0]["summary"] == "New"


def test_ambiguous_directory_alias_does_not_establish_canonical_organizer():
    alias = "shared@example.com"
    users = [User("1", ANNA.email, (alias,)), User("2", BORIS.email, (alias,))]
    rest = FakeREST(event_items=[{**metadata(), "organizer": alias}])
    _, _, candidates, _ = search(rest, users)
    assert candidates.stats["checked_users"] == 2
    assert candidates.stats["remaining_ids"] == 1


def test_conflicting_busy_variants_keep_search_and_unknown_variant():
    shifted = busy(start="2026-10-05T11:00:00", end="2026-10-05T12:00:00")
    rest = FakeREST()
    settings, records, candidates, warnings = search(rest, items=[busy(), shifted])
    assert candidates.stats["checked_users"] == 2
    assert candidates.stats["remaining_ids"] == 1
    issues = []
    result = enrich(settings, USERS, rest, records, candidates, warnings, issues)
    assert len(result) == 2
    assert result[0]["people_expected"] == 3
    assert result[1]["people_expected"] is None
    assert result[1]["start"] == records[1]["start"]
    assert any(issue["stage"] == "rest_event_details" for issue in issues)


def test_exact_recurrence_is_verified_before_stop_and_success_reused_by_enrich():
    rid = "2026-10-05T09:00:00"
    item = metadata(rid=rid)
    rest = FakeREST(event_items=[item], details={"rest-event": item})
    settings, records, candidates, warnings = search(rest, items=[busy(rid=rid)])
    assert candidates.stats["checked_users"] == 1
    result = enrich(settings, USERS, rest, records, candidates, warnings, [])
    assert result[0]["identity_recurrence_id"] == "2026-10-05T06:00:00+00:00"
    assert len([call for call in rest.calls if call[0] == "event"]) == 1
    assert len([call for call in rest.calls if call[0] == "participants"]) == 1


def test_failed_exact_probe_is_not_cached_or_used_for_early_stop():
    rid = "2026-10-05T09:00:00"
    item = metadata(rid=rid)
    calls = []
    def flaky(*args):
        calls.append(True)
        if len(calls) == 1:
            raise ApiError(503, "HTTP 503")
        return item
    rest = FakeREST(event_items=[item], overrides={("event", ANNA.email): flaky})
    settings, records, candidates, warnings = search(rest, items=[busy(rid=rid)])
    assert candidates.stats["checked_users"] == 2
    assert candidates.stats["remaining_ids"] == 1
    result = enrich(settings, USERS, rest, records, candidates, warnings, [])
    assert len(calls) == 2
    assert result[0]["people_expected"] == 3


def test_participants_failure_never_falls_back_to_unrelated_employee_skipped_by_search():
    rest = FakeREST(overrides={("participants", ANNA.email): ApiError(403, "HTTP 403")})
    settings, records, candidates, warnings = search(rest)
    assert candidates.stats["checked_users"] == 1
    result = enrich(settings, USERS, rest, records, candidates, warnings, [])
    assert [call[1] for call in rest.calls if call[0] == "events"] == [ANNA.email]
    assert [call[1] for call in rest.calls if call[0] == "participants"] == [ANNA.email]
    assert result[0]["people_expected"] is None


def test_semantically_invalid_participants_continue_to_other_readers():
    rest = FakeREST(overrides={("participants", ANNA.email): [{"email": "malformed"}]})
    # BORIS is the explicitly configured fallback context, not an arbitrary
    # employee appended after all known readers have failed.
    settings, records, candidates, warnings = search(rest, settings=config(rest_user_email=BORIS.email))
    result = enrich(settings, USERS, rest, records, candidates, warnings, [])
    assert result[0]["participation_complete"] is True
    assert result[0]["people_expected"] == 3
    assert [call[1] for call in rest.calls if call[0] == "participants"] == [ANNA.email, BORIS.email]


def test_same_event_observed_in_multiple_rooms_reuses_successful_participants():
    rest = FakeREST()
    settings, records, candidates, warnings = search(rest)
    other_room = deepcopy(records[0])
    other_room["rooms"] = {"another@example.com": other_room["rooms"].pop(ROOM)}
    result = enrich(settings, USERS, rest, records + [other_room], candidates, warnings, [])
    assert len(result) == 2
    assert all(value["people_expected"] == 3 for value in result)
    assert len([call for call in rest.calls if call[0] == "participants"]) == 1


def test_all_period_windows_of_current_organizer_finish_before_early_stop():
    settings = config(end="2026-10-07", query_chunk_days=1)
    calls = []
    def listing(start, end, ids):
        calls.append(start.day)
        return [metadata(sequence=start.day, summary=f"Version {start.day}")]
    rest = FakeREST(overrides={("events", ANNA.email): listing})
    _, records, candidates, warnings = search(rest, settings=settings)
    result = enrich(settings, USERS, rest, records, candidates, warnings, [])
    assert calls == [5, 6]
    assert candidates.stats["checked_users"] == 1
    assert result[0]["summary"] == "Version 6"
