import copy
import csv
import json

import pytest

from legacy_fixtures import demo_snapshot
from room_analytics.exports import rest_light_snapshot, rest_metrics, safe_csv_value
from room_analytics.analytics import compute
from room_analytics.config import from_dict
from room_analytics.report import write_report


def read_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle, delimiter=";"))


def rest_snapshot():
    snapshot = demo_snapshot()
    snapshot.update(backend="rest", schema_version=2)
    snapshot["settings"].update(start="2026-10-05T00:00:00+03:00", end="2026-10-07T00:00:00+03:00")
    events = []
    for index, (start, end) in enumerate([
        ("2026-10-05T08:00:00+03:00", "2026-10-05T11:00:00+03:00"),
        ("2026-10-05T10:00:00+03:00", "2026-10-05T12:00:00+03:00"),
        ("2026-10-06T17:00:00+03:00", "2026-10-06T19:00:00+03:00"),
    ]):
        event = copy.deepcopy(snapshot["events"][0])
        event.update(start=start, end=end, uid=f"uid-{index}", rest_event_id=f"rest-{index}",
                     rest_recurrence_id=None, summary="Встреча № " + str(index), organizer="anna@example.com",
                     sources=["rest_freebusy", "rest_events", "rest_participants"],
                     participants_complete=True, participation_complete=True)
        event["rooms"] = {"room@example.com": {"status": "UNKNOWN", "match": "rest_freebusy", "included": None}}
        events.append(event)
    snapshot["events"] = events
    snapshot["rest_observations"] = copy.deepcopy(events)
    snapshot["coverage"].update(complete=False, occupancy_complete=True, enrichment_complete=True,
                                 reconciliation_complete=False,
                                 per_room={"room@example.com": {"room_id": "resolved-room-id"}})
    return snapshot


def test_csv_only_keeps_machine_data_and_no_html(tmp_path):
    snapshot = demo_snapshot()
    write_report(snapshot, tmp_path, formats=("csv",))
    assert {path.name for path in tmp_path.iterdir()} == {
        "snapshot.json", "metrics.json", "events.csv", "rooms.csv", "daily.csv"}
    assert (tmp_path / "events.csv").read_bytes().startswith(b"\xef\xbb\xbf")
    assert len(read_csv(tmp_path / "events.csv")) == len(snapshot["events"])
    assert read_csv(tmp_path / "rooms.csv")[0]["meeting_count"] == "9"
    assert len(read_csv(tmp_path / "daily.csv")) == 7


def test_both_formats_are_same_snapshot_metrics(tmp_path):
    snapshot = demo_snapshot()
    write_report(snapshot, tmp_path, formats=("html", "csv"))
    assert (tmp_path / "report.html").exists()
    room = read_csv(tmp_path / "rooms.csv")[0]
    metric = json.loads((tmp_path / "metrics.json").read_text())["rooms"][0]
    assert float(room["busy_hours"]) == metric["busy_hours"] == 19
    assert json.loads((tmp_path / "snapshot.json").read_text()) == snapshot


@pytest.mark.parametrize("value", [
    "=SUM(A1:A2)", "+SUM(A1:A2)", "-1+2", "@SUM(A1:A2)", " \t=1", "\r\n+1", "\x00\ufeff@SUM(1)",
])
def test_formula_text_is_neutralized_after_leading_controls(value):
    assert safe_csv_value(value) == "'" + value


@pytest.mark.parametrize("value", ["Встреча", "user@example.com", "2026-10-05", 0, -3, 1.5])
def test_regular_text_and_numbers_not_changed(value):
    assert safe_csv_value(value) == value


def test_csv_quotes_unicode_newlines_delimiter_and_unknown_numbers(tmp_path):
    snapshot = rest_snapshot()
    event = snapshot["events"][0]
    event.update(summary='Обзор; "Этап 1"\nОбсуждение', people_expected=None, people_invited=None,
                 people_accepted=None, organizer="(не указан)", participants_complete=False)
    write_report(snapshot, tmp_path, formats=("csv",))
    row = read_csv(tmp_path / "events.csv")[0]
    assert row["summary"] == event["summary"]
    assert row["people_expected"] == row["people_invited"] == row["people_accepted"] == ""
    assert row["organizer"] == "" and row["organizer_available"] == "false"
    assert row["participants_complete"] == "false"
    assert row["included"] == "unknown" and row["policy_verified"] == "false"
    assert row["room_status"] == "UNKNOWN"
    assert row["room_id"] == "resolved-room-id"
    assert row["duration_minutes"] == "180.0"


def test_formula_text_neutralized_in_actual_export_only(tmp_path):
    snapshot = rest_snapshot()
    snapshot["events"][0]["summary"] = "\t=HYPERLINK(1)"
    write_report(snapshot, tmp_path, formats=("csv",))
    assert read_csv(tmp_path / "events.csv")[0]["summary"] == "'\t=HYPERLINK(1)"
    light = json.loads((tmp_path / "rest-light.json").read_text())
    assert light["event_sample"]["items"][0]["summary"] == "\t=HYPERLINK(1)"
    assert snapshot["events"][0]["summary"] == "\t=HYPERLINK(1)"


def test_csv_contains_each_room_including_excluded_memberships(tmp_path):
    snapshot = rest_snapshot()
    snapshot["settings"]["rooms"].append({"email": "another@example.com", "name": "Другая"})
    snapshot["events"][0]["rooms"]["another@example.com"] = {
        "status": "DECLINED", "included": False, "match": "attendee"}
    write_report(snapshot, tmp_path, formats=("csv",))
    rows = read_csv(tmp_path / "events.csv")
    assert len(rows) == 4
    excluded = next(row for row in rows if row["room_email"] == "another@example.com")
    assert excluded["included"] == "false" and excluded["room_status"] == "DECLINED"
    assert excluded["uid"] == snapshot["events"][0]["uid"]


def test_rest_busy_metrics_union_and_clip_without_policy_false_zero(tmp_path):
    write_report(rest_snapshot(), tmp_path, formats=("csv",))
    room = read_csv(tmp_path / "rooms.csv")[0]
    assert float(room["rest_busy_hours"]) == 4
    assert float(room["rest_busy_utilization_percent"]) == pytest.approx(100 * 4 / 18)
    assert room["occupancy_basis"] == "calendar_free_busy" and room["policy_verified"] == "false"
    assert room["usage_percent"] == ""  # The separate inclusion policy is unverified.
    days = read_csv(tmp_path / "daily.csv")
    assert [float(row["rest_busy_hours"]) for row in days] == [3, 1]


def test_rest_busy_incomplete_coverage_has_bounds_and_no_exact_percent(tmp_path):
    snapshot = rest_snapshot()
    snapshot["coverage"]["per_room"]["room@example.com"]["occupancy_complete"] = False
    write_report(snapshot, tmp_path, formats=("csv",))
    room = read_csv(tmp_path / "rooms.csv")[0]
    assert room["rest_busy_utilization_percent"] == ""
    assert float(room["rest_busy_utilization_lower_bound"]) == pytest.approx(100 * 4 / 18)
    assert float(room["rest_busy_utilization_upper_bound"]) == 100
    assert room["rest_occupancy_complete"] == "false"


@pytest.mark.parametrize("start,end,excluded,extra,expected", [
    ("2026-10-05T12:00:00+03:00", "2026-10-07T15:00:00+03:00", ["2026-10-06"], [], [6, 0, 6]),
    ("2026-10-09T00:00:00+03:00", "2026-10-12T00:00:00+03:00", [], ["2026-10-10"], [9, 9, 0]),
])
def test_rest_all_day_observations_respect_period_and_work_calendar(
        tmp_path, start, end, excluded, extra, expected):
    snapshot = rest_snapshot()
    snapshot["settings"].update(start=start, end=end, excluded_dates=excluded, extra_work_dates=extra)
    snapshot["events"] = []
    snapshot["rest_observations"] = [{
        "rest_event_id": "all-day", "rest_recurrence_id": None,
        "start": "2026-10-01T00:00:00+03:00", "end": "2026-10-15T00:00:00+03:00",
        "all_day": True, "rooms": {"room@example.com": {"included": None}},
    }]
    write_report(snapshot, tmp_path, formats=("csv",))
    days = read_csv(tmp_path / "daily.csv")
    assert [float(row["rest_busy_hours"]) for row in days] == expected
    assert [float(row["capacity_hours"]) for row in days] == expected
    assert float(read_csv(tmp_path / "rooms.csv")[0]["rest_busy_utilization_percent"]) == 100
    assert all(row["rest_busy_utilization_percent"] == "" for row in days if float(row["capacity_hours"]) == 0)


def test_raw_rest_intervals_do_not_disappear_when_event_enrichment_differs(tmp_path):
    snapshot = rest_snapshot()
    snapshot["events"] = []
    write_report(snapshot, tmp_path, formats=("csv",))
    room = read_csv(tmp_path / "rooms.csv")[0]
    assert float(room["rest_busy_hours"]) == 4
    light = json.loads((tmp_path / "rest-light.json").read_text())
    assert light["event_sample"]["items"] == [] and light["totals"]["rest_busy_interval_room_rows"] == 3


def test_light_is_versioned_projection_and_does_not_change_source(tmp_path):
    snapshot = rest_snapshot()
    snapshot["settings"]["room_selection"] = "all"
    snapshot["events"][0].update(description="secret description", participants=[{"email": "private@example.org"}])
    snapshot["settings"]["token"] = "test-secret-not-a-real-token"
    original = copy.deepcopy(snapshot)
    write_report(snapshot, tmp_path)
    light = json.loads((tmp_path / "rest-light.json").read_text())
    serialized = json.dumps(light)
    assert light["schema"] == "yandex-room-analytics.rest-light" and light["schema_version"] == 3
    assert light["settings"]["room_selection"] == "all"
    assert light["event_sample"]["items"][0]["event_id"] == "rest-0"
    assert light["event_sample"]["items"][0]["ical_uid"] == "uid-0"
    assert light["event_sample"]["items"][0]["people_invited"] == snapshot["events"][0]["people_invited"]
    assert light["rooms"][0]["rest_busy_hours"] == 4
    assert light["busy_intervals_source"] == "rest_observations"
    assert "secret description" not in serialized and "private@example.org" not in serialized
    assert "test-secret-not-a-real-token" not in serialized
    assert snapshot == original


def test_inaccessible_details_remain_null_in_light(tmp_path):
    snapshot = rest_snapshot()
    snapshot["events"][0].update(summary="Недоступное событие", organizer="(не указан)",
                                 sources=["rest_freebusy"], people_invited=None, people_expected=None,
                                 people_accepted=None, participation_complete=False)
    write_report(snapshot, tmp_path)
    event = json.loads((tmp_path / "rest-light.json").read_text())["event_sample"]["items"][0]
    assert event["summary"] is None and event["summary_available"] is False
    assert event["organizer"] is None and event["organizer_available"] is False
    assert event["people_expected"] is None and event["participants_complete"] is False


def test_organizer_provenance_preserved_in_csv_and_light(tmp_path):
    snapshot = rest_snapshot()
    snapshot["events"][0]["organizer_basis"] = "authenticated_user_role"
    snapshot["events"][1]["organizer_basis"] = "event_field"
    write_report(snapshot, tmp_path, formats=("csv",))
    assert [row["organizer_basis"] for row in read_csv(tmp_path / "events.csv")] == [
        "authenticated_user_role", "event_field", ""]
    light = json.loads((tmp_path / "rest-light.json").read_text())
    assert [event["organizer_basis"] for event in light["event_sample"]["items"]] == [
        "authenticated_user_role", "event_field", None]


def test_empty_rest_observation_result_is_known_zero(tmp_path):
    snapshot = rest_snapshot()
    snapshot["events"] = snapshot["rest_observations"] = []
    write_report(snapshot, tmp_path, formats=("csv",))
    room = read_csv(tmp_path / "rooms.csv")[0]
    assert float(room["rest_busy_hours"]) == float(room["rest_busy_utilization_percent"]) == 0


def test_absent_rest_observations_without_evidence_is_unknown(tmp_path):
    snapshot = rest_snapshot()
    snapshot.pop("rest_observations")
    snapshot["events"] = []
    write_report(snapshot, tmp_path, formats=("csv",))
    room = read_csv(tmp_path / "rooms.csv")[0]
    assert room["rest_busy_hours"] == room["rest_busy_utilization_percent"] == ""
    assert room["rest_occupancy_complete"] == "false"


def test_rewrite_removes_only_stale_known_exports(tmp_path):
    (tmp_path / "notes.txt").write_text("keep")
    write_report(rest_snapshot(), tmp_path, formats=("html", "csv"))
    write_report(demo_snapshot(), tmp_path, formats=("csv",))
    assert not (tmp_path / "report.html").exists() and not (tmp_path / "rest-light.json").exists()
    write_report(demo_snapshot(), tmp_path, formats=("html",))
    assert not any((tmp_path / name).exists() for name in ("events.csv", "rooms.csv", "daily.csv"))
    assert (tmp_path / "report.html").exists() and (tmp_path / "notes.txt").read_text() == "keep"


def test_invalid_format_does_not_create_output(tmp_path):
    with pytest.raises(ValueError, match="Форматы"):
        write_report(demo_snapshot(), tmp_path / "no-output", formats=("pdf",))
    assert not (tmp_path / "no-output").exists()


def get_rest_metrics(snapshot):
    settings = from_dict(snapshot["settings"])
    policy = compute(settings, snapshot["events"], coverage=snapshot["coverage"])
    return rest_metrics(snapshot, policy)


@pytest.mark.parametrize("backend", ["rest", "rest_no_employee"])
def test_rest_metrics_rank_observed_events_independently_of_policy(backend):
    snapshot = rest_snapshot()
    snapshot["backend"] = backend
    result = get_rest_metrics(snapshot)["room@example.com"]
    assert result["rest_meeting_count"] == 3
    assert result["rest_busy_hours"] == 4 and result["rest_overlap_hours"] == 1
    assert result["rest_organizers"] == [{"email": "anna@example.com", "meetings": 3}]
    assert result["rest_unknown_organizer_count"] == 0
    assert result["rest_busiest_dates"] == ["2026-10-05"]
    assert result["rest_status_now"] == "busy"


def test_rest_metrics_duplicate_variants_do_not_inflate_counts_or_overlap():
    snapshot = rest_snapshot()
    snapshot["events"] = snapshot["events"][:1]
    snapshot["rest_observations"] = copy.deepcopy(snapshot["events"])
    duplicate = copy.deepcopy(snapshot["rest_observations"][0])
    duplicate.update(start="2026-10-05T10:00:00+03:00", end="2026-10-05T12:00:00+03:00")
    snapshot["rest_observations"].extend([duplicate, copy.deepcopy(duplicate)])
    snapshot["events"].append(copy.deepcopy(snapshot["events"][0]))
    result = get_rest_metrics(snapshot)["room@example.com"]
    assert result["rest_meeting_count"] == 1 and result["rest_busy_hours"] == 3
    assert result["rest_overlap_hours"] == 0
    assert result["rest_organizers"] == [{"email": "anna@example.com", "meetings": 1}]
    assert result["daily"]["2026-10-05"]["rest_meeting_count_in_work_window"] == 1


def test_rest_organizer_ranking_ignores_unobserved_and_conflicting_details():
    snapshot = rest_snapshot()
    outside = copy.deepcopy(snapshot["events"][0])
    outside.update(rest_event_id="unobserved", organizer="outside@example.com")
    conflict = copy.deepcopy(snapshot["events"][0])
    conflict["organizer"] = "conflict@example.com"
    snapshot["events"].extend([outside, conflict])
    result = get_rest_metrics(snapshot)["room@example.com"]
    assert result["rest_meeting_count"] == 3
    assert result["rest_organizers"] == [{"email": "anna@example.com", "meetings": 2}]
    assert result["rest_unknown_organizer_count"] == 1


def alias_snapshot():
    snapshot = rest_snapshot()
    event = snapshot["events"][0]
    event.update(start="2026-10-05T09:00:00+03:00", end="2026-10-05T10:00:00+03:00",
                 identity_recurrence_id="single", rest_event_ids=["rest-0", "rest-alias"])
    snapshot["events"] = [event]
    first = copy.deepcopy(event)
    first.update(uid="rest:rest-0", sources=["rest_freebusy"], rest_recurrence_identity="single")
    first.pop("identity_recurrence_id")
    first.pop("rest_event_ids")
    second = copy.deepcopy(first)
    second.update(rest_event_id="rest-alias", uid="rest:rest-alias")
    snapshot["rest_observations"] = [first, second]
    return snapshot


def test_rest_alias_ids_share_verified_identity_without_inflating_count_ranking_or_overlap():
    from room_analytics.exports import busy_intervals
    from room_analytics.exports import primary_metrics
    snapshot = alias_snapshot()
    original = copy.deepcopy(snapshot)
    result = get_rest_metrics(snapshot)["room@example.com"]
    assert result["rest_meeting_count"] == 1
    assert result["rest_busy_hours"] == 1
    assert result["rest_overlap_hours"] == 0
    assert result["rest_organizers"] == [{"email": "anna@example.com", "meetings": 1}]
    assert result["rest_people_complete_meeting_count"] == 1
    assert result["daily"]["2026-10-05"]["rest_meeting_count_in_work_window"] == 1
    settings = from_dict(snapshot["settings"])
    policy = compute(settings, snapshot["events"], coverage=snapshot["coverage"])
    display = primary_metrics(snapshot, policy)[0]
    assert display["meeting_count"] == 1 and display["overlap_hours"] == 0
    assert display["top_organizers"] == [{"email": "anna@example.com", "meetings": 1}]
    assert len(busy_intervals(snapshot)[0]) == 2
    assert snapshot == original


def test_rest_alias_identity_accepts_equal_instants_with_different_offsets():
    snapshot = alias_snapshot()
    snapshot["rest_observations"][1].update(start="2026-10-05T06:00:00Z", end="2026-10-05T07:00:00Z")
    result = get_rest_metrics(snapshot)["room@example.com"]
    assert result["rest_meeting_count"] == 1 and result["rest_overlap_hours"] == 0


def test_rest_aliases_match_normalized_recurrence_even_if_raw_ids_have_different_spelling():
    snapshot = alias_snapshot()
    event = snapshot["events"][0]
    event.update(rest_recurrence_id="2026-10-05T09:00:00", identity_recurrence_id="2026-10-05T06:00:00+00:00")
    for item in snapshot["rest_observations"]:
        item["rest_recurrence_identity"] = "2026-10-05T06:00:00+00:00"
    snapshot["rest_observations"][0]["rest_recurrence_id"] = "2026-10-05T09:00:00"
    snapshot["rest_observations"][1]["rest_recurrence_id"] = "2026-10-05T06:00:00Z"
    result = get_rest_metrics(snapshot)["room@example.com"]
    assert result["rest_meeting_count"] == 1 and result["rest_unknown_organizer_count"] == 0


def test_different_time_variants_of_aliases_are_preserved_without_cross_id_dedup():
    snapshot = alias_snapshot()
    snapshot["rest_observations"][1].update(start="2026-10-05T09:30:00+03:00",
                                           end="2026-10-05T10:30:00+03:00")
    original = copy.deepcopy(snapshot)
    result = get_rest_metrics(snapshot)["room@example.com"]
    assert result["rest_meeting_count"] == 2
    assert result["rest_busy_hours"] == 1.5 and result["rest_overlap_hours"] == 0.5
    assert result["rest_unknown_organizer_count"] == 1
    assert snapshot == original


def test_same_interval_is_not_enough_when_verified_uids_differ():
    snapshot = alias_snapshot()
    first = snapshot["events"][0]
    first.pop("rest_event_ids")
    second = copy.deepcopy(first)
    second.update(uid="different-ical-uid", rest_event_id="rest-alias")
    snapshot["events"].append(second)
    result = get_rest_metrics(snapshot)["room@example.com"]
    assert result["rest_meeting_count"] == 2 and result["rest_overlap_hours"] == 1


def test_no_employee_unknown_uid_never_merges_distinct_ids_on_time_alone():
    snapshot = alias_snapshot()
    snapshot["backend"] = "rest_no_employee"
    snapshot["events"] = []
    result = get_rest_metrics(snapshot)["room@example.com"]
    assert result["rest_meeting_count"] == 2 and result["rest_overlap_hours"] == 1
    assert result["rest_unknown_organizer_count"] == 2


def test_light_keeps_collection_completion_and_requested_data_scope():
    snapshot = alias_snapshot()
    snapshot["backend"] = "rest_no_employee"
    snapshot["coverage"].update(collection_complete=True, enrichment_requested=False,
                                 employee_data_requested=False)
    settings = from_dict(snapshot["settings"])
    policy = compute(settings, snapshot["events"], coverage=snapshot["coverage"])
    light = rest_light_snapshot(snapshot, policy)
    assert light["coverage"]["collection_complete"] is True
    assert light["coverage"]["enrichment_requested"] is False
    assert light["coverage"]["employee_data_requested"] is False


def test_office_identity_available_in_all_csv_tables(tmp_path):
    snapshot = rest_snapshot()
    snapshot["settings"]["rooms"][0].update(office_id="office-id", office_name="Москва")
    write_report(snapshot, tmp_path, formats=("csv",))
    for name in ("events.csv", "rooms.csv", "daily.csv"):
        rows = read_csv(tmp_path / name)
        assert all(row["office_id"] == "office-id" and row["office_name"] == "Москва" for row in rows)


def large_rest_snapshot(count=755, rooms=12):
    snapshot = rest_snapshot()
    snapshot["settings"]["rooms"] = [
        {"email": f"room-{index}@example.com", "name": f"Переговорка {index}", "room_id": f"room-{index}"}
        for index in range(rooms)]
    template = snapshot["events"][0]
    snapshot["events"] = []
    for index in range(count):
        event = copy.deepcopy(template)
        event.update(uid=f"uid-{index}", rest_event_id=f"rest-{index}", summary=f"Тестовое событие {index}")
        event["rooms"] = {f"room-{index % rooms}@example.com": {"included": None, "match": "rest_freebusy", "status": "UNKNOWN"}}
        snapshot["events"].append(event)
    snapshot["rest_observations"] = copy.deepcopy(snapshot["events"])
    return snapshot


def test_light_large_run_is_bounded_sample_without_duplicated_datasets():
    snapshot = large_rest_snapshot()
    metrics = compute(from_dict(snapshot["settings"]), snapshot["events"], coverage=snapshot["coverage"])
    light = rest_light_snapshot(snapshot, metrics)
    sample = light["event_sample"]
    assert light["totals"]["event_records"] == 755 and light["totals"]["rooms"] == 12
    assert len(light["rooms"]) == 12
    assert sample["is_sample"] is True and sample["truncated"] is True
    assert sample["sampled_rooms"] == 10 and sample["returned_rows"] == 30
    assert sample["omitted_rows"] == 725
    assert "events" not in light and "busy_intervals" not in light and "per_room" not in light["coverage"]
    assert all("daily" not in room and "rest_organizers" not in room for room in light["rooms"])
    assert light["full_data"]["snapshot"] == "snapshot.json"
    assert len(json.dumps(light, ensure_ascii=False, indent=2).encode()) < 100 * 1024


def test_light_long_summary_is_explicitly_truncated_without_modifying_full_data():
    snapshot = rest_snapshot()
    snapshot["events"][0]["summary"] = "Название " * 10000
    original = copy.deepcopy(snapshot)
    metrics = compute(from_dict(snapshot["settings"]), snapshot["events"], coverage=snapshot["coverage"])
    light = rest_light_snapshot(snapshot, metrics)
    first = light["event_sample"]["items"][0]
    assert len(first["summary"]) == 241 and first["summary_truncated"] is True
    assert light["event_sample"]["summaries_truncated"] == 1 and light["event_sample"]["truncated"] is True
    assert snapshot == original


@pytest.mark.parametrize("backend", ["API_FULL", "API_NO_EMPLOYESS"])
def test_new_api_primary_csv_contains_occupancy_without_legacy_policy_columns(tmp_path, backend):
    snapshot = rest_snapshot()
    snapshot["backend"] = backend
    write_report(snapshot, tmp_path, formats=("csv",))
    room = read_csv(tmp_path / "rooms.csv")[0]
    assert float(room["busy_hours"]) == 4 and int(room["meeting_count"]) == 3
    assert float(room["usage_percent"]) == pytest.approx(100 * 4 / 18)
    assert json.loads(room["organizers"]) == [{"email": "anna@example.com", "meetings": 3}]
    event = read_csv(tmp_path / "events.csv")[0]
    assert event["event_id"] == "rest-0" and event["ical_uid"] == "uid-0"
    for row in (room, event, read_csv(tmp_path / "daily.csv")[0]):
        assert "included" not in row and "policy_verified" not in row and "reconciliation_complete" not in row
    assert "uid" not in event and event["internal_record_id"] == "uid-0"
    assert [float(row["summed_meeting_hours"]) for row in read_csv(tmp_path / "daily.csv")] == [4, 1]


def test_new_api_light_distinguishes_server_id_and_unknown_optional_ical_uid(tmp_path):
    snapshot = rest_snapshot()
    snapshot["backend"] = "API_FULL"
    first = snapshot["events"][0]
    first.update(uid="rest:rest-0", ical_uid=None, uid_source="local_rest_event_id")
    write_report(snapshot, tmp_path, formats=("csv",))
    light = json.loads((tmp_path / "rest-light.json").read_text())
    event = light["event_sample"]["items"][0]
    assert light["schema_version"] == 3
    assert event["event_id"] == "rest-0" and event["ical_uid"] is None
    assert event["uid_source"] == "local_rest_event_id"
    assert event["summary"] == first["summary"] and event["people_invited"] == first["people_invited"]
    assert "uid" not in event and "internal_record_id" not in event and "included" not in event
    assert "policy_verified" not in light and "reconciliation_complete" not in light["coverage"]


def test_new_api_absent_enrichment_still_exports_all_busy_intervals(tmp_path):
    snapshot = rest_snapshot()
    snapshot["backend"] = "API_FULL"
    snapshot["events"] = []
    for raw in snapshot["rest_observations"]:
        raw.update(uid="rest:" + raw["rest_event_id"], ical_uid=None, uid_source="local_rest_event_id",
                   summary="Недоступное событие", organizer=None, people_invited=None, people_expected=None,
                   people_accepted=None, sources=["rest_freebusy"])
    write_report(snapshot, tmp_path, formats=("csv",))
    rows = read_csv(tmp_path / "events.csv")
    assert len(rows) == 3 and {row["event_id"] for row in rows} == {"rest-0", "rest-1", "rest-2"}
    assert all(row["ical_uid"] == "" and row["people_invited"] == "" for row in rows)
    metrics = json.loads((tmp_path / "metrics.json").read_text())
    assert len(metrics["rooms"][0]["events"]) == 3 and metrics["rooms"][0]["busy_hours"] == 4


def test_new_api_distinct_server_ids_do_not_merge_on_optional_ical_uid():
    snapshot = alias_snapshot()
    snapshot["backend"] = "API_FULL"
    result = get_rest_metrics(snapshot)["room@example.com"]
    assert result["rest_meeting_count"] == 2
    assert result["rest_busy_hours"] == 1 and result["rest_overlap_hours"] == 1


def test_new_api_missing_ical_uid_does_not_reduce_organizer_or_people_metrics():
    snapshot = rest_snapshot()
    snapshot["backend"] = "API_FULL"
    for event in snapshot["events"]:
        event.update(uid="rest:" + event["rest_event_id"], ical_uid=None, uid_source="local_rest_event_id")
    result = get_rest_metrics(snapshot)["room@example.com"]
    assert result["rest_unknown_organizer_count"] == 0
    assert result["rest_people_complete_meeting_count"] == 3


def test_new_api_verified_singleton_with_busy_recurrence_alias_keeps_details(tmp_path):
    snapshot = rest_snapshot()
    snapshot["backend"] = "API_FULL"
    snapshot["events"] = snapshot["events"][:1]
    snapshot["rest_observations"] = snapshot["rest_observations"][:1]
    for event in (snapshot["events"][0], snapshot["rest_observations"][0]):
        event.update(rest_recurrence_id="2026-10-05T08:00:00",
                     rest_recurrence_identity="2026-10-05T05:00:00+00:00",
                     uid="rest:rest-0", ical_uid=None, uid_source="local_rest_event_id")
    snapshot["events"][0].update(identity_recurrence_id="single", metadata_recurrence_id=None,
                                 recurrence_match_basis="single_event_verified_by_id_and_interval")
    snapshot["rest_observations"][0].update(sources=["rest_freebusy"], organizer=None, summary="Недоступное событие")
    write_report(snapshot, tmp_path, formats=("csv",))
    row = read_csv(tmp_path / "events.csv")[0]
    assert row["organizer"] == "anna@example.com" and row["summary"] == "Встреча № 0"
    metrics = json.loads((tmp_path / "metrics.json").read_text())
    assert metrics["rooms"][0]["organizers"] == [{"email": "anna@example.com", "meetings": 1}]
