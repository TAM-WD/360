"""Offline regression tests; use only synthetic data and fake HTTP responses."""
import copy
import csv
from datetime import datetime, timedelta, timezone
import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
from urllib.parse import quote, quote_plus


SCRIPT = Path(__file__).resolve().parents[1] / "export_meetings.py"
SPEC = importlib.util.spec_from_file_location("meetings_export_under_test", SCRIPT)
exporter = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = exporter
SPEC.loader.exec_module(exporter)
UTC = timezone.utc


def at(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)


def event(start="2025-01-15T10:00:00Z", end="2025-01-15T11:00:00Z", **changes):
    result = {
        "event_id": "event-1", "relation_type": "ATTENDEE", "summary": "Обсуждение",
        "start": start if isinstance(start, dict) else {"date_time": start, "time_zone": "UTC"},
        "end": end if isinstance(end, dict) else {"date_time": end, "time_zone": "UTC"},
    }
    result.update(changes)
    return result


def join(when="2025-01-15T10:00:00Z", **changes):
    nested = {
        "type": exporter.JOIN_TYPE, "uid": "123", "status": "Success",
        "occurred_at": when, "idempotency_id": "audit-1",
        "meta": {"conference_id": "conference-1", "conference_start": "1736935200000"},
    }
    nested.update(changes)
    return {"event": nested}


class PagedClient(exporter.ApiClient):
    def __init__(self, pages):
        self.label = "Fake API"
        self.responses = iter(pages)
        self.calls = []

    def get(self, path, params):
        self.calls.append((path, copy.deepcopy(params)))
        return next(self.responses)


class FakeResponse:
    def __init__(self, payload, status=200, headers=None):
        self.payload = payload
        self.status_code = status
        self.headers = headers or {}
        self.closed = False

    def json(self):
        return self.payload

    def close(self):
        self.closed = True


class FakeSession:
    def __init__(self, routes):
        self.routes = routes
        self.headers = {}
        self.calls = []
        self.closed = False

    def get(self, url, *, params, timeout, allow_redirects):
        self.calls.append({"method": "GET", "url": url, "params": copy.deepcopy(params),
                           "headers": dict(self.headers), "timeout": timeout,
                           "allow_redirects": allow_redirects})
        route = "calendar" if url.endswith("/calendar/events") else "audit"
        response = next(self.routes[route])
        return response if isinstance(response, FakeResponse) else FakeResponse(response)

    def post(self, url, *, data, timeout, allow_redirects):
        self.calls.append({"method": "POST", "url": url, "data": copy.deepcopy(data),
                           "headers": dict(self.headers), "timeout": timeout,
                           "allow_redirects": allow_redirects})
        response = next(self.routes["oauth"])
        return response if isinstance(response, FakeResponse) else FakeResponse(response)

    def close(self):
        self.closed = True


class ExportTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.config = self.root / "config.toml"
        self.write_config()
        self.settings = exporter.load_settings(self.config, now=at("2026-01-01T00:00:00Z"))
        self.log_patch = patch.object(exporter, "log")
        self.mock_log = self.log_patch.start()
        self.addCleanup(self.log_patch.stop)

    def write_config(self, **overrides):
        values = {"org_id": "456", "user_uid": "123", "start_date": "2025-01-15",
                  "end_date": "2025-01-15", "timezone": "UTC", "tolerance_minutes": 0,
                  "output_dir": "reports"}
        values.update(overrides)
        self.config.write_text("\n".join(f"{key} = {json.dumps(value)}" for key, value in values.items()), encoding="utf-8")

    def test_inclusive_date_bounds_and_relative_output(self):
        self.assertEqual(self.settings.start, at("2025-01-15T00:00:00Z"))
        self.assertEqual(self.settings.end, at("2025-01-16T00:00:00Z"))
        self.assertEqual(self.settings.output_dir, self.root.resolve() / "reports")

    def test_timezone_date_bounds_handle_23_and_25_hour_days(self):
        for day, expected_hours in [("2025-03-30", 23), ("2025-10-26", 25)]:
            with self.subTest(day=day):
                self.write_config(start_date=day, end_date=day, timezone="Europe/Berlin")
                settings = exporter.load_settings(self.config, now=at("2026-01-01T00:00:00Z"))
                self.assertEqual(settings.end - settings.start, timedelta(hours=expected_hours))

    def test_future_end_is_clamped_to_current_time(self):
        self.write_config(end_date="2030-01-01")
        now = at("2025-01-15T15:15:00Z")
        self.assertEqual(exporter.load_settings(self.config, now=now).end, now)

    def test_empty_or_invalid_period_is_rejected(self):
        for changes in [{"start_date": "2025-01-16"}, {"end_date": "2024-01-15"},
                        {"start_date": "2025-02-30"}]:
            with self.subTest(changes=changes):
                self.write_config(**changes)
                with self.assertRaises(exporter.ExportError):
                    exporter.load_settings(self.config, now=at("2025-01-16T00:00:00Z"))

    def test_ambiguous_and_nonexistent_naive_calendar_time_is_rejected(self):
        for raw in ["2025-03-30T02:30:00", "2025-10-26T02:30:00"]:
            with self.subTest(raw=raw), self.assertRaises(exporter.ExportError):
                exporter.calendar_time({"date_time": raw, "time_zone": "Europe/Berlin"}, self.settings.report_zone)
        resolved, all_day = exporter.calendar_time(
            {"date_time": "2025-10-26T02:30:00+02:00", "time_zone": "Europe/Berlin"}, self.settings.report_zone)
        self.assertEqual(resolved, at("2025-10-26T00:30:00Z"))
        self.assertFalse(all_day)

    def test_intervals_are_half_open_and_use_configured_tolerance(self):
        meeting = exporter.parse_calendar_event(event(), self.settings)
        values = ["2025-01-15T09:55:00Z", "2025-01-15T09:59:59Z", "2025-01-15T10:00:00Z",
                  "2025-01-15T10:59:59Z", "2025-01-15T11:00:00Z", "2025-01-15T11:05:00Z"]
        raw = [join(value, idempotency_id=str(i)) for i, value in enumerate(values)]
        intervals = exporter.merge_intervals([meeting], timedelta())
        unmatched, stats = exporter.collect_joins(PagedClient([{"items": raw}]), self.settings, intervals)
        self.assertEqual([row["audit_event_id"] for row in unmatched], ["0", "1", "4", "5"])
        self.assertEqual(stats["matched_joins"], 2)
        padded = exporter.merge_intervals([meeting], timedelta(minutes=5))
        unmatched, _ = exporter.collect_joins(PagedClient([{"items": raw}]), self.settings, padded)
        self.assertEqual([row["audit_event_id"] for row in unmatched], ["5"])

    def test_overlapping_touching_and_nested_intervals_are_merged(self):
        fixtures = [event(), event("2025-01-15T10:30:00Z", "2025-01-15T12:00:00Z"),
                    event("2025-01-15T11:00:00Z", "2025-01-15T11:30:00Z"),
                    event("2025-01-15T12:00:00Z", "2025-01-15T13:00:00Z"),
                    event("2025-01-15T14:00:00Z", "2025-01-15T15:00:00Z")]
        meetings = [exporter.parse_calendar_event(raw, self.settings) for raw in reversed(fixtures)]
        self.assertEqual(exporter.merge_intervals(meetings, timedelta()), [
            (at("2025-01-15T10:00:00Z"), at("2025-01-15T13:00:00Z")),
            (at("2025-01-15T14:00:00Z"), at("2025-01-15T15:00:00Z"))])

    def test_all_day_events_do_not_mask_joins(self):
        meeting = exporter.parse_calendar_event(event(start={"date": "2025-01-15"}, end={"date": "2025-01-16"}), self.settings)
        self.assertTrue(meeting.all_day)
        self.assertEqual(meeting.row["start"], "2025-01-15")
        self.assertEqual(exporter.merge_intervals([meeting], timedelta(minutes=5)), [])
        unmatched, _ = exporter.collect_joins(PagedClient([{"items": [join()]}]), self.settings, [])
        self.assertEqual(len(unmatched), 1)

    def test_recurrences_stay_separate_and_exact_duplicates_are_removed(self):
        a = event(recurrence_id="2025-01-15T10:00:00Z", repetition={"frequency": "DAILY"})
        b = event("2025-01-16T10:00:00Z", "2025-01-16T11:00:00Z", recurrence_id="2025-01-16T10:00:00Z")
        client = PagedClient([{"items": [a, b], "iteration_key": "next"}, {"items": [a]}])
        results, stats = exporter.collect_calendar(client, self.settings)
        self.assertEqual(len(results), 2)
        self.assertEqual(stats["duplicates"], 1)
        self.assertNotEqual(results[0].row["recurrence_id"], results[1].row["recurrence_id"])
        self.assertIn("recurrenceId=", results[0].row["calendar_url"])
        self.assertEqual(client.calls[0][1]["include_declined_events"], "true")
        self.assertEqual(client.calls[0][1]["calendar_visibility"], "ALL")
        self.assertEqual(client.calls[1][1]["iteration_key"], "next")

    def test_conflicting_calendar_duplicate_or_unexpanded_series_fails(self):
        with self.assertRaises(exporter.ExportError):
            exporter.collect_calendar(PagedClient([{"items": [event(), event(summary="Изменено")]}]), self.settings)
        with self.assertRaises(exporter.ExportError):
            exporter.parse_calendar_event(event(repetition={"frequency": "DAILY"}), self.settings)

    def test_unrelated_calendar_events_do_not_mask_joins(self):
        client = PagedClient([{"items": [event(relation_type="NONE"), event(relation_type="SUBSCRIBER")]}])
        events, stats = exporter.collect_calendar(client, self.settings)
        self.assertEqual(events, [])
        self.assertEqual(stats["unrelated_or_subscribed"], 2)

    def test_nested_audit_filters_uid_type_status_and_period(self):
        cases = [join(uid="999"), join(type="telemost_conference.peer.left"), join(status="Error"),
                 join("2025-01-14T23:59:59Z"), join("2025-01-16T00:00:00Z")]
        for item in cases:
            with self.subTest(item=item):
                self.assertIsNone(exporter.parse_join(item, self.settings))
        self.assertIsNotNone(exporter.parse_join(join("2025-01-15T00:00:00Z", uid=123), self.settings))
        with self.assertRaises(exporter.ExportError):
            exporter.parse_join(join()["event"], self.settings)
        with self.assertRaises(exporter.ExportError):
            exporter.parse_join(join(status="Unknown"), self.settings)

    def test_conference_start_is_milliseconds_and_optional_fields_stay_empty(self):
        _, row = exporter.parse_join(join(), self.settings)
        self.assertEqual(row["conference_started_at"], "2025-01-15T10:00:00+00:00")
        _, row = exporter.parse_join(join(meta={}), self.settings)
        self.assertEqual(row["conference_started_at"], "")
        self.assertEqual(row["conference_id"], "")
        for value in [True, "not-a-date", "nan", "inf"]:
            with self.subTest(value=value), self.assertRaises(exporter.ExportError):
                exporter.parse_join(join(meta={"conference_start": value}), self.settings)

    def test_audit_idempotency_deduplication_does_not_merge_rejoins(self):
        a, b = join(), join("2025-01-15T10:01:00Z", idempotency_id="audit-2")
        client = PagedClient([{"items": [a], "iteration_key": "page2"}, {"items": [a, b]}])
        rows, stats = exporter.collect_joins(client, self.settings, [])
        self.assertEqual(len(rows), 2)
        self.assertEqual(stats["duplicates"], 1)
        self.assertEqual(stats["successful_joins"], 2)
        self.assertEqual(client.calls[0][0], "/auditlog/organizations/456/events")
        self.assertEqual(client.calls[0][1]["include_uids"], "123")
        self.assertEqual(client.calls[0][1]["types"], exporter.JOIN_TYPE)
        with self.assertRaises(exporter.ExportError):
            exporter.collect_joins(PagedClient([{"items": [a, join("2025-01-15T10:01:00Z")]}]), self.settings, [])

    def test_short_and_empty_pages_with_cursor_are_not_last_pages(self):
        client = PagedClient([{"items": [{"n": 1}], "iteration_key": "a"},
                              {"items": [], "iteration_key": "b"}, {"items": [{"n": 2}]}])
        self.assertEqual(list(client.pages("/fake", {"limit": 100})), [{"n": 1}, {"n": 2}])
        self.assertEqual(len(client.calls), 3)
        self.assertEqual([query.get("iteration_key") for _, query in client.calls], [None, "a", "b"])

    def test_invalid_or_repeated_cursors_fail_closed(self):
        for cursor in ["", None, 42, False]:
            with self.subTest(cursor=cursor), self.assertRaises(exporter.ExportError):
                list(PagedClient([{"items": [], "iteration_key": cursor}]).pages("/fake", {}))
        with self.assertRaises(exporter.ExportError):
            list(PagedClient([{"items": [], "iteration_key": "a"},
                               {"items": [], "iteration_key": "a"}]).pages("/fake", {}))

    def test_malformed_pagination_items_fail_closed(self):
        for payload in [{}, {"items": None}, {"items": {}}, {"items": ["bad"]}]:
            with self.subTest(payload=payload), self.assertRaises(exporter.ExportError):
                list(PagedClient([payload]).pages("/fake", {}))

    def test_csv_has_bom_semicolons_and_formula_protection(self):
        path = self.root / "out.csv"
        exporter.write_csv(path, ["name", "note"], [
            {"name": "=1+1", "note": "Русский; текст\nещё"},
            {"name": "  @SUM(1)", "note": "обычно"},
            {"name": "\tcmd", "note": "+123"}])
        self.assertTrue(path.read_bytes().startswith(b"\xef\xbb\xbf"))
        with path.open(encoding="utf-8-sig", newline="") as stream:
            rows = list(csv.DictReader(stream, delimiter=";"))
        self.assertEqual(rows[0], {"name": "'=1+1", "note": "Русский; текст\nещё"})
        self.assertEqual(rows[1]["name"], "'  @SUM(1)")
        self.assertEqual(rows[2], {"name": "'\tcmd", "note": "'+123"})

    def test_empty_csv_still_has_header(self):
        path = self.root / "empty.csv"
        exporter.write_csv(path, exporter.JOIN_FIELDS, [])
        with path.open(encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream, delimiter=";")
            self.assertEqual(reader.fieldnames, exporter.JOIN_FIELDS)
            self.assertEqual(list(reader), [])

    def test_numeric_identifiers_are_preserved_for_excel(self):
        self.assertEqual(exporter.csv_cell("1130000012345678"), "'1130000012345678")
        self.assertEqual(exporter.csv_cell("00123"), "'00123")
        self.assertEqual(exporter.csv_cell("123"), "123")
        self.assertEqual(exporter.csv_cell("0").lstrip("'"), "0")

    def test_bad_optional_containers_and_roles_raise_safe_errors(self):
        for raw in [event(relation_type=[]), event(conference=[]),
                    event(conference={"conference_data": {"connections": None}}),
                    event(conference={"conference_data": {"connections": {}}})]:
            with self.subTest(raw=raw), self.assertRaises(exporter.ExportError):
                exporter.parse_calendar_event(raw, self.settings)
        for meta in [[], 42, "unexpected"]:
            with self.subTest(meta=meta), self.assertRaises(exporter.ExportError):
                exporter.parse_join(join(meta=meta), self.settings)

    def test_dates_require_yyyy_mm_dd_format(self):
        for value in ["20250115", "2025-W03-3", "2025-1-15"]:
            with self.subTest(value=value), self.assertRaises(exporter.ExportError):
                self.write_config(start_date=value)
                exporter.load_settings(self.config, now=at("2026-01-01T00:00:00Z"))

    def test_conference_url_excludes_query_fragment_credentials_and_password(self):
        raw = event(conference={"conference_data": {"connections": [
            {"type": "VIDEO", "uri": "https://telemost.yandex.ru/j/123?password=secret#token", "password": "hidden"}]}})
        self.assertEqual(exporter.parse_calendar_event(raw, self.settings).row["conference_url"], "https://telemost.yandex.ru/j/123")
        raw["conference"]["conference_data"]["connections"][0]["uri"] = "https://name:secret@example.com/j/123"
        self.assertEqual(exporter.parse_calendar_event(raw, self.settings).row["conference_url"], "")

    def run_main_fake_http(self, calendar_pages, audit_pages, oauth_responses=None):
        if oauth_responses is None:
            oauth_responses = [{"access_token": "fake-exchanged-token", "expires_in": 3600}]
        routes = {"calendar": iter(calendar_pages), "audit": iter(audit_pages),
                  "oauth": iter(oauth_responses)}
        sessions = []

        def factory():
            session = FakeSession(routes)
            sessions.append(session)
            return session

        with patch.object(exporter.requests, "Session", side_effect=factory), \
             patch.dict(exporter.os.environ, {"YANDEX_CALENDAR_TOKEN": "old-personal-token-ignored",
                                               "YANDEX_SERVICE_CLIENT_ID": "fake-service-client-id",
                                               "YANDEX_SERVICE_CLIENT_SECRET": "fake-service-client-secret",
                                               "YANDEX_AUDIT_TOKEN": "fake-audit-token"}, clear=True), \
             patch.object(exporter.getpass, "getpass", side_effect=AssertionError("Unexpected credential prompt")), \
             patch.object(exporter.time, "sleep"):
            status = exporter.main(["--config", str(self.config)])
        return status, sessions

    def test_main_end_to_end_produces_two_csv_and_truthful_metadata(self):
        all_day = event(start={"date": "2025-01-15"}, end={"date": "2025-01-16"}, event_id="all-day")
        context = event("2025-01-14T23:00:00Z", "2025-01-14T23:30:00Z", event_id="context")
        planned = event(summary="=HYPERLINK(\"untrusted\")", recurrence_id="2025-01-15T10:00:00Z")
        status, sessions = self.run_main_fake_http(
            [{"items": [planned], "iteration_key": "c2"}, {"items": [], "iteration_key": "c3"},
             {"items": [all_day, context]}],
            [{"items": [join()], "iteration_key": "a2"},
             {"items": [join("2025-01-15T11:00:00Z", idempotency_id="unmatched"),
                        join("2025-01-15T11:00:00Z", idempotency_id="unmatched"), join(uid="999")]}])
        self.assertEqual(status, 0)
        outputs = list((self.root / "reports").iterdir())
        self.assertEqual(len(outputs), 1)
        run = outputs[0]
        self.assertTrue(run.name.startswith("run-"))
        self.assertEqual({p.name for p in run.iterdir()}, {"calendar_events.csv", "telemost_unmatched_joins.csv", "run_info.json"})
        with (run / "calendar_events.csv").open(encoding="utf-8-sig", newline="") as stream:
            calendar = list(csv.DictReader(stream, delimiter=";"))
        with (run / "telemost_unmatched_joins.csv").open(encoding="utf-8-sig", newline="") as stream:
            audit = list(csv.DictReader(stream, delimiter=";"))
        self.assertEqual(len(calendar), 2)
        self.assertEqual(next(row for row in calendar if row["event_id"] == "event-1")["title"], "'=HYPERLINK(\"untrusted\")")
        self.assertEqual([row["audit_event_id"] for row in audit], ["unmatched"])
        info = json.loads((run / "run_info.json").read_text(encoding="utf-8"))
        self.assertTrue(info["api_pagination_complete"])
        self.assertFalse(info["historical_coverage_verified"])
        self.assertEqual(info["calendar"]["exported_events"], 2)
        self.assertEqual(info["audit"]["duplicates"], 1)
        self.assertEqual(info["audit"]["matched_joins"], 1)
        self.assertEqual(info["effective_end_exclusive"], "2025-01-16T00:00:00Z")
        sensitive = ["old-personal-token-ignored", "fake-exchanged-token", "fake-service-client-secret",
                     "fake-audit-token"]
        for file in run.iterdir():
            for value in sensitive:
                self.assertNotIn(value, file.read_text(encoding="utf-8-sig"))
        for value in sensitive:
            self.assertNotIn(value, str(self.mock_log.call_args_list))
        self.assertEqual(len(sessions), 3)
        self.assertTrue(all(session.closed for session in sessions))
        calls = [call for session in sessions for call in session.calls]
        exchanges = [call for call in calls if call["method"] == "POST"]
        self.assertEqual(len(exchanges), 1)
        self.assertEqual(exchanges[0]["url"], "https://oauth.yandex.ru/token")
        self.assertEqual(exchanges[0]["data"]["subject_token"], self.settings.user_uid)
        self.assertNotIn("Authorization", exchanges[0]["headers"])
        for session in sessions:
            for call in session.calls:
                self.assertEqual(call["timeout"], (10, 60))
                self.assertFalse(call["allow_redirects"])
                if call["method"] == "GET":
                    self.assertTrue(call["url"].startswith("https://cloud-api.yandex.net/v1/"))
                    if call["url"].endswith("/calendar/events"):
                        self.assertEqual(call["headers"]["Authorization"], "OAuth fake-exchanged-token")
                    else:
                        self.assertEqual(call["headers"]["Authorization"], "OAuth fake-audit-token")
                        self.assertEqual(call["params"]["include_uids"], exchanges[0]["data"]["subject_token"])

    def test_service_token_failure_stops_before_api_calls_and_outputs(self):
        for response in [FakeResponse({"error": "fake-service-client-secret"}, status=401),
                         FakeResponse({"access_token": "fake-exchanged-token"})]:
            with self.subTest(status=response.status_code):
                status, sessions = self.run_main_fake_http([], [], [response])
                self.assertEqual(status, 1)
                self.assertTrue(response.closed)
                self.assertTrue(all(session.closed for session in sessions))
                self.assertFalse(any(call["method"] == "GET" for session in sessions for call in session.calls))
                self.assertFalse((self.root / "reports").exists())
                self.assertNotIn("fake-service-client-secret", str(self.mock_log.call_args_list))
                self.assertNotIn("fake-exchanged-token", str(self.mock_log.call_args_list))

    def test_incomplete_fetch_never_creates_final_folder(self):
        cases = [([{"items": [event()], "iteration_key": "next"}, {"items": [] , "iteration_key": ""}], []),
                 ([{"items": [event()]}], [{"items": [join()], "iteration_key": "next"}, {"wrong": []}])]
        for calendar, audit in cases:
            with self.subTest(calendar=calendar, audit=audit):
                status, _ = self.run_main_fake_http(calendar, audit)
                self.assertEqual(status, 1)
                self.assertFalse((self.root / "reports").exists())

    def test_failure_during_save_removes_staging_folder(self):
        with patch.object(exporter, "write_csv", side_effect=OSError("synthetic disk failure")):
            with self.assertRaises(OSError):
                exporter.save_results(self.settings, [], [], {}, {})
        self.assertEqual(list((self.root / "reports").iterdir()), [])


class TransportTests(unittest.TestCase):
    def setUp(self):
        self.session = Mock()
        self.session.headers = {}
        patches = [patch.object(exporter.requests, "Session", return_value=self.session),
                   patch.object(exporter.time, "sleep"),
                   patch.object(exporter.time, "monotonic", return_value=100.0),
                   patch.object(exporter, "log")]
        self.started = [p.start() for p in patches]
        for p in patches:
            self.addCleanup(p.stop)
        self.sleep = self.started[1]

    @staticmethod
    def response(status=200, payload=None, headers=None):
        response = Mock(status_code=status, headers=headers or {})
        response.json.return_value = payload if payload is not None else {"items": []}
        return response

    def test_terminal_http_errors_and_redirect_are_not_retried(self):
        for status in (400, 401, 403, 302):
            with self.subTest(status=status):
                response = self.response(status, {"error": "invalid_client", "error_description": "sensitive-detail"})
                self.session.get.reset_mock()
                self.session.get.side_effect = None
                self.session.get.return_value = response
                with exporter.ApiClient("fake-token", "Test") as client:
                    with self.assertRaisesRegex(exporter.ExportError, f"HTTP {status}") as error:
                        client.get("/calendar/events", {})
                self.assertEqual(self.session.get.call_count, 1)
                self.assertFalse(self.session.get.call_args.kwargs["allow_redirects"])
                self.assertNotIn("invalid_client", str(error.exception))
                self.assertNotIn("sensitive-detail", str(error.exception))
                response.close.assert_called_once()
                response.json.assert_not_called()

    def test_rate_limit_retry_after_is_respected_then_success_returns(self):
        rate_limited = self.response(429, headers={"Retry-After": "7"})
        success = self.response(200, {"items": [{"value": "complete"}]})
        self.session.get.side_effect = [rate_limited, success]
        with exporter.ApiClient("fake-token", "Test") as client:
            result = client.get("/calendar/events", {"limit": 100})
        self.assertEqual(result, {"items": [{"value": "complete"}]})
        self.assertEqual(self.session.get.call_count, 2)
        self.assertEqual([call.args[0] for call in self.sleep.call_args_list if call.args[0] >= 1], [7.0])
        rate_limited.close.assert_called_once()
        success.close.assert_called_once()
        self.assertEqual(self.session.get.call_args_list[0], self.session.get.call_args_list[1])

    def test_server_errors_stop_after_five_attempts(self):
        responses = [self.response(503) for _ in range(5)]
        self.session.get.side_effect = responses
        with exporter.ApiClient("fake-token", "Test") as client:
            with self.assertRaisesRegex(exporter.ExportError, "HTTP 503 после 5"):
                client.get("/calendar/events", {})
        self.assertEqual(self.session.get.call_count, 5)
        self.assertEqual([call.args[0] for call in self.sleep.call_args_list if call.args[0] >= 1], [1, 2, 4, 8])
        for response in responses:
            response.close.assert_called_once()

    def test_network_errors_stop_after_five_attempts_without_leaking_details(self):
        self.session.get.side_effect = exporter.requests.ConnectionError("fake-token-sensitive-detail")
        with exporter.ApiClient("fake-token", "Test") as client:
            with self.assertRaisesRegex(exporter.ExportError, "ошибка сети после 5") as error:
                client.get("/calendar/events", {})
        self.assertEqual(self.session.get.call_count, 5)
        self.assertNotIn("fake-token-sensitive-detail", str(error.exception))
        self.assertEqual([call.args[0] for call in self.sleep.call_args_list if call.args[0] >= 1], [1, 2, 4, 8])

    def test_invalid_json_or_nonobject_200_fails_and_closes_response(self):
        for mode in ("invalid_json", "nonobject"):
            with self.subTest(mode=mode):
                response = self.response()
                if mode == "invalid_json":
                    response.json.side_effect = ValueError("synthetic invalid JSON")
                else:
                    response.json.return_value = []
                self.session.get.reset_mock()
                self.session.get.side_effect = None
                self.session.get.return_value = response
                with exporter.ApiClient("fake-token", "Test") as client:
                    with self.assertRaises(exporter.ExportError):
                        client.get("/calendar/events", {})
                self.assertEqual(self.session.get.call_count, 1)
                response.close.assert_called_once()


class ServiceAuthTests(unittest.TestCase):
    def setUp(self):
        self.session = Mock()
        self.session.headers = {}
        patches = [patch.object(exporter.requests, "Session", return_value=self.session),
                   patch.object(exporter.time, "sleep"),
                   patch.object(exporter.time, "monotonic", return_value=100.0),
                   patch.object(exporter, "log")]
        self.started = [p.start() for p in patches]
        for p in patches:
            self.addCleanup(p.stop)
        self.sleep, self.monotonic, self.mock_log = self.started[1:]

    @staticmethod
    def response(status=200, payload=None, headers=None):
        return TransportTests.response(status, payload, headers)

    def provider(self):
        return exporter.ServiceTokenProvider("fake-client-id", "fake-client-secret", "123")

    def test_uid_exchange_uses_form_body_and_caches_token_in_memory(self):
        response = self.response(payload={"access_token": "temporary-token", "expires_in": 3600})
        self.session.post.return_value = response
        with self.provider() as provider:
            self.assertEqual(provider.get(), "temporary-token")
            self.assertEqual(provider.get(), "temporary-token")
            self.assertEqual(self.session.post.call_count, 1)
            self.session.post.assert_called_once_with(
                "https://oauth.yandex.ru/token", timeout=(10, 60), allow_redirects=False,
                data={"grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
                      "client_id": "fake-client-id", "client_secret": "fake-client-secret",
                      "subject_token": "123", "subject_token_type": "urn:yandex:params:oauth:token-type:uid"})
            self.assertNotIn("Authorization", self.session.headers)
            self.session.get.assert_not_called()
        response.close.assert_called_once()
        self.session.close.assert_called_once()
        self.assertNotIn("fake-client-secret", str(self.mock_log.call_args_list))
        self.assertNotIn("temporary-token", str(self.mock_log.call_args_list))

    def test_tokens_refresh_at_soft_expiry_for_short_and_long_lifetimes(self):
        for lifetime, deadline in [(100, 190.0), (3600, 3640.0)]:
            with self.subTest(lifetime=lifetime):
                self.monotonic.return_value = 100.0
                self.session.post.reset_mock()
                self.session.post.side_effect = [
                    self.response(payload={"access_token": "first-token", "expires_in": lifetime}),
                    self.response(payload={"access_token": "second-token", "expires_in": lifetime})]
                with self.provider() as provider:
                    self.assertEqual(provider.get(), "first-token")
                    self.monotonic.return_value = deadline - 0.001
                    self.assertEqual(provider.get(), "first-token")
                    self.assertEqual(self.session.post.call_count, 1)
                    self.monotonic.return_value = deadline
                    self.assertEqual(provider.get(), "second-token")
                    self.assertEqual(self.session.post.call_count, 2)

    def test_expiry_counts_from_request_start_and_rejects_already_expired_response(self):
        for response_at, succeeds in [(150.0, True), (191.0, False)]:
            with self.subTest(response_at=response_at):
                self.monotonic.return_value = 100.0
                self.session.post.reset_mock()

                def delayed_response(*args, **kwargs):
                    self.monotonic.return_value = response_at
                    return self.response(payload={"access_token": "temporary-token", "expires_in": 100})

                self.session.post.side_effect = delayed_response
                with self.provider() as provider:
                    if succeeds:
                        self.assertEqual(provider.get(), "temporary-token")
                        self.monotonic.return_value = 190.0
                        self.session.post.side_effect = None
                        self.session.post.return_value = self.response(
                            payload={"access_token": "replacement-token", "expires_in": 100})
                        self.assertEqual(provider.get(), "replacement-token")
                        self.assertEqual(self.session.post.call_count, 2)
                    else:
                        with self.assertRaises(exporter.ExportError):
                            provider.get()

    def test_invalidate_forces_exchange_before_expiry(self):
        self.session.post.side_effect = [
            self.response(payload={"access_token": "first-token", "expires_in": 3600}),
            self.response(payload={"access_token": "replacement-token", "expires_in": 3600})]
        with self.provider() as provider:
            self.assertEqual(provider.get(), "first-token")
            provider.invalidate()
            self.assertEqual(provider.get(), "replacement-token")
        self.assertEqual(self.session.post.call_count, 2)

    def test_invalid_token_or_lifetime_never_reaches_calendar(self):
        payloads = [{"access_token": "sensitive-token", "expires_in": value}
                    for value in [0, -1, float("nan"), float("inf"), True, False, None, [], "invalid"]]
        payloads += [{"expires_in": 3600}, {"access_token": "sensitive-token"}]
        payloads += [{"access_token": value, "expires_in": 3600} for value in ["", None, 123, True, "has space"]]
        for payload in payloads:
            with self.subTest(payload=payload):
                self.session.post.reset_mock()
                self.session.post.side_effect = None
                response = self.response(payload=payload)
                self.session.post.return_value = response
                with self.provider() as provider, exporter.ApiClient(None, "Календарь", token_provider=provider) as client:
                    with self.assertRaises(exporter.ExportError) as error:
                        client.get("/calendar/events", {})
                self.session.get.assert_not_called()
                self.assertEqual(self.session.post.call_count, 1)
                response.close.assert_called_once()
                self.assertNotIn("sensitive-token", str(error.exception))

    def test_oauth_http_errors_do_not_start_api_or_leak_body(self):
        for status in (400, 401, 403, 302):
            with self.subTest(status=status):
                response = self.response(status, {"error": "fake-client-secret"})
                self.session.post.reset_mock()
                self.session.post.return_value = response
                with self.provider() as provider, exporter.ApiClient(None, "Календарь", token_provider=provider) as client:
                    with self.assertRaisesRegex(exporter.ExportError, f"HTTP {status}") as error:
                        client.get("/calendar/events", {})
                self.assertEqual(self.session.post.call_count, 1)
                self.session.get.assert_not_called()
                self.assertNotIn("fake-client-secret", str(error.exception))
                if status in (400, 401, 403):
                    response.json.assert_called_once_with()
                    self.assertIn("Код OAuth не распознан", str(error.exception))
                else:
                    response.json.assert_not_called()
                response.close.assert_called_once()

    def test_oauth_known_errors_show_code_and_description_without_other_body_fields(self):
        codes = ["invalid_client", "invalid_grant", "invalid_request", "unauthorized_client",
                 "unsupported_grant_type", "invalid_scope", "invalid_subject_token",
                 "access_denied", "invalid_token"]
        for status in (400, 401, 403):
            for code in codes:
                with self.subTest(status=status, code=code):
                    for reason in ("User is not allowed", "Subject token is invalid"):
                        marker = "sensitive-unrelated-json-field"
                        payload = {"error": code, "error_description": reason,
                                   "error_uri": f"https://example.invalid/{marker}",
                                   "access_token": marker, "client_secret": marker,
                                   "nested": {"unexpected": marker}}
                        response = self.response(status, payload, headers={"X-Debug-Detail": marker})
                        self.session.post.reset_mock()
                        self.session.post.return_value = response
                        with self.provider() as provider, exporter.ApiClient(None, "Календарь", token_provider=provider) as client:
                            with self.assertRaisesRegex(exporter.ExportError, f"HTTP {status}") as error:
                                client.get("/calendar/events", {})
                        message = str(error.exception)
                        self.assertIn(code, message)
                        self.assertIn(reason, message)
                        self.assertNotIn("Код OAuth не распознан", message)
                        self.assertNotIn("тариф", message.lower())
                        self.assertNotIn(marker, message)
                        self.assertNotIn(marker, str(self.mock_log.call_args_list))
                        self.assertEqual(self.session.post.call_count, 1)
                        self.session.get.assert_not_called()
                        response.json.assert_called_once_with()
                        response.close.assert_called_once()

    def test_oauth_unknown_and_malformed_error_bodies_fail_safely(self):
        marker = "sensitive-untrusted-detail"
        cases = [("unknown-code", {"error": marker}),
                 ("code-with-suffix", {"error": f"invalid_client {marker}"}),
                 ("missing-code", {"error_description": "User is not allowed"}),
                 ("null-code", {"error": None}),
                 ("numeric-code", {"error": 12345}),
                 ("boolean-code", {"error": True}),
                 ("array-code", {"error": [marker]}),
                 ("object-code", {"error": {"invalid_client": marker}}),
                 ("nonobject-array", [marker]),
                 ("nonobject-string", marker),
                 ("nonobject-null", None),
                 ("non-json", ValueError(marker))]
        for status in (400, 401, 403):
            for name, payload in cases:
                with self.subTest(status=status, body=name):
                    response = self.response(status)
                    if isinstance(payload, Exception):
                        response.json.side_effect = payload
                    else:
                        response.json.return_value = payload
                    self.session.post.reset_mock()
                    self.session.post.return_value = response
                    with self.provider() as provider, exporter.ApiClient(None, "Календарь", token_provider=provider) as client:
                        with self.assertRaisesRegex(exporter.ExportError, f"HTTP {status}") as error:
                            client.get("/calendar/events", {})
                    message = str(error.exception)
                    self.assertIn("Код OAuth не распознан", message)
                    if name == "missing-code":
                        self.assertIn("User is not allowed", message)
                    self.assertNotIn(marker, message)
                    self.assertNotIn("12345", message)
                    self.assertNotIn("тариф", message.lower())
                    self.assertNotIn(marker, str(self.mock_log.call_args_list))
                    self.assertEqual(self.session.post.call_count, 1)
                    self.session.get.assert_not_called()
                    response.json.assert_called_once_with()
                    response.close.assert_called_once()

    def test_oauth_description_redacts_credentials_from_exchange_request(self):
        reason = "User is not allowed"
        sensitive = ("fake-client-id", "fake-client-secret", "123")
        response = self.response(400, {"error": "invalid_grant",
                                      "error_description": reason + ": " + ", ".join(sensitive)})
        self.session.post.return_value = response
        with self.provider() as provider, exporter.ApiClient(None, "Календарь", token_provider=provider) as client:
            with self.assertRaisesRegex(exporter.ExportError, "HTTP 400") as error:
                client.get("/calendar/events", {})
        message = str(error.exception)
        self.assertIn("invalid_grant", message)
        self.assertIn(reason, message)
        for value in sensitive:
            self.assertNotIn(value, message)
            self.assertNotIn(value, str(self.mock_log.call_args_list))
        self.assertEqual(self.session.post.call_count, 1)
        self.session.get.assert_not_called()
        response.close.assert_called_once()

    def test_oauth_description_masks_raw_and_urlencoded_known_values_before_truncating(self):
        secret = "client/secret+value=" * 12
        reason = "User is not allowed"
        for value in (secret, quote(secret, safe=""), quote_plus(secret, safe="")):
            with self.subTest(encoding=value[:20]):
                result = exporter.safe_oauth_description(value + "; " + reason, (secret,))
                self.assertIn(reason, result)
                self.assertNotIn("client/secret", result)
                self.assertNotIn("client%2Fsecret", result)
                self.assertLessEqual(len(result), 100)
        for secret in ("client/id+one", "secret/password+two=", "1130000012345678"):
            for value in (secret, quote(secret, safe=""), quote_plus(secret, safe="")):
                with self.subTest(secret=secret, value=value):
                    result = exporter.safe_oauth_description("Rejected " + value, (secret,))
                    self.assertNotIn(value, result)

    def test_oauth_description_masks_tokens_identifiers_email_and_url(self):
        samples = [
            ("OAuth abc-short-token", "abc-short-token"),
            ("Bearer bearer-short-token", "bearer-short-token"),
            ("y0_A1234567890abcdefghijklmnopqrstuvwxyz0123456789", "y0_A1234567890abcdefghijklmnopqrstuvwxyz0123456789"),
            ("a1234567890abcdef1234567890abcdef1234567890abcdef", "a1234567890abcdef1234567890abcdef1234567890abcdef"),
            ("1130000012345678", "1130000012345678"),
            ("person@example.invalid", "person@example.invalid"),
            ("https://example.invalid/details?token=value", "example.invalid"),
        ]
        for value, forbidden in samples:
            with self.subTest(value=value):
                result = exporter.safe_oauth_description("User is not allowed: " + value, ())
                self.assertIn("User is not allowed", result)
                self.assertNotIn(forbidden, result)

    def test_oauth_description_removes_controls_and_limits_readable_text(self):
        controls = "\n\r\t\x00\x1b\x7f\u202e"
        result = exporter.safe_oauth_description("User" + controls + "is not allowed", ())
        for character in controls:
            self.assertNotIn(character, result)
        self.assertIn("User", result)
        self.assertIn("is not allowed", result)
        result = exporter.safe_oauth_description("A normal server reason with words. " * 20, ())
        self.assertLessEqual(len(result), 100)
        self.assertTrue(result.endswith("…"))

    def test_oauth_absent_or_nonstring_description_is_explicit_and_safe(self):
        marker = "sensitive-malformed-description"
        descriptions = ["", " \r\n\t ", None, True, 987654, [marker], {"detail": marker}]
        payloads = [{"error": "invalid_grant"}] + [
            {"error": "invalid_grant", "error_description": description} for description in descriptions]
        for payload in payloads:
            with self.subTest(payload=payload):
                response = self.response(400, payload)
                self.session.post.reset_mock()
                self.session.post.return_value = response
                with self.provider() as provider, exporter.ApiClient(None, "Календарь", token_provider=provider) as client:
                    with self.assertRaisesRegex(exporter.ExportError, "HTTP 400") as error:
                        client.get("/calendar/events", {})
                message = str(error.exception)
                self.assertIn("OAuth не вернул текстовое описание ошибки.", message)
                self.assertNotIn(marker, message)
                self.assertNotIn("987654", message)
                self.assertEqual(self.session.post.call_count, 1)
                self.session.get.assert_not_called()
                response.close.assert_called_once()

    def test_oauth_error_body_is_not_read_for_other_url_or_get(self):
        for method, url in [("POST", "https://example.invalid/token"),
                            ("GET", "https://oauth.yandex.ru/token")]:
            with self.subTest(method=method, url=url):
                response = self.response(400, {"error": "invalid_client", "error_description": "sensitive-detail"})
                self.session.get.reset_mock()
                self.session.post.reset_mock()
                sender = self.session.post if method == "POST" else self.session.get
                sender.return_value = response
                with self.assertRaisesRegex(exporter.ExportError, "HTTP 400") as error:
                    exporter.request_json(self.session, url, "Test", method=method)
                self.assertNotIn("invalid_client", str(error.exception))
                self.assertNotIn("sensitive-detail", str(error.exception))
                self.assertEqual(sender.call_count, 1)
                response.json.assert_not_called()
                response.close.assert_called_once()

    def test_oauth_post_uses_bounded_retry_and_closes_responses(self):
        rate_limited = self.response(429, headers={"Retry-After": "3"})
        success = self.response(payload={"access_token": "temporary-token", "expires_in": 3600})
        self.session.post.side_effect = [rate_limited, success]
        with self.provider() as provider:
            self.assertEqual(provider.get(), "temporary-token")
        self.assertEqual(self.session.post.call_count, 2)
        self.assertEqual(self.session.post.call_args_list[0], self.session.post.call_args_list[1])
        self.sleep.assert_called_once_with(3.0)
        rate_limited.close.assert_called_once()
        success.close.assert_called_once()

    def test_calendar_refreshes_once_on_401_and_uses_replacement_token(self):
        provider = Mock()
        provider.get.side_effect = ["expired-token", "replacement-token"]
        seen_auth = []
        responses = iter([self.response(401), self.response(payload={"items": [{"value": "complete"}]})])

        def receive_get(*args, **kwargs):
            seen_auth.append(self.session.headers.get("Authorization"))
            return next(responses)

        self.session.get.side_effect = receive_get
        with exporter.ApiClient(None, "Календарь", token_provider=provider) as client:
            self.assertEqual(client.get("/calendar/events", {}), {"items": [{"value": "complete"}]})
        self.assertEqual(seen_auth, ["OAuth expired-token", "OAuth replacement-token"])
        provider.invalidate.assert_called_once_with()
        self.assertEqual(provider.get.call_count, 2)
        self.assertEqual(self.session.get.call_count, 2)
        self.assertNotIn("expired-token", str(self.mock_log.call_args_list))
        self.assertNotIn("replacement-token", str(self.mock_log.call_args_list))

    def test_second_calendar_401_stops_and_403_does_not_refresh(self):
        for statuses in [(401, 401), (403,)]:
            with self.subTest(statuses=statuses):
                provider = Mock()
                provider.get.return_value = "temporary-token"
                responses = [self.response(status) for status in statuses]
                self.session.get.reset_mock()
                self.session.get.side_effect = responses
                with exporter.ApiClient(None, "Календарь", token_provider=provider) as client:
                    with self.assertRaisesRegex(exporter.ExportError, f"HTTP {statuses[-1]}"):
                        client.get("/calendar/events", {})
                self.assertEqual(self.session.get.call_count, len(statuses))
                self.assertEqual(provider.get.call_count, len(statuses))
                self.assertEqual(provider.invalidate.call_count, len(statuses) - 1)
                for response in responses:
                    response.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
