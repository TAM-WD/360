import json
from copy import deepcopy
from dataclasses import replace

import pytest
import requests

from room_analytics.clients import User
from room_analytics.config import from_dict
from room_analytics.rest import BASE_URL, CalendarREST
from room_analytics.transport import ApiError


USER = User("123", "reader@example.org")


def response(value, *, raw=False):
    result = requests.Response()
    result.status_code = 200
    result._content = (value if raw else json.dumps(value)).encode()
    result._content_consumed = True
    return result


class FakeHttp:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, deepcopy(kwargs)))
        result = self.responses.pop(0)
        if isinstance(result, Exception):
            raise result
        return result


class FakeTokens:
    def __init__(self):
        self.gets = []
        self.invalidations = []

    def get(self, user_id):
        self.gets.append(user_id)
        return "refreshed-token" if self.invalidations else "original-token"

    def invalidate(self, user_id, token):
        self.invalidations.append((user_id, token))


def settings():
    return from_dict({"start": "2026-12-10", "end": "2026-12-11", "org_id": "10",
                      "rooms": [{"email": "meeting@example.org"}]})


def test_room_pages_auth_rate_key_and_page_size_cap():
    config = settings()
    config = replace(config, collection=replace(config.collection, page_size=500))
    http = FakeHttp(response({"items": [{"room_id": "first"}], "iteration_key": "opaque-cursor"}),
                    response({"items": [{"room_id": "second"}]}))
    tokens = FakeTokens()
    rooms = CalendarREST(http, tokens, config).rooms(USER)
    assert rooms == [{"room_id": "first"}, {"room_id": "second"}]
    first, second = http.calls
    assert first[:2] == ("GET", BASE_URL + "/rooms")
    assert first[2]["params"] == {"limit": 100}
    assert second[2]["params"] == {"limit": 100, "iteration_key": "opaque-cursor"}
    assert all(call[2]["headers"]["Authorization"] == "OAuth original-token" for call in http.calls)
    assert all(call[2]["rate_key"] == "calendar:123" for call in http.calls)
    assert all("auth" not in call[2] for call in http.calls)


def test_busy_posts_utc_body_preserving_it_on_later_pages_and_keeps_raw_items():
    config = settings()
    occurrence = {"event_id": "series", "recurrence_id": "2026-12-10T09:00:00",
                  "start": {"date_time": "2026-12-10T09:30:00", "time_zone": "Europe/Moscow"},
                  "end": {"date_time": "2026-12-10T10:30:00", "time_zone": "Europe/Moscow"},
                  "new_server_field": {"keep": True}}
    http = FakeHttp(response({"items": [occurrence], "iteration_key": "next"}),
                    response({"items": []}))
    result = CalendarREST(http, FakeTokens(), config).busy(USER, "room-id", config.start, config.end)
    assert result == [occurrence]
    expected_body = {"room_id": "room-id", "from": "2026-12-09T21:00:00Z",
                     "to": "2026-12-10T21:00:00Z"}
    assert all(call[:2] == ("POST", BASE_URL + "/free-busy/rooms/search") for call in http.calls)
    assert all(call[2]["json"] == expected_body for call in http.calls)
    assert http.calls[1][2]["params"]["iteration_key"] == "next"
    assert "iteration_key" not in http.calls[0][2]["params"]


def test_events_include_declined_hidden_and_transparent_and_keep_filters_on_pages():
    config = settings()
    http = FakeHttp(response({"items": [{"event_id": "one"}], "iteration_key": "next"}),
                    response({"items": [{"event_id": "two"}]}))
    rest = CalendarREST(http, FakeTokens(), config)
    assert len(rest.events(USER, config.start, config.end, event_ids=["one", "two", "one"])) == 2
    params = http.calls[0][2]["params"]
    assert params == {"from": "2026-12-09T21:00:00Z", "to": "2026-12-10T21:00:00Z",
                      "time_zone": "Europe/Moscow", "calendar_visibility": "ALL", "opacity": "ALL",
                      "include_declined_events": "true", "event_ids": "one,two", "limit": 100}
    assert http.calls[1][2]["params"] == {**params, "iteration_key": "next"}
    assert "calendar_ids" not in params


def test_events_empty_ids_never_turn_into_an_unfiltered_scan():
    config = settings()
    http = FakeHttp()
    assert CalendarREST(http, FakeTokens(), config).events(
        USER, config.start, config.end, event_ids=[]) == []
    assert http.calls == []


def test_events_none_ids_queries_without_id_filter():
    config = settings()
    http = FakeHttp(response({"items": []}))
    CalendarREST(http, FakeTokens(), config).events(USER, config.start, config.end)
    assert "event_ids" not in http.calls[0][2]["params"]


@pytest.mark.parametrize("method,suffix", [("participants", "/participants")])
def test_occurrence_subresources_are_paged_and_do_not_reformat_recurrence_id(method, suffix):
    http = FakeHttp(response({"items": [{"email": "first@example.org"}], "iteration_key": "next"}),
                    response({"items": [{"email": "second@example.org"}]}))
    rest = CalendarREST(http, FakeTokens(), settings())
    recurrence_id = "2026-12-10T09:00:00.000Z"
    assert len(getattr(rest, method)(USER, "event/id?x=1", recurrence_id)) == 2
    assert all(call[1] == BASE_URL + "/events/event%2Fid%3Fx%3D1" + suffix for call in http.calls)
    assert all(call[2]["params"]["recurrence_id"] == recurrence_id for call in http.calls)


def test_event_is_single_object_and_omits_unspecified_recurrence():
    payload = {"event_id": "one", "organizer": None, "rules": {"visibility": "PARTICIPANTS"}}
    http = FakeHttp(response(payload))
    result = CalendarREST(http, FakeTokens(), settings()).event(USER, "one")
    assert result == payload
    assert http.calls[0][:2] == ("GET", BASE_URL + "/events/one")
    assert http.calls[0][2]["params"] == {}


def test_one_401_refresh_retries_the_same_occurrence():
    http = FakeHttp(ApiError(401, "HTTP 401"), response({"event_id": "one"}))
    tokens = FakeTokens()
    CalendarREST(http, tokens, settings()).event(USER, "one", "2026-12-10T09:00:00")
    assert tokens.invalidations == [("123", "original-token")]
    assert tokens.gets == ["123", "123"]
    assert http.calls[1][2]["headers"]["Authorization"] == "OAuth refreshed-token"
    assert http.calls[0][2]["params"] == http.calls[1][2]["params"]


def test_second_401_stops_refreshing():
    http = FakeHttp(ApiError(401, "HTTP 401"), ApiError(401, "HTTP 401"))
    tokens = FakeTokens()
    with pytest.raises(ApiError) as caught:
        CalendarREST(http, tokens, settings()).rooms(USER)
    assert caught.value.status == 401
    assert len(http.calls) == 2
    assert len(tokens.invalidations) == 1


def test_forbidden_is_not_mistaken_for_expired_token():
    http = FakeHttp(ApiError(403, "HTTP 403"))
    tokens = FakeTokens()
    with pytest.raises(ApiError) as caught:
        CalendarREST(http, tokens, settings()).event(USER, "private")
    assert caught.value.status == 403
    assert tokens.invalidations == []
    assert len(http.calls) == 1


@pytest.mark.parametrize("payload", [{}, {"items": None}, {"items": {}}, {"items": [None]},
                                    {"items": [], "iteration_key": None},
                                    {"items": [], "iteration_key": ""},
                                    {"items": [], "iteration_key": 123}])
def test_malformed_pages_never_become_successful_empty_results(payload):
    http = FakeHttp(response(payload))
    with pytest.raises(ApiError, match="неполная"):
        CalendarREST(http, FakeTokens(), settings()).rooms(USER)


@pytest.mark.parametrize("payload", [[], None, "secret-content"])
def test_event_must_be_json_object(payload):
    http = FakeHttp(response(payload))
    with pytest.raises(ApiError, match="JSON-объект"):
        CalendarREST(http, FakeTokens(), settings()).event(USER, "one")


def test_invalid_json_does_not_expose_server_body():
    http = FakeHttp(response("<html>secret-token-here</html>", raw=True))
    with pytest.raises(ApiError) as caught:
        CalendarREST(http, FakeTokens(), settings()).rooms(USER)
    assert "secret-token-here" not in str(caught.value)
    assert "JSON" in str(caught.value)


def test_multi_cursor_cycle_is_detected_before_partial_results_are_returned():
    http = FakeHttp(response({"items": [{"room_id": "one"}], "iteration_key": "a"}),
                    response({"items": [{"room_id": "two"}], "iteration_key": "b"}),
                    response({"items": [{"room_id": "three"}], "iteration_key": "a"}))
    with pytest.raises(ApiError, match="Повторный курсор"):
        CalendarREST(http, FakeTokens(), settings()).rooms(USER)
    assert len(http.calls) == 3


def test_empty_page_with_cursor_is_followed():
    http = FakeHttp(response({"items": [], "iteration_key": "next"}),
                    response({"items": [{"room_id": "found"}]}))
    assert CalendarREST(http, FakeTokens(), settings()).rooms(USER) == [{"room_id": "found"}]


def test_naive_range_and_reversed_range_fail_before_network():
    config = settings()
    http = FakeHttp()
    rest = CalendarREST(http, FakeTokens(), config)
    with pytest.raises(ApiError, match="часовой пояс"):
        rest.busy(USER, "room", config.start.replace(tzinfo=None), config.end)
    with pytest.raises(ApiError, match="позже начала"):
        rest.busy(USER, "room", config.end, config.start)
    assert http.calls == []


@pytest.mark.parametrize("method", ["event", "participants", "events"])
def test_local_rest_uid_is_never_sent_as_server_event_id(method):
    config = settings()
    http = FakeHttp()
    tokens = FakeTokens()
    rest = CalendarREST(http, tokens, config)
    local_uid = "rest:33333333-3333-7333-8333-333333333333"
    with pytest.raises(ApiError, match="Внутренний uid"):
        if method == "events":
            rest.events(USER, config.start, config.end, event_ids=[local_uid])
        else:
            getattr(rest, method)(USER, local_uid)
    assert http.calls == []
    assert tokens.gets == []


def test_direct_event_uses_unchanged_server_uuid_and_recurrence_without_undocumented_timezone():
    event_id = "33333333-3333-7333-8333-333333333333"
    rid = "2026-12-16T10:00:00"
    http = FakeHttp(response({"event_id": event_id, "recurrence_id": rid}))
    result = CalendarREST(http, FakeTokens(), settings()).event(USER, event_id, rid)
    assert result["event_id"] == event_id
    assert http.calls[0][:2] == ("GET", BASE_URL + "/events/" + event_id)
    assert http.calls[0][2]["params"] == {"recurrence_id": rid}
