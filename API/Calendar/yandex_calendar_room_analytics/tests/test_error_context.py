"""Operation diagnostics distinguish token exchange from Calendar requests."""
import json

import pytest
import requests

from room_analytics.clients import User
from room_analytics.config import from_dict
from room_analytics.rest import CalendarREST
from room_analytics.tokens import TokenManager
from room_analytics.transport import ApiError


USER = User("123", "employee@example.com")
SECRET = "must-not-appear-in-diagnostics"


def response(value, status=200):
    result = requests.Response()
    result.status_code = status
    result._content = (value if isinstance(value, str) else json.dumps(value)).encode()
    result._content_consumed = True
    return result


def token_response():
    return response({"access_token": SECRET, "expires_in": 3600})


class FakeHttp:
    def __init__(self, *values):
        self.values = list(values)
        self.calls = []

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        value = self.values.pop(0)
        if isinstance(value, Exception):
            raise value
        return value


def clients(*values):
    settings = from_dict({"start": "2026-12-16", "end": "2026-12-17",
                          "rooms": [{"email": "room@example.com"}]})
    http = FakeHttp(*values)
    tokens = TokenManager(http, "client-id", SECRET)
    return settings, http, tokens, CalendarREST(http, tokens, settings)


def test_token_failure_survives_calendar_wrappers():
    settings, http, _, rest = clients(ApiError(403, "HTTP 403"))
    with pytest.raises(ApiError) as caught:
        rest.rooms(USER)
    assert caught.value.operation == "token_exchange"
    assert caught.value.status == 403
    assert str(caught.value) == "HTTP 403"
    assert len(http.calls) == 1


def test_calendar_http_failure_reports_actual_operation():
    settings, http, _, rest = clients(token_response(), ApiError(403, "HTTP 403"))
    with pytest.raises(ApiError) as caught:
        rest.rooms(USER)
    assert caught.value.operation == "calendar_rest"
    assert caught.value.status == 403
    assert str(caught.value) == "HTTP 403"
    assert len(http.calls) == 2  # A forbidden response must not trigger token refresh.


def test_refresh_failure_is_identified_as_token_exchange():
    settings, http, _, rest = clients(
        token_response(), ApiError(401, "HTTP 401"), ApiError(400, "HTTP 400"))
    with pytest.raises(ApiError) as caught:
        rest.rooms(USER)
    assert caught.value.operation == "token_exchange"
    assert caught.value.status == 400
    assert len(http.calls) == 3


@pytest.mark.parametrize("payload", ["<html>" + SECRET, {"access_token": SECRET}])
def test_token_response_validation_is_safe_and_has_context(payload):
    _, _, tokens, _ = clients(response(payload))
    with pytest.raises(ApiError) as caught:
        tokens.get(USER.id)
    assert caught.value.operation == "token_exchange"
    assert caught.value.status is None
    assert str(caught.value) == "Некорректный ответ token endpoint"
    assert SECRET not in str(caught.value)


def test_parser_failure_has_context_without_exposing_response():
    settings, _, _, rest = clients(token_response(), response("<secret>" + SECRET, 207))
    with pytest.raises(ApiError) as caught:
        rest.rooms(USER)
    assert caught.value.operation == "calendar_rest"
    assert caught.value.status is None
    assert SECRET not in str(caught.value)


def test_rest_malformed_page_retains_rest_operation():
    settings, _, _, rest = clients(token_response(), response({"items": SECRET}))
    with pytest.raises(ApiError) as caught:
        rest.rooms(USER)
    assert caught.value.operation == "calendar_rest"
    assert SECRET not in str(caught.value)


def test_existing_error_context_is_not_replaced():
    existing = ApiError(403, "HTTP 403", operation="token_exchange")
    settings, _, _, rest = clients(token_response(), existing)
    with pytest.raises(ApiError) as caught:
        rest.rooms(USER)
    assert caught.value is existing
    assert caught.value.operation == "token_exchange"


def test_existing_api_error_constructor_and_message_remain_compatible():
    error = ApiError(500, "HTTP 500")
    assert error.operation is None
    assert error.status == 500
    assert str(error) == "HTTP 500"
