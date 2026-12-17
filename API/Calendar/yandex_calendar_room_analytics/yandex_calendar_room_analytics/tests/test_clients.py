import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Lock

import pytest
import requests

from room_analytics.clients import Directory, User
from room_analytics.config import from_dict
from room_analytics.tokens import TokenManager
from room_analytics.transport import ApiError, Http, WindowLimiter


def response(value, status=200):
    r = requests.Response()
    r.status_code = status
    r._content = (value if isinstance(value, str) else json.dumps(value)).encode()
    r._content_consumed = True
    return r


class FakeHttp:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []
        self.lock = Lock()

    def request(self, method, url, **kwargs):
        with self.lock:
            self.calls.append((method, url, kwargs))
            result = self.responses.pop(0)
        if isinstance(result, Exception):
            raise result
        return result


def config():
    return from_dict({"start": "2026-10-05", "end": "2026-10-06", "org_id": "123",
                      "rooms": [{"email": "room@example.com"}],
                      "collection": {"organization_domains": ["example.com"]}})


def test_directory_pagination_and_filtering():
    settings = config()
    settings = replace(settings, collection=replace(settings.collection, page_size=2))
    http = FakeHttp(response({"items": [{"id": "1", "email": "a@example.com"},
                                        {"id": "2", "email": "b@example.com", "is_dismissed": True}],
                              "offset": 0, "limit": 2, "total": 3}),
                    response({"items": [{"id": "3", "email": "c@example.com", "is_enabled": False}],
                              "offset": 2, "limit": 2, "total": 3}))
    users = Directory(http, "test-directory-token", settings).users()
    assert [u.id for u in users] == ["1"]
    assert http.calls[1][2]["params"]["offset"] == 2
    assert "cloud-api.yandex.net/v1/directory/organizations/123/users" in http.calls[0][1]


def test_directory_empty_middle_page_errors():
    http = FakeHttp(response({"items": [], "offset": 0, "limit": 10, "total": 20}))
    with pytest.raises(ApiError, match="неполная"):
        Directory(http, "fake", config()).users()


def test_token_cache_expiry_and_refresh_single_flight():
    now = [0.0]
    http = FakeHttp(response({"access_token": "first", "expires_in": 100}),
                    response({"access_token": "second", "expires_in": 100}))
    manager = TokenManager(http, "id", "secret", clock=lambda: now[0])
    with ThreadPoolExecutor(max_workers=8) as pool:
        values = list(pool.map(manager.get, ["123"] * 20))
    assert values == ["first"] * 20
    assert len(http.calls) == 1
    now[0] = 91
    assert manager.get("123") == "second"
    manager.invalidate("123", "first")  # A late 401 must not invalidate the new token.
    assert manager.get("123") == "second"


def test_sliding_hour_limiter_waits_positive_without_recursion():
    now = [0.0]
    sleeps = []
    def sleep(delay):
        sleeps.append(delay)
        now[0] += delay
    limiter = WindowLimiter(2, window=100, clock=lambda: now[0], sleep=sleep)
    limiter.acquire()
    limiter.acquire()
    now[0] = 10
    limiter.acquire()
    assert sum(sleeps) == 90
    assert len(limiter.times) == 1


def test_retry_after_seconds():
    r = response({}, 429)
    r.headers["Retry-After"] = "12"
    assert Http.retry_delay(r, 0) == 12


def test_retry_429_then_success_without_leaking_error_body(monkeypatch):
    calls = []
    rate_limited = response({"secret": "sensitive"}, 429)
    rate_limited.headers["Retry-After"] = "0"
    responses = iter([rate_limited, response({"ok": True})])
    class Session:
        def request(self, *args, **kwargs):
            calls.append(kwargs)
            return next(responses)
    http = Http(attempts=2)
    monkeypatch.setattr(http, "_session", lambda: Session())
    monkeypatch.setattr(http, "_pace", lambda: None)
    monkeypatch.setattr("room_analytics.transport.time.sleep", lambda _: None)
    assert http.request("GET", "https://cloud-api.yandex.net/v1/calendar/rooms").json() == {"ok": True}
    assert len(calls) == 2
    assert calls[0]["allow_redirects"] is False


def test_network_failure_does_not_reuse_partial_response(monkeypatch):
    class BrokenResponse:
        status_code = 200
        def iter_content(self, size):
            yield b'partial'
            raise requests.ConnectionError("secret-url-must-not-appear")
        def close(self):
            pass
    responses = iter([BrokenResponse(), response({"complete": True})])
    class Session:
        def request(self, *args, **kwargs):
            return next(responses)
    http = Http(attempts=2)
    monkeypatch.setattr(http, "_session", lambda: Session())
    monkeypatch.setattr(http, "_pace", lambda: None)
    monkeypatch.setattr("room_analytics.transport.time.sleep", lambda _: None)
    assert http.request("GET", "https://cloud-api.yandex.net/v1/calendar/rooms").json() == {"complete": True}


def test_directory_room_pagination_keeps_alias_objects():
    http = FakeHttp(response({'items': [{'id': 'r1', 'emails': [{'email': 'a@example.com'}]}],
                              'offset': 0, 'limit': 1, 'total': 2}),
                    response({'items': [{'id': 'r2', 'email': 'b@example.com'}],
                              'offset': 1, 'limit': 1, 'total': 2}))
    rooms = Directory(http, 'fake', config()).rooms()
    assert rooms[0]['emails'][0]['email'] == 'a@example.com'
    assert rooms[1]['id'] == 'r2'
    assert http.calls[1][2]['params']['offset'] == 1


def test_rest_user_rate_limit_applies_to_retries_and_not_other_users(monkeypatch):
    import room_analytics.transport as transport
    now = [0.0]
    def sleep(delay):
        now[0] += delay
    original = transport.WindowLimiter
    monkeypatch.setattr(transport, 'WindowLimiter', lambda limit, window=3600: original(
        limit, window, clock=lambda: now[0], sleep=sleep))
    monkeypatch.setattr(transport.time, 'sleep', sleep)
    calls = []
    values = iter([response({}, 429), *[response({}) for _ in range(6)]])
    class Session:
        def request(self, *args, **kwargs):
            assert 'rate_key' not in kwargs
            calls.append(now[0])
            value = next(values)
            value.headers['Retry-After'] = '0'
            return value
    http = Http(attempts=2)
    monkeypatch.setattr(http, '_session', lambda: Session())
    monkeypatch.setattr(http, '_pace', lambda: None)
    for _ in range(5):
        http.request('GET', 'https://cloud-api.yandex.net/v1/calendar/rooms', rate_key='calendar:1')
    http.request('GET', 'https://cloud-api.yandex.net/v1/calendar/rooms', rate_key='calendar:2')
    assert calls[:5] == [0] * 5
    assert calls[5:] == [1, 1]


def directory_page(items, *, total=None, offset=0, limit=100):
    return response({'items': items, 'offset': offset, 'limit': limit,
                     'total': len(items) if total is None else total})


def test_directory_domains_include_verified_aliases_but_not_unverified_or_lost():
    http = FakeHttp(directory_page([
        {'name': 'EXAMPLE.com', 'is_verified': True, 'is_master': True},
        {'name': 'alias.example.org', 'is_verified': True, 'is_master': False,
         'is_mx_configured': False, 'is_delegated': False},
        {'name': 'проверка.рф', 'is_verified': True},
        {'name': 'unverified.org', 'is_verified': False},
        {'name': 'missing-status.org'},
        {'name': 'lost.org', 'is_verified': True, 'purchase_status': 'purchased_lost'},
    ]))
    directory = Directory(http, 'fake', config())
    assert directory.domains() == ('alias.example.org', 'example.com', 'xn--80adjurfhd.xn--p1ai')
    assert directory.domains() == directory.domains()
    assert len(http.calls) == 1
    assert http.calls[0][1].endswith('/organizations/123/domains')


def test_directory_auto_domains_filter_primary_account_not_aliases():
    s = config()
    s = replace(s, collection=replace(s.collection, organization_domains=()))
    http = FakeHttp(directory_page([{'name': 'example.com', 'is_verified': True},
                                    {'name': 'alias.org', 'is_verified': True}]),
                    directory_page([
                        {'id': '1', 'email': 'own@example.com', 'default_email': 'own@alias.org'},
                        {'id': '2', 'email': 'alias@alias.org'},
                        {'id': '3', 'email': 'guest@yandex.ru', 'aliases': ['fake@example.com']},
                        {'id': '4', 'email': 'guest@gmail.com'},
                        {'id': '5', 'email': 'guest@sub.example.com'},
                        {'id': '6', 'email': 'guest@example.com.evil.org'},
                        {'id': '7', 'email': 'blocked@example.com', 'is_enabled': False},
                        {'id': '8', 'email': 'dismissed@example.com', 'is_dismissed': True},
                    ]))
    directory = Directory(http, 'fake', s)
    users = directory.users()
    assert {u.id for u in users} == {'1', '2'}
    assert directory.user_filter_summary == {
        'total': 8, 'selected': 2, 'excluded_dismissed': 1, 'excluded_disabled': 1,
        'excluded_external': 4, 'excluded_user_selection': 0,
        'organization_domains': ['alias.org', 'example.com'], 'exclude_external_users': True,
        'include_disabled': False, 'include_dismissed': False}
    assert users[1].aliases == ('own@alias.org',)


def test_directory_filters_have_explicit_overrides_without_domain_request():
    s = config()
    s = replace(s, collection=replace(s.collection, include_disabled=True,
                                     include_dismissed=True, exclude_external_users=False,
                                     organization_domains=()))
    http = FakeHttp(directory_page([
        {'id': '1', 'email': 'guest@yandex.ru', 'is_enabled': False, 'is_dismissed': True}]))
    directory = Directory(http, 'fake', s)
    assert [u.email for u in directory.users()] == ['guest@yandex.ru']
    assert len(http.calls) == 1
    assert http.calls[0][1].endswith('/users')


@pytest.mark.parametrize('status', [401, 403])
def test_directory_domain_scope_failure_stops_before_users(status):
    s = config()
    s = replace(s, collection=replace(s.collection, organization_domains=()))
    http = FakeHttp(ApiError(status, 'HTTP denied'))
    with pytest.raises(ApiError, match='directory:read_domains.*organization_domains') as error:
        Directory(http, 'fake', s).users()
    assert error.value.operation == 'directory_domains'
    assert error.value.status == status
    assert len(http.calls) == 1


def test_directory_manual_domains_skip_domain_scope_and_support_idn():
    s = config()
    s = replace(s, collection=replace(s.collection, organization_domains=('Проверка.РФ',)))
    http = FakeHttp(directory_page([
        {'id': '1', 'email': 'one@проверка.рф'},
        {'id': '2', 'email': 'two@xn--80adjurfhd.xn--p1ai'},
        {'id': '3', 'email': 'three@example.com'}]))
    assert {u.id for u in Directory(http, 'fake', s).users()} == {'1', '2'}
    assert len(http.calls) == 1


@pytest.mark.parametrize('items', [[], [{'name': 'example.com', 'is_verified': False}]])
def test_directory_no_verified_domains_fails_instead_of_guessing(items):
    http = FakeHttp(directory_page(items))
    with pytest.raises(ApiError, match='подтверждённых доменов'):
        Directory(http, 'fake', config()).domains()


def test_directory_room_cache_preserves_aliases_and_avoids_duplicate_requests():
    http = FakeHttp(directory_page([{'id': 'r1', 'email': 'room@example.com'}]))
    directory = Directory(http, 'fake', config())
    assert directory.rooms() == directory.rooms()
    assert len(http.calls) == 1


@pytest.mark.parametrize('resource,key', [('rooms', 'id'), ('users', 'id'), ('domains', 'name')])
def test_directory_changed_catalog_total_is_incomplete(resource, key):
    http = FakeHttp(directory_page([{key: 'one'}], limit=1, total=2),
                    directory_page([{key: 'two'}], limit=1, offset=1, total=3))
    directory = Directory(http, 'fake', config())
    with pytest.raises(ApiError, match='изменился'):
        directory._items(resource, resource, key)


@pytest.mark.parametrize('pages,match', [
    ([{'items': [{'id': 'one'}], 'offset': 0, 'limit': 2, 'total': 3}], 'неполная'),
    ([{'items': [], 'offset': 0, 'limit': 100, 'total': 1}], 'неполная'),
    ([{'items': [{'id': 'one'}, {'id': 'one'}], 'offset': 0, 'limit': 100, 'total': 2}], 'Повтор'),
    ([{'items': [{'id': 'one'}], 'offset': 1, 'limit': 1, 'total': 2}], 'Некорректная'),
    ([{'items': [], 'offset': 0, 'limit': 100, 'total': -1}], 'Некорректная'),
    ([{'items': [{'id': 'one'}], 'offset': 0, 'limit': 1, 'total': 2},
      {'items': [{'id': 'one'}], 'offset': 1, 'limit': 1, 'total': 2}], 'Повтор'),
    ([{'items': [{'id': 'one'}], 'offset': 0, 'limit': 1, 'total': 2},
      {'items': [{'id': 'two'}], 'offset': 1, 'limit': 2, 'total': 2}], 'Некорректная'),
])
def test_directory_room_catalog_never_silently_truncates(pages, match):
    directory = Directory(FakeHttp(*(response(p) for p in pages)), 'fake', config())
    with pytest.raises(ApiError, match=match):
        directory.rooms()


def test_directory_filtered_explicit_user_reports_filters_not_zero_success():
    s = config()
    s = replace(s, collection=replace(s.collection, user_emails=('guest@yandex.ru',)))
    http = FakeHttp(directory_page([{'id': '1', 'email': 'guest@yandex.ru'}]))
    with pytest.raises(ApiError, match='фильтры заблокированных, уволенных и доменов'):
        Directory(http, 'fake', s).users()


def test_catalog_pagination_progress_omits_cursors_credentials_paths_and_body(caplog):
    import logging
    from room_analytics.rest import CalendarREST

    class Tokens:
        def get(self, user_id):
            return 'secret-access-token'

    caplog.set_level(logging.INFO)
    pages = [response({'items': [{'secret': 'secret-body'}],
                       **({'iteration_key': 'secret-cursor-' + str(n)} if n < 11 else {})})
             for n in range(1, 12)]
    rest = CalendarREST(FakeHttp(*pages), Tokens(), config())
    assert len(rest._pages(User('1', 'user@example.com'), 'GET',
                           '/events/secret-event-id/participants',
                           params={'secret-filter': 'secret-query'}, body={'secret-body': 'secret-value'})) == 11
    rest_lines = [r.message for r in caplog.records if r.name == 'room_analytics.rest']
    assert len(rest_lines) == 3
    assert 'страница=1;' in rest_lines[0]
    assert 'страница=10;' in rest_lines[1]
    assert 'страница=11;' in rest_lines[2]
    assert 'получено=11; завершено=True' in rest_lines[-1]
    assert all('stage=participants; user=user@example.com' in line for line in rest_lines)

    directory_pages = [directory_page([{'id': 'secret-room-' + str(n)}], offset=n, limit=1, total=11)
                       for n in range(11)]
    assert len(Directory(FakeHttp(*directory_pages), 'secret-directory-token', config()).rooms()) == 11
    directory_lines = [r.message for r in caplog.records if r.name == 'room_analytics.clients']
    assert len(directory_lines) == 3
    assert 'страница=1;' in directory_lines[0]
    assert 'страница=10;' in directory_lines[1]
    assert 'страница=11; получено=11/11' in directory_lines[2]
    assert 'secret-' not in caplog.text
    assert 'iteration_key' not in caplog.text
    assert 'https://' not in caplog.text


@pytest.mark.parametrize('field,value', [('is_enabled', 'false'), ('is_dismissed', 'false')])
def test_directory_user_status_does_not_use_string_truthiness(field, value):
    http = FakeHttp(directory_page([{'id': '1', 'email': 'user@example.com', field: value}]))
    with pytest.raises(ApiError, match='статус блокировки/увольнения'):
        Directory(http, 'fake', config()).users()


def test_directory_offices_paginate_once_and_preserve_inactive_offices():
    http = FakeHttp(
        directory_page([{'id': 'office-1', 'name': 'Первый', 'is_active': False}], limit=1, total=2),
        directory_page([{'id': 'office-2', 'name': 'Второй'}], offset=1, limit=1, total=2))
    directory = Directory(http, 'fake', config())
    offices = directory.offices()
    assert [office['id'] for office in offices] == ['office-1', 'office-2']
    assert offices[0]['is_active'] is False
    assert directory.offices() == offices
    assert len(http.calls) == 2
    assert http.calls[0][1].endswith('/organizations/123/offices')
    assert http.calls[0][2]['params']['order_by'] == 'id'


def test_directory_office_catalog_failure_does_not_become_empty_success():
    http = FakeHttp(ApiError(403, 'forbidden'))
    with pytest.raises(ApiError) as error:
        Directory(http, 'fake', config()).offices()
    assert error.value.operation == 'directory_offices'
    assert error.value.status == 403
