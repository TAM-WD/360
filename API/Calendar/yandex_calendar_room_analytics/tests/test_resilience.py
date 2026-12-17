"""Deterministic time and HTTP fixtures: no network access or real backoff."""
import logging
from datetime import datetime, timezone
from threading import Event
from types import SimpleNamespace

import pytest
import requests

import room_analytics.transport as transport
from room_analytics.transport import ApiError, Http, ProgressHeartbeat, WindowLimiter
from test_clients import response


class Clock:
    def __init__(self):
        self.value = 0.0
        self.sleeps = []

    def now(self):
        return self.value

    def sleep(self, delay):
        self.sleeps.append(delay)
        self.value += delay


def fake_http(monkeypatch, responses, *, attempts=4, max_wait=3600):
    clock = Clock()
    monkeypatch.setattr(transport, "time", SimpleNamespace(monotonic=clock.now, sleep=clock.sleep))
    monkeypatch.setattr(transport, "WindowLimiter", lambda limit, window=3600: WindowLimiter(
        limit, window, clock=clock.now, sleep=clock.sleep))
    values = iter(responses)
    calls = []
    class Session:
        def request(self, *args, **kwargs):
            calls.append((clock.now(), args, kwargs))
            result = next(values)
            if isinstance(result, Exception):
                raise result
            return result
    http = Http(attempts=attempts, max_retry_wait_seconds=max_wait)
    monkeypatch.setattr(http, "_session", lambda: Session())
    monkeypatch.setattr(http, "_pace", lambda: None)
    return http, clock, calls


def limited(value):
    result = response({"secret": "body-secret"}, 429)
    result.headers["Retry-After"] = value
    return result


def test_long_retry_after_waits_full_delay_with_heartbeat_and_no_secrets(monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    http, clock, calls = fake_http(monkeypatch, [limited("95"), response({"ok": True})], attempts=2)
    result = http.request("GET", "https://example.test/secret-path?token=query-secret",
                          rate_key="account-secret", headers={"Authorization": "OAuth header-secret"})
    assert result.json() == {"ok": True}
    assert [call[0] for call in calls] == [0, 95]
    assert clock.sleeps == [30, 30, 30, 5]
    assert "попытка 1/2" in caplog.text
    assert caplog.text.count("общая пауза лимита") == 4
    for secret in ("body-secret", "secret-path", "query-secret", "account-secret", "header-secret"):
        assert secret not in caplog.text


def test_exhaustion_preserves_cooldown_for_next_request_same_key_only(monkeypatch):
    http, clock, calls = fake_http(monkeypatch,
        [limited("20"), response({"other": True}), response({"same": True})], attempts=1)
    with pytest.raises(ApiError) as error:
        http.request("GET", "https://example.test/a", rate_key="calendar:1")
    assert error.value.status == 429
    assert not clock.sleeps
    http.request("GET", "https://example.test/b", rate_key="calendar:2")
    assert calls[-1][0] == 0
    http.request("GET", "https://example.test/c", rate_key="calendar:1")
    assert calls[-1][0] == 20
    assert len(calls) == 3


def test_no_rate_key_uses_shared_host_quota(monkeypatch):
    http, _, calls = fake_http(monkeypatch, [limited("8"), response({})], attempts=1)
    with pytest.raises(ApiError):
        http.request("GET", "https://example.test/a")
    http.request("GET", "https://example.test/b")
    assert [call[0] for call in calls] == [0, 8]


def test_repeated_429_has_bounded_attempts(monkeypatch):
    http, _, calls = fake_http(monkeypatch, [limited("1")] * 3, attempts=3)
    with pytest.raises(ApiError) as error:
        http.request("GET", "https://example.test/a", rate_key="one")
    assert error.value.status == 429
    assert [call[0] for call in calls] == [0, 1, 2]


@pytest.mark.parametrize("value", ["NaN", "nan", "inf", "-inf", "Infinity", "bad date", "1e9999"])
def test_invalid_or_nonfinite_retry_after_uses_bounded_jitter(value, monkeypatch):
    monkeypatch.setattr(transport.random, "uniform", lambda a, b: 0.25)
    assert Http.retry_delay(limited(value), 2) == 4.25


def test_retry_after_http_date(monkeypatch):
    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 16, 10, 0, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(transport, "datetime", FrozenDateTime)
    assert Http.retry_delay(limited("Wed, 16 Dec 2026 10:02:00 GMT"), 0) == 120
    assert Http.retry_delay(limited("Wed, 16 Dec 2026 09:59:00 GMT"), 0) == 0


def test_server_delay_over_wait_limit_fails_without_early_retry(monkeypatch):
    http, clock, calls = fake_http(monkeypatch, [limited("3601")], attempts=2)
    with pytest.raises(ApiError, match="3601 с") as error:
        http.request("GET", "https://example.test/a")
    assert error.value.status == 429
    assert len(calls) == 1
    assert not clock.sleeps


def test_network_and_service_errors_back_off_and_exhaust(monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    monkeypatch.setattr(transport.random, "uniform", lambda a, b: 0)
    http, _, calls = fake_http(monkeypatch,
        [requests.ConnectionError("url-secret"), response({"secret": "body-secret"}, 503),
         response({"secret": "body-secret"}, 503)], attempts=3)
    with pytest.raises(ApiError) as error:
        http.request("GET", "https://example.test/a")
    assert error.value.status == 503
    assert [call[0] for call in calls] == [0, 1, 3]
    assert "url-secret" not in caplog.text
    assert "body-secret" not in caplog.text


def test_token_limit_wait_reports_remaining_time(caplog):
    caplog.set_level(logging.INFO)
    clock = Clock()
    limiter = WindowLimiter(1, window=95, clock=clock.now, sleep=clock.sleep)
    limiter.label = "выдача временных токенов"
    limiter.acquire()
    limiter.acquire()
    assert clock.sleeps == [30, 30, 30, 5]
    assert caplog.text.count("выдача временных токенов") == 4
    assert "осталось 5.0 с" in caplog.text


def test_cpu_heartbeat_stops_after_context(monkeypatch):
    seen = Event()
    monkeypatch.setattr(transport.log, "info", lambda *args: seen.set())
    with ProgressHeartbeat("Обработка событий", interval=0.005) as heartbeat:
        assert seen.wait(1)
    assert not heartbeat._thread.is_alive()


def test_slow_stream_exceeding_response_budget_is_closed_and_retried(monkeypatch):
    http, clock, calls = fake_http(monkeypatch, [], attempts=2)
    closed = []
    class SlowResponse:
        status_code = 200
        def iter_content(self, size):
            assert size == 8192
            yield b'partial'
            clock.value += http.response_budget + 1
            yield b'not-complete'
        def close(self):
            closed.append(True)
    values = iter([SlowResponse(), response({"complete": True})])
    class Session:
        def request(self, *args, **kwargs):
            calls.append(clock.now())
            return next(values)
    monkeypatch.setattr(http, "_session", lambda: Session())
    result = http.request("GET", "https://example.test/a")
    assert result.json() == {"complete": True}
    assert closed == [True]
    assert len(calls) == 2


def test_http_heartbeat_covers_headers_and_body_and_stops_before_retry(monkeypatch):
    http, _, _ = fake_http(monkeypatch, [], attempts=2)
    active, lifecycle = [], []
    class HeartbeatSpy:
        def __init__(self, label, interval=30):
            assert label == "HTTP: ожидание ответа/чтение"
            assert interval == 30
        def __enter__(self):
            assert not active
            active.append(True)
            lifecycle.append("start")
        def __exit__(self, *exc):
            assert active.pop()
            lifecycle.append("stop")
    class Body:
        status_code = 200
        def __init__(self, broken):
            self.broken = broken
        def iter_content(self, size):
            assert active == [True]
            lifecycle.append("read")
            if self.broken:
                raise requests.ConnectionError("partial stream")
            yield b'{"ok": true}'
        def close(self):
            assert not active
            lifecycle.append("close")
    values = iter([Body(True), Body(False)])
    class Session:
        def request(self, *args, **kwargs):
            assert active == [True]
            lifecycle.append("headers")
            return next(values)
    monkeypatch.setattr(transport, "ProgressHeartbeat", HeartbeatSpy)
    monkeypatch.setattr(http, "_session", lambda: Session())
    result = http.request("GET", "https://example.test/a")
    assert result._content == b'{"ok": true}'
    assert lifecycle == ["start", "headers", "read", "stop", "close"] * 2
    assert not active
