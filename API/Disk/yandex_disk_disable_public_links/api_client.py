"""Small, rate-limited Yandex Disk HTTP client; Python 3.10+, standard library only.

Every attempt, including a retry, passes through the same per-operation limiter.
Only GET and PATCH with an explicit JSON object are supported. Redirects are
never followed. Workflows that need to reread settings before repeating a
PATCH must pass max_attempts=1 and perform their own reconciliation.
"""

from __future__ import annotations

import email.utils
import http.client
import json
import math
import random
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import timezone
from typing import Any, Callable, Mapping


BASE_URL = "https://cloud-api.yandex.net"
RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})
MAX_RESPONSE_BYTES = 16 * 1024 * 1024


class ApiError(Exception):
    """An API failure with a safe message and no response body or request query.

    ``uncertain`` means a PATCH may have reached the server without a trustworthy
    outcome. It stays true if a later attempt fails with a definitive error.
    """

    def __init__(self, code: str, *, status: int | None = None,
                 attempts: int = 0, uncertain: bool = False) -> None:
        self.status = status
        self.code = code
        self.attempts = attempts
        self.uncertain = uncertain
        super().__init__(f"{code} (HTTP {status}, attempts={attempts})")


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _positive_number(value: float, name: str, maximum: float | None = None) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(f"{name} must be a positive finite number") from None
    if isinstance(value, bool) or not math.isfinite(number) or number <= 0:
        raise ValueError(f"{name} must be a positive finite number")
    if maximum is not None and number > maximum:
        raise ValueError(f"{name} must not exceed {maximum:g}")
    return number


def _reject_json_constant(value: str) -> None:
    # json.loads otherwise accepts NaN/Infinity, which are not valid JSON.
    raise ValueError("nonfinite JSON constant")


def _wait(delay: float, cancel_event: threading.Event | None,
          clock: Callable[[], float], sleep: Callable[[float], None]) -> bool:
    """Return False on cancellation; keep injectable clocks useful in tests."""
    if cancel_event is None:
        sleep(delay)
        return True
    if sleep is time.sleep:
        return not cancel_event.wait(delay)
    deadline = clock() + delay
    while not cancel_event.is_set():
        remaining = deadline - clock()
        if remaining <= 0:
            return True
        sleep(min(remaining, 0.05))
    return False


class _Limiter:
    def __init__(self, rps: float, clock: Callable[[], float],
                 sleep: Callable[[float], None]) -> None:
        # A 1% margin prevents boundary rounding from producing a burst.
        self.interval = 1.01 / rps
        self.clock = clock
        self.sleep = sleep
        self.next_at: float | None = None
        self.lock = threading.Lock()

    def acquire(self, cancel_event: threading.Event | None = None) -> bool:
        while cancel_event is None or not cancel_event.is_set():
            with self.lock:
                now = self.clock()
                delay = max(0.0, (self.next_at or now) - now)
                if delay <= 0:
                    # No reservation queue or accumulated tokens: after a late
                    # wakeup only one thread gets permission, with no burst.
                    self.next_at = now + self.interval
                    return True
            # Never hold the gate while sleeping or waiting for an HTTP reply.
            if not _wait(delay, cancel_event, self.clock, self.sleep):
                return False
        return False

    def cooldown(self, delay: float) -> None:
        with self.lock:
            self.next_at = max(self.next_at or 0.0, self.clock() + delay)


class ApiClient:
    """Concurrent HTTP client with shared GET/PATCH pacing and 429 cooldowns.

    ``audit(event, **fields)`` receives no token, query, body, or raw exception.
    The audit callback must be thread-safe. Production openers are thread-local;
    an injected ``opener`` must expose ``open`` and be safe for its test callers.
    Clock/sleep/wall_clock/jitter injection is intended for deterministic tests.
    ``jitter`` is called with no arguments and returns a value in [0, 1].
    """

    def __init__(self, token: str, audit: Callable[..., None], read_rps: float = 30,
                 write_rps: float = 4, timeout: float = 30, max_attempts: int = 5,
                 *, opener=None, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep,
                 wall_clock: Callable[[], float] = time.time,
                 jitter: Callable[[], float] = random.random) -> None:
        if not isinstance(token, str) or not token or any(ord(c) < 33 or ord(c) > 126 for c in token):
            raise ValueError("token must be a nonempty ASCII string without whitespace or controls")
        if not callable(audit):
            raise ValueError("audit must be callable")
        read_rps = _positive_number(read_rps, "read_rps", 40)
        write_rps = _positive_number(write_rps, "write_rps", 5)
        self.timeout = _positive_number(timeout, "timeout")
        if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or not 1 <= max_attempts <= 20:
            raise ValueError("max_attempts must be an integer between 1 and 20")
        self.max_attempts = max_attempts
        self._token = token
        self._audit = audit
        self._opener = opener
        self._local = threading.local()
        self._clock = clock
        self._sleep, self._wall_clock, self._jitter = sleep, wall_clock, jitter
        self._limiters = {"GET": _Limiter(read_rps, clock, sleep),
                          "PATCH": _Limiter(write_rps, clock, sleep)}

    def _thread_opener(self):
        if self._opener is not None:
            return self._opener
        if not hasattr(self._local, "opener"):
            self._local.opener = urllib.request.build_opener(_NoRedirect())
        return self._local.opener

    def _retry_after(self, headers) -> float:
        value = headers.get("Retry-After") if headers is not None else None
        if not value:
            return 0.0
        try:
            seconds = float(value)
        except (ValueError, TypeError):
            try:
                date = email.utils.parsedate_to_datetime(value)
                if date.tzinfo is None:
                    date = date.replace(tzinfo=timezone.utc)
                seconds = date.timestamp() - self._wall_clock()
            except (TypeError, ValueError, OverflowError):
                return 0.0
        return max(0.0, seconds) if math.isfinite(seconds) else 0.0

    def request(self, method: str, path: str,
                params: Mapping[str, Any] | None = None, *,
                json_body: dict | None = None,
                cancel_event: threading.Event | None = None,
                max_attempts: int | None = None) -> dict:
        if not isinstance(method, str):
            raise ValueError("only GET and PATCH are supported")
        method = method.upper()
        if method not in self._limiters:
            raise ValueError("only GET and PATCH are supported")
        attempts_limit = self.max_attempts if max_attempts is None else max_attempts
        if (isinstance(attempts_limit, bool) or not isinstance(attempts_limit, int)
                or not 1 <= attempts_limit <= self.max_attempts):
            raise ValueError("max_attempts must be an integer from 1 to the client limit")
        body = None
        if method == "GET":
            if json_body is not None:
                raise ValueError("GET must not include json_body")
        else:
            if not isinstance(json_body, dict):
                raise ValueError("PATCH requires json_body as a JSON object")
            try:
                # Encode once: retries send identical bytes even if a caller
                # later mutates its dictionary. Do not expose payload values
                # through serialization exceptions or audit messages.
                body = json.dumps(json_body, ensure_ascii=False, allow_nan=False,
                                  separators=(",", ":")).encode("utf-8")
            except (TypeError, ValueError, UnicodeError, RecursionError):
                raise ValueError("json_body must contain valid JSON values") from None
        if (not isinstance(path, str) or not path.startswith("/")
                or path.startswith("//") or any(c in path for c in "?#\\")
                or any(ord(c) < 33 or ord(c) > 126 for c in path)):
            raise ValueError("path must be an ASCII absolute API path without query or fragment")
        query = urllib.parse.urlencode(params or {}, doseq=True)
        url = BASE_URL + path + ("?" + query if query else "")
        return self._request(method, path, url, body, cancel_event, attempts_limit)

    def _request(self, method: str, path: str, url: str, request_body: bytes | None,
                 cancel_event: threading.Event | None, max_attempts: int) -> dict:
        uncertain = False
        if cancel_event is not None and cancel_event.is_set():
            raise ApiError("cancelled")
        opener = self._thread_opener()
        for attempt in range(1, max_attempts + 1):
            if cancel_event is not None and cancel_event.is_set():
                raise ApiError("cancelled", attempts=attempt - 1, uncertain=uncertain)
            request_headers = {"Authorization": f"OAuth {self._token}",
                               "Accept": "application/json",
                               "User-Agent": "disk-disable-public-links/1.0"}
            if method == "PATCH":
                request_headers["Content-Type"] = "application/json"
            request = urllib.request.Request(url, method=method, data=request_body,
                                             headers=request_headers)
            status, headers, body = None, None, b""
            self._audit("http_attempt", method=method, path=path, attempt=attempt)
            # Audit may fsync and take time. Gate immediately before sending so
            # a slow audit cannot move one send close to the following send.
            if (not self._limiters[method].acquire(cancel_event)
                    or (cancel_event is not None and cancel_event.is_set())):
                raise ApiError("cancelled", attempts=attempt - 1, uncertain=uncertain)
            try:
                with opener.open(request, timeout=self.timeout) as response:
                    status, headers = response.status, response.headers
                    if status == 200:
                        body = response.read(MAX_RESPONSE_BYTES + 1)
                code = f"http_{status}"
            except urllib.error.HTTPError as error:
                status, headers = error.code, error.headers
                error.close()
                code = f"http_{status}"
            except (urllib.error.URLError, OSError, http.client.HTTPException):
                code = "network_error"
                uncertain = uncertain or method == "PATCH"

            if status in {401, 403} and cancel_event is not None:
                # Publish before auditing so queued work stops even if fsync is
                # slow. Responses already in flight are still fully recorded.
                cancel_event.set()
            retry_after = self._retry_after(headers)
            backoff = min(30.0, 2.0 ** (attempt - 1) + self._jitter())
            delay = max(backoff, retry_after)
            if status == 429 or (status in RETRY_STATUSES and status >= 500 and retry_after > 0):
                # Publish server-directed delays even when this request has
                # exhausted its retries. A workflow may reconcile with GET
                # and issue its next PATCH as a separate single-attempt call.
                self._limiters[method].cooldown(delay)

            if status == 200 and code != "network_error":
                result = None
                if len(body) > MAX_RESPONSE_BYTES:
                    code = "response_too_large"
                elif method == "PATCH" and not body:
                    result, code = {}, ""
                else:
                    try:
                        result = json.loads(body, parse_constant=_reject_json_constant)
                        code = "invalid_response_type" if not isinstance(result, dict) else ""
                    except (ValueError, UnicodeError, RecursionError):
                        code = "invalid_json"
                if not code:
                    self._audit("http_result", method=method, path=path, status=status,
                                attempt=attempt, error_code=None)
                    return result
                uncertain = uncertain or method == "PATCH"

            if method == "PATCH" and status is not None and (200 <= status < 300 or status >= 500):
                uncertain = True
            self._audit("http_result", method=method, path=path, status=status,
                        attempt=attempt, error_code=code)
            retryable = code == "network_error" or status in RETRY_STATUSES
            if not retryable or attempt == max_attempts:
                raise ApiError(code, status=status, attempts=attempt, uncertain=uncertain)
            self._audit("http_retry", method=method, path=path, status=status,
                        attempt=attempt, error_code=code, delay=delay)
            if not _wait(delay, cancel_event, self._clock, self._sleep):
                raise ApiError("cancelled", attempts=attempt, uncertain=uncertain)
        raise AssertionError("unreachable")
