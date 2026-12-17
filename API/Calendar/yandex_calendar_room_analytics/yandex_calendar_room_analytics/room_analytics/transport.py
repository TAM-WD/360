"""Bounded retries, process-wide rate limit and thread-local HTTP sessions."""
from __future__ import annotations

import random
import logging
import math
import threading
import time
from collections import deque
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import urlsplit

import requests


log = logging.getLogger(__name__)


class ProgressHeartbeat:
    """Report CPU work or an in-flight call without cancelling the operation."""
    def __init__(self, label, interval=30):
        self.label = label
        self.interval = interval
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        started = time.monotonic()
        while not self._stop.wait(self.interval):
            log.info("%s: работа продолжается; прошло %.0f с", self.label, time.monotonic() - started)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._thread.join(timeout=1)


class ApiError(RuntimeError):
    def __init__(self, status: int | None, message: str, *, operation: str | None = None):
        super().__init__(message)
        self.status = status
        self.operation = operation


class WindowLimiter:
    def __init__(self, limit: int, window: float = 3600, clock=time.monotonic, sleep=time.sleep):
        self.limit, self.window, self.clock, self.sleep = limit, window, clock, sleep
        self.times = deque()
        self.lock = threading.Lock()
        self.label = "ограничение частоты"

    def acquire(self):
        while True:
            with self.lock:
                now = self.clock()
                while self.times and self.times[0] <= now - self.window:
                    self.times.popleft()
                if len(self.times) < self.limit:
                    self.times.append(now)
                    return
                delay = self.times[0] + self.window - now
            if delay >= 1:
                log.info("Ожидание лимита (%s): осталось %.1f с; работа продолжается", self.label, delay)
            self.sleep(min(30, max(0.01, delay)))


class Http:
    def __init__(self, rate: float = 4, timeout: float = 30, attempts: int = 4, token_limit: int = 1000,
                 *, max_retry_wait_seconds: float = 3600):
        self.interval = 1 / rate
        self.timeout = timeout
        # A deadline checked as body chunks arrive. Socket read timeout still
        # bounds a stalled read; this also rejects a continuously trickling body.
        self.response_budget = max(60, timeout * 4)
        self.attempts = attempts
        self._next = 0.0
        self._lock = threading.Lock()
        self._local = threading.local()
        self._sessions: list[requests.Session] = []
        self.requests_count = 0
        self.token_limiter = WindowLimiter(token_limit)
        self.token_limiter.label = "выдача временных токенов"
        self._user_limiters: dict[str, WindowLimiter] = {}
        self._cooldowns: dict[str, float] = {}
        if not math.isfinite(max_retry_wait_seconds) or max_retry_wait_seconds < 0:
            raise ValueError("Максимальная пауза HTTP должна быть конечной и неотрицательной")
        self.max_retry_wait_seconds = max_retry_wait_seconds

    def _wait_cooldown(self, key):
        """One cooldown for concurrent requests sharing the same API quota."""
        while True:
            with self._lock:
                delay = self._cooldowns.get(key, 0) - time.monotonic()
            if delay <= 0:
                return
            if delay > self.max_retry_wait_seconds:
                raise ApiError(429, f"Сервер требует паузу {math.ceil(delay)} с; повторите запуск позже")
            log.info("HTTP 429: общая пауза лимита, осталось %.1f с; работа продолжается", delay)
            time.sleep(min(30, delay))

    @staticmethod
    def _sleep_retry(delay):
        # Chunk waits so long Retry-After values remain visible in run.log.
        while delay > 0:
            if delay >= 30:
                log.info("HTTP: ожидание повтора, осталось %.1f с; работа продолжается", delay)
            pause = min(30, delay)
            time.sleep(pause)
            delay -= pause

    def _pace(self):
        with self._lock:
            now = time.monotonic()
            delay = max(0, self._next - now)
            self._next = max(now, self._next) + self.interval
            self.requests_count += 1
        if delay:
            time.sleep(delay)

    def _session(self) -> requests.Session:
        if not hasattr(self._local, "session"):
            session = requests.Session()
            # Never read ~/.netrc: it can override an explicit OAuth header.
            session.trust_env = False
            session.headers["User-Agent"] = "yandex-room-analytics/0.8.0"
            self._local.session = session
            with self._lock:
                self._sessions.append(session)
        return self._local.session

    @staticmethod
    def retry_delay(response, attempt: int) -> float:
        value = response.headers.get("Retry-After", "") if response is not None else ""
        if value:
            try:
                seconds = float(value)
                if math.isfinite(seconds):
                    return max(0, seconds)
            except (ValueError, TypeError, OverflowError):
                try:
                    stamp = parsedate_to_datetime(value)
                    if stamp.tzinfo is None:
                        stamp = stamp.replace(tzinfo=timezone.utc)
                    return max(0, (stamp - datetime.now(timezone.utc)).total_seconds())
                except (ValueError, TypeError, OverflowError, AttributeError):
                    pass
        return min(30, 2 ** attempt) + random.uniform(0, 0.5)

    def request(self, method: str, url: str, *, expected=(200,), rate_key: str | None = None,
                max_attempts: int | None = None, **kwargs):
        attempts = self.attempts if max_attempts is None else max_attempts
        if attempts < 1:
            raise ValueError("max_attempts должен быть положительным")
        limiter = None
        cooldown_key = rate_key or "host:" + (urlsplit(url).hostname or "unknown")
        if rate_key is not None:
            with self._lock:
                limiter = self._user_limiters.setdefault(rate_key, WindowLimiter(5, window=1))
        for attempt in range(attempts):
            self._wait_cooldown(cooldown_key)
            if url == "https://oauth.yandex.ru/token":
                self.token_limiter.acquire()
            self._pace()
            if limiter is not None:
                limiter.acquire()
            # Another worker may have received 429 while this one was pacing.
            self._wait_cooldown(cooldown_key)
            response = None
            try:
                started = time.monotonic()
                # Waiting for the first headers or accumulating a streaming chunk
                # may take longer than one heartbeat interval. This reports an
                # outstanding read, not successful progress or a hard deadline.
                with ProgressHeartbeat("HTTP: ожидание ответа/чтение"):
                    response = self._session().request(
                        method, url, timeout=(min(10, self.timeout), self.timeout),
                        allow_redirects=False, stream=True, **kwargs)
                    body = bytearray()
                    for chunk in response.iter_content(8192):
                        if time.monotonic() - started > self.response_budget:
                            raise requests.Timeout("Суммарное время чтения ответа превышено")
                        body.extend(chunk)
                        if len(body) > 32 * 1024 * 1024:
                            raise ApiError(response.status_code, "Ответ больше 32 MiB; уменьшите query_chunk_days")
                    if time.monotonic() - started > self.response_budget:
                        raise requests.Timeout("Суммарное время чтения ответа превышено")
                    response._content = bytes(body)
                    response._content_consumed = True
            except requests.RequestException:
                if response is not None:
                    response.close()
                response = None
                if attempt + 1 == attempts:
                    log.warning("HTTP: сетевая ошибка/таймаут; попытки %s/%s исчерпаны", attempt + 1, attempts)
                    raise ApiError(None, "Сетевая ошибка/таймаут; лимит повторов исчерпан") from None
            finally:
                if response is not None:
                    response.close()
            if response is not None:
                if response.status_code in expected:
                    return response
                if response.status_code == 429:
                    delay = self.retry_delay(response, attempt)
                    with self._lock:
                        self._cooldowns[cooldown_key] = max(
                            self._cooldowns.get(cooldown_key, 0), time.monotonic() + delay)
                    log.warning("HTTP 429: попытка %s/%s; пауза лимита %.1f с", attempt + 1, attempts, delay)
                if response.status_code not in {429, 500, 502, 503, 504} or attempt + 1 == attempts:
                    # Deliberately omit body, request URL, headers and secrets.
                    raise ApiError(response.status_code, f"HTTP {response.status_code}")
                if response.status_code == 429:
                    # The next attempt (and other requests with this quota key)
                    # observes the complete server delay, never a truncated one.
                    continue
            delay = self.retry_delay(response, attempt)
            status = response.status_code if response is not None else "network"
            log.warning("HTTP %s: попытка %s/%s; повтор через %.1f с", status, attempt + 1, attempts, delay)
            if delay > self.max_retry_wait_seconds:
                raise ApiError(response.status_code if response is not None else None,
                               f"Сервер требует паузу {math.ceil(delay)} с; повторите запуск позже")
            self._sleep_retry(delay)
        raise ApiError(None, "Лимит повторов исчерпан")

    def close(self):
        for session in self._sessions:
            session.close()
