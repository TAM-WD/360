from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field

from .transport import ApiError, Http


@dataclass(repr=False)
class Token:
    value: str = field(repr=False)
    deadline: float


class TokenManager:
    """In-memory cache with per-user single-flight refresh. No token persistence."""

    def __init__(self, http: Http, client_id: str, client_secret: str,
                 clock=time.monotonic):
        self.http = http
        self._client_id = client_id
        self._client_secret = client_secret
        self._clock = clock
        self._cache: dict[str, Token] = {}
        self._locks: dict[str, threading.Lock] = {}
        self._guard = threading.Lock()

    def get(self, user_id: str) -> str:
        with self._guard:
            lock = self._locks.setdefault(user_id, threading.Lock())
        with lock:
            token = self._cache.get(user_id)
            if token and self._clock() < token.deadline:
                return token.value
            requested_at = self._clock()
            try:
                response = self.http.request("POST", "https://oauth.yandex.ru/token", data={
                    "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
                    "client_id": self._client_id, "client_secret": self._client_secret,
                    "subject_token": user_id,
                    "subject_token_type": "urn:yandex:params:oauth:token-type:uid",
                })
            except ApiError as exc:
                exc.operation = exc.operation or "token_exchange"
                raise
            try:
                payload = response.json()
                value = payload["access_token"]
                lifetime = float(payload["expires_in"])
                if not isinstance(value, str) or not value or lifetime <= 0:
                    raise ValueError()
            except (ValueError, KeyError, TypeError):
                raise ApiError(None, "Некорректный ответ token endpoint", operation="token_exchange") from None
            # Refresh early; short lifetimes still retain a useful portion.
            margin = min(60, lifetime * 0.1)
            self._cache[user_id] = Token(value, requested_at + lifetime - margin)
            return value

    def invalidate(self, user_id: str, rejected_token: str):
        with self._guard:
            lock = self._locks.setdefault(user_id, threading.Lock())
        with lock:
            token = self._cache.get(user_id)
            if token and token.value == rejected_token:
                self._cache.pop(user_id, None)

    def clear(self):
        self._cache.clear()
