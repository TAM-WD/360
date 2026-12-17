"""Read-only Calendar REST API with complete cursor pagination.

Responses remain JSON dictionaries; event normalization belongs to the collector.
See https://yandex.ru/dev/yandex-360/calendar/ru/ for the API contract.
"""
from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime, timezone
import logging
from urllib.parse import quote

from .clients import User
from .config import Settings
from .tokens import TokenManager
from .transport import ApiError, Http


BASE_URL = "https://cloud-api.yandex.net/v1/calendar"
log = logging.getLogger(__name__)


class CalendarREST:
    def __init__(self, http: Http, tokens: TokenManager, settings: Settings):
        self.http, self.tokens, self.settings = http, tokens, settings
        self.page_size = min(100, settings.collection.page_size)
        if self.page_size < 1:
            raise ApiError(None, "Размер страницы Calendar API должен быть положительным", operation="calendar_rest")

    def _request(self, user: User, method: str, path: str, *, params=None, body=None) -> dict:
        for refresh in range(2):
            token = self.tokens.get(user.id)
            kwargs = {"params": dict(params or {})}
            if body is not None:
                kwargs["json"] = dict(body)
            try:
                response = self.http.request(
                    method, BASE_URL + path, expected=(200,),
                    headers={"Authorization": f"OAuth {token}", "Accept": "application/json"},
                    rate_key="calendar:" + user.id, **kwargs)
            except ApiError as exc:
                exc.operation = exc.operation or "calendar_rest"
                if exc.status != 401 or refresh:
                    raise
                self.tokens.invalidate(user.id, token)
                continue
            try:
                data = response.json()
            except (ValueError, TypeError):
                raise ApiError(None, "Некорректный JSON Calendar API", operation="calendar_rest") from None
            if not isinstance(data, dict):
                raise ApiError(None, "Ожидался JSON-объект Calendar API", operation="calendar_rest")
            return data
        raise ApiError(401, "Токен Calendar API не принят после обновления", operation="calendar_rest")

    def _pages(self, user: User, method: str, path: str, *, params=None, body=None) -> list[dict]:
        query = {**(params or {}), "limit": self.page_size}
        items: list[dict] = []
        seen: set[str] = set()
        page_number = 0
        # Fixed stage labels only: paths may contain event identifiers, and neither
        # request parameters nor opaque cursor/body values belong in the log.
        stage = {"/rooms": "rooms", "/events": "events",
                 "/free-busy/rooms/search": "free_busy"}.get(path, "calendar_page")
        if path.startswith("/events/"):
            if path.endswith("/participants"):
                stage = "participants"
        while True:
            data = self._request(user, method, path, params=query, body=body)
            page = data.get("items")
            if not isinstance(page, list) or any(not isinstance(item, dict) for item in page):
                raise ApiError(None, "Некорректная страница Calendar API; выборка неполная", operation="calendar_rest")
            items.extend(page)
            page_number += 1
            paginated = "iteration_key" in data
            if (page_number > 1 or paginated) and (page_number == 1 or page_number % 10 == 0 or not paginated):
                log.info("REST: stage=%s; user=%s; страница=%s; получено=%s; завершено=%s",
                         stage, user.email, page_number, len(items), not paginated)
            if not paginated:
                return items
            cursor = data["iteration_key"]
            if not isinstance(cursor, str) or not cursor:
                raise ApiError(None, "Некорректный курсор Calendar API; выборка неполная", operation="calendar_rest")
            if cursor in seen:
                raise ApiError(None, "Повторный курсор Calendar API; выборка неполная", operation="calendar_rest")
            seen.add(cursor)
            query["iteration_key"] = cursor

    @staticmethod
    def _range(start: datetime, end: datetime) -> dict[str, str]:
        if start.utcoffset() is None or end.utcoffset() is None:
            raise ApiError(None, "Границы периода Calendar API должны содержать часовой пояс", operation="calendar_rest")
        if end <= start:
            raise ApiError(None, "Конец периода Calendar API должен быть позже начала", operation="calendar_rest")
        return {key: value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
                for key, value in (("from", start), ("to", end))}

    @staticmethod
    def _identifier(value: str) -> str:
        if not isinstance(value, str) or not value:
            raise ApiError(None, "Пустой или некорректный идентификатор Calendar API", operation="calendar_rest")
        return quote(value, safe="")

    @classmethod
    def _event_identifier(cls, value: str) -> str:
        if isinstance(value, str) and value.startswith("rest:"):
            raise ApiError(None, "Внутренний uid нельзя передавать как event_id; используйте rest_event_id из ответа API",
                           operation="calendar_rest")
        return cls._identifier(value)

    @staticmethod
    def _recurrence(recurrence_id: str | None) -> dict[str, str]:
        # Keep the server's occurrence identifier intact, including its precision.
        if recurrence_id is None:
            return {}
        if not isinstance(recurrence_id, str) or not recurrence_id:
            raise ApiError(None, "Некорректный идентификатор повтора Calendar API", operation="calendar_rest")
        return {"recurrence_id": recurrence_id}

    def rooms(self, user: User) -> list[dict]:
        return self._pages(user, "GET", "/rooms")

    def busy(self, user: User, room_id: str, start: datetime, end: datetime) -> list[dict]:
        self._identifier(room_id)
        return self._pages(user, "POST", "/free-busy/rooms/search",
                           body={**self._range(start, end), "room_id": room_id})

    def events(self, user: User, start: datetime, end: datetime,
               event_ids: Iterable[str] | None = None) -> list[dict]:
        params = {**self._range(start, end), "time_zone": self.settings.timezone,
                  "calendar_visibility": "ALL", "opacity": "ALL",
                  "include_declined_events": "true"}
        if event_ids is not None:
            ids = [event_ids] if isinstance(event_ids, str) else list(event_ids)
            if not ids:
                return []
            for value in ids:
                self._event_identifier(value)
                if "," in value:
                    raise ApiError(None, "Идентификатор события не должен содержать запятую", operation="calendar_rest")
            params["event_ids"] = ",".join(dict.fromkeys(ids))
        return self._pages(user, "GET", "/events", params=params)

    def event(self, user: User, event_id: str, recurrence_id: str | None = None) -> dict:
        # Unlike GET /events, this endpoint documents no time_zone parameter.
        # Preserve its recurrence identifier and interpret response timestamps only
        # with the explicit timezone returned in start/end.
        return self._request(user, "GET", "/events/" + self._event_identifier(event_id),
                             params=self._recurrence(recurrence_id))

    def participants(self, user: User, event_id: str,
                     recurrence_id: str | None = None) -> list[dict]:
        return self._pages(user, "GET", "/events/" + self._event_identifier(event_id) + "/participants",
                           params=self._recurrence(recurrence_id))

