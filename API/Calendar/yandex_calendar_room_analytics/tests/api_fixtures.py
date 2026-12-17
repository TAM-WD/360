"""Offline Calendar API payloads and instrumented clients."""
from copy import deepcopy
from room_analytics.clients import User
from room_analytics.config import from_dict
from room_analytics.transport import ApiError

ROOM = "room@example.com"
ROOM_ID = "123e4567-e89b-12d3-a456-426655440000"
ANNA = User("1", "anna@example.com")
BORIS = User("2", "boris@example.com")
USERS = [ANNA, BORIS]
_DEFAULT = object()


def config(*, end="2026-10-06", start="2026-10-05", room_id=ROOM_ID, policy="non_declined", **collection):
    return from_dict({"start": start, "end": end, "org_id": "10", "timezone": "Europe/Moscow",
                      "rooms": [{"email": ROOM, "room_id": room_id}],
                      "analytics": {"room_status_policy": policy},
                      "collection": collection})


def busy(*, event_id="rest-event", start="2026-10-05T09:00:00", end="2026-10-05T10:00:00", rid=None):
    value = {"event_id": event_id, "start": {"date_time": start, "time_zone": "Europe/Moscow"},
             "end": {"date_time": end, "time_zone": "Europe/Moscow"}}
    if rid is not None:
        value["recurrence_id"] = rid
    return value


def metadata(*, uid="meeting", summary="Встреча", sequence=0, **kwargs):
    return {**busy(**kwargs), "ical_uid": uid, "organizer": ANNA.email, "summary": summary,
            "sequence": sequence, "updated_at": "2026-10-01T09:00:00Z"}


def participants():
    return [{"email": user, "decision": status, "participation_type": "ATTENDEE"}
            for user, status in [(ANNA.email, "ACCEPTED"), (BORIS.email, "NEEDS_ACTION"),
                                 ("vera@example.com", "ACCEPTED")]]


class FakeREST:
    def __init__(self, *, busy_items=_DEFAULT, event_items=_DEFAULT, details=_DEFAULT,
                 participant_items=_DEFAULT, room_items=_DEFAULT, overrides=None):
        self.busy_items = [busy()] if busy_items is _DEFAULT else busy_items
        self.event_items = [metadata()] if event_items is _DEFAULT else event_items
        self.details = {"rest-event": metadata()} if details is _DEFAULT else details
        self.participant_items = participants() if participant_items is _DEFAULT else participant_items
        self.room_items = [{"room_id": ROOM_ID, "email": ROOM, "name": "Room"}] if room_items is _DEFAULT else room_items
        self.overrides = overrides or {}
        self.calls = []

    def _value(self, method, user, default, *arguments):
        self.calls.append((method, user.email, arguments))
        value = self.overrides.get((method, user.email), default)
        if callable(value):
            value = value(*arguments)
        if isinstance(value, Exception):
            raise value
        return deepcopy(value)

    def rooms(self, user):
        return self._value("rooms", user, self.room_items)

    def busy(self, user, room_id, start, end):
        return self._value("busy", user, self.busy_items, room_id, start, end)

    def events(self, user, start, end, event_ids=None):
        return self._value("events", user, self.event_items, start, end, event_ids)

    def event(self, user, event_id, recurrence_id=None):
        default = self.details.get(event_id, ApiError(404, "HTTP 404")) if isinstance(self.details, dict) else self.details
        return self._value("event", user, default, event_id, recurrence_id)

    def participants(self, user, event_id, recurrence_id=None):
        return self._value("participants", user, self.participant_items, event_id, recurrence_id)


class FakeDirectory:
    def __init__(self, room_items=None):
        self.room_items = room_items or []
        self.calls = 0

    def rooms(self):
        self.calls += 1
        return deepcopy(self.room_items)

