"""Complete mocked API pipeline; reject any undeclared endpoint."""
from room_analytics.collect import collect
from room_analytics.config import from_dict
from room_analytics.transport import ApiError
from test_clients import response


def config():
    return from_dict({"start": "2026-10-05", "end": "2026-10-06", "org_id": "123",
                      "collection": {"backend": "API_FULL", "organization_domains": ["example.com"]},
                      "rooms": [{"email": "room@example.com"}]})


def environment(monkeypatch):
    for name in ("YANDEX_DIRECTORY_TOKEN", "YANDEX_SERVICE_CLIENT_ID", "YANDEX_SERVICE_CLIENT_SECRET"):
        monkeypatch.setenv(name, "test-secret-never-persist")


class FakeLiveHttp:
    fail_user = False
    requests_count = 0
    methods = []

    def __init__(self, *args):
        self.requests_count = 0
        self.methods = []

    def request(self, method, url, **kwargs):
        self.requests_count += 1
        self.methods.append(method)
        assert method in {"GET", "POST"}, "Calendar API must not use CalDAV methods"
        if "oauth.yandex.ru" in url:
            return response({"access_token": "secret-" + kwargs["data"]["subject_token"], "expires_in": 3600})
        if '/v1/calendar/' in url:
            if self.fail_user and kwargs["headers"].get("Authorization") == "OAuth secret-2":
                raise ApiError(403, "HTTP 403")
            assert kwargs['rate_key'].startswith('calendar:')
            moment = lambda hour: {'date_time': f'2026-10-05T{hour:02d}:00:00', 'time_zone': 'Europe/Moscow'}
            if url.endswith('/free-busy/rooms/search'):
                assert kwargs['json']['room_id'] == 'room-1'
                items = [{'event_id': 'event-1', 'start': moment(9), 'end': moment(10)}]
            elif url.endswith('/rooms'):
                items = [{'room_id': 'room-1', 'email': 'room@example.com'}]
            elif url.endswith('/participants'):
                items = [{'email': addr, 'participation_type': 'ATTENDEE', 'decision': decision}
                         for addr, decision in [('anna@example.com', 'ACCEPTED'),
                                                ('boris@example.com', 'NEEDS_ACTION'),
                                                ('vera@example.com', 'ACCEPTED')]]
            else:
                assert url.endswith('/events')
                assert kwargs['params']['include_declined_events'] == 'true'
                items = [{'event_id': 'event-1', 'start': moment(9), 'end': moment(10),
                          'summary': 'Встреча', 'organizer': 'anna@example.com',
                          'description': 'private description must not persist',
                          'conference': {'password': 'meeting-password'}}]
            return response({'items': items})
        if url.endswith('/organizations/123/rooms'):
            return response({'items': [{'id': 'room-1', 'email': 'room@example.com'}],
                             'offset': 0, 'limit': 100, 'total': 1})
        assert url.endswith('/organizations/123/users'), f'Unexpected route: {url}'
        return response({"items": [{"id": "1", "email": "anna@example.com"},
                                    {"id": "2", "email": "boris@example.com"}],
                          "offset": 0, "limit": 100, "total": 2})

    def close(self):
        pass


def test_full_mocked_pipeline_uses_server_id_without_ical_uid(monkeypatch):
    environment(monkeypatch)
    monkeypatch.setattr("room_analytics.collect.Http", FakeLiveHttp)
    snapshot = collect(config())
    assert snapshot["issues"] == []
    assert snapshot['schema_version'] == 2
    assert snapshot['backend'] == 'API_FULL'
    assert len(snapshot["events"]) == 1
    assert snapshot['coverage']['collection_complete']
    assert snapshot["coverage"]["complete"]
    event = snapshot['events'][0]
    assert event['rest_event_id'] == 'event-1'
    assert event['people_expected'] == 3
    assert event['summary'] == 'Встреча'
    assert set(event['sources']) == {'rest_freebusy', 'rest_events', 'rest_participants'}
    assert snapshot['coverage']['user_filters']['organization_domains'] == ['example.com']
    for private in ('test-secret', 'meeting-password', 'private description'):
        assert private not in str(snapshot)


def test_selected_user_access_failure_is_visible(monkeypatch):
    from dataclasses import replace
    environment(monkeypatch)
    monkeypatch.setattr("room_analytics.collect.Http", FakeLiveHttp)
    monkeypatch.setattr(FakeLiveHttp, "fail_user", True)
    settings = config()
    settings = replace(settings, collection=replace(settings.collection, user_emails=('boris@example.com',)))
    snapshot = collect(settings)
    assert not snapshot["coverage"]["collection_complete"]
    assert not snapshot['coverage']['occupancy_complete']
    assert any(issue.get('status') == 403 for issue in snapshot['issues'] + snapshot['warnings'])
    assert not snapshot["events"]
