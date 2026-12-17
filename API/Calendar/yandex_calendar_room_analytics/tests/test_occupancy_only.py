"""Independent route-constrained checks for the room-only REST mode."""
import csv
import json
from urllib.parse import urlsplit

import pytest

from room_analytics.cli import main
from room_analytics.collect import collect
from room_analytics.config import from_dict
from room_analytics.transport import ApiError
from test_clients import response
from test_collection import environment


READER_UID = '1130000000000001'
READER_EMAIL = 'reader@example.com'


def settings():
    return from_dict({'start': '2026-10-05', 'end': '2026-10-06', 'org_id': '123',
                      'room_selection': 'all',
                      'collection': {'backend': 'API_NO_EMPLOYESS', 'rest_user_uid': READER_UID,
                                     'rest_user_email': READER_EMAIL}})


class OccupancyHttp:
    """Every unexpected route fails, including employee listings and event reads."""
    def __init__(self):
        self.requests_count = 0
        self.trace = []
        self.subjects = []
        self.closed = False
        self.empty = False
        self.fail_rooms = {}
        self.force_refresh = False
        self.refreshed = False
        self.office_error = None
        self.malformed = False

    def request(self, method, url, **kwargs):
        self.requests_count += 1
        parts = urlsplit(url)
        path = parts.path
        self.trace.append((method, path))
        if parts.netloc == 'oauth.yandex.ru':
            assert (method, path) == ('POST', '/token')
            subject = kwargs['data']['subject_token']
            assert subject == READER_UID, 'Room-only mode must never mint another employee token'
            self.subjects.append(subject)
            return response({'access_token': 'private-reader-token-' + str(len(self.subjects)), 'expires_in': 3600})
        assert parts.netloc == 'cloud-api.yandex.net', 'Unexpected host, possibly CalDAV'
        assert not any(part in path.split('/') for part in ('users', 'domains', 'events', 'participants', 'calendars'))
        if path == '/v1/directory/organizations/123/rooms':
            assert method == 'GET'
            items = [{'id': f'room-{i}', 'email': f'room{i}@example.com',
                      'name': f'Комната {i}', 'office_id': 'office-1'} for i in (1, 2)]
            return response({'items': items, 'offset': 0, 'limit': 100, 'total': 2})
        if path == '/v1/directory/organizations/123/offices':
            assert method == 'GET'
            if self.office_error:
                raise ApiError(self.office_error, 'office lookup unavailable')
            return response({'items': [{'id': 'office-1', 'name': 'Москва'}],
                             'offset': 0, 'limit': 100, 'total': 1})
        assert kwargs['rate_key'] == 'calendar:' + READER_UID
        assert kwargs['headers']['Authorization'].startswith('OAuth private-reader-token-')
        if path == '/v1/calendar/rooms':
            assert method == 'GET'
            return response({'items': [{'room_id': f'room-{i}', 'email': f'room{i}@example.com'} for i in (1, 2)]})
        assert (method, path) == ('POST', '/v1/calendar/free-busy/rooms/search'), 'Unexpected write or metadata endpoint'
        room_id = kwargs['json']['room_id']
        assert room_id in {'room-1', 'room-2'}
        if self.force_refresh and not self.refreshed:
            self.refreshed = True
            raise ApiError(401, 'token expired')
        if room_id in self.fail_rooms:
            raise ApiError(self.fail_rooms[room_id], 'room access denied')
        moment = lambda hour: {'date_time': f'2026-10-05T{hour:02d}:00:00', 'time_zone': 'Europe/Moscow'}
        items = [{'event_id': 'booking-' + room_id, 'start': moment(9), 'end': moment(10),
                  'summary': 'unrequested-private-title', 'organizer': 'private-person@example.com',
                  'participants': [{'email': 'private-attendee@example.com'}]}]
        if self.malformed:
            items[0]['end'] = moment(8)
        return response({'items': [] if self.empty else items})

    def close(self):
        self.closed = True


def install(monkeypatch):
    environment(monkeypatch)
    http = OccupancyHttp()
    monkeypatch.setattr('room_analytics.collect.Http', lambda *args: http)

    def forbidden(*args, **kwargs):
        pytest.fail('Employee data collection must never run in API_NO_EMPLOYESS')

    monkeypatch.setattr('room_analytics.collect.Directory.users', forbidden)
    monkeypatch.setattr('room_analytics.collect.Directory.domains', forbidden)
    monkeypatch.setattr('room_analytics.rest.CalendarREST.events', forbidden)
    monkeypatch.setattr('room_analytics.rest.CalendarREST.event', forbidden)
    monkeypatch.setattr('room_analytics.rest.CalendarREST.participants', forbidden)
    return http


def test_occupancy_mode_uses_only_room_reads_and_one_uid_and_keeps_details_unknown(monkeypatch):
    http = install(monkeypatch)
    snapshot = collect(settings())
    assert http.closed
    assert http.subjects == [READER_UID]
    assert set(http.trace) == {
        ('GET', '/v1/directory/organizations/123/rooms'),
        ('GET', '/v1/directory/organizations/123/offices'),
        ('POST', '/token'), ('POST', '/v1/calendar/free-busy/rooms/search')}
    coverage = snapshot['coverage']
    assert coverage['collection_complete'] is True
    assert coverage['complete'] is True
    assert coverage['occupancy_complete'] is True
    assert coverage['scope'] == 'rooms_only'
    assert coverage['users_total'] == 0
    assert coverage['employee_data_requested'] is False
    assert coverage['enrichment_requested'] is False
    assert coverage['enrichment_complete'] is None
    assert coverage['user_filters'] == {'applied': False, 'reason': 'employee_data_not_requested'}
    assert snapshot['issues'] == []
    assert len(snapshot['events']) == 2
    for event in snapshot['events']:
        assert event['organizer'] == '(не указан)'
        assert 'детали не запрашивались' in event['summary']
        assert {event[key] for key in ('people_expected', 'people_invited', 'people_accepted')} == {None}
        assert event['participation_complete'] is False
        assert event['sources'] == ['rest_freebusy']
    serialized = json.dumps(snapshot, ensure_ascii=False)
    for private in ('private-reader-token', 'test-secret', 'unrequested-private-title',
                    'private-person@example.com', 'private-attendee@example.com'):
        assert private not in serialized
    assert all(r['office_id'] == 'office-1' and r['office_name'] == 'Москва'
               for r in snapshot['settings']['rooms'])


def test_occupancy_auth_refresh_never_switches_to_another_uid(monkeypatch):
    http = install(monkeypatch)
    http.force_refresh = True
    snapshot = collect(settings())
    assert snapshot['coverage']['collection_complete'] is True
    assert http.subjects == [READER_UID, READER_UID]


def test_occupancy_successful_empty_busy_is_a_complete_empty_result(monkeypatch):
    http = install(monkeypatch)
    http.empty = True
    snapshot = collect(settings())
    assert snapshot['events'] == snapshot['rest_observations'] == snapshot['issues'] == []
    assert snapshot['coverage']['collection_complete'] is True
    assert snapshot['coverage']['occupancy_complete'] is True
    assert all(room['occupancy_complete'] for room in snapshot['coverage']['per_room'].values())


@pytest.mark.parametrize('status', [403, 429, 500])
def test_occupancy_busy_failure_keeps_successful_rooms_and_marks_missing_coverage(monkeypatch, status):
    http = install(monkeypatch)
    http.fail_rooms = {'room-2': status}
    snapshot = collect(settings())
    coverage = snapshot['coverage']
    assert coverage['occupancy_complete'] is coverage['collection_complete'] is False
    assert coverage['per_room']['room1@example.com']['occupancy_complete'] is True
    assert coverage['per_room']['room2@example.com']['occupancy_complete'] is False
    assert len(snapshot['events']) == 1
    assert snapshot['issues'] == [{'stage': 'rest_coverage', 'message': 'Занятость переговорки получена не полностью',
                                  'room': 'room2@example.com'}]
    assert any(warning.get('status') == status for warning in snapshot['warnings'])
    assert http.subjects == [READER_UID]


def test_occupancy_malformed_interval_is_not_a_complete_empty_result(monkeypatch):
    http = install(monkeypatch)
    http.malformed = True
    snapshot = collect(settings())
    assert snapshot['events'] == []
    assert snapshot['coverage']['collection_complete'] is False
    assert any(issue['stage'] == 'rest_freebusy_parse' for issue in snapshot['issues'])


def test_occupancy_office_failure_only_degrades_labels(monkeypatch):
    http = install(monkeypatch)
    http.office_error = 403
    snapshot = collect(settings())
    assert snapshot['coverage']['collection_complete'] is True
    assert len(snapshot['events']) == 2
    assert snapshot['issues'] == []
    assert any(warning['stage'] == 'office_lookup' for warning in snapshot['warnings'])
    assert all(room['office_id'] == 'office-1' and room['office_name'] == ''
               for room in snapshot['settings']['rooms'])


def write_config(tmp_path):
    path = tmp_path / 'occupancy.toml'
    path.write_text(f'''start = "2026-10-05"
end = "2026-10-06"
org_id = "123"
room_selection = "all"
[collection]
backend = "API_NO_EMPLOYESS"
rest_user_uid = "{READER_UID}"
rest_user_email = "{READER_EMAIL}"
''', encoding='utf-8')
    return path


@pytest.mark.parametrize('failed,expected_code', [(False, 0), (True, 2)])
def test_occupancy_cli_exit_code_matches_requested_collection_and_exports_unknown_people(
        tmp_path, monkeypatch, capsys, failed, expected_code):
    http = install(monkeypatch)
    if failed:
        http.fail_rooms = {'room-2': 403}
    out = tmp_path / 'result'
    code = main(['run', '--config', str(write_config(tmp_path)), '--out', str(out), '--format', 'csv'])
    assert code == expected_code
    snapshot = json.loads((out / 'snapshot.json').read_text(encoding='utf-8'))
    assert snapshot['coverage']['collection_complete'] is (not failed)
    assert snapshot['coverage']['complete'] is (not failed)
    assert (out / 'rest-light.json').is_file()
    with (out / 'events.csv').open(encoding='utf-8-sig', newline='') as handle:
        rows = list(csv.DictReader(handle, delimiter=';'))
    assert len(rows) == (1 if failed else 2)
    assert all(row['people_expected'] == row['people_invited'] == row['people_accepted'] == '' for row in rows)
    assert all(row['organizer_available'] == row['summary_available'] == 'false' for row in rows)
    assert all(row['office_id'] == 'office-1' and row['office_name'] == 'Москва' for row in rows)
    output = capsys.readouterr().out
    if not failed:
        assert 'Сбор выбранного API-режима завершён' in output
        assert 'CalDAV' not in output
    assert http.subjects == [READER_UID]


def test_occupancy_cli_rejects_employee_selection_before_any_http(tmp_path, monkeypatch):
    http = install(monkeypatch)
    assert main(['run', '--config', str(write_config(tmp_path)), '--user', 'someone@example.com',
                 '--out', str(tmp_path / 'result')]) == 1
    assert http.trace == []


def test_rest_cli_does_not_confuse_general_fullness_with_mode_specific_completeness(tmp_path, monkeypatch):
    http = install(monkeypatch)
    snapshot = collect(settings())
    snapshot['backend'] = 'API_FULL'
    snapshot['coverage']['collection_complete'] = False
    snapshot['coverage']['complete'] = True  # Never take this as REST-mode completeness.
    snapshot['issues'] = []
    source = tmp_path / 'source.json'
    source.write_text(json.dumps(snapshot), encoding='utf-8')
    assert main(['report', '--snapshot', str(source), '--out', str(tmp_path / 'report'), '--format', 'csv']) == 2


def test_occupancy_selected_room_catalog_lookup_does_not_expand_selection(monkeypatch):
    http = install(monkeypatch)
    selected = settings().public()
    selected['room_selection'] = 'selected'
    selected['rooms'] = [{'email': 'room1@example.com'}]
    selected['org_id'] = '123'
    selected['collection'] = {'backend': 'API_NO_EMPLOYESS', 'rest_user_uid': READER_UID,
                              'rest_user_email': READER_EMAIL}
    snapshot = collect(from_dict(selected))
    assert [room['email'] for room in snapshot['settings']['rooms']] == ['room1@example.com']
    assert snapshot['coverage']['room_selection'] == 'selected'
    assert snapshot['coverage']['collection_complete'] is True
    assert len(snapshot['events']) == 1
    assert ('GET', '/v1/calendar/rooms') in http.trace
    assert http.trace.count(('POST', '/v1/calendar/free-busy/rooms/search')) == 1
    assert http.subjects == [READER_UID]
