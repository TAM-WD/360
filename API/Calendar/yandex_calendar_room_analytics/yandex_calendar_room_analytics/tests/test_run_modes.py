"""Public run modes, scope overrides and preservation of previous reports."""
from dataclasses import replace
import json

import pytest

from room_analytics.cli import main
from room_analytics.config import from_dict
from legacy_fixtures import demo_snapshot
from room_analytics.collect import collect
from test_collection import FakeLiveHttp, config, environment
from test_clients import response


def test_all_rooms_needs_no_manual_list_and_selected_still_requires_one():
    data = {'start': '2026-12-01', 'end': '2027-01-01', 'room_selection': 'all'}
    settings = from_dict(data)
    assert settings.rooms == ()
    assert settings.room_selection == 'all'
    assert from_dict(settings.public()) == settings
    with pytest.raises(ValueError, match='email комнаты'):
        from_dict({**data, 'room_selection': 'selected'})


def test_safe_user_filter_defaults_and_domain_normalization():
    data = {'start': '2026-12-01', 'end': '2027-01-01', 'room_selection': 'all'}
    settings = from_dict(data)
    assert not settings.collection.include_disabled
    assert settings.collection.exclude_external_users
    settings = from_dict({**data, 'collection': {'organization_domains': [' EXAMPLE.ORG. ', 'example.org']}})
    assert settings.collection.organization_domains == ('example.org',)
    for domain in ['@example.org', 'https://example.org', '*.example.org', 'example org']:
        with pytest.raises(ValueError, match='organization_domains'):
            from_dict({**data, 'collection': {'organization_domains': [domain]}})
    with pytest.raises(ValueError, match='include_disabled'):
        from_dict({**data, 'collection': {'include_disabled': 'false'}})


def test_removed_caldav_mode_has_migration_message():
    with pytest.raises(ValueError, match='API_FULL и API_NO_EMPLOYESS'):
        from_dict({'start': '2026-12-01', 'end': '2027-01-01', 'room_selection': 'all',
                   'collection': {'backend': 'caldav'}})


def write_config(tmp_path):
    path = tmp_path / 'settings.toml'
    path.write_text('''start = "2026-12-01"
end = "2027-01-01"
room_selection = "all"
org_id = "123"
[collection]
auth_mode = "basic"
organization_domains = ["example.org"]
''', encoding='utf-8')
    return path


@pytest.mark.parametrize('options, mode, rooms', [
    (['--all-rooms'], 'all', []),
    (['--room', 'A@example.org', '--room', 'b@example.org', '--room', 'a@example.org'],
     'selected', ['a@example.org', 'b@example.org']),
])
def test_cli_selects_rooms_and_ignores_obsolete_caldav_auth(tmp_path, monkeypatch, options, mode, rooms):
    seen = []
    monkeypatch.setattr('room_analytics.cli.collect', lambda settings: seen.append(settings) or demo_snapshot())
    code = main(['run', '--config', str(write_config(tmp_path)), '--backend', 'API_FULL',
                 '--out', str(tmp_path / 'report'), *options])
    assert code == 0
    assert seen[0].room_selection == mode
    assert [r.email for r in seen[0].rooms] == rooms
    assert not hasattr(seen[0].collection, 'auth_mode')
    assert 'Устаревшие настройки CalDAV игнорируются: auth_mode' in (tmp_path / 'report/run.log').read_text()
    assert seen[0].collection.rest_user_email == ''
    assert seen[0].collection.backend == 'API_FULL'


@pytest.mark.parametrize('arguments, expected', [(['--all-rooms'], 'all'),
                                                (['--room', 'a@example.org'], 'selected')])
def test_cli_room_override_precedes_config_validation(tmp_path, monkeypatch, arguments, expected):
    path = tmp_path / 'minimal.toml'
    path.write_text('start="2026-12-01"\nend="2027-01-01"\n[collection]\nbackend="caldav"\n')
    seen = []
    monkeypatch.setattr('room_analytics.cli.collect', lambda settings: seen.append(settings) or demo_snapshot())
    assert main(['run', '--config', str(path), '--backend', 'API_FULL', '--out', str(tmp_path / 'report'),
                 *arguments]) == 0
    assert seen[0].room_selection == expected


def test_all_rooms_ignores_stale_manual_entries(tmp_path, monkeypatch):
    path = tmp_path / 'old.toml'
    path.write_text('start="2026-12-01"\nend="2027-01-01"\n[[rooms]]\nemail="old-invalid-placeholder"\n')
    seen = []
    monkeypatch.setattr('room_analytics.cli.collect', lambda settings: seen.append(settings) or demo_snapshot())
    assert main(['run', '--config', str(path), '--all-rooms', '--out', str(tmp_path / 'report')]) == 0
    assert seen[0].rooms == ()


def test_repeated_runs_default_to_distinct_snapshot_directories(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert main(['demo']) == 0
    assert main(['demo']) == 0
    reports = list((tmp_path / 'reports').glob('demo-*/snapshot.json'))
    assert len(reports) == 2
    assert all(json.loads(p.read_text())['events'] for p in reports)


def test_existing_report_requires_explicit_overwrite(tmp_path, capsys):
    assert main(['demo', '--out', str(tmp_path)]) == 0
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    assert main(['demo', '--out', str(tmp_path), '--format', 'csv']) == 1
    assert '--overwrite' in capsys.readouterr().err
    assert before == {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    assert main(['demo', '--out', str(tmp_path), '--format', 'csv', '--overwrite']) == 0
    assert not (tmp_path / 'report.html').exists()
    assert (tmp_path / 'rooms.csv').is_file()
    assert (tmp_path / 'snapshot.json').is_file()


def test_rest_pipeline_never_initializes_caldav_and_retains_details(monkeypatch):
    environment(monkeypatch)
    calls = []
    class ApiHttp(FakeLiveHttp):
        def request(self, method, url, **kwargs):
            calls.append((method, url))
            assert method not in {'PROPFIND', 'REPORT'} and 'caldav' not in url
            if url.endswith('/organizations/123/rooms'):
                return response({'items': [{'id': 'room-1', 'email': 'room@example.com', 'name': 'Room'}],
                                 'offset': 0, 'limit': 100, 'total': 1})
            return super().request(method, url, **kwargs)
    monkeypatch.setattr('room_analytics.collect.Http', ApiHttp)
    settings = config()
    snapshot = collect(replace(settings, collection=replace(settings.collection, backend='API_FULL')))
    assert snapshot['backend'] == 'API_FULL'
    assert calls
    assert snapshot['coverage']['collection_complete'] is True
    event = snapshot['events'][0]
    assert event['summary'] == 'Встреча'
    assert event['organizer'] == 'anna@example.com'
    assert event['people_invited'] == 3
    assert event['rooms']['room@example.com']['included'] is None
    assert 'caldav' not in event['sources']
    assert 'secret' not in json.dumps(snapshot)


def test_organization_catalog_and_default_user_filters_integrate_with_rest(monkeypatch):
    class OrganizationHttp(FakeLiveHttp):
        def request(self, method, url, **kwargs):
            if url.endswith('/free-busy/rooms/search'):
                assert kwargs['json']['room_id'] in {'room-1', 'room-2'}
                moment = lambda hour: {'date_time': f'2026-10-05T{hour:02d}:00:00', 'time_zone': 'Europe/Moscow'}
                return response({'items': [{'event_id': 'event-1', 'start': moment(9), 'end': moment(10)}]})
            if '/v1/directory/' not in url:
                return super().request(method, url, **kwargs)
            self.requests_count += 1
            if url.endswith('/domains'):
                items = [{'name': 'example.com', 'is_verified': True}]
            elif url.endswith('/rooms'):
                items = [{'id': f'room-{i}', 'email': f'room{i}@example.com', 'name': f'Комната {i}'}
                         for i in (1, 2)]
            else:
                assert url.endswith('/users')
                items = [{'id': '1', 'email': 'anna@example.com'},
                         {'id': '2', 'email': 'disabled@example.com', 'is_enabled': False},
                         {'id': '3', 'email': 'external@yandex.ru', 'aliases': ['external@example.com']}]
            return response({'items': items, 'offset': 0, 'limit': 100, 'total': len(items)})

    environment(monkeypatch)
    monkeypatch.setattr('room_analytics.collect.Http', OrganizationHttp)
    settings = from_dict({'start': '2026-10-05', 'end': '2026-10-06', 'org_id': '123',
                          'room_selection': 'all', 'collection': {'backend': 'API_FULL'}})
    snapshot = collect(settings)
    assert [r['email'] for r in snapshot['settings']['rooms']] == ['room1@example.com', 'room2@example.com']
    assert snapshot['coverage']['room_catalog_source'] == 'directory'
    assert snapshot['coverage']['users_total'] == 1
    counts = snapshot['coverage']['user_filters']
    assert counts['excluded_disabled'] == counts['excluded_external'] == 1
    assert snapshot['coverage']['occupancy_complete'] is True
    assert set(snapshot['events'][0]['rooms']) == {'room1@example.com', 'room2@example.com'}


def test_old_config_fields_are_ignored_and_not_written_to_new_snapshot(tmp_path, caplog):
    from room_analytics.config import load
    path = tmp_path / 'old-config.toml'
    path.write_text('''start = "2026-10-05"
end = "2026-10-06"
[[rooms]]
email = "room@example.com"
location_names = ["старое совпадение LOCATION"]
[collection]
workers = 4
auth_mode = "basic"
[analytics]
room_status_policy = "accepted"
exclude_transparent = true
''')
    settings = load(path)
    assert settings.collection.backend == 'API_FULL'
    assert not hasattr(settings.collection, 'workers')
    assert not hasattr(settings.rooms[0], 'location_names')
    assert not hasattr(settings, 'room_status_policy')
    assert 'analytics' not in settings.public()
    assert 'location_names' not in settings.public()['rooms'][0]
    for key in ('collection.workers', 'analytics', 'rooms.location_names'):
        assert key in caplog.text
