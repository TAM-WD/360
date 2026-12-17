import json
import logging

import pytest

from room_analytics.cli import main
from room_analytics.diagnostics import log_issue, run_logging
from room_analytics.transport import ApiError
from test_collection import FakeLiveHttp, environment


def config_file(tmp_path):
    path = tmp_path / 'config.toml'
    path.write_text('''start = "2026-10-05"
end = "2026-10-06"
org_id = "123"
[[rooms]]
email = "room@example.com"
[collection]
backend = "API_FULL"
organization_domains = ["example.com"]
user_emails = ["anna@example.com"]
''', encoding='utf-8')
    return path


def test_selected_user_failure_is_logged_and_preserved_in_snapshot(tmp_path, monkeypatch, capsys):
    environment(monkeypatch)
    monkeypatch.setattr('room_analytics.collect.Http', FakeLiveHttp)
    monkeypatch.setattr(FakeLiveHttp, 'fail_user', True)
    out = tmp_path / 'report'
    result = main(['run', '--config', str(config_file(tmp_path)),
                   '--user', 'BORIS@example.com', '--user', 'boris@example.com', '--out', str(out)])
    assert result == 2
    journal = (out / 'run.log').read_text(encoding='utf-8')
    assert 'Сотрудников для обхода: 1' in journal
    for text in ('stage=rest_freebusy', 'status=403', "user='boris@example.com'"):
        assert text in journal
    snapshot = json.loads((out / 'snapshot.json').read_text(encoding='utf-8'))
    assert snapshot['coverage']['users_total'] == 1
    assert snapshot['coverage']['occupancy_complete'] is False
    assert snapshot['coverage']['scope'] == 'selected_users'
    assert any(item.get('status') == 403 for item in snapshot['issues'] + snapshot['warnings'])
    assert (out / 'api-diagnostics.json').exists()
    assert 'secret' not in journal
    assert 'secret' not in json.dumps(snapshot)


def test_log_is_flushed_before_context_finishes_and_restores_host_logger(tmp_path):
    logger = logging.getLogger('room_analytics')
    previous = logger.handlers[:], logger.level, logger.propagate, logger.disabled
    with run_logging(tmp_path) as path:
        logging.getLogger('room_analytics.collect').info('Проверка немедленной записи')
        assert 'Проверка немедленной записи' in path.read_text(encoding='utf-8')
    assert (logger.handlers, logger.level, logger.propagate, logger.disabled) == previous


def test_log_redacts_known_secrets_and_auth_values_and_ignores_response_fields(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv('YANDEX_DIRECTORY_TOKEN', 'private-directory-token')
    monkeypatch.setenv('YANDEX_SERVICE_CLIENT_SECRET', 'private-service-secret')
    with run_logging(tmp_path) as path:
        log_issue(logging.getLogger('room_analytics.collect'), {
            'user': 'employee@example.com', 'stage': 'report', 'status': 403,
            'message': 'private-directory-token private-service-secret\nBearer temporary-token',
            'body': 'private-response', 'headers': {'Authorization': 'private-header'},
        })
        logging.getLogger('room_analytics').info('OAuth other-token')
    journal = path.read_text(encoding='utf-8')
    console = capsys.readouterr().err
    for output in (journal, console):
        for secret in ('private-directory-token', 'private-service-secret', 'temporary-token',
                       'private-response', 'private-header', 'other-token'):
            assert secret not in output
        assert '[REDACTED]' in output
        assert 'employee@example.com' in output


def test_interrupted_collection_keeps_diagnostics_without_creating_snapshot(tmp_path, monkeypatch):
    def interrupt(settings):
        logging.getLogger('room_analytics.collect').info('Перед прерыванием')
        raise KeyboardInterrupt()
    monkeypatch.setattr('room_analytics.cli.collect', interrupt)
    out = tmp_path / 'report'
    assert main(['run', '--config', str(config_file(tmp_path)), '--out', str(out)]) == 130
    journal = (out / 'run.log').read_text(encoding='utf-8')
    assert 'Перед прерыванием' in journal
    assert 'Запуск прерван' in journal
    assert not (out / 'snapshot.json').exists()


def test_fatal_api_error_has_operation_and_status_in_log(tmp_path, monkeypatch):
    def fail(settings):
        raise ApiError(403, 'HTTP 403', operation='token_exchange')
    monkeypatch.setattr('room_analytics.cli.collect', fail)
    out = tmp_path / 'report'
    assert main(['run', '--config', str(config_file(tmp_path)), '--out', str(out)]) == 1
    journal = (out / 'run.log').read_text(encoding='utf-8')
    assert 'operation=token_exchange; status=403; HTTP 403' in journal
    assert not (out / 'snapshot.json').exists()


def test_repeated_runs_append_without_duplicate_handlers(tmp_path):
    for _ in range(2):
        assert main(['demo', '--out', str(tmp_path), '--overwrite']) == 0
    journal = (tmp_path / 'run.log').read_text(encoding='utf-8')
    assert journal.count('=== Начало запуска: demo;') == 2


def test_config_failure_is_logged_before_collection(tmp_path, monkeypatch):
    def unexpected_collect(settings):
        pytest.fail('Collection should not start')
    monkeypatch.setattr('room_analytics.cli.collect', unexpected_collect)
    out = tmp_path / 'report'
    assert main(['run', '--config', str(tmp_path / 'absent.toml'), '--out', str(out)]) == 1
    assert 'Запуск не завершён' in (out / 'run.log').read_text(encoding='utf-8')


def test_unwritable_log_path_returns_error_without_traceback(tmp_path, capsys):
    path = tmp_path / 'file'
    path.write_text('existing data', encoding='utf-8')
    assert main(['demo', '--out', str(path)]) == 1
    assert 'Не удалось открыть журнал run.log' in capsys.readouterr().err
    assert path.read_text(encoding='utf-8') == 'existing data'


def test_api_diagnostics_keeps_raw_time_and_rejects_unrelated_fields():
    from room_analytics.diagnostics import api_diagnostics
    snapshot = {
        'backend': 'API_FULL', 'finished_at': '2026-12-17T00:00:00+00:00',
        'events': [{'rest_event_id': 'server-id', 'sources': ['rest_freebusy']}],
        'rest_observations': [{
            'rest_event_id': 'server-id', 'rest_recurrence_id': '2026-12-16T10:00:00',
            'rest_recurrence_identity': '2026-12-16T07:00:00+00:00',
            'start': '2026-12-16T13:00:00+03:00', 'end': '2026-12-16T13:30:00+03:00',
            'rooms': {'room@example.com': {}}, 'summary': 'private-summary',
            'rest_time_context': {
                'start': {'date_time': '2026-12-16T13:00:00', 'time_zone': 'Europe/Moscow',
                          'description': 'private-source'},
                'end': {'date_time': '2026-12-16T13:30:00', 'time_zone': 'Europe/Moscow'},
                'recurrence_id': '2026-12-16T10:00:00',
                'recurrence_timezone_basis': 'start.time_zone', 'recurrence_time_zone': 'Europe/Moscow',
                'authorization': 'private-auth'},
        }],
        'warnings': [{
            'stage': 'rest_event_details', 'event_id': 'server-id', 'category': 'recurrence_mismatch',
            'request_recurrence_id': '2026-12-16T10:00:00', 'status': None,
            'message': 'private-exception', 'body': 'private-body',
            'metadata_time_context': {'start': {'date_time': '2026-12-16T10:00:00', 'time_zone': 'UTC'},
                                      'description': 'private-detail'}
        }], 'issues': [],
    }
    value = api_diagnostics(snapshot)
    row = value['observations'][0]
    assert row['event_id'] == 'server-id'
    assert row['source_time']['start']['time_zone'] == 'Europe/Moscow'
    assert row['source_time']['recurrence_id'] == '2026-12-16T10:00:00'
    assert value['failures'][0]['metadata_time_context']['start']['time_zone'] == 'UTC'
    assert 'private-' not in json.dumps(value)


def test_api_diagnostics_does_not_duplicate_resolved_successful_bookings():
    from room_analytics.demo import api_demo_snapshot
    from room_analytics.diagnostics import api_diagnostics
    snapshot = api_demo_snapshot()
    assert api_diagnostics(snapshot)['observations'] == []
    assert api_diagnostics(api_demo_snapshot('API_NO_EMPLOYESS'))['observations'] == []
