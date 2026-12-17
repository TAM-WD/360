"""Per-run file/console diagnostics without HTTP bodies or credentials."""
from __future__ import annotations

from contextlib import contextmanager
import logging
import os
from pathlib import Path
import re


class SafeFormatter(logging.Formatter):
    def __init__(self):
        super().__init__('%(asctime)s | %(levelname)s | %(message)s')
        names = ('YANDEX_DIRECTORY_TOKEN', 'YANDEX_SERVICE_CLIENT_ID', 'YANDEX_SERVICE_CLIENT_SECRET')
        self.secrets = sorted({os.environ.get(name, '').strip() for name in names} - {''}, key=len, reverse=True)

    def format(self, record):
        text = super().format(record)
        for secret in self.secrets:
            text = text.replace(secret, '[REDACTED]')
        # Also recognize auth schemes after escaped newlines in issue messages.
        return re.sub(r'(?i)(?:\b|(?<=\\n)|(?<=\\r))(OAuth|Bearer|Basic)\s+\S+',
                      r'\1 [REDACTED]', text)


@contextmanager
def run_logging(out: Path):
    """Append and flush each record; restore host application logging on exit."""
    out.mkdir(parents=True, exist_ok=True)
    path = out / 'run.log'
    file_handler = logging.FileHandler(path, mode='a', encoding='utf-8')
    console_handler = logging.StreamHandler()
    handlers = [console_handler, file_handler]
    logger = logging.getLogger('room_analytics')
    previous = logger.handlers[:], logger.level, logger.propagate, logger.disabled
    formatter = SafeFormatter()
    for handler in handlers:
        handler.setFormatter(formatter)
    logger.handlers = handlers
    logger.setLevel(logging.INFO)
    logger.propagate = False
    logger.disabled = False
    try:
        yield path
    finally:
        logger.handlers, level, logger.propagate, logger.disabled = previous
        logger.setLevel(level)
        for handler in handlers:
            handler.close()


def log_issue(logger, issue):
    """Only selected diagnostic fields; never dump a resource or API response."""
    def field(name, fallback):
        value = issue.get(name)
        if value is None:
            value = fallback
        return str(value).replace('\r', '\\r').replace('\n', '\\n')[:1000]

    logger.warning('Ошибка сотрудника: user=%s; stage=%s; operation=%s; status=%s; %s',
                   field('user', '-'), field('stage', '-'), field('operation', '-'),
                   field('status', 'нет HTTP-статуса'), field('message', 'Причина не указана'))


def api_diagnostics(snapshot: dict) -> dict:
    """Minimal source time fields and failures for auditing API identity matching.

    This is an allowlist projection, not HTTP debug logging. It deliberately
    excludes descriptions, participant lists, response bodies and credentials.
    """
    def scalar(value):
        if value is None or isinstance(value, (bool, int, float)):
            return value
        return value[:250] if isinstance(value, str) else None

    def time_context(value):
        if not isinstance(value, dict):
            return None
        result = {key: scalar(value[key]) for key in (
            'recurrence_id', 'recurrence_timezone_basis', 'recurrence_time_zone') if key in value}
        for endpoint in ('start', 'end'):
            if isinstance(value.get(endpoint), dict):
                result[endpoint] = {key: scalar(value[endpoint][key]) for key in (
                    'date', 'date_time', 'time_zone') if key in value[endpoint]}
        return result

    fields = ('stage', 'category', 'status', 'operation', 'user', 'room', 'event_id',
              'recurrence_id', 'request_recurrence_id', 'attempted_readers', 'detail_access_limit')
    failures = []
    for issue in (*snapshot.get('issues', []), *snapshot.get('warnings', [])):
        row = {key: scalar(issue[key]) for key in fields if key in issue}
        if issue.get('metadata_time_context') is not None:
            row['metadata_time_context'] = time_context(issue['metadata_time_context'])
        failures.append(row)
    event_ids = {row['event_id'] for row in failures if row.get('event_id')}
    unresolved = {event.get('rest_event_id') for event in snapshot.get('events', [])
                  if 'rest_events' not in event.get('sources', [])
                  or not event.get('participation_complete') or event.get('data_conflict')}
    if snapshot.get('backend') == 'API_NO_EMPLOYESS':
        unresolved = set()  # Details are intentionally not requested in this mode.
    rows = []
    for event in snapshot.get('rest_observations', []):
        if event.get('rest_event_id') not in event_ids | unresolved:
            continue
        rows.append({
            'event_id': scalar(event.get('rest_event_id')),
            'recurrence_id': scalar(event.get('rest_recurrence_id')),
            'recurrence_identity': scalar(event.get('rest_recurrence_identity')),
            'rooms': sorted(event.get('rooms', {})),
            'start': scalar(event.get('start')), 'end': scalar(event.get('end')),
            'source_time': time_context(event.get('rest_time_context')),
        })
    return {
        'schema_version': 1, 'backend': snapshot.get('backend'),
        'generated_at': snapshot.get('finished_at'),
        'scope': 'unresolved events and events with diagnostics; source time fields only',
        'event_id_origin': 'Calendar API event_id; rest: is only a local uid prefix',
        'observations': rows, 'failures': failures,
    }
