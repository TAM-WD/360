"""Читаемые журналы с ротацией и обязательной синхронизацией на диск.

Один Audit используется всеми потоками процесса. Отдельные процессы/экземпляры
не должны одновременно записывать в один и тот же файл.
"""
from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import re
import threading


MAX_LOG_BYTES = 10_000_000
LOG_BACKUP_COUNT = 5
_TRUNCATED = " ... [TRUNCATED: запись превышает размер файла журнала]"
_REDACTED = "<redacted>"
_EVENTS = {
    "http_attempt": "Отправка HTTP-запроса",
    "http_result": "Результат HTTP-запроса",
    "http_retry": "Повтор HTTP-запроса после ошибки",
    "account_resolved": "Найден сотрудник",
    "account_error": "Ошибка поиска сотрудника",
    "inventory_complete": "Получен список публичных ресурсов сотрудника",
    "inventory_error": "Ошибка получения публичных ресурсов",
    "plan_saved": "Сохранён план закрытия ссылок",
    "verification_complete": "Завершена проверка публичных ресурсов",
    "verification_error": "Ошибка проверки публичных ресурсов",
    "apply_started": "Начато закрытие ссылок",
    "apply_finished": "Завершено закрытие ссылок",
    "run_started": "Запуск скрипта",
    "preview_finished": "Завершён просмотр списка",
    "apply_cancelled": "Администратор отменил закрытие ссылок",
    "administrator_confirmed": "Администратор подтвердил закрытие ссылок",
    "interrupted": "Работа прервана",
    "run_failed": "Ошибка выполнения скрипта",
    "public_access_change_intent": "Запланировано отключение общего доступа all",
    "public_access_change_accepted": "API принял изменение общего доступа all",
    "public_access_change_error": "Ошибка изменения общего доступа all",
    "settings_read": "Проверены настройки доступа",
    "pilot_started": "Начата отдельная проверка первого ресурса",
    "pilot_finished": "Завершена отдельная проверка первого ресурса",
    "acceptance_invalidated": "Старое подтверждение закрытия больше не действует",
    "resource_result": "Результат обработки ресурса",
}
_ERROR_STATUSES = {
    "request_failed", "verification_failed", "still_public", "published_again",
    "disabled_after_uncertain_request", "settings_changed", "preserved_access_changed",
    "resource_unavailable",
}


def _escape(text: str) -> str:
    """Вся запись занимает ровно одну строку, даже для недоверенных полей."""
    return text.replace("\r", "\\r").replace("\n", "\\n").replace("\t", "\\t")


def _is_secret(key: object) -> bool:
    normalized = re.sub(r"[^a-z0-9]", "", str(key).casefold())
    return any(part in normalized for part in (
        "token", "authorization", "password", "passwd", "secret", "credential", "cookie",
    )) or normalized in {"auth", "oauth", "apikey", "authentication", "proxyauth"}


def _value(value: object, seen: frozenset[int] = frozenset(), depth: int = 0) -> str:
    """Текстовые значения (не JSON); секреты скрываются также внутри контейнеров."""
    if isinstance(value, str):
        return repr(value)
    if value is None or isinstance(value, (bool, int, float)):
        return repr(value)
    if depth >= 8:
        return "<max-depth>"
    if isinstance(value, (Mapping, list, tuple, set, frozenset)):
        if id(value) in seen:
            return "<cycle>"
        seen = seen | {id(value)}
        if isinstance(value, Mapping):
            fields = (
                f"{_escape(str(key))}={_REDACTED if _is_secret(key) else _value(item, seen, depth + 1)}"
                for key, item in value.items()
            )
            return "{" + ", ".join(fields) + "}"
        return "[" + ", ".join(_value(item, seen, depth + 1) for item in value) + "]"
    # Не вызываем произвольный __repr__: он может раскрывать секреты/сырой HTTP.
    return f"<{type(value).__name__}>"


def _level(event: str, fields: Mapping) -> int:
    if (event.endswith(("_error", "_failed"))
            or event == "http_result" and fields.get("error_code")
            or event == "resource_result" and fields.get("status") in _ERROR_STATUSES
            or event == "apply_finished" and fields.get("ok") is False):
        return logging.ERROR
    if (event in {"http_retry", "apply_cancelled", "interrupted", "acceptance_invalidated"}
            or event == "resource_result" and fields.get("status") == "not_attempted"):
        return logging.WARNING
    return logging.INFO


class _DurableRotatingFileHandler(RotatingFileHandler):
    """Ротация по байтам UTF-8; ошибки записи никогда не уходят в handleError.

    Стандартный RotatingFileHandler измеряет число символов и перехватывает
    ошибки emit. Здесь оба поведения переопределены для безопасного аудита.
    """

    def _open(self):
        # Явный LF нужен для одинакового ограничения размера на Windows и Unix.
        return open(self.baseFilename, self.mode, encoding="utf-8",
                    errors="backslashreplace", newline="\n")

    def emit(self, record):
        payload = self.format(record).encode("utf-8", errors="backslashreplace")
        budget = self.maxBytes - 1  # Один байт занимает завершающий LF.
        if len(payload) > budget:
            marker = _TRUNCATED.encode("utf-8")
            if len(marker) > budget:
                payload = marker[:budget].decode("utf-8", errors="ignore").encode("utf-8")
            else:
                prefix = payload[:budget - len(marker)].decode("utf-8", errors="ignore")
                payload = prefix.encode("utf-8") + marker
        line = payload.decode("utf-8") + "\n"
        if self.stream is None:
            self.stream = self._open()
        self.stream.flush()
        size = os.fstat(self.stream.fileno()).st_size
        if size and size + len(payload) + 1 > self.maxBytes:
            self.doRollover()
            if self.stream is None:
                self.stream = self._open()
        self.stream.write(line)
        self.stream.flush()
        os.fsync(self.stream.fileno())


class Audit:
    """Потокобезопасный callable(event, **fields), context локален для потока.

    На диск синхронно сохраняется каждая запись. Если запись/ротация/fsync
    не удалась, исключение передаётся вызывающему коду: продолжать операции
    без журнала нельзя. Полные данные для возобновления хранятся отдельно.
    """

    def __init__(self, path, *, base_context=None, max_bytes=MAX_LOG_BYTES,
                 backup_count=LOG_BACKUP_COUNT):
        if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 1:
            raise ValueError("max_bytes must be a positive integer")
        if isinstance(backup_count, bool) or not isinstance(backup_count, int) or backup_count < 1:
            raise ValueError("backup_count must be a positive integer")
        self._base_context = dict(base_context or {})
        self._local = threading.local()
        self._lock = threading.RLock()
        self._closed = False
        self._handler = _DurableRotatingFileHandler(
            Path(path), maxBytes=max_bytes, backupCount=backup_count,
            encoding="utf-8", delay=False,
        )
        self._handler.setFormatter(logging.Formatter("%(message)s"))

    @property
    def context(self):
        with self._lock:
            return dict(getattr(self._local, "context", {}))

    @context.setter
    def context(self, value):
        with self._lock:
            self._local.context = dict(value)

    def __call__(self, event, **fields):
        with self._lock:
            if self._closed:
                raise ValueError("Audit log is closed")
            values = {**self._base_context, **self.context, **fields}
            level = _level(event, values)
            timestamp = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
            description = _EVENTS.get(event, "Событие")
            parts = [timestamp, logging.getLevelName(level), f"{description} ({_escape(str(event))})"]
            if values:
                parts.append(" ".join(
                    f"{_escape(str(key))}={_REDACTED if _is_secret(key) else _value(value)}"
                    for key, value in values.items()
                ))
            record = logging.LogRecord("disk_disable_public_links.audit", level, "", 0,
                                       " | ".join(parts), (), None)
            # handle берёт собственный lock; emit намеренно не ловит I/O errors.
            self._handler.handle(record)

    def close(self):
        with self._lock:
            if not self._closed:
                self._handler.close()
                self._closed = True
