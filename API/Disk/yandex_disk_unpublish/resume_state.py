"""Durable resume state, independent of rotated human-readable operation logs.

Legacy JSONL is imported once, transactionally, only into an empty state store.
It is never modified. The supplied log callback remains owned by the caller.
"""

from __future__ import annotations

import json
from pathlib import Path
import sqlite3
import threading
from typing import Callable


STATE_EVENTS = frozenset({"unpublish_intent", "acceptance_invalidated",
                          "unpublish_accepted", "resource_result"})


class StateError(ValueError):
    """Resume data is invalid or could not be durably stored."""


class OperationJournal:
    def __init__(self, path: Path, log: Callable[..., None], *, plan_sha256: str,
                 org_id: str, legacy_path: Path | None = None):
        if not isinstance(plan_sha256, str) or not plan_sha256 or not isinstance(org_id, str) or not org_id:
            raise StateError("Не заданы план и организация для состояния выполнения")
        self.plan_sha256, self.org_id = plan_sha256, org_id
        self._log, self._lock, self._db = log, threading.Lock(), None
        try:
            self._db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
            self._db.execute("PRAGMA synchronous=FULL")
            self._db.execute("PRAGMA busy_timeout=5000")
            tables = {r[0] for r in self._db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if tables and not {"metadata", "resources"}.issubset(tables):
                raise StateError("Неизвестный формат состояния выполнения")
            initialized = "metadata" in tables
            metadata = dict(self._db.execute("SELECT key, value FROM metadata")) if initialized else {}
            if initialized:
                self._validate_metadata(metadata)
            migrate = legacy_path is not None and legacy_path.exists() and metadata.get("legacy_imported") != "1"
            # Validate the entire source before changing any database contents.
            events = self._read_legacy(legacy_path) if migrate else []
            self._db.execute("BEGIN IMMEDIATE")
            if not initialized:
                self._db.execute("CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
                self._db.execute("""CREATE TABLE resources (
                    public_hash TEXT PRIMARY KEY, uid TEXT NOT NULL DEFAULT '',
                    intent INTEGER NOT NULL DEFAULT 0, accepted INTEGER NOT NULL DEFAULT 0,
                    closed INTEGER NOT NULL DEFAULT 0, status TEXT, http_status INTEGER,
                    error TEXT, verified_at TEXT, uncertain INTEGER NOT NULL DEFAULT 0)""")
                self._db.executemany("INSERT INTO metadata VALUES (?, ?)", [
                    ("schema_version", "1"), ("plan_sha256", plan_sha256),
                    ("org_id", org_id), ("legacy_imported", "0")])
            if migrate:
                if self._db.execute("SELECT 1 FROM resources LIMIT 1").fetchone():
                    raise StateError("Нельзя импортировать старый журнал в непустое состояние выполнения")
                for event in events:
                    self._apply(event["event"], event)
                self._db.execute("UPDATE metadata SET value='1' WHERE key='legacy_imported'")
                self._emit("legacy_journal_imported", {"events": len(events)})
            self._db.commit()
        except BaseException as exc:
            if self._db is not None:
                self._db.close()  # Rolls back an unfinished import transaction.
                self._db = None
            if isinstance(exc, sqlite3.Error):
                raise StateError("Не удалось открыть или проверить состояние выполнения") from None
            raise

    def _validate_metadata(self, metadata):
        if metadata.get("schema_version") != "1" or metadata.get("legacy_imported") not in ("0", "1"):
            raise StateError("Неизвестная версия состояния выполнения")
        if metadata.get("plan_sha256") != self.plan_sha256 or metadata.get("org_id") != self.org_id:
            raise StateError("Состояние выполнения относится к другому плану или организации")

    def _validate_event(self, event, fields):
        if not isinstance(event, str) or not event:
            raise StateError("Некорректное событие состояния выполнения")
        if ("plan_sha256" in fields and fields["plan_sha256"] != self.plan_sha256 or
                "org_id" in fields and str(fields["org_id"]) != self.org_id):
            raise StateError("Журнал относится к другому плану или организации")
        if event not in STATE_EVENTS:
            return
        if not isinstance(fields.get("public_hash"), str) or not fields["public_hash"]:
            raise StateError("В событии отсутствует идентификатор ресурса")
        for field in ("uid", "status", "error", "verified_at"):
            if field in fields and not isinstance(fields[field], str):
                raise StateError("Некорректные поля события состояния выполнения")
        code = fields.get("http_status")
        if code not in (None, "") and (isinstance(code, bool) or not isinstance(code, int) or not 100 <= code <= 599):
            raise StateError("Некорректный HTTP-статус в состоянии выполнения")
        if "uncertain" in fields and not isinstance(fields["uncertain"], bool):
            raise StateError("Некорректный признак неопределённого результата")
        if event == "resource_result" and not fields.get("status"):
            raise StateError("В результате отсутствует статус ресурса")

    def _read_legacy(self, path):
        events = []
        try:
            with path.open(encoding="utf-8") as stream:
                for line in stream:
                    if not line.strip():
                        continue
                    event = json.loads(line, parse_constant=lambda value: _invalid_json(),
                                       object_pairs_hook=_unique_object)
                    if not isinstance(event, dict):
                        raise StateError("Старый журнал повреждён; импорт остановлен")
                    if event.get("plan_sha256") != self.plan_sha256:
                        raise StateError("Старый журнал относится к другому плану или повреждён")
                    self._validate_event(event.get("event"), event)
                    events.append(event)
        except (json.JSONDecodeError, UnicodeError):
            raise StateError("Старый журнал повреждён; импорт остановлен") from None
        return events

    def _apply(self, event, fields):
        if event not in STATE_EVENTS:
            return
        key, uid = fields["public_hash"], fields.get("uid", "")
        existing = self._db.execute("SELECT uid FROM resources WHERE public_hash=?", (key,)).fetchone()
        if existing and existing[0] and uid and existing[0] != uid:
            raise StateError("Владелец ресурса в состоянии выполнения изменился")
        self._db.execute("INSERT OR IGNORE INTO resources (public_hash, uid) VALUES (?, ?)", (key, uid))
        if uid:
            self._db.execute("UPDATE resources SET uid=? WHERE public_hash=?", (uid, key))
        if event == "unpublish_intent":
            self._db.execute("UPDATE resources SET intent=1, accepted=0 WHERE public_hash=?", (key,))
        elif event == "acceptance_invalidated":
            self._db.execute("UPDATE resources SET accepted=0 WHERE public_hash=?", (key,))
        elif event == "unpublish_accepted":
            self._db.execute("UPDATE resources SET accepted=1 WHERE public_hash=?", (key,))
        else:
            self._db.execute("""UPDATE resources SET status=?, http_status=?, error=?,
                verified_at=?, uncertain=?, closed=MAX(closed, ?) WHERE public_hash=?""", (
                fields["status"], fields.get("http_status") or None, fields.get("error", ""),
                fields.get("verified_at", ""), int(fields.get("uncertain", False)),
                int(fields["status"] == "closed"), key))

    def _emit(self, event, fields):
        self._log(event, **{**fields, "plan_sha256": self.plan_sha256, "org_id": self.org_id})

    def _require_open(self):
        if self._db is None:
            raise StateError("Состояние выполнения уже закрыто")

    def __call__(self, event, **fields):
        self._validate_event(event, fields)
        with self._lock:
            self._require_open()
            try:
                self._db.execute("BEGIN IMMEDIATE")
                self._apply(event, fields)
                self._emit(event, fields)
                self._db.commit()  # In particular, intent is durable before PUT.
            except BaseException as exc:
                try:
                    self._db.rollback()
                except sqlite3.Error:
                    raise StateError("Не удалось отменить запись состояния выполнения") from None
                if isinstance(exc, sqlite3.Error):
                    raise StateError("Не удалось сохранить состояние выполнения") from None
                raise

    def snapshot(self):
        latest, intents, accepted, closed = {}, set(), set(), set()
        with self._lock:
            self._require_open()
            try:
                rows = self._db.execute("""SELECT public_hash, uid, intent, accepted, closed,
                    status, http_status, error, verified_at, uncertain FROM resources""").fetchall()
            except sqlite3.Error:
                raise StateError("Не удалось прочитать состояние выполнения") from None
        for key, uid, intent, accept, close, status, code, error, verified, uncertain in rows:
            if intent:
                intents.add(key)
            if accept:
                accepted.add(key)
            if close:
                closed.add(key)
            if status is not None:
                latest[key] = {"event": "resource_result", "public_hash": key, "uid": uid,
                               "plan_sha256": self.plan_sha256, "org_id": self.org_id,
                               "status": status, "http_status": code if code is not None else "",
                               "error": error, "verified_at": verified, "uncertain": bool(uncertain)}
        return latest, intents, accepted, closed

    def close(self):
        with self._lock:
            if self._db is not None:
                try:
                    self._db.close()
                except sqlite3.Error:
                    raise StateError("Не удалось закрыть состояние выполнения") from None
                finally:
                    self._db = None


def _invalid_json():
    raise StateError("Старый журнал повреждён; импорт остановлен")


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            _invalid_json()
        result[key] = value
    return result
