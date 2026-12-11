"""Durable state for selective public access changes; incompatible with unpublish.

Each intent is committed before the PATCH. Rotating logs are for inspection;
this SQLite database is the source of resume state.
"""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3
import threading

OPERATION = "disable_public_all"
STATE_EVENTS = {"public_access_change_intent", "public_access_change_accepted",
                "acceptance_invalidated", "resource_result"}
DISABLED_STATUSES = {"closed", "already_disabled", "disabled_after_uncertain_request"}


class StateError(ValueError):
    pass


class OperationJournal:
    def __init__(self, path, log, *, plan_sha256, org_id):
        if not isinstance(plan_sha256, str) or not plan_sha256 or not isinstance(org_id, str) or not org_id:
            raise StateError("Не заданы план и организация для состояния выполнения")
        if Path(path).with_name("operations.jsonl").exists():
            raise StateError("Старый журнал полного снятия публикации не поддерживается")
        self.plan_sha256, self.org_id = plan_sha256, org_id
        self._log, self._lock, self._db = log, threading.Lock(), None
        try:
            self._db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
            self._db.execute("PRAGMA synchronous=FULL")
            self._db.execute("PRAGMA busy_timeout=5000")
            tables = {r[0] for r in self._db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            expected = {"schema_version": "2", "operation": OPERATION,
                        "plan_sha256": plan_sha256, "org_id": org_id}
            if tables:
                if tables != {"metadata", "resources"}:
                    raise StateError("Неизвестный формат состояния выполнения")
                metadata = dict(self._db.execute("SELECT key, value FROM metadata"))
                previous_exclusions = metadata.pop("excluded_resource_nos", "[]")
                self._excluded = self._decode_exclusions(previous_exclusions)
                if metadata != expected:
                    raise StateError("Состояние относится к другому режиму, плану или организации")
                self._db.execute("SELECT public_hash, uid, intent, accepted, disabled, result FROM resources LIMIT 0")
            else:
                self._excluded = set()
                self._db.execute("BEGIN IMMEDIATE")
                self._db.execute("CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
                self._db.execute("""CREATE TABLE resources (
                    public_hash TEXT PRIMARY KEY, uid TEXT NOT NULL,
                    intent INTEGER NOT NULL DEFAULT 0, accepted INTEGER NOT NULL DEFAULT 0,
                    disabled INTEGER NOT NULL DEFAULT 0, result TEXT)""")
                self._db.executemany("INSERT INTO metadata VALUES (?, ?)", expected.items())
                self._db.commit()
        except BaseException as exc:
            if self._db is not None:
                self._db.close()
                self._db = None
            if isinstance(exc, sqlite3.Error):
                raise StateError("Не удалось открыть или проверить состояние выполнения") from None
            raise

    @staticmethod
    def _decode_exclusions(value):
        try:
            items = json.loads(value)
            if (not isinstance(items, list) or any(type(item) is not int or item < 1 for item in items)
                    or len(items) != len(set(items))):
                raise ValueError
            return set(items)
        except (ValueError, TypeError):
            raise StateError("Некорректное сохранённое состояние исключений") from None

    def confirm_selection(self, excluded):
        """Exclusions can only grow within an immutable plan, including resume.

        A deleted/replaced selection.json cannot silently restore previously
        confirmed exclusions. Existing v2 databases acquire this guard lazily.
        """
        excluded = set(excluded)
        if any(type(number) is not int or number < 1 for number in excluded):
            raise StateError("Некорректные номера исключений")
        with self._lock:
            if self._db is None:
                raise StateError("Состояние выполнения закрыто")
            if not self._excluded <= excluded:
                raise StateError("Ранее подтверждённые исключения удалены; восстановите selection.json или соберите новый план")
            try:
                self._db.execute("BEGIN IMMEDIATE")
                self._db.execute("INSERT OR REPLACE INTO metadata VALUES ('excluded_resource_nos', ?)",
                                 (json.dumps(sorted(excluded)),))
                self._log("selection_confirmed", excluded_resource_nos=sorted(excluded),
                          plan_sha256=self.plan_sha256, org_id=self.org_id, operation=OPERATION)
                self._db.commit()
                self._excluded = excluded
            except BaseException as exc:
                self._db.rollback()
                if isinstance(exc, sqlite3.Error):
                    raise StateError("Не удалось сохранить исключения в состоянии выполнения") from None
                raise

    def _validate(self, event, fields):
        if not isinstance(event, str) or not event or event.startswith("unpublish_"):
            raise StateError("Некорректное событие для режима сохранения адресного доступа")
        for key, expected in (("org_id", self.org_id), ("plan_sha256", self.plan_sha256),
                              ("operation", OPERATION)):
            if key in fields and fields[key] != expected:
                raise StateError("Событие относится к другому плану или режиму")
        if event not in STATE_EVENTS:
            return
        if any(not isinstance(fields.get(key), str) or not fields[key] for key in ("uid", "public_hash")):
            raise StateError("В событии отсутствует владелец или идентификатор ресурса")
        if event == "resource_result" and (not isinstance(fields.get("status"), str) or not fields["status"]):
            raise StateError("В результате отсутствует статус ресурса")
        for key in ("error", "verified_at"):
            if key in fields and not isinstance(fields[key], str):
                raise StateError("Некорректные поля результата")
        code = fields.get("http_status")
        if code not in (None, "") and (isinstance(code, bool) or not isinstance(code, int) or not 100 <= code <= 599):
            raise StateError("Некорректный HTTP-статус")

    def __call__(self, event, **fields):
        self._validate(event, fields)
        with self._lock:
            if self._db is None:
                raise StateError("Состояние выполнения закрыто")
            try:
                self._db.execute("BEGIN IMMEDIATE")
                if event in STATE_EVENTS:
                    key, uid = fields["public_hash"], fields["uid"]
                    previous = self._db.execute("SELECT uid FROM resources WHERE public_hash=?", (key,)).fetchone()
                    if previous and previous[0] != uid:
                        raise StateError("Владелец ресурса в состоянии выполнения изменился")
                    self._db.execute("INSERT OR IGNORE INTO resources (public_hash, uid) VALUES (?, ?)", (key, uid))
                    if event == "public_access_change_intent":
                        self._db.execute("UPDATE resources SET intent=1, accepted=0 WHERE public_hash=?", (key,))
                    elif event == "public_access_change_accepted":
                        self._db.execute("UPDATE resources SET accepted=1 WHERE public_hash=?", (key,))
                    elif event == "acceptance_invalidated":
                        self._db.execute("UPDATE resources SET accepted=0 WHERE public_hash=?", (key,))
                    else:
                        payload = json.dumps(fields, ensure_ascii=False, allow_nan=False)
                        self._db.execute("UPDATE resources SET result=?, disabled=MAX(disabled, ?) WHERE public_hash=?",
                                         (payload, int(fields["status"] in DISABLED_STATUSES), key))
                self._log(event, **{**fields, "plan_sha256": self.plan_sha256,
                                    "org_id": self.org_id, "operation": OPERATION})
                self._db.commit()
            except BaseException as exc:
                self._db.rollback()
                if isinstance(exc, sqlite3.Error):
                    raise StateError("Не удалось сохранить состояние выполнения") from None
                raise

    def snapshot(self):
        latest, intents, accepted, disabled = {}, set(), set(), set()
        with self._lock:
            if self._db is None:
                raise StateError("Состояние выполнения закрыто")
            try:
                rows = self._db.execute("SELECT public_hash, intent, accepted, disabled, result FROM resources").fetchall()
                for key, intent, accept, closed, result in rows:
                    if intent:
                        intents.add(key)
                    if accept:
                        accepted.add(key)
                    if closed:
                        disabled.add(key)
                    if result is not None:
                        latest[key] = json.loads(result)
            except (sqlite3.Error, ValueError):
                raise StateError("Не удалось прочитать состояние выполнения") from None
        return latest, intents, accepted, disabled

    def close(self):
        with self._lock:
            if self._db is not None:
                try:
                    self._db.close()
                finally:
                    self._db = None
