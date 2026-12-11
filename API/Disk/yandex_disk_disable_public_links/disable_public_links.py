#!/usr/bin/env python3
"""Отключение доступа «всем по ссылке» с сохранением адресных назначений.

Python 3.10+, стандартная библиотека. См. README.md перед запуском.
"""
from __future__ import annotations

import argparse
import csv
import getpass
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import threading
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timezone
from uuid import uuid4
from urllib.parse import urlencode

from api_client import ApiClient, ApiError
from config import ConfigError, load_config
from logging_utils import Audit
from resume_state import OperationJournal
from access_policy import (PolicyError, inspect_settings, has_public_all,
                           settings_equal, protected_equal, disable_public_body)
from access_report import describe_access, expected_settings
from review_selection import ReviewError, parse_exclusions, read_command

# Можно один раз вписать ID организации прямо здесь, например "1234567".
# Приоритет: --org-id > окружение > .env > DEFAULT_ORG_ID.
DEFAULT_ORG_ID = ""
# Целое число от 1 до 64. Параметр --workers переопределяет это значение.
DEFAULT_WORKERS = 3

OWNED = "/v1/disk/public/resources/admin/public-resources"
SETTINGS = "/v1/disk/public/resources/admin/public-settings"
PLAN_VERSION = 2
OPERATION = "disable_public_all"
PAGE_SIZE = 100
MAX_PAGES = 100000
COLUMNS = ["uid", "email", "name", "path", "type", "public_url", "public_hash",
           "created_at", "modified_at"]
HEADERS = {"account", "identifier", "id", "uid", "email", "e-mail", "uid или e-mail"}


class WorkflowError(Exception):
    pass


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def uid_string(value):
    if isinstance(value, bool) or not re.fullmatch(r"[0-9]+", str(value)):
        raise WorkflowError("UID должен состоять из цифр; формат Excel 1.13E+15 недопустим")
    result = str(int(value))
    if result == "0":
        raise WorkflowError("UID и org_id должны быть положительными")
    return result


def atomic_json(path, value):
    temp = path.with_name(path.name + ".tmp")
    with temp.open("w", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    temp.replace(path)


def csv_cell(value):
    # Не даём имени файла/пути превратиться в формулу при открытии CSV в Excel.
    text = str(value if value is not None else "")
    if text.lstrip().startswith(("=", "+", "-", "@")) or text.startswith(("\t", "\r", "\n")):
        return "'" + text
    return text


def write_csv(path, rows, columns=COLUMNS):
    temp = path.with_name(path.name + ".tmp")
    with temp.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=columns, delimiter=";", extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({key: csv_cell(row.get(key, "")) for key in columns})
        stream.flush()
        os.fsync(stream.fileno())
    temp.replace(path)


def resolve_workers(workers=None):
    count = DEFAULT_WORKERS if workers is None else workers
    if isinstance(count, bool) or not isinstance(count, int) or not 1 <= count <= 64:
        raise WorkflowError("Количество потоков должно быть целым числом от 1 до 64")
    return count


def parallel_jobs(items, operation, workers, stop_event=None):
    """Не более workers заданий в работе/очереди. Сохраняет входной порядок.

    operation(item, stop_event) возвращает результат. При критической ошибке
    worker устанавливает stop_event; уже начатые запросы дожидаемся и учитываем.
    None означает задание, которое не было поставлено в очередь.
    """
    workers = resolve_workers(workers)
    items = list(items)
    results = [None] * len(items)
    stop_event = stop_event if stop_event is not None else threading.Event()
    pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="disk")
    pending = {}
    next_index = 0
    try:
        while pending or (next_index < len(items) and not stop_event.is_set()):
            while next_index < len(items) and len(pending) < workers and not stop_event.is_set():
                future = pool.submit(operation, items[next_index], stop_event)
                pending[future] = next_index
                next_index += 1
            if not pending:
                break
            done, _ = wait(pending, return_when=FIRST_COMPLETED)
            for future in done:
                results[pending.pop(future)] = future.result()
        return results
    except BaseException:
        stop_event.set()
        for future in pending:
            future.cancel()
        raise
    finally:
        # Потоки не должны обращаться к журналу после выхода вызывающей функции.
        pool.shutdown(wait=True, cancel_futures=True)


def stop_on_critical(exc, stop_event):
    if isinstance(exc, ApiError) and exc.status in (401, 403):
        stop_event.set()


class OrganizationLock:
    """Одна копия программы на org_id в данном каталоге отчётов; crash-safe OS lock."""
    def __init__(self, root, org_id):
        self.path = root / (".org_" + org_id + ".lock")

    def __enter__(self):
        self.stream = self.path.open("a+b")
        if self.stream.tell() == 0:
            self.stream.write(b"0")
            self.stream.flush()
        self.stream.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(self.stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.stream.close()
            raise WorkflowError("Уже запущена другая копия для этой организации и каталога отчётов")
        return self

    def __exit__(self, *_):
        self.stream.close()


def read_accounts(path):
    content = path.read_text(encoding="utf-8-sig")
    if not content.strip():
        raise WorkflowError("Входной CSV пуст")
    # Ровно одна колонка; разделители внутри строки считаются ошибкой.
    rows = list(csv.reader(content.splitlines(), delimiter=";"))
    accounts, seen = [], set()
    first = True
    for line, row in enumerate(rows, 1):
        if not row or not any(cell.strip() for cell in row):
            continue
        if len(row) != 1 or "," in row[0] or "\t" in row[0]:
            raise WorkflowError(f"Строка {line}: нужна ровно одна колонка UID или E-mail")
        value = row[0].strip()
        if first and value.casefold() in HEADERS:
            first = False
            continue
        first = False
        if re.fullmatch(r"[0-9]+", value):
            value = uid_string(value)
        elif re.fullmatch(r"[^\s@,;]+@[^\s@,;]+", value):
            value = value.casefold()
        else:
            raise WorkflowError(f"Строка {line}: ожидается UID цифрами или полный E-mail")
        if value not in seen:
            seen.add(value)
            accounts.append(value)
    if not accounts:
        raise WorkflowError("В CSV нет аккаунтов")
    return accounts


def require_page(data, offset):
    items = data.get("items")
    if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
        raise WorkflowError("API вернул некорректный items; список нельзя считать полным")
    if data.get("offset", offset) != offset or data.get("limit", PAGE_SIZE) != PAGE_SIZE:
        raise WorkflowError("API вернул неожиданную пагинацию; остановка вместо пропуска ресурсов")
    return items


def resolve_account(client, org_id, identifier, cancel_event=None):
    field = "email" if "@" in identifier else "id"
    matches = {}
    offset = 0
    for _ in range(MAX_PAGES):
        data = client.request("GET", f"/v1/directory/organizations/{org_id}/users",
                              {field: identifier, "limit": PAGE_SIZE, "offset": offset, "order_by": "id"},
                              cancel_event=cancel_event)
        items = require_page(data, offset)
        for item in items:
            uid = uid_string(item.get("id"))
            emails = {str(item.get(key, "")).casefold() for key in ("email", "default_email")}
            if (field == "id" and uid == identifier) or (field == "email" and identifier in emails):
                matches[uid] = {"uid": uid, "email": str(item.get("email") or item.get("default_email") or "")}
        total = data.get("total")
        if isinstance(total, bool) or not isinstance(total, int) or total < 0:
            raise WorkflowError("Directory API не вернул корректный total")
        if offset + len(items) >= total:
            break
        if len(items) != PAGE_SIZE:
            raise WorkflowError("Directory API вернул неполную промежуточную страницу")
        offset += PAGE_SIZE
    else:
        raise WorkflowError("Превышено число страниц Directory API")
    if len(matches) != 1:
        raise WorkflowError(f"Для {identifier}: найдено точных совпадений {len(matches)}, требуется одно")
    return next(iter(matches.values()))


def list_owned(client, org_id, user, cancel_event=None):
    resources, seen = [], set()
    offset = 0
    for _ in range(MAX_PAGES):
        data = client.request("GET", OWNED, {"org_id": org_id, "user_id": user["uid"],
                                              "limit": PAGE_SIZE, "offset": offset},
                              cancel_event=cancel_event)
        items = require_page(data, offset)
        for item in items:
            public_hash = item.get("public_hash")
            if not isinstance(public_hash, str) or not public_hash:
                raise WorkflowError("В публичном ресурсе отсутствует public_hash")
            if public_hash in seen:
                raise WorkflowError("Повтор ресурса при пагинации: список меняется или API повторяет страницу")
            seen.add(public_hash)
            row = {key: item.get(key, "") for key in COLUMNS if key not in ("uid", "email", "public_url")}
            if not all(isinstance(value, str) for value in row.values()):
                raise WorkflowError("Некорректные поля ресурса в ответе API")
            row.update(uid=user["uid"], email=user["email"],
                       public_url="https://disk.yandex.ru/public/?" + urlencode({"hash": public_hash}))
            resources.append(row)
        # Документированный список не содержит total. Читаем до пустой страницы,
        # в том числе если сервер вернул меньше запрошенного limit.
        if not items:
            return resources
        offset += len(items)
    raise WorkflowError("Превышено число страниц Disk API")


def safe_error(exc):
    if isinstance(exc, ApiError):
        return {"error": exc.code, "http_status": exc.status, "uncertain": exc.uncertain}
    return {"error": str(exc), "http_status": None, "uncertain": False}



def get_settings(client, row, org_id, cancel_event=None):
    data = client.request("GET", SETTINGS, {"public_key": row["public_hash"]},
                          cancel_event=cancel_event)
    return inspect_settings(data, row["uid"], org_id)


def report_row(row, settings=None, *, will_change=False, resource_no="", selected=""):
    snapshot = settings if settings is not None else row.get("settings_before")
    result = {key: row.get(key, "") for key in COLUMNS}
    result.update(resource_no=resource_no, selected=selected,
                  access_current=describe_access(snapshot),
                  access_after=describe_access(expected_settings(snapshot, change_all=will_change))
                  if snapshot is not None else "Настройки не получены")
    if snapshot is not None:
        result["public_all"] = has_public_all(snapshot)
        result["preserved_assignments"] = sum(
            access["type"] != "owner" and not (access["type"] == "macro" and access["macros"] == ["all"])
            for access in snapshot["accesses"])
    return result


INVENTORY_COLUMNS = ["resource_no", "selected"] + COLUMNS + ["access_current", "access_after",
                                                          "public_all", "preserved_assignments"]
RESULT_COLUMNS = INVENTORY_COLUMNS + ["status", "http_status", "error", "verified_at",
                                      "public_all_after", "preserved_access", "access_verified"]


def selection_rows(plan, excluded):
    return [report_row(row, will_change=number not in excluded, resource_no=number,
                       selected="нет" if number in excluded else "да")
            for number, row in enumerate(plan["resources"], 1)]


def save_review(plan, run_dir, excluded):
    rows = selection_rows(plan, excluded)
    write_csv(run_dir / "review.csv", rows, INVENTORY_COLUMNS)
    write_csv(run_dir / "to_close.csv", [row for row in rows if row["selected"] == "да"], INVENTORY_COLUMNS)
    write_csv(run_dir / "excluded.csv", [row for row in rows if row["selected"] == "нет"], INVENTORY_COLUMNS)


def file_digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def save_selection(plan, run_dir, digest, excluded):
    if any(type(number) is not int or not 1 <= number <= len(plan["resources"]) for number in excluded):
        raise WorkflowError("Некорректные номера исключений")
    atomic_json(run_dir / "selection.json", {"version": 1, "operation": OPERATION,
                "plan_sha256": digest, "excluded_resource_nos": sorted(excluded)})
    save_review(plan, run_dir, excluded)


def load_selection(plan, run_dir, digest):
    path = run_dir / "selection.json"
    if not path.exists():
        save_selection(plan, run_dir, digest, set())
    data = read_json(path)
    if (not isinstance(data, dict) or set(data) != {"version", "operation", "plan_sha256", "excluded_resource_nos"}
            or type(data["version"]) is not int or data["version"] != 1
            or data["operation"] != OPERATION or data["plan_sha256"] != digest):
        raise WorkflowError("Исключения относятся к другому плану или имеют неверный формат")
    excluded = data["excluded_resource_nos"]
    if (not isinstance(excluded, list)
            or any(type(number) is not int or not 1 <= number <= len(plan["resources"]) for number in excluded)
            or len(excluded) != len(set(excluded))):
        raise WorkflowError("Некорректные номера исключений")
    return set(excluded)


def save_settings(path, entries):
    atomic_json(path, {"operation": OPERATION, "recorded_at": now(), "resources": entries})


def create_plan(client, audit, org_id, accounts, run_dir, workers=None):
    workers = resolve_workers(workers)
    users, resources, errors = {}, [], []
    stop_event = threading.Event()

    def resolve_one(identifier, stop):
        audit.context = {"identifier": identifier}
        try:
            user = resolve_account(client, org_id, identifier, stop)
            audit("account_resolved", uid=user["uid"], email=user["email"])
            return {"user": user}
        except (ApiError, WorkflowError) as exc:
            stop_on_critical(exc, stop)
            return {"error": {"identifier": identifier, **safe_error(exc)}}

    resolved = parallel_jobs(accounts, resolve_one, workers, stop_event)
    for identifier, result in zip(accounts, resolved):
        if result is None:
            errors.append({"identifier": identifier, "error": "not_attempted"})
        elif "error" in result:
            errors.append(result["error"])
        else:
            user = result["user"]
            if user["uid"] not in users:
                users[user["uid"]] = {**user, "inputs": []}
            users[user["uid"]]["inputs"].append(identifier)

    def inventory_one(user, stop):
        audit.context = {"uid": user["uid"]}
        try:
            rows = list_owned(client, org_id, user, stop)
            audit("inventory_complete", count=len(rows))
            return {"rows": rows}
        except (ApiError, WorkflowError) as exc:
            stop_on_critical(exc, stop)
            return {"error": {"identifier": user["uid"], **safe_error(exc)}}

    inventories = parallel_jobs(users.values(), inventory_one, workers, stop_event)
    for user, result in zip(users.values(), inventories):
        if result is None:
            errors.append({"identifier": user["uid"], "error": "not_attempted"})
        elif "error" in result:
            errors.append(result["error"])
        else:
            resources.extend(result["rows"])
    keys = [row["public_hash"] for row in resources]
    if len(set(keys)) != len(keys):
        errors.append({"error": "Ресурс повторяется у разных владельцев"})
        stop_event.set()

    def inspect_one(row, stop):
        audit.context = {"uid": row["uid"], "public_hash": row["public_hash"]}
        try:
            settings = get_settings(client, row, org_id, stop)
            audit("settings_read", public_all=has_public_all(settings))
            return {"settings": settings}
        except (ApiError, PolicyError) as exc:
            stop_on_critical(exc, stop)
            if isinstance(exc, PolicyError):
                stop.set()
            return {"error": {"identifier": row["uid"], "public_hash": row["public_hash"], **safe_error(exc)}}

    inspected = parallel_jobs(resources, inspect_one, workers, stop_event)
    candidates, inventory, snapshots = [], [], []
    for row, result in zip(resources, inspected):
        if result is None:
            errors.append({"identifier": row["uid"], "public_hash": row["public_hash"], "error": "not_attempted"})
            inventory.append(report_row(row))
        elif "error" in result:
            errors.append(result["error"])
            inventory.append(report_row(row))
        else:
            settings = result["settings"]
            inventory.append(report_row(row, settings))
            snapshots.append({"uid": row["uid"], "public_hash": row["public_hash"], "settings": settings})
            if has_public_all(settings):
                candidates.append({**row, "settings_before": settings})
    plan = {"version": PLAN_VERSION, "operation": OPERATION, "org_id": org_id,
            "created_at": now(), "complete": not errors, "users": list(users.values()),
            "resources": candidates, "scanned_resources": len(resources), "errors": errors}
    atomic_json(run_dir / "plan.json", plan)
    write_csv(run_dir / "inventory.csv", inventory, INVENTORY_COLUMNS)
    save_selection(plan, run_dir, file_digest(run_dir / "plan.json"), set())
    save_settings(run_dir / "settings_before.json", snapshots)
    write_csv(run_dir / "errors.csv", errors, ["identifier", "public_hash", "error", "http_status", "uncertain"])
    for error in errors:
        audit("inventory_error", **error)
    audit("plan_saved", complete=not errors, users=len(users), scanned=len(resources), resources=len(candidates))
    if errors:
        raise WorkflowError("Список или настройки получены не полностью. Изменения запрещены; см. errors.csv")
    return plan


def validate_plan(plan):
    if (not isinstance(plan, dict) or type(plan.get("version")) is not int
            or plan["version"] != PLAN_VERSION or plan.get("operation") != OPERATION
            or plan.get("complete") is not True or plan.get("errors") != []):
        raise WorkflowError("Нужен завершённый план версии 2 для disable_public_all; планы полного снятия публикации не подходят")
    if plan.get("org_id") != uid_string(plan.get("org_id")):
        raise WorkflowError("Некорректная организация в плане")
    users, resources = plan.get("users"), plan.get("resources")
    if not isinstance(users, list) or not users or not isinstance(resources, list):
        raise WorkflowError("В плане отсутствуют users/resources")
    uids, hashes = set(), set()
    for user in users:
        if not isinstance(user, dict) or not isinstance(user.get("email"), str):
            raise WorkflowError("Некорректный сотрудник в плане")
        if user.get("uid") != uid_string(user.get("uid")) or user["uid"] in uids:
            raise WorkflowError("Некорректный или повторный UID в плане")
        uids.add(user["uid"])
    for row in resources:
        if not isinstance(row, dict) or any(not isinstance(row.get(key), str) for key in COLUMNS):
            raise WorkflowError("Некорректный ресурс в плане")
        if row["uid"] not in uids or not row["public_hash"] or row["public_hash"] in hashes:
            raise WorkflowError("Повторный ресурс или неизвестный владелец")
        hashes.add(row["public_hash"])
        settings = inspect_settings(row.get("settings_before"), row["uid"], plan["org_id"])
        if not has_public_all(settings):
            raise WorkflowError("В плане изменения есть ресурс без разрешения all")
    return plan


def read_json(path):
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise WorkflowError("Повтор ключа в JSON")
            result[key] = value
        return result
    def invalid_constant(value):
        raise WorkflowError("Некорректное число в JSON")
    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_object,
                      parse_constant=invalid_constant)


def load_plan(path):
    return validate_plan(read_json(path))


def collect_current(client, audit, plan, workers=None):
    def collect_one(user, stop):
        audit.context = {"uid": user["uid"]}
        resolve_account(client, plan["org_id"], user["uid"], stop)
        return list_owned(client, plan["org_id"], user, stop)
    results = parallel_jobs(plan["users"], collect_one, resolve_workers(workers))
    if any(result is None for result in results):
        raise WorkflowError("Не завершена проверка владельцев")
    return {user["uid"]: rows for user, rows in zip(plan["users"], results)}


def outcome(status, *, error="", http_status="", **fields):
    return {"status": status, "error": error, "http_status": http_status, **fields}


def disabled_outcome(accepted, attempted, **fields):
    status = "closed" if accepted else "disabled_after_uncertain_request" if attempted else "already_disabled"
    return outcome(status, public_all_after=False, preserved_access=True, verified_at=now(), **fields)


def retry_pause(attempt, stop_event):
    # HTTP 429's Retry-After also gates the shared PATCH limiter in ApiClient.
    return not stop_event.wait(min(30.0, 2.0 ** (attempt - 1)))


def change_one(client, audit, journal, plan, row, stop_event, *, was_accepted=False,
               was_attempted=False, was_disabled=False, wait_retry=retry_pause):
    key, uid = row["public_hash"], row["uid"]
    context = {"uid": uid, "public_hash": key}
    audit.context = context
    accepted, attempted = was_accepted, was_attempted
    last_code, last_error = (200 if accepted else ""), ""
    baseline = row["settings_before"]

    def record(result):
        journal("resource_result", **context, **result)
        return result

    try:
        for attempt in range(1, client.max_attempts + 1):
            if stop_event.is_set():
                return record(outcome("not_attempted", error="Остановлено после критической ошибки"))
            fresh = get_settings(client, row, plan["org_id"], stop_event)
            if accepted and has_public_all(fresh):
                journal("acceptance_invalidated", **context, reason="all_is_active")
                accepted = False
            if not protected_equal(baseline, fresh):
                return record(outcome("settings_changed", error="Сохраняемые назначения или срок доступа изменились; нужен новый план"))
            if not has_public_all(fresh):
                return record(disabled_outcome(accepted, attempted, http_status=last_code, error=last_error))
            if was_disabled:
                return record(outcome("published_again", error="Общий доступ включён повторно; нужен новый план"))
            if not settings_equal(baseline, fresh):
                return record(outcome("settings_changed", error="Разрешение all изменилось; нужен новый план"))
            journal("public_access_change_intent", **context, attempt=attempt,
                    path=row["path"], public_url=row["public_url"])
            attempted = True
            retryable = False
            try:
                client.request("PATCH", SETTINGS,
                               {"public_key": key, "allow_address_access": "true"},
                               json_body=disable_public_body(), cancel_event=stop_event, max_attempts=1)
                accepted, last_code, last_error = True, 200, ""
                journal("public_access_change_accepted", **context, http_status=200)
            except ApiError as exc:
                stop_on_critical(exc, stop_event)
                last_code, last_error = exc.status or "", exc.code
                retryable = exc.code == "network_error" or exc.status in {429, 500, 502, 503, 504}
                audit("public_access_change_error", **safe_error(exc))
                if stop_event.is_set():
                    return record(outcome("request_failed", **safe_error(exc)))
            # Always check the effects before deciding whether another PATCH is useful.
            after = get_settings(client, row, plan["org_id"], stop_event)
            acknowledged = accepted
            if has_public_all(after) and accepted:
                journal("acceptance_invalidated", **context, reason="all_active_after_patch")
                accepted = False
            if not protected_equal(fresh, after):
                stop_event.set()
                return record(outcome("preserved_access_changed", http_status=last_code,
                                      error="После PATCH изменились сохраняемые назначения или срок доступа",
                                      public_all_after=has_public_all(after), preserved_access=False, verified_at=now()))
            if not has_public_all(after):
                return record(disabled_outcome(accepted, attempted, http_status=last_code, error=last_error))
            if acknowledged:
                stop_event.set()
                return record(outcome("still_public", http_status=200, error="PATCH принят, но all остаётся активным",
                                      public_all_after=True, preserved_access=True, verified_at=now()))
            if not retryable or attempt == client.max_attempts:
                return record(outcome("request_failed", http_status=last_code, error=last_error,
                                      public_all_after=True, preserved_access=True, verified_at=now()))
            audit("http_retry", method="PATCH", path=SETTINGS, attempt=attempt,
                  status=last_code, error_code=last_error, delay=min(30, 2 ** (attempt - 1)))
            if not wait_retry(attempt, stop_event):
                return record(outcome("request_failed", http_status=last_code, error=last_error))
        raise AssertionError("unreachable")
    except ApiError as exc:
        stop_on_critical(exc, stop_event)
        status = "resource_unavailable" if exc.status == 404 else "verification_failed"
        return record(outcome(status, **safe_error(exc)))
    except PolicyError as exc:
        stop_event.set()
        return record(outcome("verification_failed", error=str(exc)))
    except BaseException:
        stop_event.set()
        raise

def apply_plan(client, audit, plan, plan_path, expected_digest=None, workers=None,
               expected_selection_digest=None):
    validate_plan(plan)
    workers = resolve_workers(workers)
    run_dir = plan_path.parent
    plan_bytes = plan_path.read_bytes()
    digest = hashlib.sha256(plan_bytes).hexdigest()
    if load_plan(plan_path) != plan or expected_digest is not None and digest != expected_digest:
        raise WorkflowError("План изменён после просмотра; соберите и проверьте список заново")
    excluded = load_selection(plan, run_dir, digest)
    selection_digest = file_digest(run_dir / "selection.json")
    if expected_selection_digest is not None and selection_digest != expected_selection_digest:
        raise WorkflowError("Исключения изменены после просмотра; проверьте список заново")
    selected_rows = [row for number, row in enumerate(plan["resources"], 1) if number not in excluded]
    # An originally empty plan still scans for newly published resources. Only
    # an explicit exclusion of every candidate suppresses the API stage.
    scan_enabled = bool(selected_rows) or not plan["resources"]
    excluded_keys = {row["public_hash"] for number, row in enumerate(plan["resources"], 1) if number in excluded}
    row_numbers = {row["public_hash"]: number for number, row in enumerate(plan["resources"], 1)}
    save_review(plan, run_dir, excluded)
    operations_log = Audit(run_dir / "operations.log")
    journal = None
    try:
        journal = OperationJournal(run_dir / "state.db", operations_log,
                                   plan_sha256=digest, org_id=plan["org_id"])
        journal.confirm_selection(excluded)
        latest, old_intents, accepted, disabled = journal.snapshot()
        current = collect_current(client, audit, plan, workers) if scan_enabled else {}
        current_keys = {uid: {row["public_hash"] for row in rows} for uid, rows in current.items()}
        outcomes, candidates = {}, []
        stop_writes = threading.Event()
        journal("apply_started", workers=workers, selected=len(selected_rows), excluded=len(excluded),
                selection_sha256=selection_digest)

        def preflight_one(row, stop):
            context = {"uid": row["uid"], "public_hash": row["public_hash"]}
            audit.context = context
            if row["public_hash"] not in current_keys[row["uid"]]:
                return {"result": outcome("resource_unavailable", error="Ресурс отсутствует в текущем списке владельца")}
            try:
                fresh = get_settings(client, row, plan["org_id"], stop)
                if has_public_all(fresh) and row["public_hash"] in accepted:
                    journal("acceptance_invalidated", **context, reason="all_active_at_preflight")
                if not protected_equal(row["settings_before"], fresh):
                    return {"result": outcome("settings_changed", error="Сохраняемые настройки изменились; нужен новый план")}
                if not has_public_all(fresh):
                    previous = latest.get(row["public_hash"], {})
                    return {"result": disabled_outcome(row["public_hash"] in accepted,
                                                       row["public_hash"] in old_intents,
                                                       http_status=previous.get("http_status", ""))}
                if row["public_hash"] in disabled:
                    return {"result": outcome("published_again", error="Общий доступ включён повторно; нужен новый план")}
                if not settings_equal(row["settings_before"], fresh):
                    return {"result": outcome("settings_changed", error="Разрешение all изменилось; нужен новый план")}
                return {"candidate": True}
            except (ApiError, PolicyError) as exc:
                stop_on_critical(exc, stop)
                if isinstance(exc, PolicyError):
                    stop.set()
                return {"result": outcome("verification_failed", **safe_error(exc))}

        preflight = parallel_jobs(selected_rows, preflight_one, workers, stop_writes)
        for row, result in zip(selected_rows, preflight):
            if result is None:
                result = {"result": outcome("not_attempted", error="Проверка остановлена после критической ошибки")}
            if "candidate" in result:
                candidates.append(row)
            else:
                outcomes[row["public_hash"]] = result["result"]
                journal("resource_result", uid=row["uid"], public_hash=row["public_hash"], **result["result"])

        # Preflight may have invalidated old acknowledgements. Workers must see
        # the durable state after those observations, not the initial snapshot.
        latest, old_intents, accepted, disabled = journal.snapshot()

        def execute(row, stop):
            return change_one(client, audit, journal, plan, row, stop,
                              was_accepted=row["public_hash"] in accepted,
                              was_attempted=row["public_hash"] in old_intents,
                              was_disabled=row["public_hash"] in disabled)

        # First verify one resource in isolation. Prefer a resource with addressed
        # assignments; this limits exposure if actual API behavior differs.
        if candidates and not stop_writes.is_set():
            first = max(candidates, key=lambda row: report_row(row)["preserved_assignments"])
            candidates.remove(first)
            audit("pilot_started", uid=first["uid"], public_hash=first["public_hash"])
            pilot = execute(first, stop_writes)
            outcomes[first["public_hash"]] = pilot
            if pilot["status"] not in {"closed", "already_disabled"}:
                stop_writes.set()
            audit("pilot_finished", uid=first["uid"], public_hash=first["public_hash"], status=pilot["status"])
        completed = parallel_jobs(candidates, execute, workers, stop_writes)
        for row, result in zip(candidates, completed):
            if result is None:
                result = outcome("not_attempted", error="Изменения остановлены после проверки первого ресурса или критической ошибки")
                journal("resource_result", uid=row["uid"], public_hash=row["public_hash"], **result)
            outcomes[row["public_hash"]] = result

        # This is a new scan of all selected owners, not a count of public_hash.
        # Address-only resources may remain published and are not remaining work.
        verify_errors, verify_rows = [], {}
        verify_stop = threading.Event()
        def list_for_verification(user, stop):
            audit.context = {"uid": user["uid"]}
            try:
                return {"rows": list_owned(client, plan["org_id"], user, stop)}
            except (ApiError, WorkflowError) as exc:
                stop_on_critical(exc, stop)
                return {"error": {"uid": user["uid"], **safe_error(exc)}}
        verification_users = plan["users"] if scan_enabled else []
        listed = parallel_jobs(verification_users, list_for_verification, workers, verify_stop)
        for user, result in zip(verification_users, listed):
            if result is None:
                verify_errors.append({"uid": user["uid"], "error": "verification_not_attempted"})
            elif "error" in result:
                verify_errors.append(result["error"])
            else:
                for row in result["rows"]:
                    key = row["public_hash"]
                    if key in excluded_keys:
                        continue
                    if key in verify_rows and verify_rows[key]["uid"] != row["uid"]:
                        verify_errors.append({"uid": row["uid"], "public_hash": key, "error": "duplicate_resource_owner"})
                        verify_stop.set()
                    verify_rows[key] = row
        # Also examine planned resources missing from the list. A missing resource
        # is not evidence that addressed permissions were preserved.
        for row in selected_rows:
            verify_rows.setdefault(row["public_hash"], row)
        snapshots = {}
        def verify_one(row, stop):
            audit.context = {"uid": row["uid"], "public_hash": row["public_hash"]}
            try:
                return {"settings": get_settings(client, row, plan["org_id"], stop)}
            except (ApiError, PolicyError) as exc:
                stop_on_critical(exc, stop)
                if isinstance(exc, PolicyError):
                    stop.set()
                return {"error": {"uid": row["uid"], "public_hash": row["public_hash"], **safe_error(exc)}}
        checked = parallel_jobs(verify_rows.values(), verify_one, workers, verify_stop)
        remaining, after_entries = [], []
        for row, result in zip(verify_rows.values(), checked):
            key = row["public_hash"]
            if result is None:
                verify_errors.append({"uid": row["uid"], "public_hash": key, "error": "verification_not_attempted"})
            elif "error" in result:
                verify_errors.append(result["error"])
            else:
                settings = result["settings"]
                snapshots[key] = settings
                after_entries.append({"uid": row["uid"], "public_hash": key, "settings": settings})
                if has_public_all(settings):
                    remaining.append(report_row(row, settings, resource_no=row_numbers.get(key, "")))
        _, all_intents, final_accepted, ever_disabled = journal.snapshot()
        results = []
        stable_errors = {"settings_changed", "preserved_access_changed", "published_again", "not_attempted"}
        for row in plan["resources"]:
            key = row["public_hash"]
            if key in excluded_keys:
                results.append({**report_row(row, resource_no=row_numbers[key], selected="нет"),
                                "status": "excluded", "error": "Исключён администратором; доступ не изменялся в этом запуске"})
                continue
            result = dict(outcomes[key])
            final = snapshots.get(key)
            if final is None:
                if result["status"] not in stable_errors:
                    result["status"] = "verification_failed"
                result.update(public_all_after="", preserved_access="")
            else:
                preserved = protected_equal(row["settings_before"], final)
                public_all = has_public_all(final)
                if public_all and key in final_accepted:
                    journal("acceptance_invalidated", uid=row["uid"], public_hash=key,
                            reason="all_active_at_final_verification")
                    final_accepted.discard(key)
                result.update(public_all_after=public_all, preserved_access=preserved, verified_at=now())
                if result["status"] not in stable_errors:
                    if not preserved:
                        result.update(status="preserved_access_changed", error="Итоговые сохраняемые настройки отличаются от плана")
                    elif public_all:
                        result["status"] = "published_again" if key in ever_disabled else "still_public"
                    else:
                        result["status"] = disabled_outcome(key in final_accepted, key in all_intents)["status"]
            journal("resource_result", uid=row["uid"], public_hash=key, **result)
            results.append({**report_row(row, will_change=True, resource_no=row_numbers[key], selected="да"),
                            **result, "access_verified": describe_access(final)})
        closed = [row for row in results if row["status"] == "closed"]
        unresolved = [row for row in results if row["status"] not in {"closed", "already_disabled", "excluded"}]
        write_csv(run_dir / "results.csv", results, RESULT_COLUMNS)
        write_csv(run_dir / "closed_links.csv", closed, RESULT_COLUMNS)
        write_csv(run_dir / "remaining.csv", remaining, INVENTORY_COLUMNS)
        write_csv(run_dir / "verification_errors.csv", verify_errors, ["uid", "public_hash", "error", "http_status", "uncertain"])
        save_settings(run_dir / "settings_after.json", after_entries)
        summary = {"operation": OPERATION, "finished_at": now(), "org_id": plan["org_id"],
                   "plan_sha256": digest, "selection_sha256": selection_digest,
                   "planned": len(selected_rows), "excluded": len(excluded), "confirmed_closed": len(closed),
                   "already_disabled": sum(row["status"] == "already_disabled" for row in results),
                   "remaining": len(remaining), "unresolved": len(unresolved),
                   "verification_errors": verify_errors, "ok": not (unresolved or remaining or verify_errors)}
        atomic_json(run_dir / "summary.json", summary)
        journal("apply_finished", **summary)
        audit.context = {}
        audit("apply_finished", **summary)
        print(f"Подтверждённо отключён all: {len(closed)}. Уже отключён: {summary['already_disabled']}. "
              f"Осталось с all: {len(remaining)}. Требует разбора: {len(unresolved)}. "
              f"Ошибок проверки: {len(verify_errors)}. Исключено: {len(excluded)}.")
        return 0 if summary["ok"] else 2
    finally:
        try:
            if journal is not None:
                journal.close()
        finally:
            operations_log.close()


def confirm(plan, run_dir, input_fn=None, audit=None, plan_path=None):
    """Review locally; return the exact selection digest confirmed with OK."""
    input_fn = read_command if input_fn is None else input_fn
    plan_path = plan_path if plan_path is not None else run_dir / "plan.json"
    digest = file_digest(plan_path)
    excluded = load_selection(plan, run_dir, digest)
    save_review(plan, run_dir, excluded)
    selection_digest = file_digest(run_dir / "selection.json")
    print(f"\nОрганизация: {plan['org_id']}. Сотрудников: {len(plan['users'])}. "
          f"Ресурсов с доступом всем: {len(plan['resources'])}.")
    print(f"Все кандидаты и доступы до/после: {run_dir / 'review.csv'}")
    print(f"Выбранные для изменения: {run_dir / 'to_close.csv'}")
    print(f"Исключённые: {run_dir / 'excluded.csv'}")
    print(f"План для продолжения: {plan_path}")
    print("Будет отключён только общий доступ all. Адресные назначения и employees сохраняются.")
    print("Чтобы исключить ссылки, вводите resource_no из CSV: 2, 5-8 — затем Enter.")
    print("Можно вставить одну полную public_url и нажать Enter; повторяйте для других ссылок.")
    print("Номера не меняются после сортировки CSV или исключений. CSV не является командой для API.")
    while True:
        print(f"Выбрано: {len(plan['resources']) - len(excluded)}. Исключено: {len(excluded)}.")
        try:
            command = input_fn("ОК/OK + Enter — выполнить; номера/ссылка + Enter — исключить; Esc — выйти: ").strip()
        except EOFError:
            return None
        if command in ("\x1b", "") or command.casefold() in {"esc", "exit", "выход"}:
            return None
        if (file_digest(plan_path) != digest
                or file_digest(run_dir / "selection.json") != selection_digest):
            raise WorkflowError("План или исключения изменены во время просмотра; начните просмотр заново")
        if command.upper() in ("ОК", "OK"):
            return selection_digest
        try:
            requested = parse_exclusions(command, plan["resources"])
        except ReviewError as exc:
            print(f"Не удалось исключить: {exc}")
            continue
        new_exclusions = requested - excluded
        excluded |= requested
        save_selection(plan, run_dir, digest, excluded)
        selection_digest = file_digest(run_dir / "selection.json")
        if audit:
            audit("selection_updated", excluded_resource_nos=sorted(excluded),
                  newly_excluded_resource_nos=sorted(new_exclusions), plan_sha256=digest)
        print(f"Добавлено исключений: {len(new_exclusions)}. CSV обновлены; проверьте доступы до/после.")


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    source = result.add_mutually_exclusive_group(required=True)
    source.add_argument("--input", type=Path, help="CSV с одной колонкой UID/email")
    source.add_argument("--apply", type=Path, help="Продолжить по сохранённому plan.json; также спросит ОК")
    result.add_argument("--org-id", help="ID организации; переопределяет окружение, .env и константу в коде")
    result.add_argument("--env-file", type=Path, help="Путь к .env; по умолчанию .env рядом со скриптом")
    result.add_argument("--workers", type=worker_count, default=None,
                        help=f"Число потоков от 1 до 64; по умолчанию {DEFAULT_WORKERS}, лимиты общие для всех")
    result.add_argument("--output", type=Path, default=Path("reports_public"), help="Каталог отчётов при --input")
    result.add_argument("--preview-only", action="store_true", help="Только сохранить список; без вопроса и закрытия")
    result.add_argument("--token-env", default="YANDEX_360_TOKEN", help="Имя переменной окружения с OAuth-токеном")
    result.add_argument("--read-rps", type=float, default=30, help="Чтение: 0 < RPS <= 40; по умолчанию 30")
    result.add_argument("--write-rps", type=float, default=4, help="Запись: 0 < RPS <= 5; по умолчанию 4")
    return result


def worker_count(value):
    try:
        count = int(value)
    except (ValueError, TypeError):
        raise argparse.ArgumentTypeError("Ожидается целое число потоков от 1 до 64") from None
    if not 1 <= count <= 64:
        raise argparse.ArgumentTypeError("Количество потоков должно быть от 1 до 64")
    return count


def main(argv=None):
    args = parser().parse_args(argv)
    if os.name != "nt":
        os.umask(0o077)
    audit = None
    run_dir = None
    try:
        args.workers = resolve_workers(args.workers)
        settings = load_config(args.env_file if args.env_file is not None else Path(__file__).with_name(".env"),
                               explicit_file=args.env_file is not None, token_env=args.token_env,
                               cli_org_id=args.org_id, default_org_id=DEFAULT_ORG_ID)
        token = settings["token"]
        if not token and sys.stdin.isatty():
            token = getpass.getpass("OAuth-токен администратора (ввод скрыт): ").strip()
        if not token:
            raise WorkflowError(f"Задайте OAuth-токен администратора в {args.token_env} в .env или окружении")
        if args.apply:
            if args.preview_only:
                raise WorkflowError("--preview-only нельзя сочетать с --apply")
            plan_path = args.apply.resolve()
            plan = load_plan(plan_path)
            org_id = plan["org_id"]
            if settings["org_id"] and uid_string(settings["org_id"]) != org_id:
                raise WorkflowError("ID организации в настройках не совпадает с организацией в плане")
            run_dir, root = plan_path.parent, plan_path.parent.parent
        else:
            if not settings["org_id"]:
                raise WorkflowError("Задайте YANDEX_360_ORG_ID в .env/окружении, --org-id или DEFAULT_ORG_ID в коде")
            org_id = uid_string(settings["org_id"])
            accounts = read_accounts(args.input)
            root = args.output.resolve()
            root.mkdir(parents=True, exist_ok=True)
            name = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid4().hex[:8]
            run_dir = root / name
            run_dir.mkdir()
            plan_path = run_dir / "plan.json"
        with OrganizationLock(root, org_id):
            audit = Audit(run_dir / "audit.log")
            client = ApiClient(token, audit, read_rps=args.read_rps, write_rps=args.write_rps)
            audit("run_started", org_id=org_id, mode="resume" if args.apply else "collect",
                  read_rps=args.read_rps, write_rps=args.write_rps, workers=args.workers,
                  org_id_source=settings["org_id_source"] or "plan")
            if not args.apply:
                plan = create_plan(client, audit, org_id, accounts, run_dir, workers=args.workers)
                plan = load_plan(plan_path)
            else:
                # CSV — только представление JSON, не источник команд для API.
                excluded = load_selection(plan, run_dir, file_digest(plan_path))
                save_review(plan, run_dir, excluded)
            if args.preview_only:
                print(f"Список сохранён: {run_dir / 'to_close.csv'}\nПлан: {plan_path}")
                audit("preview_finished")
                return 0
            if not sys.stdin.isatty():
                print(f"Список сохранён: {run_dir / 'to_close.csv'}")
                raise WorkflowError("Для подтверждения ОК запустите в интерактивном терминале; используйте --apply plan.json")
            confirmed_digest = hashlib.sha256(plan_path.read_bytes()).hexdigest()
            confirmed_selection_digest = confirm(plan, run_dir, audit=audit, plan_path=plan_path)
            if not confirmed_selection_digest:
                audit("apply_cancelled")
                print("Закрытие отменено. Сохранённый список и журнал доступны в каталоге отчёта.")
                return 0
            audit("administrator_confirmed", plan_sha256=confirmed_digest,
                  selection_sha256=confirmed_selection_digest)
            return apply_plan(client, audit, plan, plan_path, expected_digest=confirmed_digest, workers=args.workers,
                              expected_selection_digest=confirmed_selection_digest)
    except KeyboardInterrupt:
        if audit:
            audit("interrupted")
        print("\nПрервано. Проверьте журнал; продолжение: --apply <путь к plan.json>.", file=sys.stderr)
        return 130
    except (WorkflowError, PolicyError, ConfigError, ApiError, OSError, ValueError, csv.Error) as exc:
        error = safe_error(exc)
        if audit:
            try:
                audit("run_failed", **error)
            except OSError:
                pass
        print(f"Ошибка: {error['error']}", file=sys.stderr)
        if run_dir:
            print(f"Каталог отчёта: {run_dir}", file=sys.stderr)
        return 2
    finally:
        if audit:
            audit.close()


if __name__ == "__main__":
    sys.exit(main())
