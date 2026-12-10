#!/usr/bin/env python3
"""Снятие публикации ресурсов Яндекс Диска по CSV со списком UID/email.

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

# Можно один раз вписать ID организации прямо здесь, например "1234567".
# Приоритет: --org-id > окружение > .env > DEFAULT_ORG_ID.
DEFAULT_ORG_ID = ""
# Целое число от 1 до 64. Параметр --workers переопределяет это значение.
DEFAULT_WORKERS = 3

OWNED = "/v1/disk/public/resources/admin/public-resources"
UNPUBLISH = "/v1/disk/public/resources/admin/unpublish"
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


def create_plan(client, audit, org_id, accounts, run_dir, workers=None):
    workers = resolve_workers(workers)
    users, resources, errors = {}, [], []
    stop_event = threading.Event()

    def resolve_one(identifier, stop_event):
        audit.context = {"identifier": identifier}
        try:
            user = resolve_account(client, org_id, identifier, stop_event)
            audit("account_resolved", identifier=identifier, uid=user["uid"], email=user["email"])
            return {"user": user}
        except (ApiError, WorkflowError) as exc:
            stop_on_critical(exc, stop_event)
            error = {"identifier": identifier, **safe_error(exc)}
            audit("account_error", **error)
            return {"error": error}

    resolved = parallel_jobs(accounts, resolve_one, workers, stop_event)
    for identifier, result in zip(accounts, resolved):
        if result is None:
            error = {"identifier": identifier, "error": "not_attempted_after_critical_error"}
            errors.append(error)
            audit("account_error", **error)
        elif "error" in result:
            errors.append(result["error"])
        else:
            user = result["user"]
            if user["uid"] not in users:
                users[user["uid"]] = {**user, "inputs": []}
            users[user["uid"]]["inputs"].append(identifier)

    def inventory_one(user, stop_event):
        audit.context = {"uid": user["uid"]}
        try:
            owned = list_owned(client, org_id, user, stop_event)
            audit("inventory_complete", count=len(owned))
            return {"resources": owned}
        except (ApiError, WorkflowError) as exc:
            stop_on_critical(exc, stop_event)
            audit("inventory_error", **safe_error(exc))
            return {"error": {"identifier": user["uid"], **safe_error(exc)}}

    inventories = parallel_jobs(users.values(), inventory_one, workers, stop_event)
    for user, result in zip(users.values(), inventories):
        if result is None:
            error = {"identifier": user["uid"], "error": "not_attempted_after_critical_error"}
            errors.append(error)
            audit("inventory_error", **error)
        elif "error" in result:
            errors.append(result["error"])
        else:
            resources.extend(result["resources"])
            print(f"UID {user['uid']}: ресурсов {len(result['resources'])}", flush=True)
    plan = {"version": 1, "org_id": org_id, "created_at": now(), "complete": not errors,
            "users": list(users.values()), "resources": resources, "errors": errors}
    atomic_json(run_dir / "plan.json", plan)
    write_csv(run_dir / "inventory.csv", resources)
    write_csv(run_dir / "errors.csv", errors, ["identifier", "error", "http_status", "uncertain"])
    audit("plan_saved", complete=not errors, users=len(users), resources=len(resources))
    if errors:
        raise WorkflowError("Список собран с ошибками. Закрытие запрещено; см. errors.csv. Исправьте причины и соберите новый список")
    return plan


def load_plan(path):
    plan = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(plan, dict) or plan.get("version") != 1 or plan.get("complete") is not True:
        raise WorkflowError("План некорректен или сбор списка не завершён")
    plan["org_id"] = uid_string(plan.get("org_id"))
    users, resources = plan.get("users"), plan.get("resources")
    if not isinstance(users, list) or not users or not isinstance(resources, list):
        raise WorkflowError("В плане отсутствуют users/resources")
    uids = set()
    for user in users:
        if not isinstance(user, dict) or not isinstance(user.get("email"), str):
            raise WorkflowError("Некорректный сотрудник в плане")
        if user.get("uid") != uid_string(user.get("uid")) or user["uid"] in uids:
            raise WorkflowError("Некорректный или повторный UID в плане")
        uids.add(user["uid"])
    keys = set()
    for row in resources:
        if not isinstance(row, dict) or any(not isinstance(row.get(key), str) for key in COLUMNS):
            raise WorkflowError("Некорректный ресурс в плане")
        if row["uid"] not in uids or not row["public_hash"] or row["public_hash"] in keys:
            raise WorkflowError("Повторный ресурс или неизвестный владелец в плане")
        keys.add(row["public_hash"])
    return plan


def collect_current(client, audit, plan, workers=None):
    workers = resolve_workers(workers)
    def collect_one(user, stop_event):
        audit.context = {"uid": user["uid"]}
        resolve_account(client, plan["org_id"], user["uid"], stop_event)
        return list_owned(client, plan["org_id"], user, stop_event)

    results = parallel_jobs(plan["users"], collect_one, workers)
    if any(result is None for result in results):
        raise WorkflowError("Не завершена проверка владельцев перед закрытием")
    return {user["uid"]: rows for user, rows in zip(plan["users"], results)}


def apply_plan(client, audit, plan, plan_path, expected_digest=None, workers=None):
    workers = resolve_workers(workers)
    run_dir = plan_path.parent
    plan_bytes = plan_path.read_bytes()
    digest = hashlib.sha256(plan_bytes).hexdigest()
    if json.loads(plan_bytes) != plan:
        raise WorkflowError("Сохранённый план отличается от просмотренного. Соберите и проверьте список заново")
    if expected_digest is not None and digest != expected_digest:
        raise WorkflowError("План изменён во время подтверждения. Соберите и проверьте список заново")
    operations_log = Audit(run_dir / "operations.log")
    journal = None
    try:
        journal = OperationJournal(run_dir / "state.db", operations_log,
                                   plan_sha256=digest, org_id=plan["org_id"],
                                   legacy_path=run_dir / "operations.jsonl")
        latest, old_intents, accepted, closed = journal.snapshot()
        current = collect_current(client, audit, plan, workers)  # Все чтения до первого PUT.
        current_keys = {uid: {row["public_hash"] for row in rows} for uid, rows in current.items()}
        outcomes = {}
        stop_writes = threading.Event()
        journal("apply_started", workers=workers)
        candidates = []
        for row in plan["resources"]:
            key, uid = row["public_hash"], row["uid"]
            context = {"uid": uid, "public_hash": key}
            previous = latest.get(key, {})
            if key not in current_keys[uid]:
                if key in accepted:
                    status = "closed"
                elif key in old_intents:
                    status = "absent_after_uncertain_request"
                else:
                    status = "not_in_current_inventory"
                outcomes[key] = {"status": status, "http_status": previous.get("http_status", ""),
                                 "error": "", "verified_at": now()}
                journal("resource_result", **context, **outcomes[key])
                continue
            if key in closed:
                # Ресурс снова опубликован: старое подтверждение не разрешает новый PUT.
                outcomes[key] = {"status": "published_again", "error": "Create a fresh plan"}
                continue
            # Исторический 200 не подтверждает закрытие ресурса, который всё ещё
            # есть в текущем списке, даже если новый worker будет отменён.
            if key in accepted:
                journal("acceptance_invalidated", **context, reason="present_in_current_inventory")
                accepted.discard(key)
            candidates.append(row)

        def unpublish_one(row, stop_event):
            key, uid = row["public_hash"], row["uid"]
            context = {"uid": uid, "public_hash": key}
            audit.context = context
            if stop_event.is_set():
                return {"status": "not_attempted", "error": "Stopped after critical error"}
            try:
                journal("unpublish_intent", **context, path=row["path"], public_url=row["public_url"])
                response = client.request("PUT", UNPUBLISH, {"public_key": key}, cancel_event=stop_event)
                if uid_string(response.get("owner_uid")) != uid or not isinstance(response.get("path"), str):
                    stop_event.set()
                    raise WorkflowError("Ответ PUT не подтвердил ожидаемого владельца/путь")
                journal("unpublish_accepted", **context, http_status=200,
                        response={"owner_uid": response["owner_uid"], "path": response["path"]})
                outcome = {"status": "accepted_pending_verification", "http_status": 200, "error": ""}
            except (ApiError, WorkflowError) as exc:
                if isinstance(exc, WorkflowError):
                    stop_event.set()
                stop_on_critical(exc, stop_event)
                status = ("not_attempted" if isinstance(exc, ApiError) and exc.code == "cancelled"
                          and exc.attempts == 0 else "request_failed")
                outcome = {"status": status, **safe_error(exc)}
            except BaseException:
                # В том числе отказ записи/fsync журнала: новые запросы запрещаем.
                stop_event.set()
                raise
            try:
                journal("resource_result", **context, **outcome)
            except BaseException:
                stop_event.set()
                raise
            return outcome

        completed = parallel_jobs(candidates, unpublish_one, workers, stop_writes)
        for row, outcome in zip(candidates, completed):
            if outcome is None:
                outcome = {"status": "not_attempted", "error": "Stopped after critical error"}
                journal("resource_result", uid=row["uid"], public_hash=row["public_hash"], **outcome)
            if outcome["status"] == "accepted_pending_verification":
                accepted.add(row["public_hash"])
            outcomes[row["public_hash"]] = outcome

        # Проверяем все UID, даже если исходный список ресурсов у сотрудника пуст.
        remaining, verified, verify_errors = [], {}, []
        def verify_one(user, stop_event):
            audit.context = {"uid": user["uid"]}
            try:
                rows = list_owned(client, plan["org_id"], user, stop_event)
                audit("verification_complete", remaining=len(rows))
                return {"resources": rows}
            except (ApiError, WorkflowError) as exc:
                stop_on_critical(exc, stop_event)
                audit("verification_error", **safe_error(exc))
                return {"error": {"uid": user["uid"], **safe_error(exc)}}

        checked = parallel_jobs(plan["users"], verify_one, workers)
        for user, result in zip(plan["users"], checked):
            if result is None:
                error = {"uid": user["uid"], "error": "verification_not_attempted_after_critical_error"}
                verify_errors.append(error)
                audit("verification_error", **error)
            elif "error" in result:
                verify_errors.append(result["error"])
            else:
                verified[user["uid"]] = {row["public_hash"] for row in result["resources"]}
                remaining.extend(result["resources"])
        results = []
        for row in plan["resources"]:
            key, uid = row["public_hash"], row["uid"]
            outcome = outcomes[key]
            if uid not in verified:
                outcome["status"] = "verification_failed"
            elif key in verified[uid]:
                if outcome["status"] != "published_again":
                    outcome["status"] = "still_public"
                outcome["verified_at"] = now()
            elif key in accepted and outcome["status"] != "published_again":
                outcome["status"] = "closed"
                outcome["verified_at"] = now()
            elif outcome["status"] == "request_failed":
                outcome["status"] = "absent_after_uncertain_request"
                outcome["verified_at"] = now()
            result = {**row, **outcome}
            results.append(result)
            journal("resource_result", uid=uid, public_hash=key, **outcome)
        columns = COLUMNS + ["status", "http_status", "error", "verified_at"]
        write_csv(run_dir / "results.csv", results, columns)
        killed = [row for row in results if row["status"] == "closed"]
        write_csv(run_dir / "killed_links.csv", killed, columns)
        write_csv(run_dir / "remaining.csv", remaining)
        unresolved = [row for row in results if row["status"] not in ("closed", "not_in_current_inventory")]
        summary = {"finished_at": now(), "org_id": plan["org_id"], "plan_sha256": digest,
                   "planned": len(results), "confirmed_closed": len(killed), "remaining": len(remaining),
                   "unresolved": len(unresolved), "verification_errors": verify_errors,
                   "ok": not (unresolved or remaining or verify_errors)}
        atomic_json(run_dir / "summary.json", summary)
        journal("apply_finished", **summary)
        audit.context = {}
        audit("apply_finished", **summary)
        print(f"Подтверждённо закрыто: {len(killed)}. Осталось публичных: {len(remaining)}. "
              f"Требует разбора: {len(unresolved)}. Ошибок проверки: {len(verify_errors)}.")
        return 0 if summary["ok"] else 2
    finally:
        try:
            if journal is not None:
                journal.close()
        finally:
            operations_log.close()


def confirm(plan, run_dir, input_fn=input):
    print(f"\nОрганизация: {plan['org_id']}. Сотрудников: {len(plan['users'])}. "
          f"Ресурсов в плане: {len(plan['resources'])}.")
    print(f"Список для проверки: {run_dir / 'inventory.csv'}")
    print(f"План для продолжения: {run_dir / 'plan.json'}")
    print("Будет снята публикация полностью, включая персональный доступ к этим ресурсам.")
    try:
        return input_fn("Проверьте файл. Для закрытия введите ОК (или OK), иначе Enter: ").strip() in ("ОК", "OK")
    except EOFError:
        return False


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    source = result.add_mutually_exclusive_group(required=True)
    source.add_argument("--input", type=Path, help="CSV с одной колонкой UID/email")
    source.add_argument("--apply", type=Path, help="Продолжить по сохранённому plan.json; также спросит ОК")
    result.add_argument("--org-id", help="ID организации; переопределяет окружение, .env и константу в коде")
    result.add_argument("--env-file", type=Path, help="Путь к .env; по умолчанию .env рядом со скриптом")
    result.add_argument("--workers", type=worker_count, default=None,
                        help=f"Число потоков от 1 до 64; по умолчанию {DEFAULT_WORKERS}, лимиты общие для всех")
    result.add_argument("--output", type=Path, default=Path("reports"), help="Каталог отчётов при --input")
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
                write_csv(run_dir / "inventory.csv", plan["resources"])
            if args.preview_only:
                print(f"Список сохранён: {run_dir / 'inventory.csv'}\nПлан: {plan_path}")
                audit("preview_finished")
                return 0
            if not sys.stdin.isatty():
                print(f"Список сохранён: {run_dir / 'inventory.csv'}")
                raise WorkflowError("Для подтверждения ОК запустите в интерактивном терминале; используйте --apply plan.json")
            confirmed_digest = hashlib.sha256(plan_path.read_bytes()).hexdigest()
            if not confirm(plan, run_dir):
                audit("apply_cancelled")
                print("Закрытие отменено. Сохранённый список и журнал доступны в каталоге отчёта.")
                return 0
            audit("administrator_confirmed", plan_sha256=confirmed_digest)
            return apply_plan(client, audit, plan, plan_path, expected_digest=confirmed_digest, workers=args.workers)
    except KeyboardInterrupt:
        if audit:
            audit("interrupted")
        print("\nПрервано. Проверьте журнал; продолжение: --apply <путь к plan.json>.", file=sys.stderr)
        return 130
    except (WorkflowError, ConfigError, ApiError, OSError, ValueError, csv.Error) as exc:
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
