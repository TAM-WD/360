"""Выгрузить историю чата Телемоста вместе с ответами в тредах в CSV.

1. В каталоге скрипта установите зависимости: python -m pip install -r requirements.txt
   (requests и python-dotenv).
2. Если .env ещё нет, скопируйте .env.example в .env рядом со скриптом. Укажите
   ADMIN_TOKEN — OAuth-токен пользователя с доступом к чату и правом telemost-api:chats.read.
3. Задайте CHAT_URL_OR_ID ниже (или в .env): ссылку на чат либо его ID.
4. Запустите: python export_chat_history.py. Входные файлы с сообщениями не нужны.

В results/chat_history_YYYYMMDD_HHMMSS.csv сообщения идут от новых к старым,
ответы — сразу под корневым сообщением. При совпадении имён добавляется суффикс.
После чтения истории скрипт запрашивает профили только для авторов, чей логин
не встретился ни в одном сообщении. Недоступные логины остаются пустыми.
Формат: UTF-8 с BOM, разделитель «;». При импорте в Excel выберите для столбцов
ID тип «Текст», чтобы Excel не округлил длинные числа. Вложения представлены
метаданными. Скрипт только читает API. Журнал: logs/export_chat_history.log.
LOG_LEVEL = logging.DEBUG включает журнал каждой попытки обращения к API.
MAX_RPS задаёт общий предел запросов в секунду для всей выгрузки.
При HTTP 429 та же страница запрашивается повторно с учётом Retry-After;
без него пауза удваивается после каждого 429, начиная с одной секунды.
"""

from __future__ import annotations

import csv
import json
import logging
import math
import os
import time
from datetime import datetime
from email.utils import parsedate_to_datetime
from itertools import count
from pathlib import Path
from tempfile import TemporaryFile
from urllib.parse import quote, unquote, urlsplit

import requests
from dotenv import load_dotenv


# Вставьте ссылку https://telemost.yandex.ru/chats/... или ID вида 0/0/... либо 0%2F0%2F...
CHAT_URL_OR_ID = ""

MAX_RPS = 2  # Запросов в секунду на весь экспорт.
MAX_429_RETRIES = 5  # Число повторов одного запроса после HTTP 429.
LOG_LEVEL = logging.INFO  # Для диагностики запросов установите logging.DEBUG.

SCRIPT_DIR = Path(__file__).resolve().parent
API_BASE = "https://cloud-api.yandex.net/v1/telemost-api"
CHAT_MESSAGES = "/chats/{chat_id}/messages"
THREAD_MESSAGES = "/chats/{chat_id}/threads/{thread_id}/messages"
USER_PROFILE = "/users/{user_id}"
logger = logging.getLogger(__name__)
CSV_HEADER = (
    "Источник", "ID чата", "ID треда", "ID сообщения", "Создано", "Изменено",
    "Автор", "Логин", "ID автора", "Тип", "Текст", "Вложения", "Пересылки и цитаты",
    "Системное событие",
)


def encoded_chat_id(value: str) -> str:
    value = value.strip()
    if "://" in value:
        url = urlsplit(value)
        if url.hostname != "telemost.yandex.ru" or not url.path.startswith("/chats/"):
            raise ValueError("В CHAT_URL_OR_ID ожидается ссылка Телемоста на /chats/ или ID чата.")
        value = url.path[len("/chats/"):].rstrip("/")
    if not value:
        raise ValueError("Укажите CHAT_URL_OR_ID.")
    # Сначала приводим ссылку и оба формата ID к исходному значению, затем кодируем
    # его как один сегмент пути. Query-параметры запроса обрабатываются отдельно.
    decoded = unquote(value)
    if "%2f" in decoded.lower():
        raise ValueError("Двойное кодирование в CHAT_URL_OR_ID: используйте / или %2F.")
    return quote(decoded, safe="")


def retry_delay(header: str | None, retry_index: int) -> float:
    value = (header or "").strip()
    if value.isascii() and value.isdigit():
        return int(value)
    if value:
        try:
            date = parsedate_to_datetime(value)
            if date.tzinfo is not None:
                return max(0, date.timestamp() - time.time())
        except (ValueError, TypeError, OverflowError):
            pass
    return 2 ** retry_index


class HistoryClient:
    def __init__(self, session: requests.Session, rps: float):
        if not math.isfinite(rps) or rps <= 0:
            raise ValueError("MAX_RPS должен быть положительным конечным числом.")
        self.session = session
        self.interval = 1 / rps
        self.next_request_at = time.monotonic()

    def get_json(self, route, path_params, params=None):
        url = API_BASE + route.format(**path_params)
        for attempt in range(MAX_429_RETRIES + 1):
            wait = self.next_request_at - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            self.next_request_at = time.monotonic() + self.interval
            logger.debug("GET %s — попытка %d", route, attempt + 1)
            try:
                response = self.session.get(url, params=params, timeout=30, allow_redirects=False)
            except requests.RequestException as exc:
                logger.debug("GET %s — ошибка %s", route, type(exc).__name__)
                raise
            logger.debug("GET %s — HTTP %d", route, response.status_code)
            if response.status_code == 200:
                return response.json()
            if response.status_code != 429:
                raise RuntimeError(f"GET {route}: Телемост вернул HTTP {response.status_code}.")
            if attempt == MAX_429_RETRIES:
                break
            now = time.monotonic()
            delay = retry_delay(response.headers.get("Retry-After"), attempt)
            self.next_request_at = max(self.next_request_at, now + delay)
            logger.warning("HTTP 429: повтор %d/%d через %.2f с.",
                            attempt + 1, MAX_429_RETRIES, self.next_request_at - now)
        raise RuntimeError(f"GET {route}: HTTP 429, исчерпан лимит повторов ({MAX_429_RETRIES}).")


def iter_messages(client: HistoryClient, route: str, **path_params):
    params = {"limit": 100}
    seen_keys = set()
    while True:
        page = client.get_json(route, path_params, params)
        if not isinstance(page, dict) or not isinstance(page.get("items"), list):
            raise RuntimeError("В ответе Телемоста отсутствует список items.")
        yield from page["items"]
        key = page.get("iteration_key")
        if not key:
            return
        if key in seen_keys:
            raise RuntimeError("Телемост повторил iteration_key. Выгрузка прервана.")
        seen_keys.add(key)
        params["iteration_key"] = key


def excel_cell(value):
    if isinstance(value, (list, dict)):
        return json.dumps(value, ensure_ascii=False) if value else ""
    if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
        return "'" + value  # Не позволяем Excel выполнить текст сообщения как формулу.
    return value


def message_row(message, source, chat_id, thread_id):
    author = message.get("author") or {}
    return (
        source, chat_id, thread_id, message["id"], message.get("created_at"),
        message.get("edited_at"), author.get("display_name"), author.get("login"),
        author.get("id"), message.get("type"), message.get("text"), message.get("attachments"),
        message.get("forwarded_messages"), message.get("system_event"),
    )


def iter_history_rows(client, chat_id):
    raw_id = unquote(chat_id)
    for message in iter_messages(client, CHAT_MESSAGES, chat_id=chat_id):
        thread_id = message.get("thread_id")  # Тред, начатый этим сообщением.
        yield message_row(message, "Чат", raw_id, thread_id)
        if thread_id is None:
            continue
        for reply in iter_messages(client, THREAD_MESSAGES, chat_id=chat_id, thread_id=thread_id):
            if reply["id"] != message["id"]:
                yield message_row(reply, "Тред", raw_id, thread_id)


def fill_missing_logins(client, logins):
    for user_id, login in logins.items():
        if login:
            continue
        try:
            profile = client.get_json(USER_PROFILE, {"user_id": quote(user_id, safe="")})
            if not isinstance(profile, dict):
                raise RuntimeError("Некорректный формат ответа профиля.")
            logins[user_id] = profile.get("login") or ""
        except requests.RequestException as exc:
            logger.warning("Не удалось прочитать профиль (%s); логин останется пустым.", type(exc).__name__)
        except RuntimeError as exc:
            logger.warning("%s Логин останется пустым.", exc)


def export_history(session, chat_id, stream):
    client = HistoryClient(session, MAX_RPS)
    author_col = CSV_HEADER.index("ID автора")
    login_col = CSV_HEADER.index("Логин")
    logins = {}
    rows = 0
    # В памяти остаются только авторы; временный файл сохраняет порядок строк.
    with TemporaryFile(mode="w+", encoding="utf-8", newline="\n") as staged:
        for row in iter_history_rows(client, chat_id):
            user_id, login = row[author_col], row[login_col]
            if user_id and not logins.get(user_id):
                logins[user_id] = login or ""
            staged.write(json.dumps(row, ensure_ascii=False) + "\n")
            rows += 1

        logger.info("Сообщений: %d. Уникальных авторов для запроса профиля: %d.",
                    rows, sum(not login for login in logins.values()))
        fill_missing_logins(client, logins)
        writer = csv.writer(stream, delimiter=";")
        writer.writerow(CSV_HEADER)
        staged.seek(0)
        for line in staged:
            row = json.loads(line)
            if not row[login_col]:
                row[login_col] = logins.get(row[author_col])
            writer.writerow(map(excel_cell, row))
    return rows


def save_history(session, chat_id, stamp):
    directory = SCRIPT_DIR / "results"
    directory.mkdir(parents=True, exist_ok=True)
    for n in count():
        suffix = f"_{n}" if n else ""
        path = directory / f"chat_history_{stamp}{suffix}.csv"
        try:
            stream = path.open("x", encoding="utf-8-sig", newline="")
        except FileExistsError:
            continue
        try:
            with stream:
                rows = export_history(session, chat_id, stream)
        except BaseException:
            path.unlink()  # Не оставляем незавершённую выгрузку под видом готовой.
            raise
        logger.info("Выгружено сообщений: %d. Файл: %s", rows, path)
        return


def main() -> int:
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    logs = SCRIPT_DIR / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(message)s",
                        handlers=[logging.FileHandler(logs / "export_chat_history.log", encoding="utf-8"),
                                  logging.StreamHandler()])
    logger.setLevel(LOG_LEVEL)  # DEBUG только для скрипта, не для HTTP-библиотек.
    load_dotenv(SCRIPT_DIR / ".env", override=False)
    try:
        chat_id = encoded_chat_id(CHAT_URL_OR_ID or os.getenv("CHAT_URL_OR_ID", ""))
        token = os.getenv("ADMIN_TOKEN", "").strip()
        if not token:
            raise ValueError("Укажите ADMIN_TOKEN.")
        with requests.Session() as session:
            session.headers["Authorization"] = f"OAuth {token}"
            save_history(session, chat_id, stamp)
    except requests.RequestException:
        logger.error("Не удалось получить ответ API в формате JSON. Проверьте соединение и настройки запроса.")
    except (ValueError, RuntimeError, OSError) as exc:
        logger.error("%s", exc)
    else:
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
