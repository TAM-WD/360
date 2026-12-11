"""Конфигурация из окружения и .env без выполнения кода и подстановок."""
from __future__ import annotations

import os
from pathlib import Path
import re
from typing import Mapping


class ConfigError(Exception):
    """Ошибка конфигурации; сообщения никогда не содержат значения переменных."""


def _line_error(path: Path, number: int, reason: str) -> ConfigError:
    return ConfigError(f"Ошибка .env ({path}, строка {number}): {reason}")


def _value(text: str, path: Path, number: int) -> str:
    has_leading_space = bool(text and text[0].isspace())
    text = text.strip()
    if not text or (has_leading_space and text.startswith("#")):
        return ""
    if text[0] in "\"'":
        quote = text[0]
        closing = text.find(quote, 1)
        if closing < 0:
            raise _line_error(path, number, "незакрытые кавычки")
        suffix = text[closing + 1:]
        if suffix and not (suffix.isspace() or
                           (suffix[0].isspace() and suffix.lstrip().startswith("#"))):
            raise _line_error(path, number, "лишние символы после значения в кавычках")
        # Обратные слеши, $ и скобки остаются буквальными символами.
        return text[1:closing]
    for index, character in enumerate(text):
        if character == "#" and index > 0 and text[index - 1].isspace():
            return text[:index].rstrip()
        if character in "\"'":
            raise _line_error(path, number, "кавычки должны охватывать всё значение")
    return text


def read_env_file(path: Path, *, explicit_file: bool = False) -> dict[str, str]:
    """Читает однострочные KEY=VALUE, опциональный export и комментарии.

    В кавычках нет escape-последовательностей. Переменные и команды не
    подставляются; их текст сохраняется буквально. Окружение не изменяется.
    """
    path = Path(path)
    try:
        content = path.read_text(encoding="utf-8-sig")
    except FileNotFoundError:
        if explicit_file:
            raise ConfigError(f"Указанный файл .env не найден: {path}") from None
        return {}
    except UnicodeError:
        raise ConfigError(f"Файл .env должен быть в UTF-8: {path}") from None
    except OSError:
        raise ConfigError(f"Не удалось прочитать файл .env: {path}") from None

    result: dict[str, str] = {}
    for number, line in enumerate(content.splitlines(), start=1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        line = re.sub(r"^export[ \t]+", "", line, count=1)
        name, separator, raw_value = line.partition("=")
        name = name.strip()
        if not separator:
            raise _line_error(path, number, "ожидалась запись KEY=VALUE")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            raise _line_error(path, number, "некорректное имя переменной")
        if name in result:
            raise _line_error(path, number, "переменная задана повторно")
        result[name] = _value(raw_value, path, number)
    return result


def _nonempty(value: str | None) -> str | None:
    """Пустое или состоящее из пробелов значение разрешает следующий fallback."""
    return value.strip() if value is not None and value.strip() else None


def load_config(
    env_file: Path,
    *,
    explicit_file: bool = False,
    token_env: str = "YANDEX_360_TOKEN",
    cli_org_id: str | None = None,
    default_org_id: str = "",
    environ: Mapping[str, str] | None = None,
) -> dict[str, str | None]:
    """Возвращает token, org_id и org_id_source; не меняет os.environ.

    Приоритет org_id: CLI > окружение > .env > значение в коде.
    Приоритет токена: окружение > .env; отсутствие возвращает пустую строку.
    Пустое значение на любом уровне пропускается.
    """
    environment = os.environ if environ is None else environ
    values = read_env_file(env_file, explicit_file=explicit_file)
    token = _nonempty(environment.get(token_env)) or _nonempty(values.get(token_env)) or ""
    candidates = (
        (cli_org_id, "cli"),
        (environment.get("YANDEX_360_ORG_ID"), "environment"),
        (values.get("YANDEX_360_ORG_ID"), "env_file"),
        (default_org_id, "code"),
    )
    for value, source in candidates:
        org_id = _nonempty(value)
        if org_id is not None:
            return {"token": token, "org_id": org_id, "org_id_source": source}
    return {"token": token, "org_id": None, "org_id_source": None}
