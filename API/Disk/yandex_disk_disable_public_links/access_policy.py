"""Validate access settings and isolate the public ``all`` permission.

Unknown access formats stop the operation.  The PATCH is deliberately a delta:
it clears only ``all`` and never sends the saved addressed permissions back.
"""

from __future__ import annotations

import copy
import json
import re
from typing import Any


class PolicyError(ValueError):
    """The access settings cannot safely be handled by this policy."""


PATCH_BODY = {"accesses": [{"type": "macro", "macros": ["all"], "rights": []}]}

_STANDARD_RIGHTS = frozenset({"read", "write"})
_MACRO_RIGHTS = _STANDARD_RIGHTS | frozenset({
    "read_without_download",
    "read_with_password",
    "read_with_password_without_download",
})
_ACCESS_TYPES = frozenset({"owner", "user", "group", "department", "macro"})


def _field_names(keys) -> str:
    """Report bounded schema names only, never response values or arbitrary keys."""
    names = sorted({key if isinstance(key, str)
                    and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,47}", key)
                    else "<нестандартное имя>" for key in keys})
    suffix = ", …" if len(names) > 12 else ""
    return (", ".join(names[:12]) + suffix) if names else "нет"


def _schema_details(entry, required, allowed) -> str:
    return (f"отсутствуют: {_field_names(required - entry.keys())}; "
            f"лишние: {_field_names(entry.keys() - allowed)}")


def _identifier(value: Any, *, allow_zero: bool) -> str:
    # Do not include an unexpected value in the error: it can contain a secret.
    if isinstance(value, bool):
        raise PolicyError("Идентификатор имеет недопустимый формат.")
    if isinstance(value, int):
        if value < 0:
            raise PolicyError("Идентификатор имеет недопустимый формат.")
        result = str(value)
    elif isinstance(value, str) and value and all("0" <= ch <= "9" for ch in value):
        result = value.lstrip("0") or "0"
    else:
        raise PolicyError("Идентификатор имеет недопустимый формат.")
    if result == "0" and not allow_zero:
        raise PolicyError("Идентификатор должен быть положительным.")
    return result


def _rights(value: Any, access_type: str) -> list[str]:
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        raise PolicyError("Некорректный список прав доступа.")
    if len(set(value)) != len(value):
        raise PolicyError("Обнаружены повторяющиеся права доступа.")
    allowed = _MACRO_RIGHTS if access_type == "macro" else _STANDARD_RIGHTS
    if not set(value) <= allowed:
        raise PolicyError("Обнаружен неподдерживаемый тип права доступа.")
    if access_type == "owner" and value != ["write"]:
        raise PolicyError("Некорректные права владельца ресурса.")
    return sorted(value)


def _access(entry: Any) -> tuple[dict[str, Any], tuple[str, ...]]:
    if not isinstance(entry, dict):
        raise PolicyError("Некорректная запись доступа.")
    access_type = entry.get("type")
    if not isinstance(access_type, str) or access_type not in _ACCESS_TYPES:
        raise PolicyError("Обнаружен неподдерживаемый тип доступа.")

    required = {"type", "rights"}
    allowed = required | {"org_id"}
    if access_type == "macro":
        required |= {"macros"}
        allowed |= {"macros"}
    else:
        required |= {"id"}
        allowed |= {"id", "macros"}
        if access_type != "user":
            required |= {"org_id"}
    if not required <= entry.keys() or not entry.keys() <= allowed:
        raise PolicyError("Неполная или неподдерживаемая схема записи доступа: "
                          f"type={access_type}; {_schema_details(entry, required, allowed)}.")
    # Responses may serialize the shared optional macros field on addressed
    # entries too. Empty/null carries no audience and is equivalent to omission.
    # Never discard a nonempty value whose access semantics would be ambiguous.
    if access_type != "macro" and "macros" in entry:
        macros = entry["macros"]
        if macros is not None and (not isinstance(macros, list) or macros):
            raise PolicyError(f"Для type={access_type} поле macros должно быть пустым списком или null.")

    normalized: dict[str, Any] = {
        "type": access_type,
        "rights": _rights(entry["rights"], access_type),
    }
    if "org_id" in entry:
        normalized["org_id"] = _identifier(entry["org_id"], allow_zero=True)

    if access_type == "macro":
        macros = entry["macros"]
        if (not isinstance(macros, list) or len(macros) != 1
                or not isinstance(macros[0], str) or macros[0] not in {"all", "employees"}):
            raise PolicyError("Некорректный или неподдерживаемый макрос доступа.")
        macro = macros[0]
        normalized["macros"] = [macro]
        if macro == "employees":
            if "org_id" not in normalized:
                raise PolicyError("Для доступа employees не указана организация.")
            subject = ("macro", macro, normalized["org_id"])
        else:
            # The public audience has no organization scope.  Keep an optional
            # org_id in the snapshot, but do not let it hide duplicate entries.
            subject = ("macro", macro)
    else:
        normalized["id"] = _identifier(entry["id"], allow_zero=access_type in {"group", "department"})
        if access_type in {"owner", "user"}:
            # User IDs are global; a second entry without org_id is still the
            # same subject.  An owner must not also appear as a normal user.
            subject = ("user", normalized["id"])
        else:
            subject = (access_type, normalized["org_id"], normalized["id"])
    return normalized, subject


def _normalize_settings(data: Any) -> dict[str, Any]:
    if not isinstance(data, dict):
        raise PolicyError("Неполная или неподдерживаемая схема настроек доступа.")
    required = {"accesses", "available_until"}
    if set(data) != required:
        raise PolicyError("Неполная или неподдерживаемая схема настроек доступа: "
                          f"{_schema_details(data, required, required)}.")
    if not isinstance(data["accesses"], list):
        raise PolicyError("Настройки не содержат корректного списка доступов.")
    available_until = data["available_until"]
    if available_until is not None and (
        isinstance(available_until, bool) or not isinstance(available_until, int) or available_until < 0
    ):
        raise PolicyError("Некорректный срок действия настроек доступа.")

    accesses = []
    subjects: set[tuple[str, ...]] = set()
    owners = 0
    for index, raw_entry in enumerate(data["accesses"]):
        try:
            entry, subject = _access(raw_entry)
        except PolicyError as exc:
            raise PolicyError(f"accesses[{index}]: {exc}") from None
        if subject in subjects:
            raise PolicyError("Обнаружены повторяющиеся получатели доступа.")
        subjects.add(subject)
        owners += entry["type"] == "owner"
        accesses.append(entry)
    if owners != 1:
        raise PolicyError("Настройки должны содержать ровно одного владельца.")
    accesses.sort(key=lambda entry: json.dumps(entry, sort_keys=True, separators=(",", ":")))
    return {"accesses": accesses, "available_until": available_until}


def inspect_settings(data: Any, expected_uid: Any, expected_org_id: Any) -> dict[str, Any]:
    """Return a validated independent snapshot belonging to the expected owner."""
    uid = _identifier(expected_uid, allow_zero=False)
    org_id = _identifier(expected_org_id, allow_zero=False)
    snapshot = _normalize_settings(data)
    owner = next(entry for entry in snapshot["accesses"] if entry["type"] == "owner")
    if owner["id"] != uid or owner["org_id"] != org_id:
        raise PolicyError("Владелец или организация ресурса не совпадают с ожидаемыми.")
    return snapshot


def _is_public_all(entry: dict[str, Any]) -> bool:
    return entry["type"] == "macro" and entry["macros"] == ["all"]


def has_public_all(snapshot: Any) -> bool:
    """Whether the public ``all`` audience has at least one enabled right."""
    checked = _normalize_settings(snapshot)
    return any(_is_public_all(entry) and bool(entry["rights"]) for entry in checked["accesses"])


def protected_settings(snapshot: Any) -> dict[str, Any]:
    """Return all settings that must survive, excluding the ``all`` entry."""
    checked = _normalize_settings(snapshot)
    checked["accesses"] = [entry for entry in checked["accesses"] if not _is_public_all(entry)]
    return checked


def settings_equal(a: Any, b: Any) -> bool:
    """Compare validated snapshots independently of ACL and rights ordering."""
    return _normalize_settings(a) == _normalize_settings(b)


def protected_equal(a: Any, b: Any) -> bool:
    """Compare every setting except the public ``all`` permission."""
    return protected_settings(a) == protected_settings(b)


def disable_public_body() -> dict[str, Any]:
    """Return a fresh API PATCH body which changes only the public audience."""
    return copy.deepcopy(PATCH_BODY)
