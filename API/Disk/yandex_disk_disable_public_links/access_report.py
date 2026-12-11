"""Human-readable ACL snapshots for review; never used as API input."""
from __future__ import annotations

from copy import deepcopy


RIGHTS = {
    "read": "просмотр",
    "write": "редактирование",
    "read_without_download": "просмотр без скачивания",
    "read_with_password": "просмотр с паролем",
    "read_with_password_without_download": "просмотр с паролем без скачивания",
}
SUBJECTS = {"owner": "владелец UID", "user": "сотрудник UID",
            "group": "группа ID", "department": "подразделение ID"}


def expected_settings(snapshot, *, change_all):
    """Prediction, not a result of a network request. Preserve the input."""
    result = deepcopy(snapshot)
    if change_all:
        for entry in result["accesses"]:
            if entry["type"] == "macro" and entry["macros"] == ["all"]:
                entry["rights"] = []
    return result


def describe_access(snapshot):
    if snapshot is None:
        return "Настройки не получены"
    entries = []
    has_all = False
    for entry in snapshot["accesses"]:
        kind = entry["type"]
        if kind == "macro":
            macro = entry["macros"][0]
            has_all |= macro == "all"
            subject = "all (всем по ссылке)" if macro == "all" else "employees (всем сотрудникам)"
        else:
            subject = f"{SUBJECTS[kind]} {entry['id']}"
        if "org_id" in entry:
            subject += f", org_id={entry['org_id']}"
        rights = ", ".join(f"{RIGHTS[right]} [{right}]" for right in entry["rights"]) or "нет доступа"
        entries.append(f"{subject}: {rights}")
    if not has_all:
        entries.insert(0, "all (всем по ссылке): нет доступа")
    until = snapshot["available_until"]
    entries.append("Срок: не ограничен" if until is None else f"Срок: available_until={until}")
    return " | ".join(entries)
