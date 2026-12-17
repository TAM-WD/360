from __future__ import annotations

from dataclasses import dataclass
import logging
import re
from urllib.parse import quote


from .config import Settings, email
from .transport import ApiError, Http

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class User:
    id: str
    email: str
    aliases: tuple[str, ...] = ()


def normalized_domain(value: object) -> str:
    """Canonical DNS name for exact organization-domain matching, including IDNs."""
    if not isinstance(value, str):
        raise ValueError("Некорректный домен организации")
    try:
        domain = value.strip().rstrip(".").casefold().encode("idna").decode("ascii")
    except UnicodeError:
        raise ValueError("Некорректный домен организации") from None
    if (len(domain) > 253 or "." not in domain
            or any(not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
                   for label in domain.split("."))):
        raise ValueError("Некорректный домен организации")
    return domain


class Directory:
    def __init__(self, http: Http, token: str, settings: Settings):
        self.http, self._token, self.settings = http, token, settings
        self._rooms: list[dict] | None = None
        self._offices: list[dict] | None = None
        self._domains: tuple[str, ...] | None = None
        self.user_filter_summary: dict = {}
        self.discovery_warnings: list[dict] = []

    def _items(self, resource: str, label: str, key: str) -> list[dict]:
        """Read a complete, stable paginated catalog or fail before collection."""
        result, offset, expected_total, seen = [], 0, None, set()
        page_number = 0
        limit = min(100, self.settings.collection.page_size)
        while True:
            params = {"limit": limit, "offset": offset}
            if resource in {"rooms", "users", "offices"}:
                params["order_by"] = "id"
            try:
                response = self.http.request(
                    "GET", f"https://cloud-api.yandex.net/v1/directory/organizations/{quote(self.settings.org_id, safe='')}/{resource}",
                    headers={"Authorization": f"OAuth {self._token}"}, params=params)
            except ApiError as exc:
                exc.operation = exc.operation or f"directory_{resource}"
                raise
            try:
                data = response.json()
                items, total = data["items"], data["total"]
                actual_limit, actual_offset = data["limit"], data["offset"]
                if (not isinstance(items, list) or any(not isinstance(i, dict) for i in items)
                        or any(type(n) is not int for n in (total, actual_limit, actual_offset))
                        or actual_limit <= 0 or actual_offset != offset or total < offset
                        or (offset and actual_limit != limit)):
                    raise ValueError()
            except (ValueError, KeyError, TypeError):
                raise ApiError(None, f"Некорректная страница {label} Directory API",
                               operation=f"directory_{resource}") from None
            if expected_total is None:
                expected_total = total
            if total != expected_total:
                raise ApiError(None, f"Каталог {label} Directory изменился во время обхода; повторите запуск",
                               operation=f"directory_{resource}")
            if len(items) != min(actual_limit, total - offset):
                raise ApiError(None, f"Выборка {label} Directory неполная: число записей не соответствует total/limit",
                               operation=f"directory_{resource}")
            for item in items:
                identity = item.get(key)
                if not isinstance(identity, (str, int)) or isinstance(identity, bool) or not str(identity).strip():
                    raise ApiError(None, f"В каталоге {label} Directory отсутствует корректный {key}",
                                   operation=f"directory_{resource}")
                identity = str(identity)
                if identity in seen:
                    raise ApiError(None, f"Повтор записи в каталоге {label} Directory; выборка неполная",
                                   operation=f"directory_{resource}")
                seen.add(identity)
            result.extend(items)
            page_number += 1
            if page_number == 1 or page_number % 10 == 0 or len(result) == total:
                log.info("Directory: stage=%s; страница=%s; получено=%s/%s",
                         resource, page_number, len(result), total)
            if len(result) == total:
                return result
            offset += actual_limit
            limit = actual_limit

    def rooms(self) -> list[dict]:
        """Organization catalog; UUID candidates still need Calendar API validation."""
        if self._rooms is None:
            self._rooms = self._items("rooms", "переговорок", "id")
        return self._rooms

    def offices(self) -> list[dict]:
        """Optional office display metadata; requires directory:read_offices."""
        if self._offices is None:
            self._offices = self._items("offices", "офисов", "id")
        return self._offices

    def domains(self) -> tuple[str, ...]:
        """Verified primary and additional organization domains, excluding lost ones."""
        if self._domains is None:
            try:
                items = self._items("domains", "доменов", "name")
            except ApiError as exc:
                if exc.status in {401, 403}:
                    raise ApiError(exc.status,
                        "Не удалось прочитать домены организации: для YANDEX_DIRECTORY_TOKEN нужны "
                        "directory:read_domains и права администратора организации; либо задайте "
                        "collection.organization_domains явно", operation="directory_domains") from None
                raise
            domains = set()
            for item in items:
                if item.get("is_verified") is not True or item.get("purchase_status") == "purchased_lost":
                    continue
                try:
                    domains.add(normalized_domain(item["name"]))
                except ValueError:
                    raise ApiError(None, "Directory вернул некорректное имя подтверждённого домена",
                                   operation="directory_domains") from None
            if not domains:
                raise ApiError(None,
                    "Directory не вернул подтверждённых доменов организации; проверьте домены "
                    "или задайте collection.organization_domains явно", operation="directory_domains")
            self._domains = tuple(sorted(domains))
        return self._domains

    def users(self) -> list[User]:
        s = self.settings
        domains: set[str] = set()
        if s.collection.exclude_external_users:
            domains = {normalized_domain(d) for d in s.collection.organization_domains} or set(self.domains())
        items = self._items("users", "сотрудников", "id")
        counts = {"total": len(items), "selected": 0, "excluded_dismissed": 0,
                  "excluded_disabled": 0, "excluded_external": 0, "excluded_user_selection": 0,
                  "organization_domains": sorted(domains),
                  "exclude_external_users": s.collection.exclude_external_users,
                  "include_disabled": s.collection.include_disabled,
                  "include_dismissed": s.collection.include_dismissed}
        result: dict[str, User] = {}
        for item in items:
            if any(key in item and type(item[key]) is not bool for key in ("is_dismissed", "is_enabled")):
                raise ApiError(None, "Некорректный статус блокировки/увольнения сотрудника Directory",
                               operation="directory_users")
            if item.get("is_dismissed", False) and not s.collection.include_dismissed:
                counts["excluded_dismissed"] += 1
                continue
            if not item.get("is_enabled", True) and not s.collection.include_disabled:
                counts["excluded_disabled"] += 1
                continue
            address = email(item.get("email", "")) if isinstance(item.get("email"), str) else ""
            uid = str(item["id"])
            if not re.fullmatch(r"[^\s@<>]+@[^\s@<>]+", address):
                raise ApiError(None, "Некорректный id/email сотрудника", operation="directory_users")
            try:
                domain = normalized_domain(address.rsplit("@", 1)[1])
            except ValueError:
                raise ApiError(None, "Некорректный домен email сотрудника", operation="directory_users") from None
            if s.collection.exclude_external_users and domain not in domains:
                counts["excluded_external"] += 1
                continue
            # Only the account's primary email decides inclusion; aliases cannot turn
            # an external account into an organization-domain mailbox.
            raw_aliases = item.get("aliases", [])
            if not isinstance(raw_aliases, list) or any(not isinstance(a, str) for a in raw_aliases):
                raise ApiError(None, "Некорректный список алиасов сотрудника", operation="directory_users")
            aliases = {email(a if "@" in a else f"{a}@{domain}") for a in raw_aliases}
            if item.get("default_email"):
                if not isinstance(item["default_email"], str):
                    raise ApiError(None, "Некорректный default_email сотрудника", operation="directory_users")
                aliases.add(email(item["default_email"]))
            result[uid] = User(uid, address, tuple(sorted(aliases)))
        wanted = set(s.collection.user_emails)
        if wanted:
            found = {a for u in result.values() for a in (u.email, *u.aliases)}
            if wanted - found:
                raise ApiError(None, "Некоторые collection.user_emails не найдены среди выбранных сотрудников "
                               "(проверьте фильтры заблокированных, уволенных и доменов)", operation="directory_users")
            selected = {uid: u for uid, u in result.items() if wanted & {u.email, *u.aliases}}
            counts["excluded_user_selection"] = len(result) - len(selected)
            result = selected
        counts["selected"] = len(result)
        self.user_filter_summary = counts
        return sorted(result.values(), key=lambda u: u.email)

