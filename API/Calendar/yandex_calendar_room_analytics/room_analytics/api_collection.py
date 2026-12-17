"""Calendar API collection with bounded detail reads and preserved busy evidence."""
from __future__ import annotations

import copy
import logging
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from .config import email
from .rest_events import (busy_record, date_time, diagnostic_time_context,
                          enrich_record, occurrence_key)
from .transport import ApiError

log = logging.getLogger(__name__)


def chunks(settings):
    start = settings.start
    while start < settings.end:
        end = min(start + timedelta(days=settings.collection.query_chunk_days), settings.end)
        yield start, end
        start = end


def recurrence_key(value):
    if value is None:
        return "single"
    if not isinstance(value, str) or not value:
        raise ValueError("Некорректный recurrence_id")
    return datetime.fromisoformat(value).isoformat()


def rest_key(item):
    event_id = item.get("event_id")
    if not isinstance(event_id, str) or not event_id:
        raise ValueError("Нет event_id")
    return event_id, recurrence_key(item.get("recurrence_id"))


def problem(stage, message, **context):
    return {"stage": stage, "message": message, **context}


def _failure(stage, exc, record=None, user=None, **context):
    """Diagnostics contain fixed reasons and IDs, never exception/body contents."""
    status = getattr(exc, "status", None)
    if isinstance(exc, ApiError):
        category = {401: "unauthorized", 403: "forbidden", 404: "not_found",
                    429: "rate_limited"}.get(status, "server_error" if status and status >= 500 else "api_error")
    else:
        category = getattr(exc, "category", "parse_error")
        if category not in {"parse_error", "identity_mismatch", "recurrence_mismatch", "time_mismatch"}:
            category = "parse_error"
    if record is not None:
        context.update(event_id=record["rest_event_id"], recurrence_id=record.get("rest_recurrence_id"))
    if user is not None:
        context["user"] = user.email
    messages = {
        "unauthorized": "API отклонил аутентификацию этого доступа",
        "forbidden": "API запретил чтение через этот доступ",
        "not_found": "API не нашёл событие или экземпляр через этот доступ",
        "rate_limited": "Исчерпаны повторы после ограничения частоты API",
        "server_error": "Ошибка сервера после ограниченного числа повторов",
        "api_error": "Запрос API не завершился успешно",
        "parse_error": "Поля ответа API не прошли проверку формата",
        "identity_mismatch": "event_id в деталях не совпал с интервалом занятости",
        "recurrence_mismatch": "Экземпляр в деталях не совпал с интервалом занятости",
        "time_mismatch": "Время в деталях не совпало с интервалом занятости",
    }
    return problem(stage, messages[category], category=category, status=status, **context)


def _warn(warnings, diagnostic):
    warnings.append(diagnostic)
    # %r escapes line breaks in untrusted identifiers and keeps logs one-line.
    log.warning("REST: stage=%s; category=%s; status=%s; event_id=%r; recurrence_id=%r; user=%r",
                diagnostic["stage"], diagnostic.get("category"), diagnostic.get("status"),
                diagnostic.get("event_id"), diagnostic.get("recurrence_id"), diagnostic.get("user"))


def user_order(users, preferred):
    if preferred and not any(preferred in {u.email, *u.aliases} for u in users):
        raise ValueError("rest_user_email не найден среди выбранных сотрудников")
    return sorted(users, key=lambda u: (preferred not in {u.email, *u.aliases}, u.email))


def resolve_rooms(settings, users, rest, directory, warnings):
    found = {r.email: r.room_id for r in settings.rooms if r.room_id}

    def match(items, id_field):
        for room in settings.rooms:
            if room.email in found:
                continue
            ids = set()
            for item in items:
                addresses = {email(item.get("email", "")), email(item.get("default_email", ""))}
                aliases = item.get("emails", [])
                if not isinstance(aliases, list):
                    aliases = []
                for alias in aliases:
                    if isinstance(alias, str):
                        addresses.add(email(alias))
                    elif isinstance(alias, dict) and isinstance(alias.get("email"), str):
                        addresses.add(email(alias["email"]))
                if room.addresses & addresses and isinstance(item.get(id_field), str) and item[id_field]:
                    ids.add(item[id_field])
            if len(ids) == 1:
                found[room.email] = ids.pop()
            elif len(ids) > 1:
                warnings.append(problem("room_lookup", "Email соответствует нескольким room_id; укажите UUID явно", room=room.email))

    if len(found) < len(settings.rooms):
        for user_index, user in enumerate(users, 1):
            try:
                log.info("REST: поиск переговорок, сотрудник %s/%s; найдено %s/%s",
                         user_index, len(users), len(found), len(settings.rooms))
                match(rest.rooms(user), "room_id")
                if len(found) == len(settings.rooms):
                    break
            except ApiError as exc:
                _warn(warnings, _failure("rest_rooms", exc, user=user))
                if exc.status not in {401, 403, 404}:
                    break
    if len(found) < len(settings.rooms):
        try:
            # Directory's public UUID is validated by the subsequent free-busy request.
            match(directory.rooms(), "id")
        except ApiError as exc:
            _warn(warnings, _failure("directory_rooms", exc))
    for room in settings.rooms:
        if room.email not in found:
            warnings.append(problem("room_lookup", "Не найден room_id; занятость через REST недоступна", room=room.email))
    # Aliases must not accidentally map two configured rooms to the same resource.
    duplicate_ids = {v for v in found.values() if list(found.values()).count(v) > 1}
    for addr in list(found):
        if found[addr] in duplicate_ids:
            del found[addr]
            warnings.append(problem("room_lookup", "Один room_id сопоставлен нескольким комнатам", room=addr))
    return found


def fetch_busy(settings, users, rest, room_ids, warnings, issues):
    observations = {}
    complete = {r.email: False for r in settings.rooms}
    windows = list(chunks(settings))
    for room_index, room in enumerate(settings.rooms, 1):
        room_id = room_ids.get(room.email)
        if not room_id:
            continue
        ok = True
        preferred = users
        for chunk_index, (start, end) in enumerate(windows, 1):
            values = None
            for user_index, user in enumerate(preferred, 1):
                try:
                    log.info("REST: занятость комнаты %s/%s; период %s/%s; доступ %s/%s",
                             room_index, len(settings.rooms), chunk_index, len(windows), user_index, len(preferred))
                    values = rest.busy(user, room_id, start, end)
                    preferred = [user] + [u for u in users if u.id != user.id]
                    break
                except ApiError as exc:
                    _warn(warnings, _failure("rest_freebusy", exc, user=user, room=room.email))
                    if exc.status not in {401, 403, 404}:
                        break
            if values is None:
                ok = False
                continue
            for raw in values:
                try:
                    key = rest_key(raw)
                    record = busy_record(raw, room.email, settings)
                    if datetime.fromisoformat(record["end"]) <= settings.start or datetime.fromisoformat(record["start"]) >= settings.end:
                        continue
                    # Repeated pages/windows/rooms are idempotent. Conflicting intervals
                    # remain separate observations rather than overwriting one another.
                    variant = (*key, *(datetime.fromisoformat(record[k]).astimezone(timezone.utc).isoformat()
                                      for k in ("start", "end")))
                    if variant in observations:
                        observations[variant]["rooms"].update(record["rooms"])
                    else:
                        observations[variant] = record
                except (ValueError, KeyError, TypeError) as exc:
                    ok = False
                    _warn(issues, _failure("rest_freebusy_parse", exc, room=room.email))
        complete[room.email] = ok
        log.info("REST: занятость комнаты %s/%s завершена; полная=%s; всего интервалов=%s",
                 room_index, len(settings.rooms), ok, len(observations))
    return list(observations.values()), complete


class MetadataCandidates(defaultdict):
    """Per-run successful reads shared by organizer discovery and enrichment."""
    def __init__(self):
        super().__init__(list)
        self.details_cache = {}
        self.participants_cache = {}
        self.details_denied = {}
        self.participants_denied = {}
        self.stats = {}
        self.readers_by_id = defaultdict(list)
        self.detail_readers = defaultdict(set)
        self.verified_endpoints = {}
        self.access_stats = defaultdict(int)


def _cached_read(cache, user, event_id, recurrence_id, reader, *, denied=None):
    key = (user.id, event_id, recurrence_id)
    if denied is not None and key in denied:
        raise ApiError(denied[key], "Этот доступ уже вернул отказ для данного события в текущем запуске")
    if key not in cache:
        try:
            cache[key] = reader(user, event_id, recurrence_id)
        except ApiError as exc:
            # Do not keep a token/server/rate-limit failure. Definitive forbidden
            # and not-found responses need not be repeated for duplicate copies
            # in one run. A new run starts with empty access decisions.
            if denied is not None and exc.status in {403, 404}:
                denied[key] = exc.status
            raise
    return cache[key]


def _directory_owners(users):
    owners = defaultdict(dict)
    for user in users:
        for address in (user.email, *user.aliases):
            owners[address][user.id] = user
    return {address: next(iter(matches.values())) for address, matches in owners.items() if len(matches) == 1}


def _canonical_organizer(user, item, owners):
    organizer = item.get("organizer")
    if organizer is None:
        return item.get("relation_type") == "ORGANIZER"
    owner = owners.get(email(organizer)) if isinstance(organizer, str) else None
    role = item.get("relation_type")
    return (owner is not None and owner.id == user.id
            and (role is None or role == "ORGANIZER"))


def _detail_limit(settings):
    return settings.collection.detail_access_limit


def _reserve_detail_reader(candidates, record, user, limit):
    key = (record["rest_event_id"], record.get("rest_recurrence_id"))
    readers = candidates.detail_readers[key]
    if user.id not in readers and len(readers) >= limit:
        return False
    readers.add(user.id)
    return True


def _exact_metadata(settings, rest, candidates, user, record, warnings, stage):
    """Try the raw occurrence, then a strictly validated singleton on this reader.

    A missing occurrence is not permission to change its timezone. A read without
    recurrence_id is usable only if the response proves a single event with the
    same server ID and complete interval. The raw busy identifier is retained.
    """
    raw_rid = record.get("rest_recurrence_id")
    cache = candidates.details_cache
    verified_key = (user.id, record["rest_event_id"], raw_rid)
    metadata_context = None

    def read(rid, allow_singleton=False):
        nonlocal metadata_context
        metadata_context = None
        key = (user.id, record["rest_event_id"], rid)
        if key not in cache and key not in candidates.details_denied:
            candidates.access_stats["detail_requests"] += 1
        data = _cached_read(cache, user, record["rest_event_id"], rid, rest.event,
                            denied=candidates.details_denied)
        metadata_context = diagnostic_time_context(data, settings)
        data = _organizer_metadata(data, user)
        value = enrich_record(record, data, None, settings,
                              allow_singleton_recurrence_alias=allow_singleton)
        return data, value, rid

    if verified_key in candidates.verified_endpoints:
        rid = candidates.verified_endpoints[verified_key]
        return read(rid, allow_singleton=raw_rid is not None and rid is None)
    try:
        result = read(raw_rid)
        candidates.verified_endpoints[verified_key] = raw_rid
        return result
    except (ApiError, ValueError, TypeError, KeyError) as exc:
        _warn(warnings, _failure(stage, exc, record, user, request_recurrence_id=raw_rid,
                                 metadata_time_context=metadata_context))
        if raw_rid is None or not (
                isinstance(exc, ApiError) and exc.status == 404
                or getattr(exc, "category", None) == "recurrence_mismatch"):
            raise
    try:
        candidates.access_stats["singleton_probes"] += 1
        result = read(None, allow_singleton=True)
        candidates.verified_endpoints[verified_key] = None
        return result
    except (ApiError, ValueError, TypeError, KeyError) as exc:
        _warn(warnings, _failure(stage, exc, record, user, request_recurrence_id=None,
                                 singleton_probe=True, metadata_time_context=metadata_context))
        raise


def _matching_keys(item, records, keys, settings):
    """Compare recurrence instants only with an explicit timezone basis.

    A singleton listing is only a reader hint for busy rows carrying a recurrence
    value. It still requires a validated direct read before being accepted.
    """
    event_id, occurrence = occurrence_key(item, settings)
    raw_key = rest_key(item)
    matches = set()
    for key in keys:
        if key == raw_key or any(r.get("rest_recurrence_identity") == occurrence for r in records[key]):
            matches.add(key)
        elif occurrence == "single" and item.get("repetition") is None:
            if any(all(date_time(item[name], settings).astimezone(timezone.utc) ==
                       datetime.fromisoformat(record[name]).astimezone(timezone.utc)
                       for name in ("start", "end")) for record in records[key]):
                matches.add(key)
    return matches


def metadata_candidates(settings, users, rest, observations, warnings):
    records = defaultdict(list)
    record_keys = defaultdict(set)
    for record in observations:
        key = rest_key({"event_id": record["rest_event_id"], "recurrence_id": record.get("rest_recurrence_id")})
        records[key].append(record)
        record_keys[key[0]].add(key)
    unresolved = set(records)
    candidates = MetadataCandidates()
    event_ids = sorted({key[0] for key in unresolved})
    windows = list(chunks(settings))
    batches = (len(event_ids) + 49) // 50
    owners = _directory_owners(users)
    hints = defaultdict(set)
    remaining = list(users)
    checked_users = list_requests = exact_probes = 0
    log.info("REST: поиск деталей; сотрудников=%s, событий=%s, пакетов=%s, периодов=%s",
             len(users), len(event_ids), batches, len(windows))
    log.info("REST: исходная верхняя граница запросов списков=%s без страниц и повторов; "
             "снижается после подтверждения копий организаторов", len(users) * batches * len(windows))
    while remaining and unresolved:
        # Preserve the configured first reader unless we already have a concrete
        # organizer hint from a previously observed employee copy.
        user = max(remaining, key=lambda value: len(hints[value.id] & unresolved))
        remaining.remove(user)
        checked_users += 1
        event_ids = sorted({key[0] for key in unresolved})
        batches = (len(event_ids) + 49) // 50
        blocked = False
        seen_here = set()
        for offset in range(0, len(event_ids), 50):
            if blocked:
                break
            requested_ids = set(event_ids[offset:offset + 50])
            for chunk_index, (start, end) in enumerate(windows, 1):
                try:
                    log.info("REST: детали сотрудника %s/%s; пакет %s/%s; период %s/%s",
                             checked_users, len(users), offset // 50 + 1, batches, chunk_index, len(windows))
                    list_requests += 1
                    items = rest.events(user, start, end, event_ids[offset:offset + 50])
                except (ApiError, ValueError, TypeError, KeyError) as exc:
                    _warn(warnings, _failure("rest_user_events", exc, user=user))
                    if getattr(exc, "status", None) in {401, 403}:
                        blocked = True
                        break
                    continue
                for item in items:
                    try:
                        if item.get("event_id") not in requested_ids:
                            continue
                        known = candidates.readers_by_id[item["event_id"]]
                        if all(reader.id != user.id for reader, _ in known):
                            known.append((user, item.get("organizer")))
                        for key in _matching_keys(item, records, record_keys[item["event_id"]] & unresolved, settings):
                            # Keep only fields needed for analytics. Never persist descriptions,
                            # meeting links, conference passwords or unrelated employee events.
                            data = {k: item[k] for k in ("event_id", "ical_uid", "recurrence_id", "start", "end",
                                    "summary", "organizer", "sequence", "updated_at", "relation_type", "repetition") if k in item}
                            candidates[key].append((user, data))
                            seen_here.add(key)
                            owner = owners.get(email(item.get("organizer", "")))
                            if owner is not None:
                                hints[owner.id].add(key)
                    except (ValueError, TypeError, KeyError) as exc:
                        # A malformed occurrence must not discard the rest of a
                        # successfully downloaded page or force their fallback.
                        event_id = item.get("event_id")
                        _warn(warnings, _failure("rest_event_list_validation", exc, user=user,
                            event_id=event_id, metadata_time_context=diagnostic_time_context(item, settings)))
        # Finish every page/window for this reader before accepting its latest
        # version. A readable attendee copy alone never stops organizer discovery.
        for key in seen_here:
            options = sorted((candidate for candidate in candidates[key] if candidate[0].id == user.id),
                             key=_rank, reverse=True)
            exact_attempted = False
            for source, item in options:
                if not _canonical_organizer(source, item, owners):
                    continue
                try:
                    verified = item
                    if records[key][0].get("rest_recurrence_id") is not None:
                        if exact_attempted:
                            break
                        exact_attempted = True
                        raw = records[key][0]
                        if not _reserve_detail_reader(candidates, raw, source, _detail_limit(settings)):
                            continue
                        log.info("REST: проверка копии организатора повтора; осталось экземпляров=%s", len(unresolved))
                        exact_probes += 1
                        verified, _, endpoint_rid = _exact_metadata(
                            settings, rest, candidates, source, raw, warnings, "rest_organizer_probe")
                        if not _canonical_organizer(source, verified, owners):
                            continue
                    else:
                        endpoint_rid = None
                    verified = _organizer_metadata(verified, source)
                    for record in records[key]:
                        enrich_record(record, verified, None, settings,
                                      allow_singleton_recurrence_alias=(record.get("rest_recurrence_id") is not None
                                                                      and endpoint_rid is None))
                    unresolved.remove(key)
                    break
                except (ApiError, ValueError, TypeError, KeyError):
                    # Conflicting busy variants or an unverifiable recurrence
                    # retain the full employee fallback and all observations.
                    continue
        log.info("REST: проверены события сотрудника %s/%s (%s); интервалов с деталями=%s/%s; "
                 "неподтверждённых event_id=%s", checked_users, len(users), user.email, len(candidates),
                 len(records), len({key[0] for key in unresolved}))
    candidates.stats = {"strategy": "canonical_organizer", "users_total": len(users),
                        "checked_users": checked_users, "list_requests": list_requests,
                        "exact_probes": exact_probes, "remaining_ids": len({key[0] for key in unresolved})}
    log.info("REST: поиск деталей завершён; checked_users=%s/%s; list_requests=%s; exact_probes=%s; remaining_ids=%s",
             checked_users, len(users), list_requests, exact_probes, candidates.stats["remaining_ids"])
    return candidates


def _rank(candidate):
    user, item = candidate
    organizer = email(item.get("organizer", ""))
    try:
        seq = int(item.get("sequence", 0))
    except (ValueError, TypeError):
        seq = 0
    try:
        stamp = datetime.fromisoformat(item.get("updated_at", "1970-01-01T00:00:00+00:00"))
        updated = stamp.timestamp() if stamp.utcoffset() is not None else 0
    except (ValueError, TypeError):
        updated = 0
    return (item.get("relation_type") == "ORGANIZER" or organizer in {user.email, *user.aliases},
            seq, updated, user.email)


def _organizer_metadata(metadata, source):
    # relation_type describes the authenticated user's role. Directory provided
    # this user's ID and primary email; recovering it does not claim the API
    # returned an organizer email. An explicit address is never overwritten.
    if metadata.get("organizer") is None and metadata.get("relation_type") == "ORGANIZER":
        return {**metadata, "organizer": source.email, "organizer_basis": "authenticated_user_role"}
    return metadata

def _known_readers(settings, users, candidates, record, options, source=None, metadata=None):
    """Only observed readers, uniquely mapped organizers and the preferred context."""
    owners = _directory_owners(users)
    observed = list(options)
    observed += [(user, {"organizer": organizer}) for user, organizer in
                 candidates.readers_by_id.get(record["rest_event_id"], [])]
    ordered = []
    if metadata is not None:
        owner = owners.get(email(metadata.get("organizer", "")))
        if owner is not None:
            ordered.append(owner)
    for user, item in observed:
        organizer = item.get("organizer")
        owner = owners.get(email(organizer)) if isinstance(organizer, str) else None
        if owner is not None:
            ordered.append(owner)
    if source is not None:
        ordered.append(source)
    ordered.extend(user for user, _ in observed)
    if users:
        ordered.append(user_order(users, settings.collection.rest_user_email)[0])
    return list({user.id: user for user in ordered}.values())


def enrich(settings, users, rest, observations, candidates, warnings, issues):
    enriched = []
    if not isinstance(candidates, MetadataCandidates):
        supplied = candidates
        candidates = MetadataCandidates()
        candidates.update(supplied)
    limit = _detail_limit(settings)
    log.info("REST: обогащение событий и участников; интервалов=%s; максимум известных доступов=%s",
             len(observations), limit)
    for record_index, record in enumerate(observations, 1):
        log.info("REST: обогащение события %s/%s", record_index, len(observations))
        key = (record["rest_event_id"], recurrence_key(record.get("rest_recurrence_id")))
        options = sorted(candidates.get(key, []), key=_rank, reverse=True)
        value = metadata = source = None
        endpoint_rid = record.get("rest_recurrence_id")
        last_failure = None
        # Already downloaded single-event copies cost no new HTTP requests. A stale
        # list can be repaired by one bounded direct read of a known source.
        if endpoint_rid is None:
            for candidate_source, candidate_metadata in options:
                try:
                    candidate_metadata = _organizer_metadata(candidate_metadata, candidate_source)
                    value = enrich_record(record, candidate_metadata, None, settings)
                    source, metadata = candidate_source, candidate_metadata
                    break
                except (ValueError, KeyError, TypeError) as exc:
                    last_failure = _failure("rest_event_list_validation", exc, record, candidate_source)
                    last_failure["metadata_time_context"] = diagnostic_time_context(candidate_metadata, settings)
                    _warn(warnings, last_failure)
        if value is None:
            known = _known_readers(settings, users, candidates, record, options)
            readers = known[:limit]
            for user_index, user in enumerate(readers, 1):
                if not _reserve_detail_reader(candidates, record, user, limit):
                    continue
                try:
                    log.info("REST: прямой запрос деталей %s/%s; известный доступ %s/%s; лимит=%s",
                             record_index, len(observations), user_index, len(readers), limit)
                    metadata, value, endpoint_rid = _exact_metadata(
                        settings, rest, candidates, user, record, warnings, "rest_event_details")
                    source = user
                    break
                except ApiError as exc:
                    last_failure = _failure("rest_event_details", exc, record, user)
                    if exc.status not in {401, 403, 404}:
                        break
                except (ValueError, KeyError, TypeError) as exc:
                    # A returned payload that fails identity/time validation is a
                    # data problem, not a reason to probe arbitrary employee tokens.
                    last_failure = _failure("rest_event_details", exc, record, user)
                    candidates.access_stats["validation_stops"] += 1
                    break
            if value is None and len(known) > limit:
                candidates.access_stats["detail_budget_exhausted"] += 1
        if value is None:
            enriched.append(copy.deepcopy(record))
            issue = last_failure or problem("rest_event_details", "Нет известного доступа к деталям события",
                                             category="no_known_reader", event_id=record["rest_event_id"],
                                             recurrence_id=record.get("rest_recurrence_id"))
            issues.append({**issue, "stage": "rest_event_details", "detail_access_limit": limit,
                           "details_confirmed": False})
            continue
        readers = _known_readers(settings, users, candidates, record, options, source, metadata)[:limit]
        last_participant_failure = None
        for reader_index, user in enumerate(readers, 1):
            try:
                log.info("REST: участники события %s/%s; известный доступ %s/%s; лимит=%s",
                         record_index, len(observations), reader_index, len(readers), limit)
                cache_key = (user.id, record["rest_event_id"], endpoint_rid)
                if cache_key not in candidates.participants_cache and cache_key not in candidates.participants_denied:
                    candidates.access_stats["participant_requests"] += 1
                participants = _cached_read(candidates.participants_cache, user, record["rest_event_id"],
                                             endpoint_rid, rest.participants, denied=candidates.participants_denied)
                value = enrich_record(record, metadata, participants, settings,
                                      allow_singleton_recurrence_alias=(record.get("rest_recurrence_id") is not None
                                                                      and endpoint_rid is None))
                if value.get("participation_complete"):
                    break
                # The participant payload is readable but insufficient. Another
                # known view may have a complete list; never report unknown as 0.
                last_participant_failure = problem(
                    "rest_participants", "Ответ не подтверждает полное число участников",
                    category="incomplete_participants", event_id=record["rest_event_id"],
                    recurrence_id=record.get("rest_recurrence_id"), user=user.email, status=None)
                _warn(warnings, last_participant_failure)
                if value.get("organizer") in {None, "", "(не указан)"}:
                    break
            except (ApiError, ValueError, KeyError, TypeError) as exc:
                last_participant_failure = _failure("rest_participants", exc, record, user)
                _warn(warnings, last_participant_failure)
                if not isinstance(exc, ApiError) or exc.status not in {401, 403, 404}:
                    break
        if not value.get("participation_complete") and last_participant_failure:
            issues.append({**last_participant_failure, "detail_access_limit": limit})
        value["rest_source_user"] = source.email
        value["metadata_request_recurrence_id"] = endpoint_rid
        value["organizer_basis"] = (metadata.get("organizer_basis", "event_field")
                                    if value.get("organizer") not in {None, "", "(не указан)"} else None)
        enriched.append(value)
        log.info("REST: обогащено событий %s/%s; организатор=%s; число участников=%s",
                 record_index, len(observations), value.get("organizer") not in {None, "", "(не указан)"},
                 value.get("people_expected") is not None)
    candidates.stats.update({name: candidates.access_stats[name] for name in (
        "detail_requests", "participant_requests", "singleton_probes", "validation_stops", "detail_budget_exhausted")})
    candidates.stats["detail_access_limit"] = limit
    log.info("REST: прямые чтения завершены; detail_requests=%s; participant_requests=%s; "
             "singleton_probes=%s; validation_stops=%s; detail_access_limit=%s",
             candidates.access_stats["detail_requests"], candidates.access_stats["participant_requests"],
             candidates.access_stats["singleton_probes"], candidates.access_stats["validation_stops"], limit)
    return enriched


def deduplicate_rest(events):
    """Merge only identical server event/occurrence/interval observations.

    An iCalendar UID is optional supporting information, never a cross-ID join
    key. Different temporal variants and different server IDs survive intact.
    Raw observations are kept separately by the caller.
    """
    unique, issues = {}, []
    counts = ("people_invited", "people_expected", "people_accepted")
    for event in events:
        signature = (event["rest_event_id"],
                     event.get("identity_recurrence_id", event.get("rest_recurrence_identity",
                                                                 event.get("rest_recurrence_id"))),
                     *(datetime.fromisoformat(event[name]).astimezone(timezone.utc).isoformat()
                       for name in ("start", "end")))
        if signature not in unique:
            unique[signature] = copy.deepcopy(event)
            continue
        existing = unique[signature]
        organizer_values = set(existing.get("rest_organizer_observations", []))
        organizer_values.update(value["organizer"] for value in (existing, event)
                                if value.get("organizer") not in {None, "", "(не указан)"})
        existing["rooms"].update(copy.deepcopy(event["rooms"]))
        existing["sources"] = sorted(set(existing.get("sources", [])) | set(event.get("sources", [])))
        for name in ("organizer", "summary"):
            if (existing.get(name) in {None, "", "(не указан)", "Без названия", "Недоступное событие"}
                    and not (name == "organizer" and existing.get("organizer_conflict"))):
                existing[name] = event.get(name)
                if name == "organizer":
                    existing["organizer_basis"] = event.get("organizer_basis")
        if (not existing.get("data_conflict") and existing.get("people_expected") is None
                and event.get("people_expected") is not None):
            for name in (*counts, "people_count_basis", "participation_complete"):
                if name in event:
                    existing[name] = event[name]
        elif (existing.get("people_expected") is not None and event.get("people_expected") is not None
              and any(existing.get(name) != event.get(name) for name in counts)):
            existing["rest_participant_observations"] = [{name: value.get(name) for name in counts}
                                                         for value in (existing, event)]
            existing.update(dict.fromkeys(counts))
            existing.update(participation_complete=False, data_conflict=True)
            issues.append(problem("participant_comparison", "Копии API расходятся по числу участников",
                                  category="conflicting_participants", event_id=event["rest_event_id"],
                                  recurrence_id=event.get("rest_recurrence_id")))
        if len(organizer_values) > 1:
            if not existing.get("organizer_conflict"):
                issues.append(problem("organizer_comparison", "Копии API расходятся по организатору",
                                      category="conflicting_organizers", event_id=event["rest_event_id"],
                                      recurrence_id=event.get("rest_recurrence_id")))
            existing["rest_organizer_observations"] = sorted(organizer_values)
            existing.update(organizer="(не указан)", organizer_basis=None, organizer_conflict=True,
                            data_conflict=True, participation_complete=False)
            existing.update(dict.fromkeys(counts))
    return sorted(unique.values(), key=lambda event: (event["start"], event["rest_event_id"])), issues
