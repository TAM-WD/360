"""The two Calendar API pipelines share authoritative room busy observations."""
from __future__ import annotations

import copy
import logging

from .api_collection import (deduplicate_rest, enrich, fetch_busy, metadata_candidates,
                             problem, resolve_rooms, user_order)


log = logging.getLogger(__name__)


def collect_occupancy(settings, users, rest, directory):
    """Only room catalogs/free-busy; no employee/event/participant reads."""
    if len(users) != 1:
        raise ValueError("API_NO_EMPLOYESS требует ровно один заданный контекст доступа")
    warnings, issues = [], []
    room_ids = resolve_rooms(settings, users, rest, directory, warnings)
    observations, rest_complete = fetch_busy(settings, users, rest, room_ids, warnings, issues)
    events, duplicate_issues = deduplicate_rest(observations)
    issues.extend(duplicate_issues)
    for event in events:
        event["summary"] = "Бронирование (детали не запрашивались)"
    per_room = {}
    for room in settings.rooms:
        per_room[room.email] = {
            "room_id": room_ids.get(room.email),
            "occupancy_complete": rest_complete[room.email],
            "enrichment_complete": None, "enrichment_requested": False,
        }
        if not rest_complete[room.email]:
            issues.append(problem("rest_coverage", "Занятость переговорки получена не полностью", room=room.email))
    complete = all(rest_complete.values()) and not issues
    log.info("API_NO_EMPLOYESS: сбор завершён; интервалов %s; занятость полная=%s",
             len(observations), complete)
    return {
        "events": events, "rest_observations": copy.deepcopy(observations),
        "coverage": {
            "scope": "rooms_only", "users_total": 0, "employee_data_requested": False,
            "occupancy_complete": all(rest_complete.values()),
            "enrichment_requested": False, "enrichment_complete": None,
            "complete": complete, "collection_complete": complete, "per_room": per_room,
        },
        "issues": issues, "warnings": warnings,
    }


def collect_rest(settings, users, rest, directory):
    warnings, issues = [], []
    users = user_order(users, settings.collection.rest_user_email)
    room_ids = resolve_rooms(settings, users, rest, directory, warnings)
    observations, rest_complete = fetch_busy(settings, users, rest, room_ids, warnings, issues)
    log.info("REST: занятость собрана; интервалов=%s; начинается поиск названий, организаторов и участников",
             len(observations))
    candidates = metadata_candidates(settings, users, rest, observations, warnings)
    enriched = enrich(settings, users, rest, observations, candidates, warnings, issues)
    events, duplicate_issues = deduplicate_rest(enriched)
    issues.extend(duplicate_issues)
    per_room = {}
    for room in settings.rooms:
        relevant = [event for event in events if room.email in event["rooms"]]
        details_complete = all(
            "rest_events" in event.get("sources", [])
            and event.get("organizer") not in {None, "", "(не указан)"}
            and event.get("people_expected") is not None
            and event.get("participation_complete") is True
            and not event.get("data_conflict")
            for event in relevant)
        per_room[room.email] = {
            "room_id": room_ids.get(room.email),
            "occupancy_complete": rest_complete[room.email],
            "enrichment_complete": details_complete and rest_complete[room.email],
            "enrichment_requested": True,
        }
        if not rest_complete[room.email]:
            issues.append(problem("rest_coverage", "Занятость переговорки получена не полностью", room=room.email))
        if not details_complete:
            issues.append(problem("enrichment", "Часть названий, организаторов или числа участников не подтверждена REST",
                                  room=room.email))
    coverage = {
        "scope": "selected_users" if settings.collection.user_emails else "organization",
        "users_total": len(users),
        "employee_data_requested": True,
        "enrichment_requested": True,
        "metadata_search": getattr(candidates, "stats", {}),
        "include_dismissed": settings.collection.include_dismissed,
        "include_disabled": settings.collection.include_disabled,
        "occupancy_complete": all(value["occupancy_complete"] for value in per_room.values()),
        "enrichment_complete": all(value["enrichment_complete"] for value in per_room.values()),
        "per_room": per_room,
        "complete": False,
    }
    coverage["collection_complete"] = (
        coverage["occupancy_complete"] and coverage["enrichment_complete"] and not issues)
    coverage["complete"] = coverage["collection_complete"]
    log.info("API_FULL: сбор завершён; событий=%s; занятость полная=%s; детали полные=%s",
             len(events), coverage["occupancy_complete"], coverage["enrichment_complete"])
    return {
        "events": events, "rest_observations": copy.deepcopy(observations),
        "coverage": coverage, "issues": issues, "warnings": warnings,
    }
