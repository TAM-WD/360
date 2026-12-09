import datetime as dt
import json
import logging
import math
import time
from email.utils import parsedate_to_datetime

import requests


SERVICE = "disk"
HOST = "api360.yandex.net"
UTC = dt.timezone.utc
WINDOW_SECONDS = 3600
logger = logging.getLogger("yandex360_audit_api_connector")
DEFAULT_SETTINGS = {
    "orgId": "",
    "oauth_token": "",
    "pageSize": 100,
    "timeout_connect": 10,
    "timeout_read": 180,
    "first_run_seconds_range": 60,
    "shutdown_threshold": 0,
    "settle_seconds": 60,
    "retry_count": 2,
    "retry_backoff": 1,
}


def whole_number(value, name, minimum=0, maximum=None):
    value = str(value).strip()
    if not value.isascii() or not value.isdecimal():
        raise ValueError("{} must be an integer".format(name))
    number = int(value)
    if number < minimum or (maximum is not None and number > maximum):
        raise ValueError("{} is outside the allowed range".format(name))
    return number


def utc_string(timestamp):
    return dt.datetime.fromtimestamp(timestamp, UTC).isoformat()


def event_time(event):
    value = event.get("date") if isinstance(event, dict) else None
    if not isinstance(value, str):
        raise ValueError("Missing event.date in audit response")
    value = value[:-1] + "+00:00" if value.endswith("Z") else value
    parsed = dt.datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError("Missing timezone in event.date")
    return parsed.timestamp()


def retry_delay(value, fallback):
    if value:
        try:
            return max(0, int(value))
        except ValueError:
            try:
                return max(0, parsedate_to_datetime(value).timestamp() - time.time())
            except (TypeError, ValueError, OverflowError):
                pass
    return fallback


def fetch_page(url, token, params, timeout, retries, backoff):
    headers = {"Authorization": "OAuth " + token}
    attempts = 1 + retries
    for attempt in range(1, attempts + 1):
        delay = backoff
        try:
            response = requests.get(url, headers=headers, params=params, timeout=timeout,
                                    allow_redirects=False)
        except requests.exceptions.SSLError:
            raise
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError,
                requests.exceptions.ChunkedEncodingError) as exc:
            logger.warning("%s: %s, attempt %s/%s", SERVICE, type(exc).__name__, attempt, attempts)
            if attempt == attempts:
                logger.error("%s: %s after %s attempt(s); deferring this page until the next poll",
                             SERVICE, type(exc).__name__, attempts)
                return None
        else:
            if response.status_code == 200:
                try:
                    page = response.json()
                except ValueError as exc:
                    raise ValueError("HTTP 200: invalid JSON in audit response") from exc
                if not isinstance(page, dict) or not isinstance(page.get("events"), list):
                    raise ValueError("HTTP 200: missing events array")
                return page
            request_id = response.headers.get("X-Request-Id") or response.headers.get("X-Ya-Request-Id")
            body = " ".join(response.text.replace(token, "[redacted]").split())[:1000]
            detail = "HTTP {} for {} params={!r} request_id={} body={!r}".format(
                response.status_code, url, params, request_id or "-", body)
            logger.error("%s (attempt %s/%s)", detail, attempt, attempts)
            transient = response.status_code == 429 or 500 <= response.status_code < 600
            delay = retry_delay(response.headers.get("Retry-After"), backoff)
            if not transient or attempt == attempts or delay > 60:
                raise requests.exceptions.HTTPError(detail, response=response)
        time.sleep(delay)
        backoff = min(60, 2 * backoff)


def collect(target, settings, savepoint):
    cfg = dict(DEFAULT_SETTINGS, **settings)
    token = cfg["oauth_token"]
    if not isinstance(token, str) or not token.strip():
        raise ValueError("Set oauth_token and orgId in the collector profile")
    org = whole_number(cfg["orgId"], "orgId", minimum=1)
    size = whole_number(cfg["pageSize"], "pageSize", 1, 100)
    threshold = whole_number(cfg["shutdown_threshold"], "shutdown_threshold")
    history = whole_number(cfg["first_run_seconds_range"], "first_run_seconds_range")
    lag = whole_number(cfg["settle_seconds"], "settle_seconds")
    retries = whole_number(cfg["retry_count"], "retry_count")
    backoff = whole_number(cfg["retry_backoff"], "retry_backoff", 0, 60)
    timeout = (float(cfg["timeout_connect"]), float(cfg["timeout_read"]))
    if not all(math.isfinite(t) and t > 0 for t in timeout):
        raise ValueError("Timeouts must be positive and finite")

    ready = int(time.time()) - lag
    if savepoint is None:
        state = {"time": ready - history, "empty_token_count": 0}
    else:
        state = dict(savepoint)
    start = float(state["time"])
    if "window_end" in state:
        end = state["window_end"]
    else:
        end = min(ready, start + WINDOW_SECONDS)
    if end <= start:
        yield False
        yield state
        return

    size = whole_number(state.get("page_size", size), "page_size in savepoint", 1, 100)
    params = {"pageSize": size, "afterDate": utc_string(start - 1), "beforeDate": utc_string(end)}
    cursor = state.get("page_token", "")
    if cursor:
        params["pageToken"] = cursor
    url = "https://{}/security/v1/org/{}/audit_log/{}".format(target, org, SERVICE)
    state.update(window_end=end, page_size=size)
    page = fetch_page(url, token.strip(), params, timeout, retries, backoff)
    if page is None:
        yield False
        yield state
        return
    next_cursor = page.get("nextPageToken", "")
    if not isinstance(next_cursor, str) or (next_cursor and next_cursor == cursor):
        raise ValueError("Invalid or repeated nextPageToken")

    events = [e for e in page["events"] if start <= event_time(e) < end]
    had_events = bool(events) or state.get("window_had_events", False)
    if next_cursor:
        state.update(page_token=next_cursor, window_had_events=had_events)
        more = True
    else:
        empty_count = 0 if had_events else state.get("empty_token_count", 0) + 1
        state = {"time": end, "empty_token_count": empty_count}
        if threshold and empty_count >= threshold:
            raise RuntimeError("Reached shutdown_threshold: {} empty audit windows".format(empty_count))
        more = end < ready

    logger.info("%s: %s events for [%s, %s), next page: %s",
                SERVICE, len(events), utc_string(start), utc_string(end), bool(next_cursor))
    for event in events:
        yield json.dumps(event, ensure_ascii=False)
    yield more
    yield state


def run(target, settings):
    savepoint = None
    for _ in range(whole_number(settings.get("runs_count", 1), "runs_count", 1)):
        more = True
        while more:
            *events, more, savepoint = collect(target, settings, savepoint)
            print("Events:")
            for number, event in enumerate(events, start=1):
                print(number, ":\t", event)
        if "window_end" not in savepoint:
            logger.info("Completed poll, savepoint: %s", savepoint)
    if "window_end" in savepoint:
        raise RuntimeError("Local polling ended with an unfinished audit page after a network error")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run(HOST, DEFAULT_SETTINGS)
