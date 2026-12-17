"""Both UI layouts: correct occupancy, filters and safe event rendering."""
import copy
import json
from pathlib import Path
import re
import shutil
import subprocess

import pytest

from room_analytics.report import write_report
from test_exports import rest_snapshot


NODE_HELPER = Path(__file__).with_name("check_report.cjs")


def offices_snapshot(backend="API_FULL"):
    snapshot = rest_snapshot()
    snapshot["backend"] = backend
    snapshot["settings"]["rooms"][0].update(name="Альфа", office_id="office-a", office_name="Москва")
    snapshot["settings"]["rooms"].append({"email": "b@example.com", "name": "Бета",
                                          "office_id": "office-b", "office_name": "Казань"})
    if backend in {"rest_no_employee", "API_NO_EMPLOYESS"}:
        for event in snapshot["events"]:
            event.update(summary="Бронирование (детали не запрашивались)", organizer=None,
                         people_expected=None, people_invited=None, people_accepted=None,
                         sources=["rest_freebusy"])
        snapshot["rest_observations"] = copy.deepcopy(snapshot["events"])
        snapshot["coverage"].update(users_total=0, enrichment_requested=False, enrichment_complete=None)
    return snapshot


def payload(path):
    html = path.read_text()
    return json.loads(re.search(r'<script id="report-data" type="application/json">(.*?)</script>', html).group(1))


def check_node(path, assertions):
    node = shutil.which("node")
    if not node:
        pytest.skip("Node.js unavailable")
    script = """
const assert = require('node:assert/strict');
const {loadReport, checkLayout} = require(process.argv[2]);
const report = loadReport(process.argv[1]);
const {get, elements, data, markup, html} = report;
""" + assertions
    result = subprocess.run([node, "-e", script, str(path), str(NODE_HELPER)], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("backend", ["rest", "rest_no_employee", "API_FULL", "API_NO_EMPLOYESS"])
def test_html_uses_busy_occupancy_and_retains_historical_metric_format(tmp_path, backend):
    snapshot = offices_snapshot(backend)
    write_report(snapshot, tmp_path)
    room = payload(tmp_path / "report.html")["rooms"][0]
    assert room["busy_hours"] == 4
    assert room["usage_percent"] == pytest.approx(100 * 4 / 18)
    assert room["meeting_count"] == 3
    if backend in {"rest", "API_FULL"}:
        assert room["organizers"] == [{"email": "anna@example.com", "meetings": 3}]
    else:
        assert "organizers" not in room
    metrics = json.loads((tmp_path / "metrics.json").read_text())
    if backend.startswith("API_"):
        assert metrics["rooms"][0]["metric_basis"] == "calendar_free_busy"
        assert metrics["rooms"][0]["overlap_hours"] == 1  # Available in JSON, without a UI card.
        assert metrics["rooms"][0]["busy_hours"] == 4
        assert metrics["rooms"][0]["usage_percent"] == pytest.approx(100 * 4 / 18)
        assert metrics["api_occupancy"][room["room"]]["rest_busy_hours"] == 4
        assert "rest_occupancy" not in metrics
    else:
        assert metrics["rooms"][0]["busy_hours"] == 0
        assert metrics["rest_occupancy"][room["room"]]["rest_busy_hours"] == 4
    assert snapshot["events"][0]["rooms"]["room@example.com"]["included"] is None


@pytest.mark.parametrize("backend", ["rest", "rest_no_employee", "API_FULL", "API_NO_EMPLOYESS"])
def test_mode_layouts_office_room_filters_and_empty_room(tmp_path, backend):
    write_report(offices_snapshot(backend), tmp_path)
    check_node(tmp_path / "report.html", r"""
checkLayout(report);
assert.match(get('cards').innerHTML,/22,2%/);
assert.match(get('cards').innerHTML,/4 ч занято из 18 рабочих часов/);
assert.doesNotMatch(get('cards').innerHTML,/0–22/);
assert.match(get('room-ranking').innerHTML,/Альфа/);
assert.match(get('room-ranking').innerHTML,/Бета/);
assert.match(get('ranking-note').textContent,/Альфа/);
assert.doesNotMatch(get('timeline').innerHTML,/meeting unknown/);
assert.doesNotMatch(get('timeline').innerHTML,/Встреча №|anna@example.com|чел\./);
if(elements.has('organizers'))assert.match(get('organizers').innerHTML,/anna@example.com/);
// Казань sorts first; changing office selects only its room and redraws.
get('office').value='0';get('office').handlers.change();
assert.match(get('room').innerHTML,/Бета/);assert.doesNotMatch(get('room').innerHTML,/Альфа/);
assert.equal(get('room-title').textContent,'Бета');
assert.match(get('cards').innerHTML,/0%/);
assert.doesNotMatch(get('room-ranking').innerHTML,/Альфа/);
assert.match(get('timeline').innerHTML,/Нет бронирований/);
assert.doesNotMatch(get('timeline').innerHTML,/class="meeting/);
get('office').value='all';get('office').handlers.change();
assert.match(get('room').innerHTML,/Альфа/);assert.match(get('room').innerHTML,/Бета/);
get('room').value='0';get('room').handlers.change();
assert.equal(get('room-title').textContent,'Альфа');
assert.match(get('cards').innerHTML,/22,2%/);
""")


@pytest.mark.parametrize("backend", ["API_FULL", "API_NO_EMPLOYESS"])
def test_timeline_contains_only_clipped_times_and_handles_midnight_and_empty_day(tmp_path, backend):
    snapshot = offices_snapshot(backend)
    snapshot["settings"]["end"] = "2026-10-08T00:00:00+03:00"
    event = snapshot["events"][0]
    event.update(start="2026-10-05T23:00:00+03:00", end="2026-10-07T00:00:00+03:00",
                 summary="Не показывать на графике", organizer="person@example.com")
    snapshot["events"] = [event]
    snapshot["rest_observations"] = copy.deepcopy(snapshot["events"])
    write_report(snapshot, tmp_path)
    check_node(tmp_path / "report.html", r"""
checkLayout(report);
assert.match(get('timeline').innerHTML,/23:00\s*[–—→-]\s*24:00/);
assert.doesNotMatch(get('timeline').innerHTML,/Не показывать на графике|person@example.com|чел\./);
get('day').value='2026-10-06';get('day').handlers.change();
assert.match(get('timeline').innerHTML,/00:00\s*[–—→-]\s*24:00/);
assert.match(get('timeline').innerHTML,/width:100%/);
get('day').value='2026-10-07';get('day').handlers.change();
assert.match(get('timeline').innerHTML,/Нет бронирований/);
assert.doesNotMatch(get('timeline').innerHTML,/class="meeting/);
""")


def test_full_layout_searches_titles_and_organizers_and_keeps_unknown_counts(tmp_path):
    snapshot = offices_snapshot()
    snapshot["events"][0].update(summary="Разбор проблем", organizer=None, people_expected=None,
                                 people_invited=None, people_accepted=None, participation_complete=False)
    snapshot["events"][1]["summary"] = "Обсуждение бюджета"
    write_report(snapshot, tmp_path)
    check_node(tmp_path / "report.html", r"""
checkLayout(report);
assert.match(get('events').innerHTML,/Разбор проблем/);
assert.match(get('events').innerHTML,/Неизвестен/);
assert.match(get('events').innerHTML,/(?:—|\?) \/ (?:—|\?)/);
assert.doesNotMatch(get('organizers').innerHTML,/<span>Неизвестен<\/span>/);
get('search').value='РАЗБОР';get('search').handlers.input();
assert.equal((get('events').innerHTML.match(/<tr>/g)||[]).length,1);
assert.match(get('events').innerHTML,/Разбор проблем/);
assert.doesNotMatch(get('events').innerHTML,/Обсуждение бюджета/);
get('search').value='anna@example.com';get('search').handlers.input();
assert.equal((get('events').innerHTML.match(/<tr>/g)||[]).length,2);
get('search').value='ничего-не-найдётся';get('search').handlers.input();
assert.match(get('events').innerHTML,/Встреч не найдено/);
""")


def test_room_only_layout_omits_organizer_and_people_content_even_in_old_snapshot(tmp_path):
    snapshot = offices_snapshot("API_NO_EMPLOYESS")
    # Defensive UI mode separation also covers a hand-edited/archive snapshot.
    snapshot["events"][0].update(summary="private-title-marker", organizer="private-person@example.com",
                                 people_expected=999, sources=["rest_freebusy", "rest_events"])
    write_report(snapshot, tmp_path)
    check_node(tmp_path / "report.html", r"""
checkLayout(report);
assert.doesNotMatch(markup,/Кто организует чаще|Встречи и приглашённые|Название или организатор/);
for(const id of ['timeline','events','cards'])
 assert.doesNotMatch(get(id).innerHTML,/private-title-marker|private-person@example.com|999 чел|Источники:/);
assert.equal((get('events').innerHTML.match(/<tr>/g)||[]).length,3);
assert.doesNotMatch(get('event-head').innerHTML,/Источник|Организатор|Люди/);
""")


@pytest.mark.parametrize("backend", ["API_FULL", "API_NO_EMPLOYESS"])
def test_dynamic_text_is_escaped_in_both_layouts(tmp_path, backend):
    snapshot = offices_snapshot(backend)
    attack = '</script><img src=x onerror="alert(1)">'
    snapshot["settings"]["rooms"][0].update(name=attack, office_name=attack)
    snapshot["events"][0].update(summary=attack, organizer=attack)
    write_report(snapshot, tmp_path)
    html = (tmp_path / "report.html").read_text()
    assert attack not in html
    assert "\\u003c/script\\u003e" in html
    check_node(tmp_path / "report.html", r"""
checkLayout(report);
assert.doesNotMatch(get('office').innerHTML,/<img|<script/);
assert.doesNotMatch(get('room').innerHTML,/<img|<script/);
assert.doesNotMatch(get('room-ranking').innerHTML,/<img|<script/);
assert.doesNotMatch(get('timeline').innerHTML,/<img|<script/);
assert.doesNotMatch(get('events').innerHTML,/<img|<script/);
if(elements.has('organizers'))assert.doesNotMatch(get('organizers').innerHTML,/<img|<script/);
assert.match(get('room').innerHTML,/&lt;img/);
""")


@pytest.mark.parametrize("backend", ["API_FULL", "API_NO_EMPLOYESS"])
def test_html_payload_contains_only_fields_needed_by_the_selected_layout(tmp_path, backend):
    snapshot = offices_snapshot(backend)
    snapshot["issues"] = [{"message": "private-diagnostic-marker", "user": "reader@example.com"}]
    snapshot["warnings"] = [{"message": "private-warning-marker"}]
    snapshot["events"][0].update(uid="private-internal-uid-marker", rest_source_user="private-reader-marker",
                                 sources=["private-source-marker", "rest_events", "rest_freebusy"])
    write_report(snapshot, tmp_path)
    data = payload(tmp_path / "report.html")
    assert set(data["snapshot"]) == {"settings"}
    assert set(data["snapshot"]["settings"]) <= {"start", "end", "timezone", "work_start", "work_end"}
    for room in data["rooms"]:
        for event in room["events"]:
            if backend == "API_NO_EMPLOYESS":
                assert set(event) == {"start", "end"}
            else:
                assert not {"uid", "ical_uid", "rest_event_id", "rest_recurrence_id", "event_id",
                            "sources", "rest_source_user", "metadata_time_context"} & event.keys()
    html = (tmp_path / "report.html").read_text()
    for marker in ("private-diagnostic-marker", "private-warning-marker", "private-internal-uid-marker",
                   "private-reader-marker", "private-source-marker"):
        assert marker not in html
    # A simplified HTML does not delete the diagnostic evidence from exports.
    saved = json.loads((tmp_path / "snapshot.json").read_text())
    assert saved["warnings"] == snapshot["warnings"]
    assert saved["issues"] == snapshot["issues"]


def test_incomplete_occupancy_keeps_unknown_percentage_and_rank_in_compact_layout(tmp_path):
    snapshot = offices_snapshot()
    snapshot["coverage"]["per_room"]["room@example.com"]["occupancy_complete"] = False
    write_report(snapshot, tmp_path)
    room = payload(tmp_path / "report.html")["rooms"][0]
    assert room["usage_percent"] is None
    assert room["usage_percent_lower_bound"] == pytest.approx(100 * 4 / 18)
    assert room["usage_percent_upper_bound"] == 100
    check_node(tmp_path / "report.html", r"""
checkLayout(report);
assert.match(get('cards').innerHTML,/22,2–100%/);
assert.doesNotMatch(get('cards').innerHTML,/>0%<|>22,2%<|Свободна/);
assert.match(get('ranking-note').textContent,/Рейтинг предварительный|окончательного лидера определить нельзя/);
assert.doesNotMatch(get('ranking-note').textContent,/Наибольшая доля занятого рабочего времени: Альфа/);
""")


@pytest.mark.parametrize("backend", ["API_FULL", "API_NO_EMPLOYESS"])
def test_zero_working_capacity_is_not_reported_as_incomplete_collection(tmp_path, backend):
    snapshot = offices_snapshot(backend)
    snapshot["settings"]["workdays"] = []
    snapshot["coverage"].update(complete=True, collection_complete=True, occupancy_complete=True)
    write_report(snapshot, tmp_path)
    for room in payload(tmp_path / "report.html")["rooms"]:
        assert room["capacity_hours"] == 0
        assert room["usage_percent"] is None
    check_node(tmp_path / "report.html", r"""
checkLayout(report);
assert.match(get('cards').innerHTML,/<div class="value">—<\/div>/);
assert.doesNotMatch(get('cards').innerHTML,/>0%<|>100%<|NaN|Infinity/);
assert.doesNotMatch(get('ranking-note').textContent,/неполно|не полностью|предварительн|окончательного лидера определить нельзя/i);
assert.match(get('ranking-note').textContent,/рабочего времени|рабочих часов/);
""")


@pytest.mark.parametrize("backend", ["API_FULL", "API_NO_EMPLOYESS"])
@pytest.mark.parametrize("start,end,event_start,event_end,label,day_hours", [
    ("2026-11-01T00:00:00-04:00", "2026-11-02T00:00:00-05:00",
     "2026-11-01T05:45:00Z", "2026-11-01T06:15:00Z", "01:45 – 01:15", 25),
    ("2026-03-08T00:00:00-05:00", "2026-03-09T00:00:00-04:00",
     "2026-03-08T06:45:00Z", "2026-03-08T07:15:00Z", "01:45 – 03:15", 23),
])
def test_dst_timeline_preserves_real_duration_and_local_labels(
        tmp_path, backend, start, end, event_start, event_end, label, day_hours):
    snapshot = offices_snapshot(backend)
    snapshot["settings"].update(start=start, end=end, timezone="America/New_York",
                                work_start="00:00:00", work_end="04:00:00", workdays=list(range(7)))
    event = snapshot["events"][0]
    event.update(start=event_start, end=event_end, summary="hidden-dst-title", organizer="hidden-dst-person")
    snapshot["events"] = [event]
    snapshot["rest_observations"] = copy.deepcopy(snapshot["events"])
    write_report(snapshot, tmp_path)
    check_node(tmp_path / "report.html", r"""
checkLayout(report);
const timeline=get('timeline').innerHTML;
assert.equal((timeline.match(/class="meeting\b/g)||[]).length,1);
assert.doesNotMatch(timeline,/Нет бронирований|hidden-dst-title|hidden-dst-person|чел\./);
const segment=timeline.match(/<div class="meeting[^>]*style="([^"]*)"[^>]*>([^<]*)<\/div>/);
assert(segment,'A visible meeting segment is rendered');
const width=Number(segment[1].match(/(?:^|;)width:([\d.]+)%/)[1]);
const left=Number(segment[1].match(/(?:^|;)left:([\d.]+)%/)[1]);
assert(width>0,'A positive real interval must never disappear when local clock moves back');
assert(Math.abs(width-EXPECTED_WIDTH)<1e-4,'Width uses actual elapsed duration of the 23/25-hour day');
assert(Math.abs(left-EXPECTED_LEFT)<1e-4,'Position uses elapsed time from the actual local midnight');
assert.equal(segment[2].replace(/\s/g,''),EXPECTED_LABEL.replace(/\s/g,''));
assert.match(get('period').textContent,/2026/);
""".replace("EXPECTED_WIDTH", str(0.5 / day_hours * 100))
        .replace("EXPECTED_LEFT", str(1.75 / day_hours * 100))
        .replace("EXPECTED_LABEL", json.dumps(label, ensure_ascii=False)))
