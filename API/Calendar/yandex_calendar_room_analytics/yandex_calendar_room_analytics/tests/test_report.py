import json

from room_analytics.cli import main
from legacy_fixtures import demo_snapshot
from room_analytics.report import write_report


def test_demo_report_metrics_and_safe_html(tmp_path):
    snapshot = demo_snapshot()
    assert snapshot["issues"] == []
    snapshot["events"][0]["summary"] = '</script><script>alert("oops")</script>'
    write_report(snapshot, tmp_path)
    content = (tmp_path / "report.html").read_text()
    assert '</script><script>alert("oops")' not in content
    assert "\\u003c/script\\u003e" in content
    metrics = json.loads((tmp_path / "metrics.json").read_text())["rooms"][0]
    assert metrics["meeting_count"] == 9
    assert metrics["capacity_hours"] == 45
    assert metrics["busy_hours"] == 19
    assert metrics["busiest_dates"] == ["2026-10-09"]


def test_cli_demo_and_rebuild(tmp_path):
    assert main(["demo", "--out", str(tmp_path / "demo")]) == 0
    assert main(["report", "--snapshot", str(tmp_path / "demo/snapshot.json"),
                 "--out", str(tmp_path / "rebuilt")]) == 0
    assert (tmp_path / "demo/metrics.json").read_bytes() == (tmp_path / "rebuilt/metrics.json").read_bytes()


def test_empty_credentials_fail_with_names_not_values(tmp_path, monkeypatch):
    for name in ("YANDEX_DIRECTORY_TOKEN", "YANDEX_SERVICE_CLIENT_ID", "YANDEX_SERVICE_CLIENT_SECRET"):
        monkeypatch.delenv(name, raising=False)
    config = tmp_path / "config.toml"
    config.write_text('start="2026-10-05"\nend="2026-10-06"\norg_id="123"\n[[rooms]]\nemail="r@example.com"')
    assert main(["run", "--config", str(config), "--out", str(tmp_path / "live")]) == 1
    assert not (tmp_path / "live/report.html").exists()


def test_cli_hybrid_demo_and_v2_rebuild_preserve_uncertainty(tmp_path):
    import pytest
    from room_analytics.cli import main
    from legacy_fixtures import hybrid_demo_snapshot
    write_report(hybrid_demo_snapshot(), tmp_path / 'demo')
    assert main(['report', '--snapshot', str(tmp_path / 'demo/snapshot.json'),
                 '--out', str(tmp_path / 'rebuilt')]) == 2
    content = json.loads((tmp_path / 'demo/metrics.json').read_text())
    assert content['schema_version'] == 2
    m = content['rooms'][0]
    assert m['meeting_count'] == 9
    assert m['unknown_meeting_count'] == 1
    assert m['usage_percent'] is None
    assert m['usage_percent_lower_bound'] == pytest.approx(19 / 45 * 100)
    assert m['usage_percent_upper_bound'] == pytest.approx(20 / 45 * 100)
    assert (tmp_path / 'demo/metrics.json').read_bytes() == (tmp_path / 'rebuilt/metrics.json').read_bytes()
