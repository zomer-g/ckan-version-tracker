"""scripts/external_monitor.py — the health verdict (success / known / failure)."""
import importlib.util
from pathlib import Path

_spec = importlib.util.spec_from_file_location(
    "external_monitor", Path(__file__).resolve().parents[1] / "scripts" / "external_monitor.py")
em = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(em)


def test_no_answer_is_a_failure():
    assert em.health_verdict(None) == "failure"


def test_ok_and_warn_pass():
    assert em.health_verdict({"status": "ok", "new_problems": 0}) == "success"
    assert em.health_verdict({"status": "warn", "new_problems": 2}) == "success"


def test_a_fault_that_was_there_before_is_known_not_a_new_alarm():
    assert em.health_verdict({"status": "fail", "new_problems": 0,
                              "failing": ["scrapers.runs"]}) == "known"


def test_a_new_fault_fails():
    assert em.health_verdict({"status": "fail", "new_problems": 1}) == "failure"


def test_a_cut_off_run_is_never_known():
    assert em.health_verdict({"status": "error", "new_problems": 0}) == "failure"


def test_the_report_names_the_failing_checks(monkeypatch, tmp_path):
    import json
    body = json.dumps({"health_checks": {"daily": {
        "status": "fail", "new_problems": 0, "finished_at": "2026-12-12T05:12:13+00:00",
        "failing": ["scrapers.runs", "upstream.sources"]}}}).encode()
    monkeypatch.setattr(em, "get", lambda url, timeout=30: (200, body))
    rep, ver = tmp_path / "r.md", tmp_path / "v.txt"
    monkeypatch.setattr("sys.argv", ["x", "--mode", "health", "--report", str(rep),
                                     "--verdict-file", str(ver), "--retry-wait", "0"])
    assert em.main() == 0
    assert ver.read_text(encoding="utf-8").strip() == "known"
    text = rep.read_text(encoding="utf-8")
    assert "`scrapers.runs`" in text and "תקלות ידועות" in text
