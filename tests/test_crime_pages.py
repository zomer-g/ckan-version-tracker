"""The settlement pages, the rounding of rates and the "in use" filter of the sources."""
import asyncio

from app.services import seo
from app.services.crime import model, police, police_query, sources


def test_low_rates_keep_two_decimals():
    assert model.rate_per_1000(41, 100_000) == 0.41
    assert model.rate_per_1000(1234, 100_000) == 12.3


def _loaded(monkeypatch):
    monkeypatch.setattr(police, "is_ready", lambda: True)
    monkeypatch.setattr(police_query, "options", lambda: {"settlements": [{"code": 6900, "name": "כפר סבא"}]})
    monkeypatch.setattr(police_query, "trend_view", lambda f, grain: {"data": [
        {"year": 2025, "partial": False, "label": "3,021"}, {"year": 2026, "partial": True, "label": "פחות מ-5"}]})


def test_a_settlement_page_has_its_own_head_and_numbers(monkeypatch):
    _loaded(monkeypatch)
    page = asyncio.run(seo._lookup_dynamic("/projects/crime/place/6900"))
    assert page.title == "כפר סבא: נתוני פשיעה" and page.canonical_path == "/projects/crime/place/6900"
    assert "2025: 3,021 תיקים" in page.body_html and "2026 (חלקית)" in page.body_html


def test_an_unknown_settlement_is_a_404_but_unloaded_data_is_not(monkeypatch):
    _loaded(monkeypatch)
    assert asyncio.run(seo._lookup_dynamic("/projects/crime/place/1")) is seo._NOT_FOUND
    monkeypatch.setattr(police, "is_ready", lambda: False)
    assert asyncio.run(seo._lookup_dynamic("/projects/crime/place/1")) is None


def test_the_place_route_takes_a_code_only():
    assert seo.is_spa_route("/projects/crime/place/6900")
    assert not seo.is_spa_route("/projects/crime/place/abc")


def test_sources_in_use_are_known_to_the_library(monkeypatch):
    monkeypatch.setattr(police, "is_ready", lambda: False)
    rows = sources.read_seed()
    used = sources.used_ids()
    assert used <= {r["source_id"] for r in rows}
    found, _ = sources.search(rows, only=used)
    everything, _ = sources.search(rows)
    assert 0 < len(found) < len(everything)
