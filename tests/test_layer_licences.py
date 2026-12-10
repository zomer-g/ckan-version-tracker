"""Layer licences (lic, lic_url, credit, owner, open_twin) for the map-layer
catalogue. The data.gov.il entries are cut from the live package_search
(2026-12-08); the GovMap publisher rows are the shape over_govmap_layers holds."""
import asyncio
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.abspath(os.path.join(_HERE, ".."))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest  # noqa: E402

from app.api import geo_layers as g  # noqa: E402
from app.services import layer_licences as ll  # noqa: E402
from app.services.source_registry import SourceLicence, SourceManifest  # noqa: E402

PACKAGES = [
    {"name": "radon", "title": "סקר ראדון", "license_id": "other-open",
     "license_title": "Other (Open)", "license_url": "",
     "organization": {"name": "ministry_of_the_environment", "title": "המשרד להגנת הסביבה"},
     "resources": [{"name": "radon"}]},
    {"name": "fast_lanes", "title": "נתיבים מהירים", "license_id": "cc-by",
     "license_title": "Creative Commons Attribution",
     "license_url": "http://www.opendefinition.org/licenses/cc-by",
     "organization": {"name": "ministry_of_transport", "title": "משרד התחבורה והבטיחות בדרכים"},
     "resources": []},
    {"name": "universities", "title": "אוניברסיטאות", "license_id": "", "license_title": "",
     "organization": {"name": "israel_mapping_center", "title": "המרכז למיפוי ישראל"},
     "resources": []},
    {"name": "sheltersmaaleadumim", "title": "מקלטים", "license_id": "other-open",
     "organization": {"name": "maaleedumim", "title": "עיריית מעלה אדומים"}, "resources": []},
    {"name": "soil_groups", "title": "חבורות קרקע", "license_id": "other-open",
     "organization": {"name": "ministry_of_agriculture", "title": "משרד החקלאות וביטחון המזון"},
     "resources": []},
]
DIGEST = ll.digest_from_packages(PACKAGES)


def gm(lid, title, src="https://www.govmap.gov.il/?lay={}"):
    return {"table": f"govmap_{lid}_aa_bb", "schema": "idx", "title": title,
            "source_type": "govmap", "source_url": src.format(lid), "organization": "govmap.gov.il"}


def test_data_gov_il_site_licence_and_declared_cc_by():
    rec = {"table": "append_universities_x", "source_type": "ckan",
           "source_url": "https://data.gov.il/he/datasets/israel_mapping_center/universities"}
    out = ll.auto_licence(rec, digest=DIGEST)
    # A government source: source only, whatever the dataset declares.
    assert out["lic"] == ll.SOURCE_ONLY and out["lic_url"] is None
    assert out["owner"] == out["credit"] == "המרכז למיפוי ישראל"

    rec = {"table": "append_fast_lanes_x", "source_type": "ckan",
           "source_url": "https://data.gov.il/he/datasets/ministry_of_transport/fast_lanes"}
    out = ll.auto_licence(rec, digest=DIGEST)
    assert out["lic"] == ll.SOURCE_ONLY and out["lic_url"] is None
    assert out["owner"] == "משרד התחבורה והבטיחות בדרכים"
    assert ll.resolve(out, None)["lic"] is None


def test_data_gov_il_without_a_digest_is_still_the_site_licence():
    rec = {"table": "append_x", "source_type": "scraper", "organization": "data.gov.il",
           "source_url": "https://data.gov.il/dataset/industrialareas"}
    out = ll.auto_licence(rec)
    assert out["lic"] == ll.SOURCE_ONLY and out["basis"] == "data.gov.il:site-licence"


def test_ckan_licence_keeps_the_version():
    assert ll.ckan_licence({"lic": "cc-by", "lic_title": "CC BY 4.0"})[0] == "cc-by-4.0"
    assert ll.ckan_licence({"lic": "other-nc"})[0] == "unknown"
    assert ll.ckan_licence({"lic": "other-closed"})[0] == "restricted"


def test_govmap_layer_is_source_only_owned_by_its_publisher():
    pub = {"publisher": "משרד החקלאות", "caption": "מרעה"}
    out = ll.auto_licence(gm(900, "מרעה"), publisher=pub, digest=DIGEST)
    assert out["lic"] == ll.SOURCE_ONLY and out["lic_url"] is None
    assert out["owner"] == out["credit"] == "משרד החקלאות" and out["open_twin"] is None
    # Served: no licence code, no terms link, only the source.
    served = ll.resolve(out, None)
    assert served["lic"] is None and served["lic_url"] is None
    assert served["owner"] == "משרד החקלאות"


def test_govmap_layer_with_open_twin_points_to_it():
    pub = {"publisher": "המשרד להגנת הסביבה", "caption": "סקר ראדון"}
    out = ll.auto_licence(gm(287, "סקר ראדון"), publisher=pub, digest=DIGEST)
    # The twin is a pointer only; the GovMap layer itself stays source-only.
    assert out["lic"] == ll.SOURCE_ONLY and out["lic_url"] is None
    assert out["basis"] == "govmap:open-twin"
    assert out["open_twin"] == "https://data.gov.il/he/datasets/ministry_of_the_environment/radon"
    # Atlas layers run on GovMap; a shorter ministry name still matches.
    pub = {"publisher": "משרד החקלאות", "caption": "חבורות קרקע"}
    out = ll.auto_licence(gm(232715, "חבורות קרקע — קרקעות ומחצבים (אטלס ישראל)",
                             "https://www.atlas.gov.il/?lay={}"), publisher=pub, digest=DIGEST)
    assert out["open_twin"].endswith("/soil_groups")


def test_same_title_from_another_body_is_not_a_twin():
    pub = {"publisher": "עיריית צפת", "caption": "מקלטים"}
    out = ll.auto_licence(gm(218221, "מקלטים — עיריית צפת"), publisher=pub, digest=DIGEST)
    assert out["lic"] == ll.SOURCE_ONLY and out["open_twin"] is None
    # No publisher known: never a twin by title alone; credit is the source.
    out = ll.auto_licence(gm(287, "סקר ראדון"), publisher=None, digest=DIGEST)
    assert out["lic"] == ll.SOURCE_ONLY and out["owner"] is None and out["credit"] == "GovMap"


def test_same_owner():
    assert ll.same_owner("משרד החקלאות", "משרד החקלאות וביטחון המזון")
    assert not ll.same_owner("עיריית צפת", "עיריית מעלה אדומים")
    assert not ll.same_owner("משרד", "משרד התחבורה")


def test_manifest_licence_wins_and_unknown_is_the_default():
    rec = {"table": "append_jerusalem_gis_layer_x", "source_type": "scraper",
           "ckan_id": "jerusalem_gis-scraper-abc",
           "source_url": "https://gisviewer.jerusalem.muni.il/arcgis/rest/services/BaseLayers/MapServer/42"}
    assert ll.auto_licence(rec)["lic"] == "unknown"
    ml = {"lic": "muni", "lic_url": "https://www.jerusalem.muni.il/he/city/info/",
          "owner": "עיריית ירושלים"}
    out = ll.auto_licence(rec, manifest_licence=ml)
    assert out["lic"] == "muni" and out["credit"] == "עיריית ירושלים" and out["basis"] == "manifest"


def test_cbs_nadlan_and_over_tables():
    cbs = {"table": "append_cbs_pub_file_x", "source_type": "scraper",
           "source_url": "https://www.cbs.gov.il/he/publications/x.zip"}
    assert ll.auto_licence(cbs)["lic"] == ll.SOURCE_ONLY
    assert ll.auto_licence(cbs)["lic_url"] is None
    assert ll.auto_licence(cbs)["credit"] == "הלשכה המרכזית לסטטיסטיקה"
    nad = {"table": "append_nadlan_x", "source_type": "scraper", "source_url": "https://www.nadlan.gov.il/?x"}
    assert ll.auto_licence(nad)["lic"] == ll.SOURCE_ONLY
    assert ll.auto_licence(nad)["lic_url"] is None and ll.auto_licence(nad)["credit"] == ll.MAPI
    assert ll.auto_licence({"table": "over_israel_boundary", "source_type": "over"})["lic"] == ll.SOURCE_ONLY
    assert ll.auto_licence({"table": "over_something", "source_type": "over"})["lic"] == "unknown"


def test_manual_override_is_per_field():
    auto = {"lic": "none", "lic_url": "u", "credit": "c", "owner": "o", "open_twin": None}
    out = ll.resolve(auto, {"lic": "gov-open", "open_twin": "https://data.gov.il/x"})
    assert out == {"lic": "gov-open", "lic_url": "u", "credit": "c", "owner": "o",
                   "open_twin": "https://data.gov.il/x"}
    assert ll.resolve(auto, None)["lic"] is None


def test_is_open():
    assert ll.is_open("gov-open") and ll.is_open("cc-by-4.0") and ll.is_open("cc0")
    assert not ll.is_open(None) and not ll.is_open("none") and not ll.is_open("muni") and not ll.is_open("unknown")


def test_dgi_package_of():
    assert ll.dgi_package_of("https://data.gov.il/he/datasets/bank_israel/branches") == ("bank_israel", "branches")
    assert ll.dgi_package_of("https://data.gov.il/he/datasets/x/bus_stops/e873e6a2") == ("x", "bus_stops")
    assert ll.dgi_package_of("https://data.gov.il/dataset/industrialareas") == (None, "industrialareas")
    assert ll.dgi_package_of("https://www.govmap.gov.il/?lay=1") == (None, None)


def test_report():
    layers = [{"id": "a", "title": "A", "org": "x", "lic": "unknown"},
              {"id": "b", "title": "B", "org": "y", "lic": "gov-open", "open_twin": "u", "owner": "o"},
              {"id": "c", "title": "C", "org": "x", "lic": "cc-by-4.0"},
              {"id": "d", "title": "D", "org": "govmap.gov.il", "lic": None}]
    r = ll.report(layers)
    assert r["by_lic"] == {"unknown": 1, "gov-open": 1, "cc-by-4.0": 1, "none": 1}
    assert r["open"] == 2 and r["unknown_by_org"] == {"x": [{"id": "a", "title": "A"}]}
    assert r["open_twins"][0]["id"] == "b"


def test_compact_row_always_has_the_fields():
    rec = {"schema": "idx", "table": "t", "title": "T"}
    row = g._compact(rec, {})
    assert row["lic"] == "unknown" and all(k in row for k in ll.FIELDS)
    row = g._compact(rec, {}, {"lic": "muni", "lic_url": None, "credit": "c", "owner": "c",
                               "open_twin": None})
    assert row["lic"] == "muni"


def test_manifest_licence_is_validated():
    SourceLicence(lic="muni")
    SourceLicence(lic="cc-by-4.0")
    with pytest.raises(ValueError):
        SourceLicence(lic="free")
    m = SourceManifest.model_validate({
        "id": "demo_src", "label_he": "x", "label_en": "x", "site_url": "https://example.org/",
        "badge": {"bg": "#ffffff", "fg": "#000000", "accent": "#111111"},
        "url_patterns": [{"regex": "^https://example\\.org/"}],
        "licence": {"lic": "restricted", "owner": "גוף"}})
    assert m.licence.lic == "restricted"


def test_resolve_all_without_a_database(monkeypatch):
    monkeypatch.setattr(ll.append_store, "is_configured", lambda: False)
    out = asyncio.run(ll.resolve_all([gm(1, "x")]))
    assert out["govmap_1_aa_bb"]["lic"] is None and out["govmap_1_aa_bb"]["credit"] == "GovMap"


def _find_twin_by_scan(titles, owner, digest):
    """find_twin as it was before the index: every package, every time."""
    if not digest or not owner:
        return None
    want = {ll.norm(t) for t in titles if len(ll.norm(t)) >= 4}
    if not want:
        return None
    orgs = digest.get("orgs") or {}
    hits = []
    for name, p in (digest.get("packages") or {}).items():
        if not ll.same_owner(orgs.get(p.get("org") or "", ""), owner):
            continue
        if ll.norm(p.get("title")) in want or any(ll.norm(r) in want for r in p.get("res") or []):
            hits.append((name, p))
    return hits[0] if len(hits) == 1 else None


def test_indexed_twin_lookup_matches_the_full_scan():
    import random
    rnd = random.Random(5)
    words = ["מקלטים", "ראדון", "קרקע", "גני ילדים", "תחנות (2024)", "שכבת חניונים",
             "קווי חשמל", "בתי ספר", "x"]
    orgs = {"o1": "משרד החקלאות וביטחון המזון", "o2": "משרד החקלאות",
            "o3": "עיריית צפת", "o4": "המשרד להגנת הסביבה", "o5": ""}
    pk = {}
    for i in range(300):
        pk[f"p{i}"] = {"org": rnd.choice(list(orgs) + [None, "missing"]),
                       "title": rnd.choice(words + [None]),
                       "res": rnd.sample(words, rnd.randint(0, 3))}
    digest = {"orgs": orgs, "packages": pk}
    owners = list(orgs.values()) + ["משרד", None, "עיריית מעלה אדומים"]
    for _ in range(400):
        titles = rnd.sample(words, rnd.randint(0, 2))
        owner = rnd.choice(owners)
        assert ll.find_twin(titles, owner, digest) == _find_twin_by_scan(titles, owner, digest)


def test_twin_lookup_is_fast_on_a_large_digest():
    import time
    orgs = {f"o{i}": f"משרד מספר {i}" for i in range(100)}
    pk = {f"p{i}": {"org": f"o{i % 100}", "title": f"מאגר מספר {i}",
                    "res": [f"קובץ {i} א", f"קובץ {i} ב"]} for i in range(5000)}
    digest = {"orgs": orgs, "packages": pk}
    ll.find_twin(["מאגר מספר 1"], "משרד מספר 1", digest)          # builds the index
    t0 = time.perf_counter()
    for i in range(1400):
        ll.find_twin([f"מאגר מספר {i}"], f"משרד מספר {i % 100}", digest)
    assert time.perf_counter() - t0 < 0.5


def test_government_sources_are_source_only_even_with_a_manifest_licence():
    rec = {"table": "append_gsi_eq_x", "source_type": "scraper",
           "source_url": "https://eq.gsi.gov.il/he/earthquake/lastEarthquakes.php"}
    ml = {"lic": "restricted", "lic_url": "https://www.gov.il/he/terms", "owner": "המכון הגיאולוגי"}
    out = ll.auto_licence(rec, manifest_licence=ml)
    assert out["lic"] == ll.SOURCE_ONLY and out["lic_url"] is None
    assert out["owner"] == out["credit"] == "המכון הגיאולוגי"
    served = ll.resolve(out, None)
    assert served["lic"] is None and served["lic_url"] is None
    # A municipality is not a government source; a look-alike host neither.
    assert not ll.is_gov_host("gisviewer.jerusalem.muni.il")
    assert not ll.is_gov_host("notgov.il") and ll.is_gov_host("www.mavat.iplan.gov.il")
    # An admin's manual override still wins.
    assert ll.resolve(out, {"lic": "cc-by"})["lic"] == "cc-by"
