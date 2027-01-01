"""Models of bridges beside those of buildings: made from the plans' rows, tagged, drawn and laid on parcels."""
import math

import pytest

from app.services import building_model_catalog as C
from app.services import building_models as B
from app.services.building_model_sketch import KINDS, sketch
from scripts.bridge_models import models
from tests.test_building_models import _through, add_plan, client, put, store  # noqa: F401

ALL = models()


@pytest.mark.parametrize("m", ALL, ids=[m["id"] for m in ALL])
def test_a_bridge_is_whole(m):
    deck = [f for f in m["f"] if f["k"] == "deck"]
    assert all(len(f["r"][0]) == 4 and 2 < f["t"] - f["b"] < 13 for f in deck)
    gaps = sum(math.dist(a["r"][0][1], b["r"][0][0]) > 0.01 for a, b in zip(deck, deck[1:]))
    assert gaps == (2 if m["id"] == "br-420-0517110" else 0)           # two branches
    assert min(f["b"] for f in m["f"]) >= 0
    assert all(f["t"] <= max(d["b"] for d in deck) for f in m["f"] if f["k"] != "deck")
    assert len(B.footprint(m)) == len(deck) <= B.MAX_PRINTS_BRIDGE
    assert "תוכנית הגשר" in B.model_note(m) and "להמחשה" in B.model_note(m)


@pytest.mark.parametrize("m", ALL, ids=[m["id"] for m in ALL])
def test_its_tags(m):
    v = C.values("bridges-center", m, 1, None)
    assert sorted(v["uses"].split()) == ["bridge", "transport"]
    assert (v["basis"], v["system"], v["permit"], v["period"], v["storeys"], v["plan_file"]) == (
        "mavat_plan", "mavat", "not_a_request", "2010s", "unknown", "attached")
    assert v["place"] in ("inba", "ein-hakore")


def test_only_a_bridge_is_one():
    assert sorted(C._uses("גשר הולכי הרגל מעל שדרות ההגנה")) == ["bridge", "transport"]
    assert "bridge" not in C._uses("תיאטרון גשר") and "bridge" not in C._uses("מכללת הדסה, האגף והגשר מעל רחוב החבצלת")


def test_the_small_picture_is_a_stretch_of_the_bridge():
    for m in ALL:
        s = sketch(m)
        kinds = [KINDS[f[0]] for f in s["f"]]
        assert 40 <= kinds.count("deck") <= 120 and kinds.count("pier") >= 3
        assert 150 < s["u"] * 400 < 300


def test_it_is_listed_and_shown(client, store):  # noqa: F811
    m = ALL[0]
    pid = add_plan(client, store, city="bridges-center", tik=m["tik"])
    assert put(client, m, [pid], "bridges-center").status_code == 200
    one = client.get("/api/building-models", params={"use": "bridge"}).json()
    assert one["total"] == 1 and one["items"][0]["place_name"] == B.place_of("bridges-center", m["id"])[1]
    page = client.get(f"/api/building-models/{m['id']}").json()
    assert page["note"] == B.model_note(m)
    g = client.get(f"/api/building-models/{m['id']}/geojson").json()
    assert {f["properties"]["floor"] for f in g["features"]} == {"מיסעת הגשר", "עמוד", "קצה הגשר"}
