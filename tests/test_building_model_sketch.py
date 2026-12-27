"""The small shape behind the pictures of the building models' list (services/building_model_sketch.py)."""
import json
import math

from app.services.building_model_sketch import MAX_POINTS, sketch
from tests.test_building_model_catalog import LIST
from tests.test_building_models import MODEL, _through, add_plan, client, put, store  # noqa: F401

BOX = [[0, 0], [20, 0], [20, 10], [0, 10]]


def floors(*f):
    return {"f": [{"k": k, "b": b, "t": t, "r": r} for k, b, t, r in f]}


def points(s):
    return sum(len(r) for f in s["f"] for r in f[4]) // 2


def test_equal_storeys_are_one_and_the_cellar_is_left_out():
    s = sketch(floors(("basement", -3, 0, [BOX]), ("ground", 0, 4, [BOX]),
                      *(("upper", 4 + 3 * i, 7 + 3 * i, [BOX]) for i in range(30))))
    assert [f[0] for f in s["f"]] == [1, 2] and s["f"][1][3] == 30
    assert math.isclose(s["f"][1][2] * s["u"], 94, abs_tol=0.3)
    assert len(json.dumps(s)) < 200


def test_two_towers_on_one_mall_stay_apart():
    far = [[x + 60, y] for x, y in BOX]
    s = sketch(floors(("ground", 0, 5, [[[0, 0], [80, 0], [80, 10], [0, 10]]]),
                      *((("upper", 5 + 3 * i, 8 + 3 * i, [r])) for i in range(9) for r in (BOX, far))))
    assert [f[3] for f in s["f"]] == [1, 9, 9]


def test_a_round_courtyard_stays_and_a_speck_goes():
    ring = [[50 + 40 * math.cos(a / 90 * math.pi), 50 + 40 * math.sin(a / 90 * math.pi)] for a in range(180)]
    speck = [[1, 1], [1.2, 1], [1.2, 1.2]]
    s = sketch(floors(("ground", 0, 4, [[[0, 0], [100, 0], [100, 100], [0, 100]], ring, speck])))
    outer, yard = s["f"][0][4]
    assert len(outer) == 8 and 16 <= len(yard) <= 80


def test_a_model_of_many_parts_stays_small():
    s = sketch(floors(("ground", 0, 40, [BOX]), *(
        ("balcony" if i % 2 else "upper", i % 30, i % 30 + 1, [[[x + 25 + i % 40, y + i // 40 * 3] for x, y in ((0, 0), (2, 0), (2, 2), (0, 1.5))]])
        for i in range(1500))))
    assert 4 <= points(s) <= MAX_POINTS
    assert any(f[0] == 1 for f in s["f"])               # the building itself is what stays


def test_storeys_in_the_open_below_the_plans_zero_stay():
    s = sketch(floors(("basement", -9, -6, [BOX]), ("ground", -6, -3, [BOX]), ("upper", -3, 0, [BOX]), ("upper", 0, 3, [BOX])))
    assert [f[0] for f in s["f"]] == [1, 2] and s["f"][0][1] < 0


def test_a_wholly_buried_building_has_a_picture_too():
    assert sketch(floors(("basement", -6, 0, [BOX])))["f"]


def test_the_list_carries_it_only_when_asked(client, store):  # noqa: F811
    plan = add_plan(client, store)
    assert put(client, plans=[plan]).status_code == 200
    assert "sketch" not in client.get(LIST).json()["items"][0]
    s = client.get(LIST, params={"sketch": 1}).json()["items"][0]["sketch"]
    assert s == sketch(MODEL) and s["f"]
