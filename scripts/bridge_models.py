"""Make the models of bridges for /projects/models out of the rows read from their plans.

    python scripts/bridge_models.py OUT_FOLDER

Reads data/roads/bridge_elements.geojson (services/bridge_elements.py) and writes OUT_FOLDER/<id>.json, one
model for an interchange with all the branches of its bridge, in the shape of docs/building-models-api.md
("Bridges"). Only what the plan gives is used. The shape of a pier is ours, for illustration, and the
model says so. Uploading is scripts/push_building_models.py, with the sheets as plan files.
"""
import json
import math
import sys
from bisect import bisect_right
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from app.services import bridge_elements, building_models as B  # noqa: E402

PIECE = 5.0                     # metres of deck in one piece
PIER = (2.5, 0.42)              # along the bridge in metres, and the part of the deck's width: an illustration
#: plan -> (its name here, year of its approval, what to say of it)
BRIDGES = {
    "420-0517110": ("גשר הרכבת במחלף ענבה ושני הענפים שלו", 2019, ""),
    "413-0351288": ("גשר הרכבת במחלף עין הקורא", 2017, "בתוכנית כתוב שחתכי הרוחב של הגשר הם תכנון ראשוני. "),
}
MORE = ("המסילה, תחתית הגשר, הרוחב והעמודים נקראו מהחתך לאורך הגשר ומהתנוחה, בעזרת מודל שפה (AI). העמודים עומדים במקומם "
        "לפי התוכנית, והצורה שלהם להמחשה. גשרי הכביש של המחלף לא נמצאים במודל.")


def between(points: list[tuple], s: float) -> tuple:
    """The values at station ``s``, on the straight line between the two readings around it."""
    i = min(max(bisect_right(points, (s, math.inf)), 1), len(points) - 1)
    a, b = points[i - 1], points[i]
    f = min(1, max(0, (s - a[0]) / (b[0] - a[0]))) if b[0] > a[0] else 0
    return tuple(x + (y - x) * f for x, y in zip(a[1:], b[1:]))


def model(plan: str, rows: list[dict]) -> dict:
    name, year, said = BRIDGES[plan]
    of: dict[str, dict] = {}
    for r in rows:
        p = r["properties"]
        if p["value"] is None and p["element"] not in ("pier", "abutment"):
            continue
        key = "ground" if p["kind"] == "ground" else p["element"] if p["role"] == "deck" else None
        if key:
            of.setdefault(p["bridge"], {}).setdefault(key, []).append((p["station"], p["value"], *r["geometry"]["coordinates"]))
    for b in of.values():
        for v in b.values():
            v.sort(key=lambda x: x[0])
    axis = [p[2:] for b in of.values() for p in b["surface"]]
    at = [round((min(c) + max(c)) / 2, 7) for c in zip(*axis)]
    kx, ky = 111320 * math.cos(math.radians(at[1])), 110900          # as in building_models._lnglat
    zero = math.floor(min(p[1] for b in of.values() for p in b["ground"]) * 10) / 10
    floors, stood = [], []
    for b in of.values():
        top = [(s, v, (x - at[0]) * kx, (y - at[1]) * ky) for s, v, x, y in b["surface"]]
        under, ground = [p[:2] for p in b["underside"]], [p[:2] for p in b["ground"]]
        edges = [[p[:2] for p in b[k]] for k in ("edge_left", "edge_right")]
        s0, s1 = top[0][0], top[-1][0]

        def place(s):
            x, y = between(top, s)[1:]
            a, c = between(top, max(s0, s - 2))[1:], between(top, min(s1, s + 2))[1:]
            d = math.hypot(c[0] - a[0], c[1] - a[1])
            return x, y, (c[0] - a[0]) / d, (c[1] - a[1]) / d

        def half(s):                                  # a deck grows wider before its branches part
            return [between(e, s)[0] for e in edges]

        def across(s, left, right, off=0.0):
            x, y, dx, dy = place(s)
            x, y = x + dx * off, y + dy * off
            return [[round(x - dy * left, 2), round(y + dx * left, 2)], [round(x + dy * right, 2), round(y - dx * right, 2)]]

        def box(s, along, left, right, kind):
            (a, d), (q, c) = across(s, left, right, -along / 2), across(s, left, right, along / 2)
            lo, hi = between(ground, s)[0] - zero, between(under, s)[0] - zero
            if hi - lo > 0.5:
                floors.append({"k": kind, "b": round(lo, 2), "t": round(hi, 2), "r": [[a, q, c, d]]})

        n = math.ceil((s1 - s0) / PIECE)
        cuts = [across(s, *half(s)) for s in (s0 + (s1 - s0) * i / n for i in range(n + 1))]
        for i in range(n):
            mid = s0 + (s1 - s0) * (i + 0.5) / n
            floors.append({"k": "deck", "b": round(between(under, mid)[0] - zero, 2), "t": round(between(top, mid)[0] - zero, 2),
                           "r": [[cuts[i][0], cuts[i + 1][0], cuts[i + 1][1], cuts[i][1]]]})
        for s, *_ in b.get("pier", []):
            x, y, *_ = place(s)
            if all(math.hypot(x - u, y - v) > 4 for u, v in stood):      # where a branch leaves, both have the same pier
                stood.append((x, y))
                box(s, PIER[0], *(v * PIER[1] for v in half(s)), "pier")
        for s, *_ in b.get("abutment", []):
            box(min(max(s, s0 + 0.75), s1 - 0.75), 1.5, *half(s), "abutment")
    m = {"id": f"br-{plan}", "name": name, "tik": plan, "year": year, "at": at, "zero": zero, "floors": 0, "f": floors,
         "place": "grid", "more": said + MORE, "url": rows[0]["properties"]["url"]}
    city = next(k for k, c in B.CITIES.items() if m["id"].startswith(c.prefixes))
    B.check_model(city, m)
    return m


def models(raw: bytes | None = None) -> list[dict]:
    by: dict[str, list] = {}
    for r in json.loads(raw if raw is not None else bridge_elements.FILE.read_bytes())["features"]:
        by.setdefault(r["properties"]["plan"], []).append(r)
    return [model(plan, rows) for plan, rows in by.items()]


if __name__ == "__main__":
    out = Path(sys.argv[1])
    out.mkdir(parents=True, exist_ok=True)
    for m in models():
        (out / f"{m['id']}.json").write_text(json.dumps(m, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        kinds = [f["k"] for f in m["f"]]
        print(m["id"], m["at"], "zero", m["zero"], "top", max(f["t"] for f in m["f"]), {k: kinds.count(k) for k in set(kinds)})
