"""Rules of the building models: cities, what a valid model is, where a plan is stored.

There are no versions of a model, so a bad upload would replace a good model for
good. That is why the checks here are strict and run before anything is written.
"""
import math
import re
from dataclasses import dataclass


@dataclass(frozen=True)
class City:
    name: str
    prefixes: tuple[str, ...]                 # of its model ids
    box: tuple[float, float, float, float]    # west, south, east, north
    archive: str
    committee: str                 # its planning committee's name; one city here is one committee
    # Whose software runs that archive (building_model_catalog.FACETS["system"]), and the archive's
    # hosts when they are not the company's own. Both seen on the committee's site, 2026-12-27.
    system: str
    hosts: tuple[str, ...] = ()


CITIES: dict[str, City] = {
    "jerusalem": City("ירושלים", ("p-", "r-"), (35.08, 31.70, 35.28, 31.89),
                      "ארכיון תיקי הבניין של עיריית ירושלים",
                     "ירושלים", "own", ("ykpubdata.jerusalem.muni.il", "jerarchivews.jerusalem.muni.il")),
    "telaviv": City("תל אביב", ("tlv-",), (34.73, 32.02, 34.86, 32.15),
                    "הארכיון ההנדסי של עיריית תל אביב-יפו",
                     "תל אביב יפו", "own", ("handasa.tel-aviv.gov.il",)),
    "haifa": City("חיפה", ("hfa-", "il-haifa-"), (34.93, 32.74, 35.10, 32.88),
                  "הארכיון ההנדסי של עיריית חיפה",
                     "חיפה", "complot"),
    "beersheva": City("באר שבע", ("b7-",), (34.70, 31.18, 34.88, 31.32),
                      "הארכיון ההנדסי של עיריית באר שבע",
                     "באר שבע", "complot"),
    "ramatgan": City("רמת גן", ("rg-",), (34.79, 32.03, 34.86, 32.11),
                     "הארכיון ההנדסי של עיריית רמת גן",
                     "רמת גן", "complot", ("handasa.ramat-gan.muni.il",)),
    "givatayim": City("גבעתיים", ("gv-",), (34.79, 32.05, 34.83, 32.09),
                      "הארכיון ההנדסי של עיריית גבעתיים",
                     "גבעתיים", "complot"),
    # Not a city but the area of one planning committee: Be'eri, Nir Oz and their neighbours.
    "negev": City("הנגב המערבי", ("neg-", "il-kerem-shalom-"), (34.20, 31.10, 34.75, 31.62),
                  "הוועדה המקומית לתכנון ובנייה נגב מערבי",
                     "נגב מערבי", "bartech"),
    # The next committee to the north: Netiv HaAsara and its neighbours.
    "hof-ashkelon": City("חוף אשקלון", ("hof-",), (34.45, 31.50, 34.72, 31.76),
                         "הוועדה המקומית לתכנון ובנייה חוף אשקלון",
                     "חוף אשקלון", "bartech"),
}

#: Towns with a building or a few, taken one by one from the requests on the map (omap.org.il).
#: A further town is one row here: (id, name, box, system, archive hosts that are not the company's own).
#: Its models' ids start with ``il-<id>-`` and its planning committee carries the town's name.
_TOWNS = (
    ("nof-hagalil", "נוף הגליל", (35.28, 32.67, 35.37, 32.76), "bartech", ()),
    ("beit-shemesh", "בית שמש", (34.95, 31.67, 35.03, 31.79), "complot", ("www.handasabs.org.il",)),
    ("ashkelon", "אשקלון", (34.50, 31.60, 34.65, 31.73), "complot", ()),
    ("dimona", "דימונה", (34.98, 31.02, 35.08, 31.10), "complot", ()),
    ("betar-illit", "ביתר עילית", (35.09, 31.68, 35.14, 31.72), "complot", ()),
    ("bat-yam", "בת ים", (34.72, 31.99, 34.78, 32.04), "complot", ()),
    ("eilat", "אילת", (34.87, 29.48, 35.00, 29.62), "complot", ()),
    ("rishon-lezion", "ראשון לציון", (34.70, 31.92, 34.86, 32.02), "complot", ()),
    ("herzliya", "הרצליה", (34.77, 32.14, 34.88, 32.21), "complot", ("handasa.herzliya.muni.il",)),
    ("rehovot", "רחובות", (34.76, 31.86, 34.85, 31.93), "complot", ("rechovot.complot.co.il",)),
    ("akko", "עכו", (35.05, 32.89, 35.12, 32.96), "bartech", ()),
    ("kfar-saba", "כפר סבא", (34.87, 32.15, 34.96, 32.21), "complot", ()),
    ("givat-shmuel", "גבעת שמואל", (34.83, 32.06, 34.87, 32.10), "bartech", ()),
    ("ganei-tikva", "גני תקווה", (34.85, 32.04, 34.90, 32.08), "complot", ("handasa.ganeytikva.org.il",)),
    ("yehud", "יהוד-מונוסון", (34.86, 32.01, 34.93, 32.05), "bartech", ()),
    ("ashdod", "אשדוד", (34.59, 31.74, 34.72, 31.86), "complot", ()),
    ("nahariya", "נהריה", (35.07, 32.97, 35.13, 33.05), "complot", ("www.nahariya.muni.il",)),
    ("raanana", "רעננה", (34.83, 32.16, 34.90, 32.21), "complot", ("www.raanana.muni.il",)),
    ("ramat-hasharon", "רמת השרון", (34.81, 32.11, 34.87, 32.16), "complot", ("www.ramat-hasharon.muni.il",)),
)
CITIES |= {k: City(name, (f"il-{k}-",), box, f"ארכיון הוועדה המקומית לתכנון ובנייה {name}", name, system, hosts)
           for k, name, box, system, hosts in _TOWNS}
#: Also towns of single buildings, but their planning committees serve several towns and have names of their own.
CITIES["binyamina"] = City("בנימינה-גבעת עדה", ("il-binyamina-",), (34.90, 32.48, 35.04, 32.56),
                           "ארכיון הוועדה לתכנון ובנייה יישובי הברון",
                           "יישובי הברון", "complot", ("www.vaada-habaron.org.il",))
CITIES["merav"] = City("מירב", ("il-merav-",), (35.39, 32.43, 35.45, 32.48),
                       "ארכיון הוועדה המקומית לתכנון ובנייה עמק המעיינות",
                       "עמק המעיינות", "bartech")
CITIES["neta"] = City("נטע", ("il-neta-",), (34.89, 31.45, 34.96, 31.50),
                      "ארכיון הוועדה המקומית לתכנון ובנייה לכיש",
                      "לכיש", "bartech", ("www.vaada-lachish.co.il",))
#: The area of one planning committee, like the Western Negev: its settlements are in PLACES.
CITIES["golan"] = City("הגולן", ("il-alonei-habashan-", "il-hermon-"), (35.60, 32.68, 35.93, 33.36),
                       "ארכיון הוועדה לתכנון ובנייה גולן",
                       "גולן", "bartech")
CITIES["etzba-hagalil"] = City("אצבע הגליל", ("il-metula-",), (35.49, 32.93, 35.66, 33.30),
                               "ארכיון הוועדה המקומית לתכנון ובנייה אצבע הגליל",
                               "אצבע הגליל", "bartech")

#: Bridges and interchanges read from statutory plans (mavat), not from a building file. One row here is
#: one district's planning committee; its interchanges are in PLACES.
CITIES["bridges-center"] = City("גשרים ומחלפים במחוז מרכז", ("br-420-", "br-413-"), (34.60, 31.75, 35.10, 32.45),
                                "מבא״ת, מינהל התכנון", "מחוזית מרכז", "mavat")


@dataclass(frozen=True)
class Place:
    name: str
    city: str
    prefix: str        # of its model ids


#: The settlements inside a committee's area. Readers look for a settlement, not
#: for a planning committee, so the lists show these; a model is still stored
#: under its committee (``city``), whose archive holds its plans.
PLACES: dict[str, Place] = {
    "beeri": Place("בארי", "negev", "neg-beeri-"),
    "nir-oz": Place("ניר עוז", "negev", "neg-nir-oz-"),
    "kfar-aza": Place("כפר עזה", "negev", "neg-kfar-aza-"),
    "netiv-haasara": Place("נתיב העשרה", "hof-ashkelon", "hof-netiv-haasara-"),
    "zikim": Place("זיקים", "hof-ashkelon", "hof-zikim-"),
    "kerem-shalom": Place("כרם שלום", "negev", "il-kerem-shalom-"),
    "alonei-habashan": Place("אלוני הבשן", "golan", "il-alonei-habashan-"),
    "hermon": Place("אתר החרמון", "golan", "il-hermon-"),
    "metula": Place("מטולה", "etzba-hagalil", "il-metula-"),
    "inba": Place("מחלף ענבה", "bridges-center", "br-420-0517110"),
    "ein-hakore": Place("מחלף עין הקורא", "bridges-center", "br-413-0351288"),
}


def place_of(city: str, model_id: str) -> tuple[str, str]:
    """(id, name) of the settlement a model stands in, else of its city."""
    for k, p in PLACES.items():
        if p.city == city and model_id.startswith(p.prefix):
            return k, p.name
    return city, CITIES[city].name


#: Cities whose models may be published without a plan file, with the reason said.
MAY_MISS_PLAN = {"jerusalem"}


def no_plan(m: dict) -> bool:
    """Built without any plan, and the model itself says where its outline and
    its heights came from, each as [words, https address]. Its ``tik`` is empty,
    which is how the rows that do not carry the body know it."""
    v = m.get("vol")
    return m.get("noplan") == 1 and m.get("tik") == "" and isinstance(v, dict) and all(
        isinstance(s, list) and len(s) == 2 and isinstance(s[0], str) and s[0].strip()
        and len(s[0]) <= 600 and not re.search(r"[<>]", s[0]) and https(s[1])
        for s in (v.get("outline"), v.get("heights")))


def may_miss_plan(city: str, m: dict, why: str | None) -> bool:
    return no_plan(m) or bool(why and city in MAY_MISS_PLAN)

STATUSES = ("draft", "published", "removed")
KINDS = {"basement", "ground", "upper", "roof_room", "roof", "balcony",   # roof: a step of a sloping roof
         "deck", "pier", "abutment"}                                      # of a bridge
#: ext -> (content type, the bytes such a file starts with)
FILE_TYPES = {
    "pdf": ("application/pdf", b"%PDF"),
    "dwfx": ("model/vnd.dwfx+xps", b"PK\x03\x04"),
    "dwf": ("model/vnd.dwf", b"(DWF V"),
    "tif": ("image/tiff", b""),
    "jpg": ("image/jpeg", b"\xff\xd8\xff"),
}
MAX_PLAN_BYTES = 1024 ** 3
MAX_FLOORS = 2000
MAX_POINTS = 60_000
_ID = re.compile(r"^[a-z0-9]+-[a-z0-9.-]{1,56}$")
_SHA = re.compile(r"^[0-9a-f]{64}$")


class BadModel(ValueError):
    """The reason is shown to the uploader."""


def _num(v, lo: float, hi: float) -> bool:
    return (isinstance(v, (int, float)) and not isinstance(v, bool)
            and math.isfinite(v) and lo <= v <= hi)


def _text(v, what: str, limit: int, required: bool = True) -> None:
    if v is None and not required:
        return
    if not isinstance(v, str) or (required and not v.strip()):
        raise BadModel(f"{what}: missing")
    if len(v) > limit or re.search(r"[<>\x00-\x08]", v):
        raise BadModel(f"{what}: too long, or has < or >")


def valid_id(city: str, model_id: str) -> bool:
    c = CITIES.get(city)
    return bool(c and isinstance(model_id, str) and _ID.match(model_id)
                and ".." not in model_id and model_id.startswith(c.prefixes))


def valid_sha(v: str) -> bool:
    return bool(_SHA.match(v or ""))


def check_model(city: str, m: dict) -> None:
    """Raise BadModel unless ``m`` is a model the map can draw, inside its city."""
    c = CITIES.get(city)
    if c is None:
        raise BadModel(f"city must be one of {', '.join(CITIES)}")
    if not isinstance(m, dict):
        raise BadModel("model: not an object")
    if not valid_id(city, m.get("id")):
        raise BadModel(f"id: must start with {' or '.join(c.prefixes)}")
    _text(m.get("name"), "name", 300)
    if m.get("noplan") and not no_plan(m):
        raise BadModel("noplan: tik must be empty, and vol must name the source of the outline and of the heights")
    _text(m.get("tik"), "tik", 40, required=not no_plan(m))
    for k in ("more", "tag", "st"):
        _text(m.get(k), k, 4000, required=False)
    at = m.get("at")
    if (not isinstance(at, list) or len(at) != 2
            or not _num(at[0], c.box[0], c.box[2]) or not _num(at[1], c.box[1], c.box[3])):
        raise BadModel(f"at: not a [lng, lat] point in {c.name}")
    if not _num(m.get("zero"), -450, 2300):      # the Dead Sea shore to the top of Mount Hermon
        raise BadModel("zero: not a height above sea level")
    if m.get("year") is not None and not (isinstance(m["year"], int) and 1800 <= m["year"] <= 2100):
        raise BadModel("year: not a year")
    # over_building_models casts it to a number: one bad value would break that view for everyone.
    if m.get("floors") is not None and not _num(m["floors"], 0, 200):
        raise BadModel("floors: not a number of floors")
    floors = m.get("f")
    if not isinstance(floors, list) or not 1 <= len(floors) <= MAX_FLOORS:
        raise BadModel("f: no floors, or too many")
    points = 0
    for i, f in enumerate(floors):
        if not isinstance(f, dict) or f.get("k") not in KINDS:
            raise BadModel(f"f[{i}]: unknown kind")
        if not _num(f.get("b"), -100, 400) or not _num(f.get("t"), -100, 400):
            raise BadModel(f"f[{i}]: heights out of range")
        if f["t"] <= f["b"]:
            raise BadModel(f"f[{i}]: its top ({f['t']}) is not above its base ({f['b']})")
        rings = f.get("r")
        if not isinstance(rings, list) or not rings:
            raise BadModel(f"f[{i}]: no outline")
        for r in rings:
            if not isinstance(r, list) or len(r) < 3:
                raise BadModel(f"f[{i}]: an outline needs 3 points")
            points += len(r)
            for p in r:
                if not isinstance(p, list) or len(p) != 2 or not all(_num(v, -1000, 1000) for v in p):
                    raise BadModel(f"f[{i}]: a point is not [x, y] in metres")
    if points > MAX_POINTS:
        raise BadModel("f: too many points")
    if all(f["k"] in ("balcony", "basement") for f in floors):
        raise BadModel("f: only basements and balconies")


def https(url: str | None) -> bool:
    return bool(url and re.match(r"^https://[^\s<>\"']+$", url) and len(url) <= 600)


def source_url(city: str, m: dict) -> str | None:
    """The building file's page in the official archive."""
    if m.get("url"):
        return m["url"] if https(m["url"]) else None
    if city == "jerusalem":
        return ("https://ykpubdata.jerusalem.muni.il/#/Details?TikNum="
                f"{m['tik']}&SystemCode=26400046&Page=ArchivInfo")
    return None


PLAN_NOTE = "מודל נפח לפי תוכנית הבניין, לא מדידה של מה שנבנה. ייתכנו טעויות."
BRIDGE_NOTE = "מודל נפח לפי תוכנית הגשר, לא מדידה של מה שנבנה. ייתכנו טעויות."


def is_bridge(m: dict) -> bool:
    """A bridge: short pieces of its deck one after the other, each ``[left start, left end, right end,
    right start]`` with the height of the underside and of the top, on piers."""
    return any(f["k"] == "deck" for f in m["f"])


def model_note(m: dict) -> str:
    """What the page says of the model. Kept in ``missing_plan`` when there is no plan."""
    if no_plan(m):
        return ("המודל לא נבנה לפי תוכנית. מתאר הבניין: " + m["vol"]["outline"][0].strip(". ")
                + ". הגובה: " + m["vol"]["heights"][0].strip(". ") + ". זו הערכה, וייתכנו טעויות.")
    if is_bridge(m):
        return " ".join(filter(None, (BRIDGE_NOTE, (m.get("more") or "").strip())))
    return PLAN_NOTE


def object_key(sha256: str, ext: str) -> str:
    """By content, so the same file is stored once. Never under ``datasets/``:
    the workers' upload routes can write only there."""
    return f"building-plans/{sha256[:2]}/{sha256}.{ext}"


def plan_filename(tik: str, doc_no: str | None, ext: str) -> str:
    return re.sub(r"[^\w.\-]+", "-", f"{tik}{'_' + doc_no if doc_no else ''}").strip("-") + f".{ext}"


# ── on the map ───────────────────────────────────────────────────────────────

KIND_NAMES = {"basement": "מרתף", "ground": "קומת קרקע", "upper": "קומה",
              "roof_room": "גג", "roof": "גג משופע", "balcony": "מרפסת",
              "deck": "מיסעת הגשר", "pier": "עמוד", "abutment": "קצה הגשר"}
MAX_PRINTS = 200
MAX_PRINTS_BRIDGE = 800        # every piece of a deck counts, or the bridge would end in the middle


def _area(r: list) -> float:
    return sum(p[0] * q[1] - q[0] * p[1] for p, q in zip(r, r[1:] + r[:1])) / 2


def _lnglat(m: dict, p: list) -> list[float]:
    """Metres east and north of the model's point, as WGS84."""
    lng, lat = m["at"]
    return [round(lng + p[0] / (111320 * math.cos(math.radians(lat))), 7), round(lat + p[1] / 110900, 7)]


def _closed(m: dict, ring: list, ccw: bool) -> list:
    r = ring if (_area(ring) > 0) == ccw else ring[::-1]
    out = [_lnglat(m, p) for p in r]
    return out if out[0] == out[-1] else [*out, out[0]]


def footprint(m: dict) -> list:
    """The outer outlines of what stands above the ground, each once, the largest
    first. Balconies and buried floors do not say which parcel a building is on."""
    bridge = is_bridge(m)
    use = ([f for f in m["f"] if f["k"] == "deck"] if bridge else
           [f for f in m["f"] if f["t"] > 0 and f["k"] != "balcony"] or m["f"])
    seen, out = set(), []
    for f in sorted(use, key=lambda f: -abs(_area(f["r"][0]))):
        key = frozenset((round(p[0], 1), round(p[1], 1)) for p in f["r"][0])
        if key not in seen and abs(_area(f["r"][0])) > 0.5:
            seen.add(key)
            out.append(_closed(m, f["r"][0], True))
    return out[:MAX_PRINTS_BRIDGE if bridge else MAX_PRINTS]


def footprint_wkt(prints: list) -> str:
    return "GEOMETRYCOLLECTION(" + ", ".join(
        "POLYGON((" + ", ".join(f"{x} {y}" for x, y in r) + "))" for r in prints) + ")" \
        if prints else "GEOMETRYCOLLECTION EMPTY"


def inside(prints: list | None, lng: float, lat: float) -> bool:
    for r in prints or []:
        hit = False
        for (x1, y1), (x2, y2) in zip(r, r[1:]):
            if (y1 > lat) != (y2 > lat) and lng < (x2 - x1) * (lat - y1) / (y2 - y1) + x1:
                hit = not hit
        if hit:
            return True
    return False


def geojson(m: dict, source: str) -> dict:
    """The floors as WGS84 polygons, heights in metres from the plan's 0.00."""
    return {
        "type": "FeatureCollection", "name": m["name"], "source": source,
        "note": model_note(m),
        "features": [{
            "type": "Feature",
            "properties": {"id": m["id"], "name": m["name"], "tik": m["tik"],
                           "floor": KIND_NAMES.get(f["k"], f["k"]), "base_m": f["b"], "top_m": f["t"],
                           "zero_above_sea_m": m["zero"]},
            "geometry": {"type": "Polygon",
                         "coordinates": [_closed(m, r, i == 0) for i, r in enumerate(f["r"])]},
        } for f in m["f"]],
    }


def plan_view(p, link) -> dict:
    """A plan file (BuildingPlan) as one model (its BuildingModelPlan, or None) uses it."""
    return {
        "id": str(p.id), "tik": p.tik, "doc_no": p.doc_no, "name": p.name,
        "doc_date": p.doc_date, "ext": p.ext, "pages": p.pages, "size": p.size,
        "sha256": p.sha256, "source_url": p.source_url,
        "used_pages": link and link.pages, "role": link and link.role,
        "download_url": f"/api/building-models/plans/{p.id}/download",
    }
