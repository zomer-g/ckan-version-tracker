"""The catalogue of the building models: fixed categories that a list is filtered by.

Every category is a column of ``building_models`` holding a key of ``FACETS``, ``unknown``
when the data does not tell. ``derive`` finds the values from the model itself, always the
same way; an uploader who knows better states them, and what is stated wins, also when the
rules change.

Rules never guess. A word in a building's name counts, a missing word does not: "מבנה,
קיבוץ בארי" has an unknown use. A model with no plan says nothing of whether the building
has a permit, and no label here may say it does.

To change a rule: change it and raise ``RULES``. The scheduler fills every row again
(``building_model_filters.backfill``), and that is also how rows older than the catalogue
got theirs. No database here: the upload script uses these rules too.
"""
import re
from urllib.parse import urlparse

from app.services import building_models as B
from app.services.building_model_sketch import sketch
from app.services.hebrew_search import keys, tokens

RULES = 4          # 2: the small shape of the cards' pictures; 3: facts; 4: bridges
UNKNOWN = "unknown"
_UNKNOWN = {UNKNOWN: "לא ידוע"}

#: category -> (its Hebrew name, {value: Hebrew label}), in the order they are shown.
FACETS: dict[str, tuple[str, dict[str, str]]] = {
    "basis": ("על מה המודל מבוסס", {
        "permit_plan": "תוכנית מתיק הבניין",
        "mavat_plan": "תוכנית ממבא״ת",
        "plan_and_map": "תוכנית ומפה יחד",
        "no_plan": "לא לפי תוכנית היתר", **_UNKNOWN}),
    "place": ("עיר או יישוב", {k: v.name for k, v in {**B.CITIES, **B.PLACES}.items()}),
    "committee": ("ועדת תכנון", {k: c.committee for k, c in B.CITIES.items()}),
    "system": ("מערכת הארכיון", {
        "complot": "קומפלוט",
        "bartech": "בר טכנולוגיה",
        "own": "מערכת של העירייה",
        "mavat": "מבא״ת, מינהל התכנון",
        "none": "לא מארכיון", **_UNKNOWN}),
    "use": ("שימוש הבניין", {
        "home": "מגורים",
        "education": "חינוך והשכלה",
        "religion": "דת",
        "health": "בריאות ורווחה",
        "culture": "תרבות, קהילה וספורט",
        "office_trade": "משרדים ומסחר",
        "hotel": "מלונאות ואירוח",
        "industry": "תעשייה ואחסון",
        "farm": "חקלאות",
        "government": "רשויות, משפט וחירום",
        "transport": "תחבורה ותשתיות",
        "bridge": "גשרים ומחלפים",
        "shelter": "מקלט או מרחב מוגן", **_UNKNOWN}),
    "permit": ("מצב ההיתר לפי התיק", {
        "issued": "הופק או הוצא היתר",
        "draft": "הוכנה טיוטת היתר",
        "in_process": "בהליך, עוד לא הופק היתר",
        "closed": "הבקשה נסגרה",
        "not_a_request": "תוכנית, לא בקשה להיתר", **_UNKNOWN}),
    "period": ("שנת התיק או התוכנית", {
        "to_1969": "עד 1969", "1970s": "שנות ה-70", "1980s": "שנות ה-80", "1990s": "שנות ה-90",
        "2000s": "2000 עד 2009", "2010s": "2010 עד 2019", "from_2020": "2020 והלאה", **_UNKNOWN}),
    "storeys": ("קומות מעל הקרקע", {
        "1": "קומה אחת", "2": "2 קומות", "3_5": "3 עד 5 קומות", "6_10": "6 עד 10 קומות",
        "11_20": "11 עד 20 קומות", "from_21": "21 קומות ויותר", **_UNKNOWN}),
    "plan_file": ("קובץ התוכנית", {
        "attached": "תוכנית להורדה", "not_attached": "קובץ התוכנית לא מצורף",
        "no_plan": "אין תוכנית שלפיה נבנה", **_UNKNOWN}),
}
#: What an uploader may state. The others follow from the upload itself.
STATED = ("basis", "system", "use", "permit", "period", "storeys")


# ── the rules ────────────────────────────────────────────────────────────────

_HOSTS = (("complot.co.il", "complot"), ("bartech-net.co.il", "bartech"), ("mavat.iplan.gov.il", "mavat"))


def _system(city: str, m: dict) -> str:
    """Whose system the plan came from, by its address."""
    host = (urlparse(m.get("url") or "").hostname or "").lower()
    for h, v in _HOSTS:
        if host == h or host.endswith("." + h):
            return v
    c = B.CITIES[city]
    return c.system if host in c.hosts or not host else UNKNOWN


def _basis(system: str, m: dict) -> str:
    if B.no_plan(m):
        return "no_plan"
    if m.get("vol"):               # a plan gave one of them and a map the other
        return "plan_and_map"
    return {"mavat": "mavat_plan", UNKNOWN: UNKNOWN}.get(system, "permit_plan")


#: How the state of the request starts, as Jerusalem's archive words it (``st``).
_STATES = (("הופק", "issued"), ("הוכנה טיוטת היתר", "draft"), ("הבקשה נסגרה", "closed"),
           ("נדונה", "in_process"), ("אושר ע\"י מהנדס העיר", "in_process"), ("התקבל תיק ורוד", "in_process"),
           ("הפקדה להתנגדויות", "in_process"), ("תום תקופת פרסום", "in_process"),
           ("הגשה מקוונת הושלמה", "in_process"))

#: Words of a name that tell the use of a building; ו, ה, ב, ל may be attached before them.
_USES = {
    "home": "מגורים|מגורי|דירות|דו משפחתי|שורת בתים|בתים בשורה|בתים צמודים|בתים טוריים|בתים מדורגים|רמות פולין",
    "education": "בית ספר|בית הספר|בתי ספר|בתי הספר|גן ילדים|גן הילדים|גני ילדים|גני הילדים|מעון יום|מעון ילדים"
                 "|תינוקיה|בית ילדים|תיכון|אוניברסיטה|אוניברסיטת|פקולטה|מכללה|מכללת|טכניון|כיתות|כיתת לימוד"
                 "|תלמוד תורה|ישיבה|ישיבת|סמינר|אולפנה|אולפנת|בצלאל|מעונות הסטודנטים|מעון סטודנטים"
                 "|כפר הסטודנטים|בית הסטודנט|קמפוס|אקדמיה למוזיקה|מדרשה לבנות",
    "religion": "בית כנסת|בית הכנסת|בתי כנסת|מקווה|מקוואות|כנסייה|כנסיית|מסגד|מנזר|בית מדרש|בית המדרש",
    "health": "בית חולים|בית החולים|מרפאה|מרפאות|מרפאת|מרכז רפואי|מרכז הרפואי|הדסה עין כרם|שערי צדק|טיפת חלב"
              "|בית אבות|מרכז יום לקשיש|מרכז יום לקשישים|לשכת הרווחה",
    "culture": "מתנ״ס|מרכז קהילתי|מרכז הקהילתי|מוזיאון|יד ושם|תיאטרון|היכל התרבות|בית התרבות|בית העם|אולם ספורט"
               "|אולם הספורט|אולם ההתעמלות|אולם התעמלות|היכל הספורט|מרכז הספורט|אצטדיון|בריכת שחייה|בריכת השחייה"
               "|ספרייה|ספריית|מועדון|מועדון נוער|מבנה נוער|מרכז מבקרים|מרכז המבקרים|אודיטוריום|סינמה סיטי"
               "|סינמטק|משכן לאמנויות|חדר האוכל|קאנטרי קלאב|היכל הפיס|היכל מנורה|בנייני האומה|מרכז הקונגרסים",
    "office_trade": "משרדים|משרדי|מסחר|מסחרי|חנויות|קניון|צרכנייה|סופרמרקט|מזכירות|בית קפה|בתי קפה|בית הקפה",
    "hotel": "מלון|בית הארחה|בית ההארחה|אכסניה|אכסניית",
    "industry": "תעשייה|מפעל|מלאכה|מחסן|מחסני|מחסנים|מוסך|דפוס בארי|מאפיית|טחנת קמח",
    "farm": "לול|רפת|חממה|חממות|מתבן|בית אריזה|מכון חליבה|סככה חקלאית",
    "government": "עיריית|קריית הממשלה|קריה המחוזית|בית משפט|בית המשפט|בתי המשפט|משטרה|משטרת|כיבוי אש|מגן דוד אדום"
                  "|משרד הפנים|משרד החוץ|משרד ראש הממשלה|משרד החינוך|משרדי הממשלה|חברי הכנסת|הוועדות בכנסת|מבקר המדינה|מס הכנסה|ביטוח לאומי|בנק ישראל",
    "bridge": "גשר הרכבת|גשר המיתרים|גשר הולכי הרגל",          # never the word alone: a theatre is called גשר
    "transport": "גשר הרכבת|תחנת רכבת|תחנת הרכבת|תחנה המרכזית|תחנת הרכבל|תחנה הראשונה|רכבת הקלה|גשר המיתרים|גשר הולכי הרגל|חניון|חניה|גנרטור|מכון חשמל"
                 "|חברת החשמל|תחנת הדלק",
    "shelter": "מקלט|ממ״ד|מרחב מוגן",
}


#: Names whose words say something else: a hotel, a cable car stop, a botanic garden's greenhouses.
_PROPER = (("מלון תיאטרון", "מלון"), ("הרכבל טכניון", "הרכבל"), ("והחממה, אוניברסיטת", ", אוניברסיטת"),
           ("והחממות, הגן הבוטני", ""), ("לגן הבוטני והחממות", ""))


def _plain(s: str) -> str:
    return " ".join(tokens(re.sub(r"[-־–]", " ", s)))


_USE = {use: re.compile(r"(?<!\S)(?:ו?[הבל]?)(?:" + "|".join(_plain(w) for w in v.split("|")) + r")(?!\S)")
        for use, v in _USES.items()}


def _uses(name: str) -> list[str]:
    """What the name says the building is. Its first part names the building; the later ones
    are mostly an address, so they count only when that says nothing and they hold no number."""
    for proper, said in _PROPER:
        name = name.replace(proper, said)
    first, *rest = re.split(r"[,،:(]", name)
    for part in (first, " , ".join(p for p in rest if not re.search(r"\d|רחוב|דרך|אזור|שדרות", p))):
        text = re.split(r"\sליד\s", part)[0]             # "next to" names another building
        text = " , ".join(_plain(p) for p in text.split(","))
        hit = [use for use, words in _USE.items() if words.search(text)]
        if hit:
            return hit
    return [UNKNOWN]


def _band(n, bands: tuple[tuple[int, str], ...], last: str) -> str:
    return next((v for top, v in bands if n <= top), last)


def derive(city: str, m: dict) -> dict[str, str | list[str]]:
    """The categories the model itself tells: the same model, always the same answer."""
    system = _system(city, m)
    basis = _basis(system, m)
    st = (m.get("st") or "").strip()
    year, floors = m.get("year"), m.get("floors")
    return {
        "basis": basis,
        "system": "none" if basis == "no_plan" else system,
        "use": _uses(m["name"]),
        "permit": "not_a_request" if basis == "mavat_plan" else
                  next((v for start, v in _STATES if st.startswith(start)), UNKNOWN),
        "period": UNKNOWN if not year else _band(year, (
            (1969, "to_1969"), (1979, "1970s"), (1989, "1980s"), (1999, "1990s"), (2009, "2000s"),
            (2019, "2010s")), "from_2020"),
        # 0 is written for a bridge, a stadium or a shed, where storeys mean nothing.
        "storeys": UNKNOWN if not floors else _band(floors, (
            (1, "1"), (2, "2"), (5, "3_5"), (10, "6_10"), (20, "11_20")), "from_21"),
    }


def check_stated(m: dict, stated: dict) -> dict:
    """What the uploader states, or BadModel with the values that are allowed."""
    out = {}
    for k, v in stated.items():
        if k not in STATED:
            raise B.BadModel(f"catalog.{k}: not one of {', '.join(STATED)}")
        if v is None:                                    # left to the rules
            continue
        vs = v if isinstance(v, list) and k == "use" else [v]
        if not vs or any(not isinstance(x, str) or x not in FACETS[k][1] for x in vs):
            raise B.BadModel(f"catalog.{k}: must be one of {', '.join(FACETS[k][1])}")
        if len(vs) > 1 and UNKNOWN in vs:
            raise B.BadModel(f"catalog.{k}: unknown does not go with another value")
        out[k] = sorted(set(vs), key=list(FACETS[k][1]).index) if k == "use" else v
    if "basis" in out and (out["basis"] == "no_plan") != B.no_plan(m):
        raise B.BadModel("catalog.basis: no_plan goes with a model that has noplan: 1, and only with it")
    return out


def _search_text(city: str, place: str, m: dict, system: str) -> str:
    """Every word the model is found by, and the bare forms of each (hebrew_search.keys)."""
    tiks = [t for t in (m.get("tik"), m.get("tik2")) if isinstance(t, str) and t]
    words = tokens(" ".join([m["name"], *tiks, FACETS["place"][1][place], B.CITIES[city].name,
                             B.CITIES[city].committee, "" if system in ("none", UNKNOWN) else FACETS["system"][1][system]]))
    for t in tiks:                                       # the file's number typed with no zeros or signs
        words += [re.sub(r"\D", "", t), re.sub(r"\D", "", t).lstrip("0")]
        words += [w.lstrip("0") for w in tokens(t)]
    out = dict.fromkeys(w for w in words if w)
    for w in list(out):
        out.update(dict.fromkeys(sorted(keys(w))))
    text = " "
    for w in out:
        if len(text) + len(w) < 1999:
            text += w + " "
    return text


#: How a building was put on the map (the model's ``place``), and what its ``era`` says.
LOCATED = {"grid": "לפי רשת הקואורדינטות שבתוכנית", "gis": "לפי מתאר הבניין במפת הוועדה המקומית",
           "parcel": "לפי גבולות החלקה", "osm": "הותאם למתאר הבניין ב-OpenStreetMap", "hand": "סומן ידנית, משוער"}
ERAS = {"oct7": "עמד ב-7.10.2023", "later": "נבנה אחרי 7.10.2023"}


def _number(v) -> float | None:
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) else None


def _said(v) -> str | None:
    return " ".join(v.split()) or None if isinstance(v, str) else None


def height(m: dict) -> float | None:
    """The model's height as the map's card and the model's page give it: from the plan's 0.00, or
    from the lowest part when all of it is higher. With no plan 0.00 is the ground, so a roof on
    posts is as high as its top. None for a building that is wholly under its 0.00."""
    low = 0 if B.no_plan(m) else max(0, min(f["b"] for f in m["f"]))
    h = round(max(f["t"] for f in m["f"]) - low, 2)
    return h if h > 0 else None


def facts(city: str, m: dict, v: dict) -> dict:
    """What the console's table shows of a model beyond its columns (view ``over_building_models``):
    the words of its categories, and what the model holds only inside its body. ``v`` is what
    ``values`` found. What is not known is left out."""
    label = lambda facet, k: None if k in (None, UNKNOWN) else FACETS[facet][1][k]  # noqa: E731
    kinds = {f["k"] for f in m["f"]}
    area, vol = m.get("area"), m.get("vol") if isinstance(m.get("vol"), dict) else {}
    source = lambda k: _said(vol[k][0]) if isinstance(vol.get(k), list) and vol[k] else None  # noqa: E731
    out = {
        "place_name": label("place", v["place"]), "city_name": B.CITIES[city].name,
        "archive_name": None if v["basis"] == "no_plan" else B.CITIES[city].archive,
        "basis_name": label("basis", v["basis"]), "system_name": label("system", v["system"]),
        "use_names": "; ".join(filter(None, (label("use", u) for u in v["uses"].split()))) or None,
        "permit_name": label("permit", v["permit"]), "request_status": _said(m.get("st")),
        "height_m": height(m), "top_above_sea_m": round(m["zero"] + max(f["t"] for f in m["f"]), 2),
        "zero_estimated": bool(m.get("zest")),
        "has_basement": "basement" in kinds or bool(m.get("below")), "sloped_roof": "roof" in kinds,
        "area_m2": _number(area[0]) if isinstance(area, list) and area else None, "parts": len(m["f"]),
        "located_by": LOCATED.get(m.get("place")), "location_accuracy_m": _number(m.get("place_m")),
        "era_name": ERAS.get(m.get("era")), "second_tik": _said(m.get("tik2")),
        "outline_source": source("outline"), "height_source": source("heights"),
        "note": ". ".join(t.rstrip(".") for t in (_said(m.get("tag")), _said(m.get("more"))) if t) or None,
    }
    return {k: x for k, x in out.items() if x is not None}


def values(city: str, m: dict, plans: int, stated: dict | None) -> dict:
    """The catalogue's columns for one row of ``building_models``."""
    v = {**derive(city, m), **(stated or {})}
    use = v.pop("use")
    place = B.place_of(city, m["id"])[0]
    v |= {"uses": f" {' '.join([use] if isinstance(use, str) else use)} ", "place": place}
    return {
        **v, "facts": facts(city, m, v),
        "plan_file": "attached" if plans else "no_plan" if v["basis"] == "no_plan" else "not_attached",
        "search": _search_text(city, place, m, v["system"]), "stated": stated or None, "catalog_rules": RULES,
        "sketch": sketch(m),
    }
