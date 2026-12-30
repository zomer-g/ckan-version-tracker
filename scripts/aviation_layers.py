"""Build data/aviation from the AIP extraction (govil-scraper PR 50's output).

    python scripts/aviation_layers.py <folder with the *.geojson and counts.json>

Keeps what the page shows. Coordinates are rounded to about a metre, and nature
reserves are thinned to 10 metres, so these files are for display: the source
document is linked from every record. No record was approved by a person; each
one carries how it was checked.
"""
import json
import math
import sys
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "data" / "aviation"
KEEP = ("designator", "name", "kind", "limits_note", "activity_hours", "season", "applies_to",
        "exceptions", "coordination", "effective_from", "amendment",
        "source_title", "source_page", "source_url", "review_reasons")
THIN_M = {"nature_areas": 10.0}
STATUS = {"תואם": "matched", "סתירה": "review", "לא נבדק מול מקור נוסף": "unchecked"}
# Shapes that cross themselves, which the extraction did not flag.
CROSSED = {"aip-il:LLP2077", "aip-il:ctr:CTR-LLHZ-הרצליה"}
CROSSED_NOTE = "הצורה שבמקור חוצה את עצמה"
FROM_PAGE = "הגובה נקרא מהעמוד עצמו, כי בטקסט של הקובץ הוא משובש"
# Heights the extraction read wrongly, read again from the page itself: (what it says now, what to change).
READ_AGAIN = {
    "aip-il:helipad:LLHD-2": ({"elevation": "2,088 רגל מעל פני הים"}, {"elevation": "2,379 רגל מעל פני הים"}),
    "aip-il:airfield:LLKZ": ({"limits_note": "גובה פני השטח: כ - 099 רגל מ עפ\"י."},
                             {"limits_note": None, "elevation": "כ-900 רגל מעל פני הים",
                              "review_reasons": FROM_PAGE}),
    "aip-il:airfield:LLMZ": ({"limits_note": "גובה פני השטח: 233 1 (-) רגל מתחת לפני הים.)( הערה:"},
                             {"limits_note": None, "elevation": "1,233 רגל מתחת לפני הים", "review_reasons": FROM_PAGE}),
    "aip-il:airfield:LLEY": ({"limits_note": "גובה פני השטח: 177 (- רגל ( מתחת לפני הים.))"},
                             {"limits_note": None, "elevation": "177 רגל מתחת לפני הים", "review_reasons": FROM_PAGE}),
}


def read_again(key: str, q: dict) -> None:
    """Put the page's own height in a record, unless the extraction no longer says the wrong one."""
    wrong, right = READ_AGAIN.get(key, ({}, {}))
    if any(q.get(k) != v for k, v in wrong.items()):
        print(f"{key}: the extraction changed, check READ_AGAIN", file=sys.stderr)
        return
    q.update(right)
    for k in [k for k, v in q.items() if v is None]:
        del q[k]


# A single height that is not the floor of an area: a field's elevation, a route's altitude.
SINGLE = {"airfields": "elevation", "helipads": "elevation",
          "cvfr_routes": "altitude", "light_aviation_routes": "altitude"}


def limit(value, unit, ref) -> str:
    if ref == "UNL":
        return "ללא הגבלת גובה"
    if value in (None, ""):
        return ""
    if unit == "FL":
        return f"FL{value}"
    if str(value) == "0":
        return {"AMSL": "פני הים", "GND/MSL": "פני הקרקע או הים"}.get(ref, "פני הקרקע")
    where = {"AMSL": "מעל פני הים", "AGL": "מעל הקרקע", "GND": "מעל הקרקע"}.get(ref, ref or "")
    return f"{int(float(value)):,} רגל {where}".strip()


def metres(value, unit, ref) -> tuple[float | None, str]:
    """The same limit for a map to draw: a number, and what it is measured from.

    ``ground``: above the terrain under it. ``surface``: the ground or the sea.
    ``pressure``: a flight level turned to metres of pressure altitude, which is
    not a fixed height. ``unlimited``: no number, a map picks its own ceiling.
    """
    if ref == "UNL":
        return None, "unlimited"
    if unit == "FL":
        return round(value * 100 * 0.3048, 1), "pressure"
    if unit != "ft":
        raise ValueError(f"unknown unit {unit!r}")
    return round(value * 0.3048, 1), {"AMSL": "amsl", "AGL": "ground", "GND": "ground",
                                      "GND/MSL": "surface"}[ref]


def thin(ring, tol):
    """Douglas-Peucker on a closed ring; a ring that would collapse is kept."""
    k = 111320 * math.cos(math.radians(ring[0][1]))
    pts = [(p[0] * k, p[1] * 110950) for p in ring]
    far = max(range(len(pts)), key=lambda i: math.dist(pts[0], pts[i]))
    keep, stack = {0, far, len(pts) - 1}, [(0, far), (far, len(pts) - 1)]
    while stack:
        a, b = stack.pop()
        (ax, ay), (bx, by) = pts[a], pts[b]
        dx, dy = bx - ax, by - ay
        size, best, at = dx * dx + dy * dy, tol, None
        for i in range(a + 1, b):
            px, py = pts[i]
            t = max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / size)) if size else 0.0
            d = math.hypot(px - ax - t * dx, py - ay - t * dy)
            if d > best:
                best, at = d, i
        if at is not None:
            keep.add(at)
            stack += [(a, at), (at, b)]
    out = [ring[i] for i in sorted(keep)]
    return out if len(out) >= 4 else ring


def coords(c, tol, closed):
    if isinstance(c[0], (int, float)):
        return [round(c[0], 5), round(c[1], 5)]
    if tol and closed and isinstance(c[0][0], (int, float)):
        c = thin(c, tol)
    return [coords(x, tol, closed) for x in c]


def build(src: Path) -> list[dict]:
    OUT.mkdir(parents=True, exist_ok=True)
    index = []
    for t in json.loads((src / "counts.json").read_text(encoding="utf-8"))["tables"]:
        name = t["table"]
        if name == "history":
            continue
        rows, count = [], {"matched": 0, "review": 0, "unchecked": 0}
        for f in json.loads((src / f"{name}.geojson").read_text(encoding="utf-8"))["features"]:
            p, g = f["properties"], f["geometry"]
            q = {k: p[k] for k in KEEP if p.get(k) not in (None, "")}
            q["status"] = "review" if p["needs_review"] else STATUS[p["check_result"]]
            if p["id"] in CROSSED:
                q["status"] = "review"
                q["review_reasons"] = "; ".join(x for x in (q.get("review_reasons"), CROSSED_NOTE) if x)
            for side in ("lower", "upper"):
                raw = [p[f"{side}_{x}"] for x in ("value", "unit", "ref")]
                text = limit(*raw)
                if text:
                    q[side] = text
                    number, q[f"{side}_ref"] = metres(*raw)
                    if number is not None:
                        q[f"{side}_m"] = number
            if name in SINGLE and "lower" in q and "upper" not in q:
                q[SINGLE[name]] = q.pop("lower")
                del q["lower_m"], q["lower_ref"]
                q.pop("limits_note", None)  # the same height, as the page's text had it
            read_again(p["id"], q)
            count[q["status"]] += 1
            rows.append({"type": "Feature", "id": p["id"], "properties": q, "geometry": g and {
                "type": g["type"],
                "coordinates": coords(g["coordinates"], THIN_M.get(name), "Polygon" in g["type"])}})
        (OUT / f"{name}.geojson").write_text(json.dumps(
            {"type": "FeatureCollection", "features": rows},
            ensure_ascii=False, separators=(",", ":")), encoding="utf-8", newline="\n")
        index.append({"key": name, "title": t["title"], "records": len(rows),
                      "shapes": sum(bool(r["geometry"]) for r in rows), **count})
    (OUT / "index.json").write_text(json.dumps(
        {"edition": "2/26", "effective_from": "2026-11-26", "extracted": "2026-12-28",
         "layers": index}, ensure_ascii=False, indent=1) + "\n", encoding="utf-8", newline="\n")
    return index


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    for x in build(Path(sys.argv[1])):
        print(x)
