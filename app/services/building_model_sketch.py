"""A building model made small: what the list's cards draw as a little picture.

The page draws it with its own drawing code (frontend/src/utils/buildingModelDraw.ts), so the
server needs no image library and keeps no picture files. It is filled with the catalogue's
columns (building_model_catalog.values): change what comes out here and raise its ``RULES``.

``{"u": metres in one unit, "f": [[kind, base, top, storeys, [[x, y, x, y, ...], ...]], ...]}``,
whole numbers of units. Equal storeys on top of each other are one entry. Basements and details
smaller than about a pixel of the card are left out, and of a building of hundreds of parts the
smallest ones.
"""
import math

KINDS = ("basement", "ground", "upper", "roof_room", "roof", "balcony", "deck", "pier", "abutment")
MAX_POINTS = 2000
BRIDGE_REACH = 130             # metres of a bridge to each side, in its picture
UNITS = 400                    # the building's largest side, in units


def _thin(r: list, tol: float) -> list:
    """Douglas-Peucker on a closed ring, cut at its two far points."""
    n = len(r)
    if n < 5:
        return r
    far = max(range(n), key=lambda i: math.dist(r[0], r[i]))
    keep, todo = {0, far}, [(0, far), (far, n)]
    while todo:
        i, j = todo.pop()
        a, b = r[i], r[j % n]
        dx, dy = b[0] - a[0], b[1] - a[1]
        d, at = math.hypot(dx, dy), None
        worst = tol
        for k in range(i + 1, j):
            x, y = r[k][0] - a[0], r[k][1] - a[1]
            off = abs(dx * y - dy * x) / d if d else math.hypot(x, y)
            if off > worst:
                worst, at = off, k
        if at is not None:
            keep.add(at)
            todo += [(i, at), (at, j)]
    return [r[i] for i in sorted(keep)]


def _area(r: list) -> float:
    return abs(sum(p[0] * q[1] - q[0] * p[1] for p, q in zip(r, r[1:] + r[:1]))) / 2


def _bridge(m: dict) -> list:
    """A whole bridge is a thread in a small picture, so the picture shows the stretch of it among its piers."""
    mid = lambda f: [sum(p[i] for p in f["r"][0]) / len(f["r"][0]) for i in (0, 1)]  # noqa: E731
    deck = [f for f in m["f"] if f["k"] == "deck"]
    on = [mid(f) for f in m["f"] if f["k"] == "pier"] or [mid(f) for f in deck]
    heart = [sum(p[i] for p in on) / len(on) for i in (0, 1)]
    at = min(map(mid, deck), key=lambda p: math.dist(p, heart))
    return [f for f in m["f"] if math.dist(mid(f), at) < BRIDGE_REACH]


def sketch(m: dict) -> dict | None:
    if any(f["k"] == "deck" for f in m["f"]):
        m = {"f": _bridge(m)}
    # The same floors as the model's own page (buildScene).
    shown = [f for f in m["f"] if f["k"] != "basement" or f["t"] > 0]
    floors = [(f["k"], max(f["b"], 0) if shown and f["k"] == "basement" else f["b"], f["t"], f["r"])
              for f in shown or m["f"]]
    pts = [p for _, _, _, r in floors for p in r[0]]
    x0, y0 = min(p[0] for p in pts), min(p[1] for p in pts)
    side = max(max(p[0] for p in pts) - x0, max(p[1] for p in pts) - y0,
               max(f[2] for f in floors) - min(f[1] for f in floors))
    if not side > 0:
        return None
    u = side / UNITS
    floors.sort(key=lambda f: (f[1], f[2]))
    for tol in (side / 250, side / 170, side / 120):
        out: list[list] = []
        top: dict = {}                       # the entry each outline last ended at
        for k, b, t, rings in floors:
            small = []
            for i, r in enumerate(rings):
                s = _thin(r, tol)
                q = [(round((p[0] - x0) / u), round((p[1] - y0) / u)) for p in s]
                q = [p for j, p in enumerate(q) if p != q[j - 1]]
                if len(q) >= 3 and _area(q) >= (4 if i == 0 else 60):
                    small.append(q)
                elif i == 0:
                    break
            if not small:
                continue
            lo, hi = round(b / u), max(round(t / u), round(b / u) + 1)
            key = (k, tuple(map(tuple, small)))
            under = top.get(key)
            if under and abs(under[2] - lo) <= 2:
                under[2], under[3] = max(hi, under[2]), under[3] + 1
            else:
                top[key] = [KINDS.index(k), lo, hi, 1, [[c for p in q for c in p] for q in small]]
                out.append(top[key])
        if sum(len(r) for f in out for r in f[4]) / 2 <= MAX_POINTS:
            break
    points = lambda f: sum(len(r) for r in f[4]) / 2
    if sum(map(points, out)) > MAX_POINTS:          # hundreds of small parts: the largest tell what it is
        size = lambda f: _area(list(zip(f[4][0][::2], f[4][0][1::2]))) * (f[2] - f[1])
        n, big = 0, []
        for f in sorted(out, key=size, reverse=True):
            if n + points(f) <= MAX_POINTS:
                n += points(f)
                big.append(f)
        out = [f for f in out if any(f is g for g in big)]
    return {"u": round(u, 4), "f": out} if out else None
