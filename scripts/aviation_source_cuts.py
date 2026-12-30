"""Cut the passages a restricted area was read from out of chapter א-17 of the AIP.

    python scripts/aviation_source_cuts.py <the PDF of א-17>

Writes data/aviation/source/restricted_areas/: up to two pictures for an area, its clause
(<code>-c.webp) and its row in the table of coordinates (<code>-r.webp, under the table's own
heading), and data/aviation/source/restricted_areas.json, which names them with the page of each.
The pictures are the document as published, only cut; a passage that runs over a page is joined.
An area whose passage is not found is printed and has no picture. Run again for every new edition.
Runs by hand on a computer that has PyMuPDF and Pillow; the server only sends the files.
"""
import json
import re
import shutil
import sys
from functools import lru_cache
from pathlib import Path

import pymupdf
from PIL import Image

DATA = Path(__file__).resolve().parents[1] / "data" / "aviation"
KEY, CHAPTER, SCALE = "restricted_areas", "א-17", 2.6
CLAUSES, TABLES, TOP, BOTTOM = range(2, 13), range(14, 32), 50, 566       # the pages of sections 1 to 3; the head and foot lines
CODE = re.compile(r"LL[PRD]\d+")
SHARED = {"LLP171": "LLP172", "LLP173": "LLP172"}  # the notes "to clauses 17 and 18" stand under the latter


@lru_cache(None)
def flat_lines(page):
    """The page's drawn horizontal lines."""
    return [d["rect"] for d in page.get_drawings()
            if d["rect"].height < 2 and d["rect"].width > 5 and TOP < d["rect"].y0 < BOTTOM + 5]


@lru_cache(None)
def lines(page):
    """The page's words in lines, from the top, each from right to left."""
    out = []
    for w in sorted(page.get_text("words"), key=lambda w: (w[1] + w[3]) / 2):
        y = (w[1] + w[3]) / 2
        if TOP < y < BOTTOM:
            if out and y - out[-1][0] < 4:
                out[-1][1].append(w)
            else:
                out.append((y, [w]))
    return [sorted(ws, key=lambda w: -w[2]) for _, ws in out]


def codes_after(label):
    """The codes a clause opens with. They run left to right, and may be cut into words ("LLP", "01")."""
    head = []
    for w in label[1:]:
        if re.search("[א-ת]", w[4]):
            break
        head.append(w)
    return CODE.findall("".join(re.sub(r"[^A-Z0-9]", "", w[4]) for w in sorted(head)))


def clauses(doc):
    """{code: [(page, y0, y1), ...]} and, by the same codes, where the notes under a clause start."""
    parts, notes, codes = {}, {}, []
    for n in CLAUSES:
        ls = lines(doc[n - 1])
        edge = max(ws[0][2] for ws in ls)
        start = None

        def close(y):
            if start is not None and any(start - 1 <= (w[1] + w[3]) / 2 <= y for ws in ls for w in ws):
                for c in codes:
                    parts.setdefault(c, []).append((n, start, y))

        start = TOP if codes else None
        for i, ws in enumerate(ls):
            first, text = ws[0], "".join(w[4] for w in ws)
            top = min(w[1] for w in ws)
            label = re.match(r"([א-ת]{1,2})\.", text) and first[2] > edge - 20 and first[2] - first[0] < 16
            section = re.match(r"\d\.|1א", text) and first[2] > edge - 6 and i + 1 < len(ls)
            if label or section:
                close(top)
                codes = codes_after(ws) if label else []
                start = top if codes else None
            elif codes and text.startswith("הערותלסעיפים"):
                notes[codes[0]] = (n, top)
        close(max(w[3] for w in ls[-1]) + 2)
    return parts, notes


def picture(doc, cuts):
    """The cuts one under the other. Each is (page, rectangle)."""
    ims = []
    for n, r in cuts:
        x = doc[n - 1].get_pixmap(matrix=pymupdf.Matrix(SCALE, SCALE), clip=r, colorspace=pymupdf.csGRAY)
        ims.append(Image.frombytes("L", (x.width, x.height), x.samples))
    out = Image.new("L", (max(i.width for i in ims), sum(i.height for i in ims)), 255)
    y = 0
    for i in ims:
        out.paste(i, (out.width - i.width, y))
        y += i.height
    return out


def clause_cut(doc, part):
    n, y0, y1 = part
    ws = [w for ws in lines(doc[n - 1]) for w in ws if y0 - 1 <= (w[1] + w[3]) / 2 <= y1]
    return n, pymupdf.Rect(min(w[0] for w in ws) - 4, min(w[1] for w in ws) + .5,
                           max(w[2] for w in ws) + 4, min(y1 - 1, max(w[3] for w in ws) + 2))


def rows(pages, code):
    """The code's row in the tables: [(page, rectangle of the heading, rectangle of the row), ...]."""
    out = []
    for n in TABLES:
        page = pages[n - 1]
        flat = flat_lines(page)
        if not flat:
            continue
        left, right = min(r.x0 for r in flat), max(r.x1 for r in flat)
        # only in the column of codes: a row's text may name another area
        hit = [w for ws in lines(page) for w in ws if re.fullmatch(code + r"\D*", w[4]) and w[2] > right - 60]
        if not hit:
            continue
        w = hit[0]
        # a row's border is drawn cell by cell, and some cells lack it; the columns of points have lines of their own
        ys = sorted({round(r.y0, 1) for r in flat if (r.x0 + r.x1) / 2 > left + .6 * (right - left)})
        if not any(8 < y - ys[0] < 40 for y in ys):   # the black heading, drawn on two pages with no line under it
            ys = sorted([*ys, max(x[3] for ws in lines(page) for x in ws
                                if x[1] < ys[0] + 26 and re.search("[א-ת]", x[4])) + 1.5])
        up, down = [y for y in ys if y < w[1] + 2], [y for y in ys if y > w[3] - 2]
        if len(up) < 1 or not down:
            continue
        heads = [y for y in ys if ys[0] + 8 < y < w[1] + 2]
        if not heads:
            print("no heading over", code, "on page", n, ys[:4])
            continue
        out.append((n, pymupdf.Rect(left - 1, ys[0] - 1, right + 1, heads[0]),
                    pymupdf.Rect(left - 1, up[-1] - 1, right + 1, down[0] + 2)))
    return out


def build(pdf):
    doc = list(pymupdf.open(pdf))
    areas = [f["properties"] for f in json.loads((DATA / f"{KEY}.geojson").read_text(encoding="utf-8"))["features"]]
    parts, notes = clauses(doc)
    folder = DATA / "source" / KEY
    if folder.exists():
        shutil.rmtree(folder)
    folder.mkdir(parents=True)
    out, missing = {}, []
    for p in areas:
        code, found = p["designator"], []
        cs = list(parts.get(code, []))
        if cs and code in SHARED:
            n, y = notes[SHARED[code]]
            cs += [(n, y, end) for m, _, end in parts[SHARED[code]] if m == n]
        rs = rows(doc, code)
        if cs:
            found.append(("c", f"הסעיף ב{CHAPTER}", cs[0][0], picture(doc, [clause_cut(doc, c) for c in cs])))
        if rs:
            found.append(("r", "השורה בטבלת הקואורדינטות", rs[0][0],
                          picture(doc, [(rs[0][0], rs[0][1])] + [(n, r) for n, _, r in rs])))
            if rs[0][0] != p["source_page"]:
                print("page differs", code, rs[0][0], p["source_page"])
        if len(found) < 2:
            missing.append((code, "".join(k for k, *_ in found) or "none"))
        for kind, title, page, im in found:
            im = im.point(lambda v: (v >> 4) * 17)   # 16 greys, white stays white
            im.save(folder / f"{code}-{kind}.webp", lossless=True, quality=60, method=4)
            out.setdefault(code, []).append({"file": f"{code}-{kind}.webp", "title": title, "page": page,
                                             "width": im.width, "height": im.height})
    (DATA / "source" / f"{KEY}.json").write_text(json.dumps(
        {"document": areas[0]["source_title"], "url": areas[0]["source_url"].split("#")[0],
         "amendment": areas[0]["amendment"], "areas": out}, ensure_ascii=False, indent=1) + "\n", encoding="utf-8", newline="\n")
    return len(areas), out, missing


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    total, done, short = build(sys.argv[1])
    print(f"{len(done)} of {total} areas have a picture; without one of the two:", short)
