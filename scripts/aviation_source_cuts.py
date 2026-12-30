"""Cut the passages the aviation records were read from out of the AIP's documents.

    python scripts/aviation_source_cuts.py <folder for the PDFs>

Reads each record's document from its ``source_url`` (kept in the folder, so a second run is quick)
and writes, for each layer of LAYERS, data/aviation/source/<layer>/ with the pictures and
data/aviation/source/<layer>.json, which lists them for each record with the page of each:

- restricted_areas, offshore_rigs: the clause of א-17 (-c) and the row in the table of points (-r).
- drone_prohibited_areas: the clause (-c) and the row (-r). nature_areas: the row.
- drone_flying_areas: the row of ב-09, with the neighbours that share its remarks.
- airfields, helipads: the first page of the place's own text, or its row in the list of the small strips.
- lla_drone_activities: every page of the activity, in colour.

A record is listed by its code, by its name when it has none, and by "code|name" when two share a
code. The pictures are the documents as published, only cut; a passage that runs over a page is
joined. A record whose passage is not found is printed and has no picture. Run again for every new
edition. Runs by hand on a computer that has PyMuPDF and Pillow; the server only sends the files.
"""
import json
import re
import shutil
import sys
import urllib.request
from collections import Counter
from functools import lru_cache
from pathlib import Path

import pymupdf
from PIL import Image, ImageOps

DATA = Path(__file__).resolve().parents[1] / "data" / "aviation"
CHAPTER, SCALE = "א-17", 2.6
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


def dark(page):
    """The black cells of a table's heading, as one rectangle."""
    cells = [d["rect"] for d in page.get_drawings() if d.get("fill") and max(d["fill"]) < .1
             and d["rect"].height > 8 and d["rect"].width > 15 and TOP - 6 < d["rect"].y0]
    if not cells:
        return None
    y = min(c.y0 for c in cells)
    cells = [c for c in cells if c.y0 < y + 14]
    return pymupdf.Rect(min(c.x0 for c in cells), y, max(c.x1 for c in cells), max(c.y1 for c in cells))


@lru_cache(None)
def table(page):
    """(heading or None, left, right, the page's lines) of the one table on a page."""
    flat = [d["rect"] for d in page.get_drawings() if d["rect"].height < 2 and d["rect"].width > 5
            and TOP - 6 < d["rect"].y0 < BOTTOM - 1]
    return dark(page), min(r.x0 for r in flat), max(r.x1 for r in flat), flat


def borders(flat, x0, x1):
    """The heights of the lines that cross a column."""
    out = []
    for y in sorted(r.y0 for r in flat if min(r.x1, x1) - max(r.x0, x0) > .4 * (x1 - x0)):
        if not out or y - out[-1] > 3:
            out.append(y)
    return out


def around(ys, y):
    up, down = [v for v in ys if v < y], [v for v in ys if v > y]
    return (up[-1], down[0]) if up and down else None


def heading(pages, n):
    """The table's heading on the page, or on the nearest page before it that has one."""
    while not table(pages[n - 1])[0]:
        n -= 1
    return n, table(pages[n - 1])[0]


def one_row(pages, n, code):
    """The one-line row of a code, under the table's heading."""
    head, left, right, flat = table(pages[n - 1])
    hit = [w for ws in lines(pages[n - 1]) for w in ws if w[2] > right - 60 and re.sub(r"\W", "", w[4]) == code]
    if not hit:   # a code the document broke in two ("L LP2312")
        for ws in lines(pages[n - 1]):
            near = sorted(w for w in ws if w[0] > right - 60)
            if re.sub(r"\W", "", "".join(w[4] for w in near)) == code:
                hit = near[:1]
    y = hit and around(borders(flat, right - 40, right - 5), (hit[0][1] + hit[0][3]) / 2)
    if not y:
        return None
    m, h = heading(pages, n)
    return [(m, pymupdf.Rect(h.x0 - 1, h.y0 - 1, h.x1 + 1, h.y1)),
            (n, pymupdf.Rect(left - 1, y[0] - .5, right + 1, y[1] + 1.5))]


def numbered(pages):
    """{LLU code: (page, y0, y1)}: the numbered lines of section 1א."""
    out = {}
    for n in range(6, 9):
        ls = [ws for ws in lines(pages[n - 1])]
        starts = [(i, m[1]) for i, ws in enumerate(ls)
                  if (m := re.match(r"\d+\)\W*(?:.*?)(LLU\d+)", "".join(w[4] for w in sorted(ws, key=lambda w: -w[2])[:1])
                                    + ")" * (")" not in ws[0][4]) + "".join(re.sub(r"[^A-Z0-9]", "", w[4]) for w in sorted(ws[1:]))))]
        for k, (i, code) in enumerate(starts):
            top = min(w[1] for w in ls[i])
            end = min(w[1] for w in ls[starts[k + 1][0]]) if k + 1 < len(starts) else None
            if end is None:   # up to the next heading, or the page's end
                later = [ws for ws in ls[i + 1:] if ws[0][2] > ls[i][0][2] + 5]
                end = min(w[1] for w in later[0]) if later else max(w[3] for w in ls[-1]) + 2
            out[code] = (n, top, end)
    return out


def named_rows(pages, n, name):
    """The row of a name in ב-09, with the rows its remarks are shared with."""
    head, left, right, flat = table(pages[n - 1])
    name_cell = min((d["rect"] for d in pages[n - 1].get_drawings() if d.get("fill") and max(d["fill"]) < .1
                     and d["rect"].height > 8 and abs(d["rect"].x1 - head.x1) < 2), key=lambda r: r.x0)
    left, right = head.x0, head.x1
    want = re.sub(r"\W", "", re.split(" [–-] ", name)[0])
    for y0, y1 in zip(ys := borders(flat, name_cell.x0 + 2, right - 2), ys[1:]):
        cell = [w for ws in lines(pages[n - 1]) for w in ws if y0 < (w[1] + w[3]) / 2 < y1 and (w[0] + w[2]) / 2 > name_cell.x0]
        text = "".join(w[4] for w in sorted(cell, key=lambda w: (round(w[1] / 5), -w[2])))
        first, _, other = text.partition("/")   # "קרן צפון / דרום" is one row for two areas
        both = [first, first.replace("צפון", other)] if other else [first]
        if want in [re.sub(r"\W", "", t) for t in both]:
            whole = around(borders(flat, left + 2, left + 30), (y0 + y1) / 2) or (y0, y1)
            return [(n, pymupdf.Rect(left - 1, head.y0 - 1, right + 1, head.y1)),
                    (n, pymupdf.Rect(left - 1, min(whole[0], y0) - .5, right + 1, max(whole[1], y1) + 1.5))]
    return None


def strip_row(pages, name):
    """The row of a small strip, under the list's heading (which is not black)."""
    page = pages[0]
    cells = [c for t in page.find_tables().tables for r in t.rows for c in [r.bbox]]
    fold = re.sub(r"\W", "", name)
    for c in cells[1:]:
        ws = [w for ws in lines(page) for w in ws if c[1] < (w[1] + w[3]) / 2 < c[3] and w[0] > c[2] - 52]
        text = re.sub(r"\W", "", "".join(w[4] for w in sorted(ws, key=lambda w: (round(w[1] / 5), -w[2]))))
        if text == fold:
            return [(1, pymupdf.Rect(cells[0]) + (-1, -1, 1, 0)), (1, pymupdf.Rect(c) + (-1, -.5, 1, 1.5))]
    return None


def body(pages, n):
    """A page without its head and foot lines."""
    ws = [w for ws in lines(pages[n - 1]) for w in ws]
    return [(n, pymupdf.Rect(min(w[0] for w in ws) - 6, min(w[1] for w in ws) - 4,
                             max(w[2] for w in ws) + 6, max(w[3] for w in ws) + 4))]


def in_colour(page):
    x = page.get_pixmap(matrix=pymupdf.Matrix(1100 / page.rect.width, 1100 / page.rect.width))
    im = Image.frombytes("RGB", (x.width, x.height), x.samples)
    used = ImageOps.invert(im.convert("L")).point(lambda v: 255 * (v > 8)).getbbox()
    return im.crop((0, max(0, used[1] - 10), im.width, min(im.height, used[3] + 10)))


CLAUSE, ROW = f"הסעיף ב{CHAPTER}", "השורה בטבלת הקואורדינטות"


def areas(pages, p, memo):
    """The clause and the row of an area of chapter א-17."""
    if not memo:
        memo["clauses"] = clauses(pages)
    parts, notes = memo["clauses"]
    code, out = p["designator"], []
    cs = list(parts.get(code, []))
    if cs and code in SHARED:
        n, y = notes[SHARED[code]]
        cs += [(n, y, end) for m, _, end in parts[SHARED[code]] if m == n]
    rs = rows(pages, code)
    if cs:
        out.append(("c", CLAUSE, cs[0][0], [clause_cut(pages, c) for c in cs]))
    if rs:
        out.append(("r", ROW, rs[0][0], [(rs[0][0], rs[0][1])] + [(n, r) for n, _, r in rs]))
    return out


def small_drones(pages, p, memo):
    if not memo:
        memo.update(numbered(pages))
    out, part = [], memo.get(p["designator"])
    if part:
        out.append(("c", CLAUSE, part[0], [clause_cut(pages, part)]))
    row = one_row(pages, p["source_page"], p["designator"])
    return out + ([("r", ROW, p["source_page"], row)] if row else [])


def nature(pages, p, memo):
    row = one_row(pages, p["source_page"], p["designator"])
    return [("r", f"השורה בנספח ה' ל{CHAPTER}", p["source_page"], row)] if row else []


def flying(pages, p, memo):
    row = named_rows(pages, p["source_page"], p["designator"])
    return [("r", "השורה בטבלת ב-09", p["source_page"], row)] if row else []


def place(pages, p, memo):
    if not p.get("designator"):
        row = strip_row(pages, p["name"])
        return [("r", "השורה ברשימת המנחתים", 1, row)] if row else []
    return [("p", "העמוד הראשון של דפי המלל", p["source_page"], body(pages, p["source_page"]))]


def activity(pages, p, memo):
    found = [i + 1 for i, page in enumerate(pages) if p["designator"] in page.get_text()]
    return [(f"p{n}", "עמוד הפעילות", n, None) for n in found]


LAYERS = {"restricted_areas": areas, "offshore_rigs": areas, "drone_prohibited_areas": small_drones,
          "nature_areas": nature, "drone_flying_areas": flying, "airfields": place, "helipads": place,
          "lla_drone_activities": activity}


def fetch(url, folder):
    path = folder / re.sub(r"\W+", "_", url.split("/BlobFolder/")[1])
    if not path.exists():
        with urllib.request.urlopen(url, timeout=90) as r:
            path.write_bytes(r.read())
    return tuple(pymupdf.open(path, filetype="pdf"))


def build(key, folder):
    records = [f["properties"] for f in json.loads((DATA / f"{key}.geojson").read_text(encoding="utf-8"))["features"]]
    codes = Counter(p.get("designator") for p in records)
    here = DATA / "source" / key
    if here.exists():
        shutil.rmtree(here)
    here.mkdir(parents=True)
    docs, memos, saved, out, short = {}, {}, {}, {}, []
    for i, p in enumerate(records):
        url, code = p["source_url"].split("#")[0], p.get("designator")
        name = code if code and codes[code] == 1 else f"{code}|{p['name']}" if code else p["name"]
        if "Full%20AIP" in url:   # 600 pages in English, for two areas
            short.append((name, "none"))
            continue
        if url not in docs:
            docs[url] = fetch(url, folder)
        found = LAYERS[key](docs[url], p, memos.setdefault(url, {}))
        if not found:
            short.append((name, "none"))
        elif LAYERS[key] in (areas, small_drones) and len(found) < 2:
            short.append((name, found[0][0]))
        for kind, title, page, cuts in found:
            same = (url, page, str(cuts))
            if same not in saved:
                file = f"{code if code and re.fullmatch('[A-Z0-9]+', code) else f'n{i + 1:02d}'}-{kind}.webp"
                if cuts is None:
                    im = in_colour(docs[url][page - 1])
                    im.save(here / file, quality=72, method=4)
                else:
                    im = picture(docs[url], cuts).point(lambda v: (v >> 4) * 17)   # 16 greys, white stays white
                    im.save(here / file, lossless=True, quality=60, method=4)
                saved[same] = {"file": file, "title": title, "page": page, "width": im.width, "height": im.height}
            out.setdefault(name, []).append(saved[same])
    one = {"document": records[0]["source_title"], "url": next(iter(docs)),
           "amendment": records[0]["amendment"]} if len(docs) == 1 else {}
    (DATA / "source" / f"{key}.json").write_text(json.dumps({**one, "areas": out}, ensure_ascii=False, indent=1)
                                                 + "\n", encoding="utf-8", newline="\n")
    return f"{key}: {len(out)} of {len(records)}, {len(saved)} pictures, {sum(f.stat().st_size for f in here.iterdir()) // 1000} KB; short: {short}"


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    for layer in sys.argv[2:] or LAYERS:
        print(build(layer, Path(sys.argv[1])), flush=True)
