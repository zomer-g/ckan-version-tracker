"""Layer styles — how the publisher colours a map layer, and the text behind its codes.

A scraper that reads an ArcGIS layer (the Jerusalem municipality's
``BaseLayers/MapServer``, source ``jerusalem_gis``) ships ``<layer>_style.json``
inside the version's documentation bundle (``_symbology``), next to the
``<layer>_fields.csv`` that column_aliases already reads. The file holds the
layer's ``drawingInfo.renderer``, its coded-value domains and its subtypes,
verbatim (format ``arcgis-layer-style/1``).

The rows alone cannot be drawn the way the publisher draws them: a feature
holds a code (``status_num`` 3, ``MainFeatureLocationType`` 1), never the text
or the colour. This service lifts the file out of the bundle OVER already holds
(the same pass, same checkpoint, as the field dictionary) into

    public.over_layer_styles (table_schema, table_name, style, domains, legend)

and ``GET /api/tables/{table}/geo-info`` returns three keys from it:

* ``renderer`` — the source's renderer, as is.
* ``domains`` — ``{field: {code: name}}``: the coded-value domains of the
  fields and of every subtype, merged. A field that has no domain but is what a
  unique-value renderer colours by, with labels that differ from the values,
  gets the renderer's value → label (``domains_from_renderer`` lists those
  fields) — that is how layer 183's ``status_num`` 3 reads "תוכנית מאושרת".
* ``legend`` — ``{t, f, c: [{v, l, c, d, ...}]}``: the renderer reduced to what a
  web map draws: field, and per class its value, label, colour (#rrggbb) and
  whether the line is dashed. Picture symbols (PNG icons) get the icon itself
  (``i``) and its dominant colour, so a map without icons can still tell the
  classes apart.

Never raises into a request: a style is an enrichment of a layer, not the layer.
"""
from __future__ import annotations

import base64
import json
import logging
import struct
import time
import zipfile
import zlib
import io
from typing import Any

from app.services import append_store
from app.services.append_store import _qi

logger = logging.getLogger(__name__)

STYLES_TABLE = "over_layer_styles"
STYLE_SUFFIX = "_style.json"
# A renderer's picture symbols are inline PNGs: a few KB a class. Anything far
# past this is not a style file.
MAX_STYLE_BYTES = 4 * 1024 * 1024

_DASHED = {"esriSLSDash", "esriSLSDot", "esriSLSDashDot", "esriSLSDashDotDot",
           "esriSLSLongDash", "esriSLSShortDash", "esriSLSShortDot",
           "esriSLSShortDashDot", "esriSLSShortDashDotDot", "esriSLSLongDashDot"}


# ── DDL ──────────────────────────────────────────────────────────────────────
async def ensure_table(conn) -> None:
    await conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS public.{_qi(STYLES_TABLE)} (
            table_schema text NOT NULL,
            table_name   text NOT NULL,
            style        jsonb NOT NULL,
            domains      jsonb,
            legend       jsonb,
            source       text,
            updated_at   timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (table_schema, table_name)
        )
        """
    )
    from app.services.index_mirror import _readonly_role
    role = _readonly_role()
    if role:
        await conn.execute(f"GRANT SELECT ON public.{_qi(STYLES_TABLE)} TO {_qi(role)}")


# ── the bundle file ──────────────────────────────────────────────────────────
def style_from_zip(z: zipfile.ZipFile) -> dict | None:
    """The ``*_style.json`` in an open documentation ZIP, or None."""
    for n in z.namelist():
        if not n.lower().endswith(STYLE_SUFFIX):
            continue
        info = z.getinfo(n)
        if info.file_size > MAX_STYLE_BYTES:
            logger.info("layer_styles: %s is %d bytes — skipped", n, info.file_size)
            continue
        try:
            style = json.loads(z.read(n).decode("utf-8-sig"))
        except (ValueError, UnicodeDecodeError):
            logger.info("layer_styles: %s is not JSON", n)
            continue
        if isinstance(style, dict):
            return style
    return None


def style_from_bundle(blob: bytes) -> dict | None:
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        return style_from_zip(z)


# ── domains ──────────────────────────────────────────────────────────────────
def _key(code: Any) -> str:
    """A code as the text a tile carries: 1.0 → "1" (tiles cast to text)."""
    if isinstance(code, float) and code.is_integer():
        return str(int(code))
    return str(code)


def _coded_map(dom: Any) -> dict[str, str]:
    if not isinstance(dom, dict):
        return {}
    return {_key(c.get("code")): str(c.get("name"))
            for c in dom.get("codedValues") or []
            if isinstance(c, dict) and c.get("code") is not None and c.get("name") is not None}


def build_domains(style: dict) -> tuple[dict[str, dict[str, str]], list[str]]:
    """``({field: {code: name}}, fields_taken_from_the_renderer)``."""
    out: dict[str, dict[str, str]] = {}
    for field, dom in (style.get("domains") or {}).items():
        m = _coded_map(dom)
        if m:
            out.setdefault(field, {}).update(m)
    for t in style.get("types") or []:
        for field, dom in ((t or {}).get("domains") or {}).items():
            m = _coded_map(dom)
            if m:
                out.setdefault(field, {}).update(m)
    tid = style.get("typeIdField")
    if tid and style.get("types"):
        names = {_key(t.get("id")): str(t.get("name")) for t in style["types"]
                 if t.get("id") is not None and t.get("name") is not None}
        if names:
            out.setdefault(tid, {}).update({k: v for k, v in names.items()
                                            if k not in out.get(tid, {})})
    from_renderer: list[str] = []
    r = style.get("renderer") or {}
    f1 = r.get("field1")
    if (r.get("type") == "uniqueValue" and f1 and not r.get("field2")
            and f1 not in out):
        m = {_key(u.get("value")): str(u.get("label"))
             for u in r.get("uniqueValueInfos") or []
             if u.get("value") is not None and u.get("label")}
        if any(k != v for k, v in m.items()):
            out[f1] = m
            from_renderer.append(f1)
    return out, from_renderer


# ── colours ──────────────────────────────────────────────────────────────────
def _hex(rgba: Any) -> str | None:
    if not isinstance(rgba, (list, tuple)) or len(rgba) < 3:
        return None
    try:
        r, g, b = (max(0, min(255, int(v))) for v in rgba[:3])
    except (TypeError, ValueError):
        return None
    return f"#{r:02x}{g:02x}{b:02x}"


def _visible(rgba: Any) -> bool:
    return isinstance(rgba, (list, tuple)) and len(rgba) >= 3 and (
        len(rgba) < 4 or (rgba[3] or 0) > 0)


def _png_pixels(data: bytes) -> list[tuple[int, int, int, int]] | None:
    """RGBA pixels of a small non-interlaced 8-bit PNG (the only kind ArcGIS
    picture symbols use), or None for anything else. Pure Python: these icons
    are 13-30 px square, and OVER carries no imaging library."""
    if not data.startswith(b"\x89PNG\r\n\x1a\n"):
        return None
    pos, idat, plte, trns = 8, b"", None, None
    w = h = depth = ctype = interlace = None
    while pos + 8 <= len(data):
        length, kind = struct.unpack(">I4s", data[pos:pos + 8])
        chunk = data[pos + 8:pos + 8 + length]
        pos += 12 + length
        if kind == b"IHDR":
            w, h, depth, ctype, _, _, interlace = struct.unpack(">IIBBBBB", chunk)
        elif kind == b"PLTE":
            plte = chunk
        elif kind == b"tRNS":
            trns = chunk
        elif kind == b"IDAT":
            idat += chunk
        elif kind == b"IEND":
            break
    if not w or not h or depth != 8 or interlace or w * h > 256 * 256:
        return None
    channels = {0: 1, 2: 3, 3: 1, 4: 2, 6: 4}.get(ctype)
    if channels is None:
        return None
    try:
        raw = zlib.decompress(idat)
    except zlib.error:
        return None
    stride = w * channels
    if len(raw) < h * (stride + 1):
        return None
    rows: list[bytearray] = []
    prev = bytearray(stride)
    for y in range(h):
        ft = raw[y * (stride + 1)]
        line = bytearray(raw[y * (stride + 1) + 1:(y + 1) * (stride + 1)])
        for i in range(stride):
            a = line[i - channels] if i >= channels else 0
            b = prev[i]
            c = prev[i - channels] if i >= channels else 0
            if ft == 1:
                line[i] = (line[i] + a) & 255
            elif ft == 2:
                line[i] = (line[i] + b) & 255
            elif ft == 3:
                line[i] = (line[i] + (a + b) // 2) & 255
            elif ft == 4:
                p = a + b - c
                pa, pb, pc = abs(p - a), abs(p - b), abs(p - c)
                pr = a if pa <= pb and pa <= pc else (b if pb <= pc else c)
                line[i] = (line[i] + pr) & 255
        rows.append(line)
        prev = line
    px: list[tuple[int, int, int, int]] = []
    for line in rows:
        for x in range(w):
            v = line[x * channels:(x + 1) * channels]
            if ctype == 6:
                px.append((v[0], v[1], v[2], v[3]))
            elif ctype == 2:
                px.append((v[0], v[1], v[2], 255))
            elif ctype == 0:
                px.append((v[0], v[0], v[0], 255))
            elif ctype == 4:
                px.append((v[0], v[0], v[0], v[1]))
            else:  # palette
                i = v[0]
                if not plte or 3 * i + 3 > len(plte):
                    return None
                alpha = trns[i] if trns and i < len(trns) else 255
                px.append((plte[3 * i], plte[3 * i + 1], plte[3 * i + 2], alpha))
    return px


def dominant_color(png_b64: str | None) -> str | None:
    """The colour an icon reads as: the most common colour among its opaque
    pixels, preferring coloured pixels over the white/black/grey of its outline
    and shading."""
    if not png_b64:
        return None
    try:
        px = _png_pixels(base64.b64decode(png_b64))
    except (ValueError, struct.error):
        return None
    if not px:
        return None
    opaque = [p for p in px if p[3] >= 128]
    if not opaque:
        return None
    coloured = [p for p in opaque if max(p[:3]) - min(p[:3]) >= 40]
    pool = coloured or opaque
    buckets: dict[tuple[int, int, int], list] = {}
    for p in pool:
        buckets.setdefault((p[0] // 32, p[1] // 32, p[2] // 32), []).append(p)
    best = max(buckets.values(), key=len)
    n = len(best)
    return _hex([sum(p[i] for p in best) // n for i in range(3)])


def symbol_entry(sym: dict | None) -> dict:
    """``{c, d}`` (+ ``o`` outline-only, ``w`` width/size, ``i`` icon) for one
    Esri symbol."""
    if not isinstance(sym, dict):
        return {"c": None, "d": False}
    t = sym.get("type")
    out: dict[str, Any] = {"c": None, "d": False}
    outline = sym.get("outline") or {}
    if t == "esriSFS":
        if sym.get("style") != "esriSFSNull" and _visible(sym.get("color")):
            out["c"] = _hex(sym.get("color"))
        elif _visible(outline.get("color")):
            out["c"] = _hex(outline.get("color"))
            out["o"] = True
        out["d"] = outline.get("style") in _DASHED
        if outline.get("width") is not None:
            out["w"] = outline.get("width")
    elif t == "esriSLS":
        out["c"] = _hex(sym.get("color"))
        out["d"] = sym.get("style") in _DASHED
        if sym.get("width") is not None:
            out["w"] = sym.get("width")
    elif t == "esriSMS":
        out["c"] = _hex(sym.get("color")) if _visible(sym.get("color")) \
            else _hex(outline.get("color"))
        if sym.get("size") is not None:
            out["w"] = sym.get("size")
    elif t in ("esriPMS", "esriPFS"):
        out["c"] = dominant_color(sym.get("imageData"))
        if sym.get("imageData"):
            out["i"] = f"data:{sym.get('contentType') or 'image/png'};base64,{sym['imageData']}"
        size = sym.get("width") or sym.get("height")
        if size is not None:
            out["w"] = size
        if t == "esriPFS" and _visible(outline.get("color")) and not out["c"]:
            out["c"] = _hex(outline.get("color"))
    return out


def build_legend(style: dict) -> dict | None:
    """The renderer as ``{t, f, c: [{v, l, c, d, ...}]}``, or None without one.

    ``t`` is ``uv`` (unique values), ``cb`` (class breaks: ``v`` is
    ``[min, max]``) or ``simple`` (one class, ``v`` null). The default symbol,
    when the renderer has one, is the last class with ``default: true``."""
    r = style.get("renderer")
    if not isinstance(r, dict):
        return None
    kind = r.get("type")
    classes: list[dict] = []
    legend: dict[str, Any]
    if kind == "uniqueValue":
        fields = [f for f in (r.get("field1"), r.get("field2"), r.get("field3")) if f]
        legend = {"t": "uv", "f": fields[0] if fields else None}
        if len(fields) > 1:
            legend["fs"] = fields
            legend["dl"] = r.get("fieldDelimiter") or ","
        for u in r.get("uniqueValueInfos") or []:
            classes.append({"v": u.get("value"),
                            "l": u.get("label") or u.get("value"),
                            **symbol_entry(u.get("symbol"))})
    elif kind == "classBreaks":
        legend = {"t": "cb", "f": r.get("field")}
        lo = r.get("minValue")
        for b in r.get("classBreakInfos") or []:
            hi = b.get("classMaxValue")
            low = b.get("classMinValue", lo)
            classes.append({"v": [low, hi], "l": b.get("label") or f"{low}–{hi}",
                            **symbol_entry(b.get("symbol"))})
            lo = hi
    elif kind == "simple":
        legend = {"t": "simple", "f": None}
        classes.append({"v": None, "l": r.get("label") or style.get("layer_name") or "",
                        **symbol_entry(r.get("symbol"))})
    else:
        return None
    if kind != "simple" and r.get("defaultSymbol"):
        classes.append({"v": None, "l": r.get("defaultLabel") or "אחר",
                        "default": True, **symbol_entry(r.get("defaultSymbol"))})
    legend["c"] = classes
    return legend


def derive(style: dict) -> dict:
    """``{renderer, domains, domains_from_renderer, legend}`` for geo-info."""
    domains, from_renderer = build_domains(style)
    return {"renderer": style.get("renderer"), "domains": domains,
            "domains_from_renderer": from_renderer, "legend": build_legend(style)}


# ── write / read ─────────────────────────────────────────────────────────────
async def write(conn, targets: list[tuple[str, str]], style: dict | None,
                source: str) -> int:
    """Store (or, when the newest bundle has none, forget) the style of every
    (schema, table) the dataset feeds. Returns the number of tables written."""
    await ensure_table(conn)
    written = 0
    for schema, table in targets:
        if not style:
            await conn.execute(
                f"DELETE FROM public.{_qi(STYLES_TABLE)} "
                f"WHERE table_schema = $1 AND table_name = $2", schema, table)
            continue
        d = derive(style)
        await conn.execute(
            f"""
            INSERT INTO public.{_qi(STYLES_TABLE)}
                (table_schema, table_name, style, domains, legend, source, updated_at)
            VALUES ($1, $2, $3::jsonb, $4::jsonb, $5::jsonb, $6, now())
            ON CONFLICT (table_schema, table_name) DO UPDATE
            SET style = EXCLUDED.style, domains = EXCLUDED.domains,
                legend = EXCLUDED.legend, source = EXCLUDED.source, updated_at = now()
            """,
            schema, table, json.dumps(style, ensure_ascii=False),
            json.dumps({"map": d["domains"], "from_renderer": d["domains_from_renderer"]},
                       ensure_ascii=False),
            json.dumps(d["legend"], ensure_ascii=False) if d["legend"] else None,
            source,
        )
        written += 1
    _cache.clear()
    return written


_cache: dict[tuple[str, str], tuple[float, dict | None]] = {}
CACHE_TTL = 600.0


def invalidate_cache() -> None:
    _cache.clear()


async def load(schema: str, table: str) -> dict | None:
    """``{renderer, domains, domains_from_renderer, legend}`` for one table, or
    None. Cached ten minutes; never raises."""
    key = (schema, table)
    hit = _cache.get(key)
    if hit and time.monotonic() - hit[0] < CACHE_TTL:
        return hit[1]
    if not append_store.is_configured():
        return None
    try:
        pool = await append_store.get_pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                f"SELECT style, domains, legend FROM public.{_qi(STYLES_TABLE)} "
                f"WHERE table_schema = $1 AND table_name = $2", schema, table)
    except Exception:  # noqa: BLE001 — table not created yet, or DB hiccup
        logger.debug("layer_styles: load failed", exc_info=True)
        return None
    out = None
    if row:
        def _j(v):
            return json.loads(v) if isinstance(v, str) else v
        style, doms, legend = _j(row["style"]), _j(row["domains"]) or {}, _j(row["legend"])
        out = {"renderer": (style or {}).get("renderer"),
               "domains": doms.get("map") or {},
               "domains_from_renderer": doms.get("from_renderer") or [],
               "legend": legend}
    _cache[key] = (time.monotonic(), out)
    return out
