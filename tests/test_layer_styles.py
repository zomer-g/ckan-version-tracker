"""Layer styles: the jerusalem_gis ``*_style.json`` → renderer, domains, legend
for /api/tables/{table}/geo-info. Fixtures are cut from the municipality's own
layer JSON (BaseLayers/MapServer/<id>?f=json, read 2026-12-08)."""
import asyncio
import base64
import io
import json
import struct
import zipfile
import zlib

from app.api import geo_layers as g
from app.services import column_aliases, layer_styles as ls


def _png(rgba_rows):
    """A tiny RGBA PNG, filter 0 on every row."""
    h, w = len(rgba_rows), len(rgba_rows[0])
    raw = b"".join(b"\x00" + bytes(c for px in row for c in px) for row in rgba_rows)

    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 6, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(raw)) + chunk(b"IEND", b""))


RED, WHITE, CLEAR = (230, 20, 20, 255), (255, 255, 255, 255), (0, 0, 0, 0)
ICON = base64.b64encode(_png([[WHITE, RED, RED], [WHITE, RED, CLEAR], [WHITE, WHITE, CLEAR]])).decode()

# Layer 183 (התחדשות עירונית פינוי בינוי): codes in status_num, text only in the renderer.
STYLE_183 = {
    "format": "arcgis-layer-style/1", "layer_id": 183, "layer_name": "x",
    "renderer": {"type": "uniqueValue", "field1": "status_num", "field2": None,
                 "defaultSymbol": None, "defaultLabel": None,
                 "uniqueValueInfos": [
                     {"value": "1", "label": "וועדה מקומית", "symbol": {
                         "type": "esriSFS", "style": "esriSFSSolid", "color": [0, 112, 255, 255],
                         "outline": {"type": "esriSLS", "style": "esriSLSSolid",
                                     "color": [0, 0, 0, 255], "width": 0.4}}},
                     {"value": "3", "label": "תוכנית מאושרת", "symbol": {
                         "type": "esriSFS", "style": "esriSFSSolid", "color": [56, 168, 0, 255],
                         "outline": {"type": "esriSLS", "style": "esriSLSDash",
                                     "color": [0, 0, 0, 255], "width": 1}}}]},
    "domains": {}, "typeIdField": None, "types": [],
}

# Layer 11: real coded-value domains, simple renderer with a picture symbol.
STYLE_11 = {
    "layer_name": "טבע עירוני - מופעים",
    "renderer": {"type": "simple", "label": "", "symbol": {
        "type": "esriPMS", "imageData": ICON, "contentType": "image/png", "width": 9}},
    "domains": {"MainFeatureLocationType": {"name": "d", "codedValues": [
        {"code": 1, "name": "מיקום אמיתי"}, {"code": 2, "name": "ללא מיקום מדויק"}]},
        "MainFeatureType": {"name": "t", "codedValues": [{"code": 3.0, "name": "עץ עתיק"}]}},
    "typeIdField": "kind",
    "types": [{"id": 7, "name": "סוג ז", "domains": {
        "MainFeatureLocationType": {"name": "d", "codedValues": [{"code": 9, "name": "אחר"}]}}}],
}


def test_domains_from_source_and_subtypes():
    doms, from_r = ls.build_domains(STYLE_11)
    assert doms["MainFeatureLocationType"] == {"1": "מיקום אמיתי", "2": "ללא מיקום מדויק", "9": "אחר"}
    assert doms["MainFeatureType"] == {"3": "עץ עתיק"}        # 3.0 → "3", as a tile carries it
    assert doms["kind"] == {"7": "סוג ז"}
    assert from_r == []


def test_domains_fall_back_to_the_renderer_labels():
    doms, from_r = ls.build_domains(STYLE_183)
    assert doms == {"status_num": {"1": "וועדה מקומית", "3": "תוכנית מאושרת"}}
    assert from_r == ["status_num"]


def test_renderer_whose_labels_are_the_values_adds_no_domain():
    st = {"renderer": {"type": "uniqueValue", "field1": "status", "uniqueValueInfos": [
        {"value": "ברשימת שימור מוצעת", "label": "ברשימת שימור מוצעת", "symbol": {}}]}}
    assert ls.build_domains(st) == ({}, [])


def test_unique_value_legend():
    lg = ls.build_legend(STYLE_183)
    assert lg["t"] == "uv" and lg["f"] == "status_num"
    assert lg["c"][0] == {"v": "1", "l": "וועדה מקומית", "c": "#0070ff", "d": False, "w": 0.4}
    assert lg["c"][1]["c"] == "#38a800" and lg["c"][1]["d"] is True


def test_outline_only_fill_and_default_symbol():
    # Layer 161: the one class is a transparent fill with a cyan outline;
    # everything else is "תוכנית פעילה".
    st = {"renderer": {"type": "uniqueValue", "field1": "STATUS",
                       "defaultLabel": "תוכנית פעילה",
                       "defaultSymbol": {"type": "esriSFS", "style": "esriSFSSolid",
                                         "color": [255, 0, 0, 120]},
                       "uniqueValueInfos": [{"value": "8400040", "label": "נגנזה", "symbol": {
                           "type": "esriSFS", "style": "esriSFSSolid", "color": [0, 0, 0, 0],
                           "outline": {"style": "esriSLSSolid", "color": [0, 197, 255, 255],
                                       "width": 2}}}]}}
    c = ls.build_legend(st)["c"]
    assert c[0]["c"] == "#00c5ff" and c[0]["o"] is True
    assert c[1] == {"v": None, "l": "תוכנית פעילה", "default": True, "c": "#ff0000", "d": False}


def test_picture_symbol_gets_its_icon_and_dominant_colour():
    lg = ls.build_legend(STYLE_11)
    assert lg["t"] == "simple" and lg["f"] is None
    (cls,) = lg["c"]
    assert cls["l"] == "טבע עירוני - מופעים"
    assert cls["c"] == "#e61414"                      # the red, not the white edge
    assert cls["i"].startswith("data:image/png;base64,")


def test_class_breaks_legend_and_dashed_line():
    st = {"renderer": {"type": "classBreaks", "field": "h", "minValue": 0, "classBreakInfos": [
        {"classMaxValue": 10, "label": "נמוך", "symbol": {"type": "esriSLS", "style": "esriSLSDash",
                                                         "color": [1, 2, 3, 255], "width": 2}},
        {"classMaxValue": 20, "symbol": {"type": "esriSMS", "color": [255, 255, 0, 255], "size": 6}}]}}
    lg = ls.build_legend(st)
    assert lg["t"] == "cb" and lg["f"] == "h"
    assert lg["c"][0] == {"v": [0, 10], "l": "נמוך", "c": "#010203", "d": True, "w": 2}
    assert lg["c"][1]["v"] == [10, 20] and lg["c"][1]["l"] == "10–20"


def test_multi_field_unique_value():
    st = {"renderer": {"type": "uniqueValue", "field1": "a", "field2": "b",
                       "fieldDelimiter": ", ", "uniqueValueInfos": []}}
    lg = ls.build_legend(st)
    assert lg["fs"] == ["a", "b"] and lg["dl"] == ", " and lg["c"] == []


def test_no_renderer_no_legend():
    assert ls.build_legend({"renderer": None}) is None
    assert ls.build_legend({"renderer": {"type": "heatmap"}}) is None


def test_bad_png_is_no_colour():
    assert ls.dominant_color(base64.b64encode(b"not a png").decode()) is None
    assert ls.dominant_color(None) is None


def _bundle(*entries):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for name, data in entries:
            z.writestr(name, data)
    return buf.getvalue()


def test_style_found_in_the_bundle_beside_the_fields():
    blob = _bundle(("עיריית_ירושלים_—_x_fields.csv", "machine_name,hebrew_alias\r\nstatus_num,קוד סטטוס\r\n"),
                   ("עיריית_ירושלים_—_x_style.json", json.dumps(STYLE_183, ensure_ascii=False)))
    assert ls.style_from_bundle(blob)["renderer"]["field1"] == "status_num"
    assert column_aliases.dictionary_from_bundle(blob) == {"status_num": "קוד סטטוס"}
    assert ls.style_from_bundle(_bundle(("a_fields.csv", "x"))) is None
    assert ls.style_from_bundle(_bundle(("a_style.json", "{oops"))) is None


def test_bundle_docs_returns_dictionary_and_style(monkeypatch):
    blob = _bundle(("x_fields.csv", "machine_name,hebrew_alias\r\nstatus_num,קוד סטטוס\r\n"),
                   ("x_style.json", json.dumps(STYLE_183)))

    class Store:
        async def object_size(self, v):
            return len(blob)

        async def get_object_bytes(self, v):
            return blob

    monkeypatch.setattr(column_aliases, "storage_client", Store())
    d, st = asyncio.run(column_aliases._bundle_docs(["r2://x"]))
    assert d == {"status_num": "קוד סטטוס"} and st["layer_id"] == 183
    assert asyncio.run(column_aliases._bundle_dictionary(["r2://x"])) == d


def test_geo_info_style_keys(monkeypatch):
    async def load(schema, table):
        assert (schema, table) == ("public", "append_x")
        d = ls.derive(STYLE_183)
        return {**d}

    monkeypatch.setattr(ls, "load", load)
    out = asyncio.run(g._style({"schema": "public", "table": "append_x"}))
    assert out["renderer"] == STYLE_183["renderer"]
    assert out["domains"]["status_num"]["3"] == "תוכנית מאושרת"
    assert out["domains_from_renderer"] == ["status_num"]
    assert out["legend"]["f"] == "status_num"


def test_geo_info_without_a_style_adds_nothing(monkeypatch):
    async def load(schema, table):
        return None

    monkeypatch.setattr(ls, "load", load)
    assert asyncio.run(g._style({"schema": "public", "table": "append_y"})) == {}
