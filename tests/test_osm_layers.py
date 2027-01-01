"""OpenStreetMap layers: themes, rows, SQL and the licence wiring (no pyosmium)."""
from app.services import layer_licences, osm_layers as O


def _theme(key):
    return O.THEME_BY_KEY[key]


def test_tables_are_one_per_theme_and_prefixed():
    assert len(O.TABLES) == len(O.THEMES)
    assert all(t.startswith("osm_") for t in O.TABLES)
    assert "osm_health" in O.TABLES and "osm_buildings" in O.TABLES


def test_pharmacy_node_goes_to_health_only():
    hits = O.themes_for({"amenity": "pharmacy", "name": "סופר-פארם"}, "node")
    assert [(t["key"], k, v) for t, k, v in hits] == [("health", "amenity", "pharmacy")]


def test_school_building_is_school_and_building():
    hits = {t["key"] for t, _, _ in O.themes_for({"amenity": "school", "building": "yes"}, "area")}
    assert hits == {"education", "buildings"}


def test_buildings_only_from_areas_roads_only_from_ways():
    assert not O.themes_for({"building": "yes"}, "node")
    assert [t["key"] for t, _, _ in O.themes_for({"highway": "primary"}, "way")] == ["roads"]
    assert not O.themes_for({"highway": "primary"}, "area")
    # a bus stop node is a stop, not a road
    assert [t["key"] for t, _, _ in O.themes_for({"highway": "bus_stop"}, "node")] == ["transport_stops"]


def test_a_tunnel_is_a_road_and_a_tunnel_a_culvert_is_not():
    keys = lambda tags: [t["key"] for t, _, _ in O.themes_for(tags, "way")]
    assert keys({"highway": "trunk", "tunnel": "yes"}) == ["roads", "tunnels"]
    assert keys({"railway": "rail", "tunnel": "yes"}) == ["railways", "tunnels"]
    assert keys({"railway": "rail"}) == ["railways"] and keys({"highway": "trunk"}) == ["roads"]
    assert keys({"highway": "track", "tunnel": "culvert"}) == ["roads"]
    assert keys({"waterway": "canal", "tunnel": "yes"}) == []


def test_railways_are_tracks_and_not_stations_or_old_lines():
    keys = lambda tags: [t["key"] for t, _, _ in O.themes_for(tags, "way")]
    assert keys({"railway": "light_rail"}) == ["railways"]
    assert keys({"railway": "abandoned"}) == [] and keys({"railway": "platform"}) == []
    t = _theme("railways")
    d = dict(zip(O.columns_of(t), O.build_row(t, "way", 7, {"railway": "rail", "service": "yard"},
                                              "railway", "rail", "0102"), strict=True))
    assert (d["tag_value"], d["service"], d["wkb"]) == ("rail", "yard", "0102")


def test_tracks_being_built_have_a_table_of_their_own():
    keys = lambda tags: [t["key"] for t, _, _ in O.themes_for(tags, "way")]
    building = {"railway": "construction", "construction": "rail"}
    assert keys(building) == ["rail_construction"]
    assert keys({**building, "bridge": "yes"}) == keys({**building, "tunnel": "yes"}) == ["rail_construction"]
    assert keys({"railway": "construction", "planned": "light_rail"}) == ["rail_construction"]
    assert keys({"railway": "construction", "construction": "platform"}) == [] and keys({"railway": "proposed"}) == []
    t = _theme("rail_construction")
    d = dict(zip(O.columns_of(t), O.build_row(t, "way", 7, {**building, "opening_date": "2027"},
                                              "railway", "construction", "0102"), strict=True))
    assert (d["kind_he"], d["construction"], d["opening_date"]) == ("מסילה בבנייה", "rail", "2027")


def test_tunnel_row_says_which_ends_are_portals():
    t = _theme("tunnels")
    row = O.build_row(t, "way", 7, {"highway": "trunk", "tunnel": "yes", "tunnel:name:he": "מנהרות הכרמל"},
                      "highway", "trunk", "0102", (True, False))
    d = dict(zip(O.columns_of(t), row, strict=True))
    assert (d["open_start"], d["open_end"]) == ("yes", "no") and d["wkb"] == "0102"
    assert d["tunnel_name_he"] == "מנהרות הכרמל" and d["highway"] == "trunk"
    assert O.is_open_way({"railway": "rail"}) and not O.is_open_way({"railway": "platform"})
    assert not O.is_open_way({"highway": "trunk", "tunnel": "yes"}) and not O.is_open_way({"building": "yes"})


def test_a_bridge_row_says_which_ends_come_down_to_the_ground():
    keys = lambda tags: [t["key"] for t, _, _ in O.themes_for(tags, "way")]
    assert keys({"highway": "trunk", "bridge": "viaduct"}) == ["roads", "bridges"]
    assert keys({"railway": "rail", "bridge": "yes"}) == ["railways", "bridges"]
    assert keys({"highway": "trunk", "bridge": "no"}) == ["roads"]
    t = _theme("bridges")
    row = O.build_row(t, "way", 7, {"highway": "trunk", "bridge": "yes", "bridge:name:he": "גשר עכברה"},
                      "highway", "trunk", "0102", (False, True))
    d = dict(zip(O.columns_of(t), row, strict=True))
    assert (d["open_start"], d["open_end"], d["bridge_name_he"]) == ("no", "yes", "גשר עכברה")
    # another piece of the bridge is not the ground; a tunnel's mouth is
    assert not O.is_ground_way({"highway": "trunk", "bridge": "yes"}) and O.is_ground_way({"highway": "trunk"})
    assert O.is_ground_way({"highway": "trunk", "tunnel": "yes"})
    assert O.is_open_way({"highway": "trunk", "bridge": "yes"})
    assert {t["ends"] for t in O.THEMES if t.get("ends")} == set(O.ENDS)


def test_leisure_polygons_and_points():
    assert [t["key"] for t, _, _ in O.themes_for({"leisure": "park"}, "area")] == ["leisure"]
    assert [t["key"] for t, _, _ in O.themes_for({"leisure": "playground"}, "node")] == ["leisure"]


def test_shelters_rules_order():
    hits = O.themes_for({"amenity": "shelter", "shelter_type": "bomb_shelter"}, "node")
    assert [(t["key"], k, v) for t, k, v in hits] == [("shelters", "shelter_type", "bomb_shelter")]
    hits = O.themes_for({"amenity": "shelter", "shelter_type": "weather_shelter"}, "node")
    assert [(k, v) for _, k, v in hits] == [("amenity", "shelter")]
    hits = O.themes_for({"military": "bunker", "bunker_type": "bomb_shelter"}, "area")
    assert [t["key"] for t, _, _ in hits] == ["shelters"]


def test_no_value_is_not_a_match():
    assert not O.themes_for({"shop": "no"}, "node")


def test_build_row_matches_columns():
    t = _theme("buildings")
    tags = {"building": "apartments", "height": "24.5 m", "building:levels": "8",
            "name:he": "בניין", "addr:city": "חיפה"}
    row = O.build_row(t, "way", 42, tags, "building", "apartments", "0101")
    cols = O.columns_of(t)
    assert len(row) == len(cols)
    d = dict(zip(cols, row))
    assert d["osm_id"] == 42 and d["kind_he"] == "בניין דירות"
    assert d["height_m"] == 24.5 and d["levels"] == 8.0 and d["addr_city"] == "חיפה"
    assert d["wkb"] == "0101" and cols[-1] == "wkb"


def test_parse_number():
    assert O.parse_number("12") == 12.0
    assert O.parse_number("12,5") == 12.5
    assert O.parse_number("30 ft") is None
    assert O.parse_number("3-4") is None
    assert O.parse_number(None) is None


def test_hebrew_labels():
    assert O.he_label("amenity", "pharmacy") == "בית מרקחת"
    assert O.he_label("shop", "supermarket") == "סופרמרקט"
    assert O.he_label("shop", "weird_thing") == "חנות (weird_thing)"
    assert O.he_label("building", "yes") == "מבנה"
    assert O.he_label("foo", "bar") is None
    # every value a theme names has Hebrew
    for t in O.THEMES:
        for k, vals in t["match"]:
            for v in vals or []:
                assert O.he_label(k, v), (k, v)


def test_column_names_are_safe_and_captioned():
    for t in O.THEMES:
        cols = O.columns_of(t)
        assert len(cols) == len(set(cols))
        for c in cols[:-1]:
            assert c.replace("_", "").isalnum() and c == c.lower()
            assert c in O.COLUMN_HE, c


def test_final_sql_shapes():
    ext = '"extensions"'
    pt = O.final_select_sql(_theme("health"), "osm_health__stage", ext)
    assert "ST_PointOnSurface" in pt and "area_m2" in pt and "osm_id::bigint" in pt
    area = O.final_select_sql(_theme("buildings"), "s", ext)
    assert "ST_PointOnSurface" not in area and "ST_MakeValid" in area
    assert '"height_m"::double precision' in area
    line = O.final_select_sql(_theme("roads"), "s", ext)
    assert "area_m2" not in line and "ST_MakeValid" not in line
    build, swap = O.load_statements(_theme("roads"), ext, "over_ro")
    assert any("GRANT SELECT" in s and '"over_ro"' in s for s in build)
    assert swap[0].startswith('DROP TABLE IF EXISTS public."osm_roads"')
    assert 'RENAME TO "osm_roads_geom"' in swap[2]


def test_catalog_records():
    cols = {"osm_health": [{"name": "osm_id", "type": "int8"}, {"name": "kind_he", "type": "text"},
                           {"name": "geom", "type": "geometry"}],
            "append_x": [{"name": "a"}]}
    recs = O.catalog_records(cols, {"osm_health": 9000},
                             {"id": 3, "source_timestamp": "2026-12-13T21:20:00Z"})
    assert len(recs) == 1
    r = recs[0]
    assert r["table"] == "osm_health" and r["kind"] == "osm" and r["source_type"] == "osm"
    assert r["organization"] == "OpenStreetMap" and r["est_rows"] == 9000
    assert r["version_id"] == "osm:2026-12-13T21:20:00Z"
    assert "ODbL" in r["description"] and "OSM" in r["tags"]
    assert {c["name"]: c.get("alias") for c in r["columns"]}["kind_he"] == "סוג"


def test_licence_rule():
    rec = {"table": "osm_health", "source_type": "osm", "source_url": O.SOURCE_PAGE}
    lic = layer_licences.auto_licence(rec)
    assert lic["lic"] == "odbl" and lic["credit"] == "© OpenStreetMap contributors"
    assert lic["lic_url"].startswith("https://opendatacommons.org/licenses/odbl/1-0")
    assert layer_licences.is_open(lic["lic"])


def test_notes():
    assert O.export_note_for_sql("select * from osm_health h join append_x a on true")
    assert O.export_note_for_sql("SELECT count(*) FROM OSM_SHOPS")
    assert O.export_note_for_sql("select * from append_osm_healthy") is None
    assert O.licence_notes(["govmap_23_x", "osm_health"]) == [O.ANALYSIS_NOTE]
    assert O.licence_notes(["govmap_23_x"]) == []
    assert all(ord(ch) < 128 for v in O.export_headers().values() for ch in v)


def test_skip_setting():
    assert O.tables_to_load("") == list(O.TABLES)
    left = O.tables_to_load(" osm_buildings , osm_roads")
    assert "osm_buildings" not in left and "osm_roads" not in left and len(left) == len(O.TABLES) - 2


def test_a_theme_added_since_the_last_load_is_noticed():
    tables = {t: 1 for t in O.TABLES}
    assert O.never_loaded({"tables": tables}) == []
    del tables["osm_tunnels"]
    assert O.never_loaded({"tables": tables}) == ["osm_tunnels"]


def test_staging_table_is_logged_because_xhostd_refuses_unlogged():
    """The first production load (2026-12-18) failed on CREATE UNLOGGED TABLE:
    xhostd's Postgres refuses it. The CI's PostGIS does not, so only this
    guard catches it."""
    sql = O.stage_ddl("osm_health__stage", ["osm_id", "name"])
    assert sql == 'CREATE TABLE public."osm_health__stage" ("osm_id" text, "name" text)'
    src = open(O.__file__, encoding="utf-8").read()
    assert "CREATE UNLOGGED" not in src and "CREATE TEMP" not in src
