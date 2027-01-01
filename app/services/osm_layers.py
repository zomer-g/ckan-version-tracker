"""OpenStreetMap layers: Israel's OSM data as thematic map layers in the append DB.

Why: מפה לעם's analysis workspace sends recipes whole to ``POST /api/analysis/run``
(app/api/analysis.py), which runs them on this database. With OSM in the same
PostGIS, one recipe can mix it with every other layer (pharmacies per CBS
statistical area, schools near welfare frames, ...), with no live Overpass
calls (rate limits) and no database on omap's own server.

Source: Geofabrik's daily extract ``israel-and-palestine-latest.osm.pbf``
(https://download.geofabrik.de/asia/israel-and-palestine.html), re-read once a
week (THEMES below, scheduler job ``osm_layers_weekly``). © OpenStreetMap
contributors, Open Database License 1.0.

Shape. One table per theme (CLAUDE.md: one dataset per table), in ``public``:
``osm_health``, ``osm_education``, ... Every table has the same leading columns

    osm_type   node / way / relation
    osm_id     the OSM id (osm_type + osm_id is the object on openstreetmap.org)
    name, name_he, name_ar, name_en
    tag_key, tag_value   the main tag that put the object in this table
    kind_he    that tag in Hebrew (HE_TAGS)

then a few tags useful for that theme (``EXTRA``; ``:`` in a key becomes
``_``), and ``geom`` (EPSG:4326, GiST-indexed). Point themes give a polygon its
point on surface (always inside it, which is what ``join_within`` tests) and
keep its size in ``area_m2``; leisure and buildings keep the polygons; roads
are lines.

How a load runs (``run_weekly``):

1. A child process (``scripts/osm_extract.py``, its own memory) downloads the
   PBF and streams it once through pyosmium, writing one CSV per theme with the
   geometry as hex WKB. Node locations go to an index file on disk, not RAM.
   pyosmium runs on Linux only here: the server, or CI.
2. This process COPYs each CSV into ``osm_<theme>__new``, builds the typed
   table with its geometry, the GiST index and statistics, grants the console's
   read-only role, and swaps it in for the old table in one short transaction.
   A reader sees last week's table or this week's, never half of one.
3. Every load is logged in ``over_osm_loads`` (the source file's timestamp and
   the row count of every table). That timestamp is the layers' ``version_id``,
   so the map tiles, geo-info, the names index and the analysis cache all move
   to the new data on their own.

Licence (``LICENCE``, ``ANALYSIS_NOTE``, ``EXPORT_NOTE``): a map or an analysis
result is a Produced Work and needs only the credit. Raw rows exported together
with other data form a Derivative Database, which ODbL 1.0 requires to be
offered under the same licence (share-alike). The catalogue records, the
licence block of /geo/layers, the analysis answer and the exports say so.
"""
from __future__ import annotations

import csv
import json
import logging
import os
import re
import time
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

PBF_URL = "https://download.geofabrik.de/asia/israel-and-palestine-latest.osm.pbf"
SOURCE_PAGE = "https://download.geofabrik.de/asia/israel-and-palestine.html"
ORG = "OpenStreetMap"
CREDIT = "© OpenStreetMap contributors"
LICENCE = {
    "lic": "odbl",
    "lic_url": "https://opendatacommons.org/licenses/odbl/1-0/",
    "credit": CREDIT,
    "owner": "OpenStreetMap contributors",
}
COPYRIGHT_URL = "https://www.openstreetmap.org/copyright"
ANALYSIS_NOTE = (
    "מידע מ-OpenStreetMap: © OpenStreetMap contributors, ברישיון ODbL 1.0 "
    "(https://www.openstreetmap.org/copyright). בתוצאת ניתוח, במפה או בתרשים מספיק "
    "לציין את הקרדיט. ייצוא של שורות גולמיות שמשלבות את המידע של OSM עם מידע אחר הוא "
    "מסד נתונים נגזר, ואם מפרסמים אותו, חובה לפרסם אותו ברישיון ODbL 1.0 (שיתוף זהה).")
EXPORT_NOTE = (
    "This export contains OpenStreetMap data, © OpenStreetMap contributors, available "
    "under the Open Database License 1.0 (https://opendatacommons.org/licenses/odbl/1-0/). "
    "Rows combined with other data form a Derivative Database: if you publish it, publish "
    "it under ODbL 1.0 too.")
TAGS = ["OpenStreetMap", "OSM"]
LOADS_TABLE = "over_osm_loads"
TABLE_PREFIX = "osm_"

# ── the themes ──────────────────────────────────────────────────────────────
# match: list of (key, values); values None = any value. The first rule that
# matches gives tag_key / tag_value. geom: point (polygons → point on surface),
# area (polygons kept, nodes as points), line (ways as lines).

_ADDR = ["addr:city", "addr:street", "addr:housenumber"]
_POI = ["operator", "opening_hours", "wheelchair", *_ADDR]

THEMES: list[dict] = [
    {"key": "health", "title": "בריאות: בתי מרקחת, מרפאות, בתי חולים ורופאים", "geom": "point",
     "match": [("amenity", {"pharmacy", "clinic", "hospital", "doctors", "dentist"}),
               ("healthcare", {"pharmacy", "clinic", "hospital", "doctor", "dentist", "centre",
                               "laboratory"})],
     "extra": ["healthcare", "healthcare:speciality", "emergency", "dispensing", *_POI]},
    {"key": "education", "title": "חינוך: בתי ספר, גני ילדים, מעונות, מכללות ואוניברסיטאות",
     "geom": "point",
     "match": [("amenity", {"school", "kindergarten", "childcare", "college", "university"})],
     "extra": ["isced:level", "religion", "operator:type", *_POI]},
    {"key": "worship", "title": "מקומות תפילה: בתי כנסת, מסגדים, כנסיות", "geom": "point",
     "match": [("amenity", {"place_of_worship"})],
     "extra": ["religion", "denomination", *_ADDR]},
    {"key": "public_services", "title": "שירותים ציבוריים: עירייה, דואר, משטרה, כיבוי, ספרייה, מתנ\"ס",
     "geom": "point",
     "match": [("amenity", {"townhall", "post_office", "police", "fire_station", "library",
                            "community_centre", "courthouse", "social_facility"})],
     "extra": ["operator", "opening_hours", "social_facility", *_ADDR]},
    {"key": "shelters", "title": "מקלטים ומחסות", "geom": "point",
     "match": [("shelter_type", {"bomb_shelter", "public_shelter", "air_raid_shelter"}),
               ("bunker_type", {"bomb_shelter", "air_raid_shelter"}),
               ("emergency", {"air_raid_shelter", "bomb_shelter"}),
               ("amenity", {"shelter"})],
     "extra": ["shelter_type", "bunker_type", "access", "capacity", "level", "operator",
               *_ADDR]},
    {"key": "shops", "title": "חנויות ועסקים לפי סוג", "geom": "point",
     "match": [("shop", None)],
     "extra": ["brand", "opening_hours", *_ADDR]},
    {"key": "food", "title": "אוכל ושתייה: מסעדות, בתי קפה, מזון מהיר", "geom": "point",
     "match": [("amenity", {"restaurant", "cafe", "fast_food", "bar", "pub", "ice_cream",
                            "food_court", "biergarten"})],
     "extra": ["cuisine", "diet:kosher", "brand", "opening_hours", *_ADDR]},
    {"key": "leisure", "title": "פנאי ופארקים: גינות, גני שעשועים, שמורות", "geom": "area",
     "match": [("leisure", {"park", "garden", "playground", "nature_reserve", "dog_park",
                            "picnic_site", "common", "recreation_ground", "beach_resort",
                            "water_park", "fitness_station"}),
               ("landuse", {"recreation_ground", "village_green"}),
               ("boundary", {"national_park", "protected_area"})],
     "extra": ["access", "operator", "protect_class"]},
    {"key": "transport_stops", "title": "תחנות תחבורה ציבורית: אוטובוס, רכבת, רכבת קלה",
     "geom": "point",
     "match": [("highway", {"bus_stop"}),
               ("railway", {"station", "halt", "tram_stop"}),
               ("amenity", {"bus_station"}),
               ("public_transport", {"station"})],
     "extra": ["ref", "network", "operator", "station", "shelter", "bench", "route_ref"]},
    {"key": "parking", "title": "חניונים", "geom": "point",
     "match": [("amenity", {"parking", "parking_entrance", "bicycle_parking",
                            "motorcycle_parking"})],
     "extra": ["parking", "access", "fee", "capacity", "operator", *_ADDR]},
    {"key": "sport", "title": "ספורט: מגרשים, אולמות, אצטדיונים, בריכות", "geom": "point",
     "match": [("leisure", {"pitch", "sports_centre", "stadium", "track", "swimming_pool",
                            "fitness_centre", "ice_rink", "sports_hall"})],
     "extra": ["sport", "surface", "access", "operator"]},
    {"key": "tourism", "title": "תיירות ומורשת: מלונות, אטרקציות, מוזיאונים, תצפיות, אתרים היסטוריים",
     "geom": "point",
     "match": [("tourism", None), ("historic", None)],
     "extra": ["tourism", "historic", "stars", "operator", "website", *_ADDR]},
    {"key": "roads", "title": "כבישים ודרכים לפי סוג", "geom": "line",
     "match": [("highway", {"motorway", "trunk", "primary", "secondary", "tertiary",
                            "motorway_link", "trunk_link", "primary_link", "secondary_link",
                            "tertiary_link", "unclassified", "residential", "living_street",
                            "service", "pedestrian", "track", "road"})],
     "extra": ["ref", "oneway", "maxspeed", "lanes", "surface", "bridge", "tunnel"]},
    # Tracks of every kind, also those on a bridge or in a tunnel. ``service``: yard, siding, spur, crossover.
    {"key": "railways", "title": "מסילות: רכבת, רכבת קלה ורכבלים על מסילה", "geom": "line",
     "match": [("railway", {"rail", "light_rail", "subway", "tram", "narrow_gauge", "funicular"})],
     "extra": ["ref", "service", "usage", "electrified", "gauge", "maxspeed", "bridge", "tunnel", "layer"]},
    # Tracks that are being built: railway=construction, and what they will be in ``construction`` (or, on some
    # ways, only in one of the other keys). Not in osm_railways, osm_bridges or osm_tunnels: nothing runs on them yet.
    {"key": "rail_construction", "title": "מסילות בבנייה: רכבת ורכבת קלה, עוד לא בשימוש", "geom": "line",
     "match": [("railway", {"construction"})],
     "skip": ("construction", {"platform", "station", "halt", "tram_stop"}),
     "extra": ["construction", "railway:construction", "construction:railway", "planned", "proposed",
               "opening_date", "service", "bridge", "tunnel", "layer"]},
    # Ways that run through a tunnel (roads, rail, foot, cycle); culverts carry water, not a way.
    # open_start / open_end say whether an open road or track goes on from that end, which is
    # what makes it a portal and not an underground station. OSM has no height for a tunnel.
    {"key": "tunnels", "title": "מנהרות: כבישים, מסילות ושבילים שעוברים בתוך מנהרה", "geom": "line",
     "need": ("tunnel", {"yes", "building_passage", "covered", "avalanche_protector", "passage"}),
     "match": [("highway", {"motorway", "trunk", "primary", "secondary", "tertiary",
                            "motorway_link", "trunk_link", "primary_link", "secondary_link",
                            "tertiary_link", "unclassified", "residential", "living_street",
                            "service", "pedestrian", "track", "road", "busway", "footway",
                            "cycleway", "path", "steps"}),
               ("railway", {"rail", "light_rail", "subway", "tram", "narrow_gauge", "funicular"})],
     "extra": ["tunnel", "highway", "railway", "ref", "tunnel:name", "tunnel:name:he", "layer",
               "length", "oneway", "maxspeed", "lanes"],
     "ends": "open"},
    # Ways on a bridge. open_start / open_end: a road or track that is not on a bridge goes on
    # from that end, so the deck meets the ground there (a bridge is often several ways in a row).
    {"key": "bridges", "title": "גשרים: כבישים, מסילות ושבילים שעוברים על גשר", "geom": "line",
     "need": ("bridge", {"yes", "viaduct", "cantilever", "covered", "movable", "aqueduct",
                         "boardwalk", "trestle"}),
     "match": [("highway", {"motorway", "trunk", "primary", "secondary", "tertiary",
                            "motorway_link", "trunk_link", "primary_link", "secondary_link",
                            "tertiary_link", "unclassified", "residential", "living_street",
                            "service", "pedestrian", "track", "road", "busway", "footway",
                            "cycleway", "path", "steps"}),
               ("railway", {"rail", "light_rail", "subway", "tram", "narrow_gauge", "funicular"})],
     "extra": ["bridge", "highway", "railway", "ref", "bridge:name", "bridge:name:he",
               "bridge:structure", "layer", "length", "height", "width", "oneway", "lanes"],
     "ends": "ground"},
    {"key": "buildings", "title": "מבנים (פוליגונים, עם גובה וקומות כשיש)", "geom": "area",
     "match": [("building", None)],
     "extra": ["height", "building:levels", *_ADDR],
     "numeric": True},
]
THEME_BY_KEY = {t["key"]: t for t in THEMES}
for _t in THEMES:
    _t["table"] = TABLE_PREFIX + _t["key"]
TABLES = {t["table"]: t for t in THEMES}
# Every key that can put an object in some theme: the file is filtered on
# these before anything reaches Python, areas included.
FILTER_KEYS = sorted({k for t in THEMES for k, _ in t["match"]})

BASE_COLUMNS = ["osm_type", "osm_id", "name", "name_he", "name_ar", "name_en",
                "tag_key", "tag_value", "kind_he"]

COLUMN_HE = {
    "osm_type": "סוג אובייקט ב-OSM", "osm_id": "מזהה OSM", "name": "שם",
    "name_he": "שם בעברית", "name_ar": "שם בערבית", "name_en": "שם באנגלית",
    "tag_key": "מפתח התגית", "tag_value": "ערך התגית", "kind_he": "סוג",
    "area_m2": "שטח (מ\"ר)", "height_m": "גובה (מ')", "levels": "קומות",
    "addr_city": "יישוב", "addr_street": "רחוב", "addr_housenumber": "מספר בית",
    "operator": "מפעיל", "opening_hours": "שעות פתיחה", "wheelchair": "נגישות לכיסא גלגלים",
    "healthcare": "שירות בריאות", "healthcare_speciality": "התמחות", "emergency": "חירום",
    "dispensing": "ניפוק מרשמים", "isced_level": "רמת חינוך (ISCED)", "religion": "דת",
    "operator_type": "סוג מפעיל", "denomination": "זרם", "social_facility": "סוג שירות רווחה",
    "shelter_type": "סוג מחסה", "bunker_type": "סוג בונקר", "access": "גישה",
    "capacity": "קיבולת", "level": "קומה", "brand": "מותג", "cuisine": "מטבח",
    "diet_kosher": "כשרות", "protect_class": "דרגת הגנה", "ref": "מספר / קוד",
    "network": "רשת", "station": "סוג תחנה", "shelter": "סככה", "bench": "ספסל",
    "route_ref": "קווים", "parking": "סוג חניה", "fee": "בתשלום", "sport": "ענף ספורט",
    "surface": "משטח", "tourism": "תיירות", "historic": "היסטורי", "stars": "כוכבים",
    "website": "אתר", "oneway": "חד סטרי", "maxspeed": "מהירות מרבית", "lanes": "נתיבים",
    "bridge": "גשר", "tunnel": "מנהרה", "height": "גובה (כפי שנכתב)",
    "building_levels": "קומות (כפי שנכתב)",
    "service": "מסילת שירות (חצר, עקיפה, שלוחה)", "usage": "שימוש", "electrified": "חשמול", "gauge": "רוחב המסילה (מ\"מ)",
    "construction": "מה נבנה (OSM)", "railway_construction": "מה נבנה, בתגית railway:construction",
    "construction_railway": "מה נבנה, בתגית construction:railway", "planned": "מתוכנן (OSM)", "proposed": "מוצע (OSM)",
    "opening_date": "מועד פתיחה צפוי, כפי שנכתב ב-OSM",
    "highway": "סוג הדרך (OSM)", "railway": "סוג המסילה (OSM)",
    "bridge_name": "שם הגשר", "bridge_name_he": "שם הגשר בעברית", "bridge_structure": "מבנה הגשר",
    "width": "רוחב (כפי שנכתב)",
    "tunnel_name": "שם המנהרה", "tunnel_name_he": "שם המנהרה בעברית",
    "layer": "שכבה (מתחת או מעל, לא גובה)", "length": "אורך (כפי שנכתב)",
    "open_start": "בתחילת הקו: המשך בדרך פתוחה", "open_end": "בסוף הקו: המשך בדרך פתוחה",
}


def col_name(tag: str) -> str:
    """OSM key → column name: ``addr:city`` → ``addr_city``."""
    return re.sub(r"[^a-z0-9_]", "_", tag.lower())


def columns_of(theme: dict) -> list[str]:
    """The CSV / staging columns of a theme, in order (``wkb`` last)."""
    cols = list(BASE_COLUMNS) + [col_name(k) for k in theme["extra"]]
    if theme.get("numeric"):
        cols += ["height_m", "levels"]
    if theme.get("ends"):
        cols += ["open_start", "open_end"]
    return cols + ["wkb"]


# ── Hebrew tag catalogue ────────────────────────────────────────────────────
# (key, value) → Hebrew. (key, "*") is the fallback for any value of the key.

HE_TAGS: dict[tuple[str, str], str] = {
    # health
    ("amenity", "pharmacy"): "בית מרקחת", ("amenity", "clinic"): "מרפאה",
    ("amenity", "hospital"): "בית חולים", ("amenity", "doctors"): "רופא / מרפאת רופאים",
    ("amenity", "dentist"): "רופא שיניים",
    ("healthcare", "pharmacy"): "בית מרקחת", ("healthcare", "clinic"): "מרפאה",
    ("healthcare", "hospital"): "בית חולים", ("healthcare", "doctor"): "רופא",
    ("healthcare", "dentist"): "רופא שיניים", ("healthcare", "centre"): "מרכז רפואי",
    ("healthcare", "laboratory"): "מעבדה רפואית",
    # education
    ("amenity", "school"): "בית ספר", ("amenity", "kindergarten"): "גן ילדים",
    ("amenity", "childcare"): "מעון / פעוטון", ("amenity", "college"): "מכללה",
    ("amenity", "university"): "אוניברסיטה",
    # worship and religion
    ("amenity", "place_of_worship"): "מקום תפילה",
    ("religion", "jewish"): "יהדות", ("religion", "muslim"): "אסלאם",
    ("religion", "christian"): "נצרות", ("religion", "druze"): "דרוזים",
    ("religion", "bahai"): "בהאים",
    # public services
    ("amenity", "townhall"): "עירייה / מועצה", ("amenity", "post_office"): "סניף דואר",
    ("amenity", "police"): "תחנת משטרה", ("amenity", "fire_station"): "תחנת כיבוי אש",
    ("amenity", "library"): "ספרייה", ("amenity", "community_centre"): "מתנ\"ס / מרכז קהילתי",
    ("amenity", "courthouse"): "בית משפט", ("amenity", "social_facility"): "מסגרת רווחה",
    # shelters
    ("amenity", "shelter"): "מחסה", ("shelter_type", "bomb_shelter"): "מקלט",
    ("shelter_type", "public_shelter"): "מקלט ציבורי",
    ("shelter_type", "air_raid_shelter"): "מקלט", ("bunker_type", "bomb_shelter"): "מקלט",
    ("bunker_type", "air_raid_shelter"): "מקלט", ("emergency", "air_raid_shelter"): "מקלט",
    ("emergency", "bomb_shelter"): "מקלט",
    ("shelter_type", "weather_shelter"): "מחסה מגשם", ("shelter_type", "picnic_shelter"): "סככת פיקניק",
    ("shelter_type", "public_transport"): "סככת תחנה",
    # shops
    ("shop", "*"): "חנות", ("shop", "supermarket"): "סופרמרקט",
    ("shop", "convenience"): "מכולת", ("shop", "bakery"): "מאפייה",
    ("shop", "butcher"): "אטליז", ("shop", "greengrocer"): "ירקן",
    ("shop", "clothes"): "חנות בגדים", ("shoes", "*"): "נעליים", ("shop", "shoes"): "חנות נעליים",
    ("shop", "hairdresser"): "מספרה", ("shop", "beauty"): "מכון יופי",
    ("shop", "mobile_phone"): "טלפונים ניידים", ("shop", "electronics"): "אלקטרוניקה",
    ("shop", "hardware"): "כלי עבודה / חומרי בניין", ("shop", "doityourself"): "עשה זאת בעצמך",
    ("shop", "furniture"): "רהיטים", ("shop", "optician"): "אופטיקה",
    ("shop", "jewelry"): "תכשיטים", ("shop", "books"): "ספרים", ("shop", "kiosk"): "קיוסק",
    ("shop", "alcohol"): "משקאות", ("shop", "car"): "סוכנות רכב",
    ("shop", "car_repair"): "מוסך", ("shop", "car_parts"): "חלקי רכב",
    ("shop", "bicycle"): "אופניים", ("shop", "florist"): "פרחים", ("shop", "gift"): "מתנות",
    ("shop", "toys"): "צעצועים", ("shop", "pet"): "חיות מחמד",
    ("shop", "mall"): "קניון", ("shop", "department_store"): "כלבו",
    ("shop", "laundry"): "מכבסה", ("shop", "dry_cleaning"): "ניקוי יבש",
    ("shop", "tailor"): "חייט", ("shop", "cosmetics"): "קוסמטיקה",
    ("shop", "chemist"): "פארם", ("shop", "stationery"): "כלי כתיבה",
    ("shop", "tobacco"): "טבק", ("shop", "variety_store"): "הכל בשקל / כלבו",
    ("shop", "deli"): "מעדנייה", ("shop", "confectionery"): "ממתקים",
    ("shop", "seafood"): "דגים", ("shop", "computer"): "מחשבים",
    ("shop", "travel_agency"): "סוכנות נסיעות", ("shop", "interior_decoration"): "עיצוב הבית",
    ("shop", "houseware"): "כלי בית", ("shop", "photo"): "צילום",
    ("shop", "sports"): "ציוד ספורט", ("shop", "art"): "אמנות",
    ("shop", "music"): "מוזיקה", ("shop", "lottery"): "הגרלות / לוטו",
    ("shop", "tyres"): "צמיגים", ("shop", "garden_centre"): "משתלה",
    ("shop", "nuts"): "פיצוחים", ("shop", "spices"): "תבלינים", ("shop", "wine"): "יין",
    ("shop", "religion"): "תשמישי קדושה", ("shop", "vacant"): "חנות ריקה",
    # food and drink
    ("amenity", "restaurant"): "מסעדה", ("amenity", "cafe"): "בית קפה",
    ("amenity", "fast_food"): "מזון מהיר", ("amenity", "bar"): "בר", ("amenity", "pub"): "פאב",
    ("amenity", "ice_cream"): "גלידריה", ("amenity", "food_court"): "מתחם מזון",
    ("amenity", "biergarten"): "גן בירה",
    # leisure and parks
    ("leisure", "park"): "פארק / גן ציבורי", ("leisure", "garden"): "גינה",
    ("leisure", "playground"): "גן שעשועים", ("leisure", "nature_reserve"): "שמורת טבע",
    ("leisure", "dog_park"): "גינת כלבים", ("leisure", "picnic_site"): "אתר פיקניק",
    ("leisure", "common"): "שטח ציבורי פתוח", ("leisure", "recreation_ground"): "שטח נופש",
    ("leisure", "beach_resort"): "חוף רחצה", ("leisure", "water_park"): "פארק מים",
    ("leisure", "fitness_station"): "מתקן כושר",
    ("landuse", "recreation_ground"): "שטח נופש", ("landuse", "village_green"): "שטח ירוק",
    ("boundary", "national_park"): "גן לאומי", ("boundary", "protected_area"): "שטח מוגן",
    # transport
    ("highway", "bus_stop"): "תחנת אוטובוס", ("railway", "station"): "תחנת רכבת",
    ("railway", "halt"): "תחנת רכבת (עצירה)", ("railway", "tram_stop"): "תחנת רכבת קלה",
    ("amenity", "bus_station"): "תחנה מרכזית / מסוף אוטובוסים",
    ("public_transport", "station"): "תחנת תחבורה ציבורית",
    ("station", "light_rail"): "רכבת קלה", ("station", "subway"): "רכבת תחתית",
    # parking
    ("amenity", "parking"): "חניון", ("amenity", "parking_entrance"): "כניסה לחניון",
    ("amenity", "bicycle_parking"): "חניית אופניים", ("amenity", "motorcycle_parking"): "חניית אופנועים",
    ("parking", "surface"): "חניון פתוח", ("parking", "underground"): "חניון תת-קרקעי",
    ("parking", "multi-storey"): "חניון קומות", ("parking", "street_side"): "חניה בצד הדרך",
    # sport
    ("leisure", "pitch"): "מגרש ספורט", ("leisure", "sports_centre"): "מרכז ספורט",
    ("leisure", "stadium"): "אצטדיון", ("leisure", "track"): "מסלול ריצה",
    ("leisure", "swimming_pool"): "בריכת שחייה", ("leisure", "fitness_centre"): "חדר כושר",
    ("leisure", "ice_rink"): "משטח החלקה", ("leisure", "sports_hall"): "אולם ספורט",
    ("sport", "soccer"): "כדורגל", ("sport", "basketball"): "כדורסל",
    ("sport", "tennis"): "טניס", ("sport", "swimming"): "שחייה",
    ("sport", "volleyball"): "כדורעף", ("sport", "multi"): "רב-תכליתי",
    # tourism and heritage
    ("tourism", "*"): "תיירות", ("tourism", "hotel"): "מלון", ("tourism", "hostel"): "אכסניה",
    ("tourism", "guest_house"): "צימר / בית הארחה", ("tourism", "apartment"): "דירת נופש",
    ("tourism", "motel"): "מוטל", ("tourism", "camp_site"): "חניון לילה / קמפינג",
    ("tourism", "attraction"): "אטרקציה", ("tourism", "museum"): "מוזיאון",
    ("tourism", "viewpoint"): "נקודת תצפית", ("tourism", "information"): "מידע לתיירים",
    ("tourism", "artwork"): "יצירת אמנות", ("tourism", "picnic_site"): "אתר פיקניק",
    ("tourism", "zoo"): "גן חיות", ("tourism", "theme_park"): "פארק שעשועים",
    ("tourism", "gallery"): "גלריה",
    ("historic", "*"): "אתר היסטורי", ("historic", "memorial"): "אנדרטה / הנצחה",
    ("historic", "monument"): "מונומנט", ("historic", "archaeological_site"): "אתר ארכאולוגי",
    ("historic", "ruins"): "חורבה", ("historic", "castle"): "מבצר / טירה",
    ("historic", "tomb"): "קבר", ("historic", "wayside_shrine"): "מקום קדוש",
    ("historic", "building"): "מבנה היסטורי",
    # roads
    ("highway", "motorway"): "כביש מהיר", ("highway", "trunk"): "דרך ראשית (בין-עירונית)",
    ("highway", "primary"): "דרך ראשית", ("highway", "secondary"): "דרך משנית",
    ("highway", "tertiary"): "דרך מקומית ראשית", ("highway", "motorway_link"): "מחלף (כביש מהיר)",
    ("highway", "trunk_link"): "מחלף (דרך ראשית)", ("highway", "primary_link"): "מחבר (דרך ראשית)",
    ("highway", "secondary_link"): "מחבר (דרך משנית)", ("highway", "tertiary_link"): "מחבר (דרך מקומית)",
    ("highway", "unclassified"): "דרך לא מסווגת", ("highway", "residential"): "רחוב מגורים",
    ("highway", "living_street"): "רחוב משולב", ("highway", "service"): "דרך שירות / גישה",
    ("highway", "pedestrian"): "מדרחוב", ("highway", "track"): "דרך עפר",
    ("highway", "road"): "דרך (לא ידוע)", ("highway", "busway"): "נתיב תחבורה ציבורית",
    ("highway", "footway"): "מעבר להולכי רגל", ("highway", "cycleway"): "שביל אופניים",
    ("highway", "path"): "שביל", ("highway", "steps"): "מדרגות",
    ("railway", "rail"): "מסילת רכבת", ("railway", "light_rail"): "רכבת קלה",
    ("railway", "subway"): "רכבת תחתית", ("railway", "tram"): "חשמלית",
    ("railway", "construction"): "מסילה בבנייה",
    ("railway", "narrow_gauge"): "מסילה צרה", ("railway", "funicular"): "פוניקולר",
    # buildings
    ("building", "*"): "מבנה", ("building", "yes"): "מבנה", ("building", "house"): "בית",
    ("building", "residential"): "מבנה מגורים", ("building", "apartments"): "בניין דירות",
    ("building", "detached"): "בית צמוד קרקע", ("building", "commercial"): "מבנה מסחרי",
    ("building", "industrial"): "מבנה תעשייה", ("building", "retail"): "מבנה מסחר",
    ("building", "school"): "בית ספר", ("building", "synagogue"): "בית כנסת",
    ("building", "mosque"): "מסגד", ("building", "church"): "כנסייה",
    ("building", "hospital"): "בית חולים", ("building", "public"): "מבנה ציבור",
    ("building", "office"): "מבנה משרדים", ("building", "warehouse"): "מחסן",
    ("building", "roof"): "גג / סככה", ("building", "greenhouse"): "חממה",
    ("building", "farm_auxiliary"): "מבנה חקלאי", ("building", "shed"): "מחסן קטן",
    ("building", "garage"): "חניה מקורה / מוסך", ("building", "construction"): "מבנה בבנייה",
    ("building", "bunker"): "בונקר", ("building", "kindergarten"): "גן ילדים",
    ("building", "university"): "אוניברסיטה", ("building", "hotel"): "מלון",
    ("building", "train_station"): "תחנת רכבת", ("building", "ruins"): "חורבה",
}


def he_label(key: str, value: str) -> str | None:
    """Hebrew for a tag; for a key with a catch-all, the catch-all and the value."""
    he = HE_TAGS.get((key, value))
    if he:
        return he
    base = HE_TAGS.get((key, "*"))
    if base:
        return f"{base} ({value})" if value not in ("yes", "*") else base
    return None


def tag_catalogue() -> dict:
    """The Hebrew tag catalogue and the themes, for GET /api/tables/geo/osm-tags."""
    return {
        "source": ORG, "credit": CREDIT, "licence": LICENCE,
        "themes": [{"table": t["table"], "title": t["title"], "geom": t["geom"],
                    "match": [{"key": k, "values": sorted(v) if v else None}
                              for k, v in t["match"]]} for t in THEMES],
        "tags": [{"key": k, "value": v, "he": he} for (k, v), he in sorted(HE_TAGS.items())],
        "columns": COLUMN_HE,
    }


# ── classify and build rows (pure; pyosmium-free, tested) ──────────────────

_NUM = re.compile(r"^\s*(-?\d+(?:[.,]\d+)?)\s*(m|meters?|metres?|מ'?)?\s*$", re.I)


def parse_number(v: str | None) -> float | None:
    """'12', '12.5 m', '12,5' → float; anything else (feet, ranges, words) → None."""
    if not v:
        return None
    m = _NUM.match(v)
    if not m:
        return None
    try:
        return float(m.group(1).replace(",", "."))
    except ValueError:
        return None


def match_theme(theme: dict, tags: dict) -> tuple[str, str] | None:
    """(key, value) of the first rule of ``theme`` the tags satisfy, else None."""
    need = theme.get("need")
    if need and tags.get(need[0]) not in need[1]:
        return None
    skip = theme.get("skip")
    if skip and tags.get(skip[0]) in skip[1]:
        return None
    for key, values in theme["match"]:
        v = tags.get(key)
        if v is None or v == "no":
            continue
        if values is None or v in values:
            return key, v
    return None


def themes_for(tags: dict, geom_kind: str) -> list[tuple[dict, str, str]]:
    """Every theme an object belongs to, given what geometry it has.

    ``geom_kind``: ``node``, ``area`` (a closed way or a multipolygon that
    assembled), or ``way`` (a way that is not an area). Lines come only from
    ways; buildings only from areas; points from nodes, areas and stray open
    ways that carry a point tag."""
    out = []
    for t in THEMES:
        g = t["geom"]
        if g == "line":
            ok = geom_kind == "way"
        elif t["key"] == "buildings":
            ok = geom_kind == "area"
        elif g == "area":
            ok = geom_kind in ("node", "area")
        else:
            ok = True
        if not ok:
            continue
        hit = match_theme(t, tags)
        if hit:
            out.append((t, hit[0], hit[1]))
    return out


def is_open_way(tags: dict) -> bool:
    """A road or track in use that is not inside a tunnel: what a portal leads to."""
    if tags.get("tunnel") not in (None, "no", "culvert"):
        return False
    return any(tags.get(k) not in (None, "no", "proposed", "construction", "abandoned", "razed",
                                   "platform", "disused") for k in ("highway", "railway"))


def is_ground_way(tags: dict) -> bool:
    """A road or track in use that is not on a bridge: what a bridge comes down to."""
    return tags.get("bridge") in (None, "no") and is_open_way({**tags, "tunnel": None})


def build_row(theme: dict, osm_type: str, osm_id: int, tags: dict, key: str, value: str,
              wkb: str, ends: tuple[bool, bool] | None = None) -> list:
    """One CSV row of ``theme``: columns_of(theme) in order. ``ends``: for a theme with
    "ends", whether a way of that kind (ENDS) goes on from the line's first and last node."""
    row = [osm_type, osm_id, tags.get("name"), tags.get("name:he"), tags.get("name:ar"),
           tags.get("name:en"), key, value, he_label(key, value)]
    row += [tags.get(k) for k in theme["extra"]]
    if theme.get("numeric"):
        row += [parse_number(tags.get("height")), parse_number(tags.get("building:levels"))]
    if theme.get("ends"):
        row += ["yes" if e else "no" for e in ends or (False, False)]
    return row + [wkb]


# A theme's "ends" → the ways that count as going on from its lines' ends.
ENDS = {"open": is_open_way, "ground": is_ground_way}


# ── extraction (pyosmium; Linux) ────────────────────────────────────────────

def extract(pbf_path: str, out_dir: str, *, node_index: str | None = None) -> dict:
    """Stream the PBF once and write ``<table>.csv`` per theme into ``out_dir``.

    Returns {"tables": {table: rows}, "timestamp": the file's replication
    timestamp (ISO) or None, "seconds": ...}. Node locations are kept in
    ``node_index`` (default: a sparse file array next to the output), so RAM
    stays flat whatever the extract's size."""
    import osmium  # noqa: PLC0415: heavy, Linux-only; imported where used

    os.makedirs(out_dir, exist_ok=True)
    idx = node_index or f"sparse_file_array,{os.path.join(out_dir, 'nodes.idx')}"
    files, writers, counts = {}, {}, {}
    for t in THEMES:
        f = open(os.path.join(out_dir, t["table"] + ".csv"), "w", newline="", encoding="utf-8")
        w = csv.writer(f)
        w.writerow(columns_of(t))
        files[t["table"]], writers[t["table"]], counts[t["table"]] = f, w, 0
    wkbf = osmium.geom.WKBFactory()
    held: list[tuple] = []      # rows of an "ends" theme, written after the second pass

    def emit(kind: str, osm_type: str, osm_id: int, tags: dict, make, ends=None) -> None:
        hits = themes_for(tags, kind)
        if not hits:
            return
        try:
            wkb = make()
        except Exception:  # noqa: BLE001: missing node locations, broken rings
            return
        for theme, key, value in hits:
            if theme.get("ends"):
                held.append((theme, osm_type, osm_id, tags, key, value, wkb, ends))
                continue
            writers[theme["table"]].writerow(build_row(theme, osm_type, osm_id, tags, key, value, wkb))
            counts[theme["table"]] += 1

    class Handler(osmium.SimpleHandler):
        def node(self, n):
            if len(n.tags):
                emit("node", "node", n.id, {t.k: t.v for t in n.tags},
                     lambda: wkbf.create_point(n))

        def way(self, w):
            tags = {t.k: t.v for t in w.tags}
            # A closed way that is an area comes again through area(); here only
            # its line themes (roads), and point themes when it is not closed.
            if w.is_closed() and tags.get("area") != "no" and not tags.get("highway"):
                return
            emit("way", "way", w.id, tags, lambda: wkbf.create_linestring(w),
                 (w.nodes[0].ref, w.nodes[-1].ref) if len(w.nodes) else None)

        def area(self, a):
            tags = {t.k: t.v for t in a.tags}
            emit("area", "way" if a.from_way() else "relation", a.orig_id(), tags,
                 lambda: wkbf.create_multipolygon(a))

    class Ends(osmium.SimpleHandler):
        """Which of the held lines' end nodes each kind of way (ENDS) also touches."""
        def __init__(self, ids):
            super().__init__()
            self.ids, self.on = ids, {k: set() for k in ENDS}

        def way(self, w):
            hit = [n.ref for n in w.nodes if n.ref in self.ids]
            if hit:
                tags = {t.k: t.v for t in w.tags}
                for k, fits in ENDS.items():
                    if fits(tags):
                        self.on[k].update(hit)

    t0 = time.monotonic()
    stamp = None
    try:
        hdr = osmium.io.Reader(pbf_path, osmium.osm.osm_entity_bits.NOTHING).header()
        stamp = hdr.get("osmosis_replication_timestamp") or None
    except Exception:  # noqa: BLE001: a missing header field is not fatal
        logger.debug("osm: no replication timestamp", exc_info=True)
    try:
        Handler().apply_file(pbf_path, locations=True, idx=idx,
                             filters=[osmium.filter.KeyFilter(*FILTER_KEYS)])
        if held:
            e = Ends({n for h in held for n in h[7] or ()})
            e.apply_file(pbf_path, filters=[osmium.filter.EntityFilter(osmium.osm.WAY),
                                            osmium.filter.KeyFilter("highway", "railway")])
            for theme, *rest, ends in held:
                writers[theme["table"]].writerow(
                    build_row(theme, *rest, tuple(n in e.on[theme["ends"]] for n in ends or ()) or None))
                counts[theme["table"]] += 1
    finally:
        for f in files.values():
            f.close()
        idx_file = os.path.join(out_dir, "nodes.idx")
        if os.path.exists(idx_file):
            os.remove(idx_file)
    return {"tables": counts, "timestamp": stamp, "seconds": round(time.monotonic() - t0, 1)}


# ── loading into PostGIS ────────────────────────────────────────────────────

def _qi(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def final_select_sql(theme: dict, stage: str, ext: str) -> str:
    """SELECT that turns the staged text rows into the typed table."""
    g = f"{ext}.ST_SetSRID({ext}.ST_GeomFromWKB(decode(wkb, 'hex')), 4326)"
    valid = f"(CASE WHEN {ext}.ST_IsValid(g) THEN g ELSE {ext}.ST_MakeValid(g) END)"
    cols = []
    for c in columns_of(theme)[:-1]:
        if c == "osm_id":
            cols.append("osm_id::bigint AS osm_id")
        elif c in ("height_m", "levels"):
            cols.append(f"{_qi(c)}::double precision AS {_qi(c)}")
        else:
            cols.append(_qi(c))
    if theme["geom"] == "point":
        cols.append(f"CASE WHEN {ext}.GeometryType(g) IN ('POLYGON','MULTIPOLYGON') "
                    f"THEN round({ext}.ST_Area(g::{ext}.geography))::double precision END AS area_m2")
        geom = f"CASE WHEN {ext}.GeometryType(g) = 'POINT' THEN g ELSE {ext}.ST_PointOnSurface({valid}) END"
    elif theme["geom"] == "area":
        cols.append(f"CASE WHEN {ext}.GeometryType(g) IN ('POLYGON','MULTIPOLYGON') "
                    f"THEN round({ext}.ST_Area(g::{ext}.geography))::double precision END AS area_m2")
        geom = f"CASE WHEN {ext}.GeometryType(g) = 'POINT' THEN g ELSE {valid} END"
    else:
        geom = "g"
    return (f"SELECT {', '.join(cols)}, {geom} AS geom "
            f"FROM (SELECT *, {g} AS g FROM public.{_qi(stage)}) s")


def load_statements(theme: dict, ext: str, role: str | None) -> tuple[list[str], list[str]]:
    """(build, swap) statements for one theme. ``build`` makes ``<table>__new``
    from ``<table>__stage``; ``swap`` replaces the live table in one transaction."""
    t = theme["table"]
    new, stage = t + "__new", t + "__stage"
    build = [
        f"DROP TABLE IF EXISTS public.{_qi(new)}",
        f"CREATE TABLE public.{_qi(new)} AS {final_select_sql(theme, stage, ext)}",
        f"DROP TABLE IF EXISTS public.{_qi(stage)}",
        f"CREATE INDEX {_qi(new + '_geom')} ON public.{_qi(new)} USING gist (geom)",
        f"CREATE INDEX {_qi(new + '_tag')} ON public.{_qi(new)} (tag_value)",
        f"ANALYZE public.{_qi(new)}",
    ]
    if role:
        build.append(f"GRANT SELECT ON public.{_qi(new)} TO {_qi(role)}")
    swap = [
        f"DROP TABLE IF EXISTS public.{_qi(t)}",
        f"ALTER TABLE public.{_qi(new)} RENAME TO {_qi(t)}",
        f"ALTER INDEX public.{_qi(new + '_geom')} RENAME TO {_qi(t + '_geom')}",
        f"ALTER INDEX public.{_qi(new + '_tag')} RENAME TO {_qi(t + '_tag')}",
    ]
    return build, swap


def loads_ddl() -> str:
    return f"""CREATE TABLE IF NOT EXISTS public.{_qi(LOADS_TABLE)} (
        id bigserial PRIMARY KEY,
        started_at timestamptz NOT NULL DEFAULT now(),
        finished_at timestamptz,
        source_url text NOT NULL,
        source_timestamp text,
        status text NOT NULL DEFAULT 'running',
        tables jsonb,
        seconds jsonb,
        error text)"""


def stage_ddl(stage: str, cols: list[str]) -> str:
    """The staging table a theme's CSV is COPYed into (pure). A plain, logged
    table: xhostd's Postgres refuses UNLOGGED ("UNLOGGED tables and sequences
    are not supported on xhost": it backs up and restores only logged data),
    and the first production load failed on exactly this, 2026-12-18. Not
    TEMP either, for the reason index_mirror._append gives: temp tables live
    in the session's small local buffer pool."""
    return (f"CREATE TABLE public.{_qi(stage)} ("
            + ", ".join(f"{_qi(c)} text" for c in cols) + ")")


async def load_dir(conn, out_dir: str, *, ext: str, role: str | None = None,
                   only: list[str] | None = None) -> dict:
    """COPY every theme's CSV in ``out_dir`` and swap the tables in. Returns
    {table: rows} and per-table seconds. ``conn`` is an asyncpg connection."""
    rows, secs = {}, {}
    for theme in THEMES:
        if only and theme["table"] not in only:
            continue
        path = os.path.join(out_dir, theme["table"] + ".csv")
        if not os.path.exists(path):
            continue
        t0 = time.monotonic()
        stage = theme["table"] + "__stage"
        cols = columns_of(theme)
        await conn.execute(f"DROP TABLE IF EXISTS public.{_qi(stage)}")
        await conn.execute(stage_ddl(stage, cols))
        await conn.copy_to_table(stage, schema_name="public", source=path, columns=cols,
                                 format="csv", header=True)
        build, swap = load_statements(theme, ext, role)
        await conn.execute("SET statement_timeout = 0")
        for stmt in build:
            await conn.execute(stmt)
        async with conn.transaction():
            await conn.execute("SET LOCAL lock_timeout = '60s'")
            for stmt in swap:
                await conn.execute(stmt)
        rows[theme["table"]] = await conn.fetchval(
            f"SELECT count(*) FROM public.{_qi(theme['table'])}")
        secs[theme["table"]] = round(time.monotonic() - t0, 1)
    return {"tables": rows, "seconds": secs}


# ── the weekly job ──────────────────────────────────────────────────────────

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_state: dict = {"running": False, "last": None}


def work_dir() -> str:
    return os.environ.get("OSM_WORK_DIR") or os.path.join(
        os.environ.get("TMPDIR") or "/tmp", "over_osm")


def tables_to_load(skip: str | None = None) -> list[str]:
    """Every theme table but those in ``settings.osm_layers_skip``."""
    if skip is None:
        from app.config import settings  # noqa: PLC0415
        skip = settings.osm_layers_skip
    drop = {t.strip() for t in (skip or "").split(",") if t.strip()}
    return [t for t in TABLES if t not in drop]


async def run_weekly(*, url: str = PBF_URL) -> dict:
    """Download + extract in a child process, then load here. One at a time.
    Logs the run in over_osm_loads and invalidates the catalogue caches."""
    import asyncio  # noqa: PLC0415
    import shutil  # noqa: PLC0415
    import sys  # noqa: PLC0415

    from app.services import append_store, data_catalog, postgis_schema  # noqa: PLC0415
    from app.services.index_mirror import _readonly_role  # noqa: PLC0415

    if _state["running"]:
        return {"status": "already_running"}
    if not append_store.is_configured():
        return {"status": "no_database"}
    _state["running"] = True
    out_dir = work_dir()
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        await conn.execute(loads_ddl())
        load_id = await conn.fetchval(
            f"INSERT INTO public.{_qi(LOADS_TABLE)} (source_url) VALUES ($1) RETURNING id", url)
    try:
        shutil.rmtree(out_dir, ignore_errors=True)
        proc = await asyncio.create_subprocess_exec(
            sys.executable, os.path.join(_ROOT, "scripts", "osm_extract.py"),
            "--url", url, "--out", out_dir,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
            env={**os.environ, "PYTHONIOENCODING": "utf-8"})
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=3 * 3600)
        text = out.decode("utf-8", "replace")
        if proc.returncode != 0:
            raise RuntimeError(f"extract exited {proc.returncode}: {text[-1500:]}")
        summary = json.loads(text.strip().splitlines()[-1])
        async with pool.acquire() as conn:
            loaded = await load_dir(conn, out_dir, ext=postgis_schema.qschema(),
                                    role=_readonly_role(), only=tables_to_load())
            await conn.execute(
                f"UPDATE public.{_qi(LOADS_TABLE)} SET finished_at = now(), status = 'ok', "
                f"source_timestamp = $2, tables = $3::jsonb, seconds = $4::jsonb WHERE id = $1",
                load_id, summary.get("timestamp"), json.dumps(loaded["tables"]),
                json.dumps({"extract": summary.get("seconds"), **loaded["seconds"]}))
        data_catalog.invalidate_catalog_cache()
        try:
            from app.api import geo_layers  # noqa: PLC0415
            geo_layers.clear_caches()
        except Exception:  # noqa: BLE001
            logger.debug("osm: geo cache clear failed", exc_info=True)
        result = {"status": "ok", "id": load_id, "timestamp": summary.get("timestamp"),
                  **loaded}
    except Exception as e:  # noqa: BLE001: logged in the loads table, retried next week
        logger.exception("osm: weekly load failed")
        async with pool.acquire() as conn:
            await conn.execute(
                f"UPDATE public.{_qi(LOADS_TABLE)} SET finished_at = now(), status = 'failed', "
                f"error = $2 WHERE id = $1", load_id, str(e)[:4000])
        result = {"status": "failed", "id": load_id, "error": str(e)[:500]}
    finally:
        _state["running"] = False
        shutil.rmtree(out_dir, ignore_errors=True)
    _state["last"] = result
    return result


def never_loaded(load: dict) -> list[str]:
    """Themes the newest load did not have: added to THEMES since."""
    return [t for t in tables_to_load() if t not in (load.get("tables") or {})]


async def boot_check() -> dict | None:
    """After a deploy: load now if no load ever succeeded (the first one), if a
    theme was added since the newest one, or if that one is over 8 days old (a
    missed week). Else wait for the cron."""
    from app.services import append_store  # noqa: PLC0415
    if not append_store.is_configured():
        return None
    load = await latest_load()
    if load and load.get("finished_at"):
        age = datetime.now(timezone.utc) - datetime.fromisoformat(load["finished_at"])
        if age.days < 8 and not never_loaded(load):
            return None
    return await run_weekly()


async def latest_load() -> dict | None:
    """The newest successful load (for version ids and the admin status)."""
    from app.services import append_store  # noqa: PLC0415
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        exists = await conn.fetchval("SELECT to_regclass($1)", f"public.{LOADS_TABLE}")
        if not exists:
            return None
        r = await conn.fetchrow(
            f"SELECT id, finished_at, source_timestamp, tables FROM public.{_qi(LOADS_TABLE)} "
            f"WHERE status = 'ok' ORDER BY id DESC LIMIT 1")
    if not r:
        return None
    return {"id": r["id"], "finished_at": r["finished_at"].isoformat() if r["finished_at"] else None,
            "source_timestamp": r["source_timestamp"],
            "tables": json.loads(r["tables"]) if isinstance(r["tables"], str) else r["tables"]}


# ── the catalogue ───────────────────────────────────────────────────────────

def is_osm_table(table: str | None) -> bool:
    return bool(table) and table in TABLES


def catalog_records(cols_by_table: dict[str, list[dict]], est: dict[str, int],
                    load: dict | None) -> list[dict]:
    """/api/tables catalogue rows for the OSM tables that exist (kind 'osm')."""
    version = f"osm:{load['source_timestamp'] or load['id']}" if load else None
    stamp = (load or {}).get("source_timestamp") or ""
    recs = []
    for t in THEMES:
        columns = cols_by_table.get(t["table"])
        if not columns:
            continue
        columns = [({**c, "alias": COLUMN_HE[c["name"]]} if c.get("name") in COLUMN_HE else c)
                   for c in columns]
        recs.append({
            "table": t["table"],
            "schema": "public",
            "kind": "osm",
            "title": f"OpenStreetMap: {t['title']}",
            "description": (
                f"{t['title']}, מתוך OpenStreetMap (OSM) לישראל"
                + (f", נכון ל-{stamp[:10]}" if stamp else "")
                + ". מתעדכן פעם בשבוע מהקובץ של Geofabrik. " + ANALYSIS_NOTE),
            "dataset_id": None,
            "version_id": version,
            "organization": ORG,
            "ckan_id": None,
            "source_type": "osm",
            "source_url": SOURCE_PAGE,
            "licence_url": LICENCE["lic_url"],
            "credit": CREDIT,
            "tags": list(TAGS),
            "columns": columns,
            "est_rows": est.get(t["table"]),
        })
    return recs


def export_note_for_sql(sql: str | None) -> str | None:
    """EXPORT_NOTE when a console statement reads an OSM table, else None."""
    if not sql:
        return None
    low = sql.lower()
    return EXPORT_NOTE if any(re.search(rf"\b{t}\b", low) for t in TABLES) else None


def export_headers() -> dict[str, str]:
    """Response headers for a file that carries OSM rows (ASCII only)."""
    return {"X-Data-Attribution": CREDIT.replace("©", "(c)"),
            "X-Data-Licence": "ODbL-1.0; derivative databases are share-alike",
            "Link": f'<{LICENCE["lic_url"]}>; rel="license", <{COPYRIGHT_URL}>; rel="describedby"'}


def licence_notes(table_ids) -> list[str]:
    """The notes an analysis answer carries for the tables it read."""
    return [ANALYSIS_NOTE] if any(is_osm_table(t) for t in table_ids) else []


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()
