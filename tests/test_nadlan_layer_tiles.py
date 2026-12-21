"""MVT tiles of a crosswalk layer (/api/nadlan/layer/{cube}/tiles/{z}/{x}/{y}.mvt).

Pinned: the index operator, a bound cap, the sub-pixel filter and simplification
scaling with zoom, and that only configured cubes have tiles.
"""
import os
import sys

_ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

os.environ.setdefault("JWT_SECRET_KEY", "test")

from app.services import nadlan_layer_links as links  # noqa: E402


def test_tile_query_uses_the_index_operator_and_bound_parameters():
    sql = links.tile_sql(("kvuz_yeud", "migrash"))
    assert "&&" in sql and "ST_AsMVTGeom" in sql
    assert "LIMIT $6" in sql and "$7" in sql and "$8" in sql
    assert "kvuz_yeud" in sql and "migrash" in sql
    assert "'_over'" in sql                      # the capped marker layer


def test_taba_plots_tiles_carry_the_colour_fields():
    assert {"kvuz_yeud", "migrash"} <= set(links.TILE_PROPS["taba_plots"])


def test_filter_and_tolerance_shrink_with_zoom():
    a12, t12 = links.tile_params(12)
    a14, t14 = links.tile_params(14)
    assert a14 < a12 and t14 < t12
    assert links.TILE_MIN_ZOOM == 12 and links.TILE_MAX_FEATURES <= 3000


def test_tile_route_counts_against_the_map_budget():
    from app import api_request_budget as b
    assert b._MAP_ROUTE.match("/api/nadlan/layer/taba_plots/tiles/13/4887/3324.mvt")
    assert not b._MAP_ROUTE.match("/api/nadlan/layer/taba_plots/features")
