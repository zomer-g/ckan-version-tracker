"""Queries that must stay shaped so their indexes apply (migration 084 and the
parcel prefilter). Each one, written the old way, read a whole table or its
TOAST from disk on every call. No DB needed: these compare the rendered SQL."""
import importlib.util
import inspect
import os
import sys

_ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)
os.environ.setdefault("JWT_SECRET_KEY", "test")

from sqlalchemy import or_, select  # noqa: E402
from sqlalchemy.dialects import postgresql  # noqa: E402

from app.models.tracked_dataset import TrackedDataset  # noqa: E402
from app.sql_literal import json_has, json_text  # noqa: E402


def _m084():
    path = os.path.join(_ROOT, "alembic", "versions", "084_io_indexes.py")
    spec = importlib.util.spec_from_file_location("m084", path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def _sql(stmt) -> str:
    return str(stmt.compile(dialect=postgresql.asyncpg.dialect(),
                            compile_kwargs={"render_postcompile": True}))


def test_json_keys_render_inline():
    sql = _sql(select(TrackedDataset.id).where(
        json_text(TrackedDataset.scraper_config, "kind") == "prices",
        json_has(TrackedDataset.scraper_config, "push_mode")))
    assert "->> 'kind'" in sql and "? 'push_mode'" in sql


def test_checkpoint_query_matches_the_partial_index():
    """poll_job's resume check, as poll_job builds it, carries the partial
    index's WHERE verbatim; otherwise it reads every scraper_config again."""
    T = TrackedDataset
    sql = _sql(select(T.id).where(
        T.is_active.is_(True),
        or_(json_text(T.scraper_config, "seed_offset").isnot(None),
            json_text(T.scraper_config, "neon_multi").isnot(None))))
    where = sql.split("WHERE", 1)[1].replace("tracked_datasets.", "").strip()
    assert where == _m084().CHECKPOINT_WHERE

    from app.worker import poll_job
    src = inspect.getsource(poll_job)
    assert 'json_text(TrackedDataset.scraper_config, "seed_offset")' in src
    assert 'json_text(TrackedDataset.scraper_config, "neon_multi")' in src


def test_kind_filters_use_the_expression_index():
    from app.mcp import elections_server
    from app.services import prices_query
    for mod in (prices_query, elections_server):
        src = inspect.getsource(mod)
        assert 'json_text(TrackedDataset.scraper_config, "kind")' in src
        assert 'scraper_config["kind"].astext ==' not in src


def test_parcel_distance_queries_have_the_index_prefilter():
    """ST_DWithin on centroid::geography cannot use the geometry GiST index;
    each of these used to scan all 1.1M parcels."""
    from app.services import geocode_queue, nadlan_index, nadlan_query
    assert "near_prefilter(" in inspect.getsource(nadlan_query.by_point)
    assert "near_prefilter(" in inspect.getsource(geocode_queue)
    assert "near_prefilter(" in inspect.getsource(nadlan_index)
    box = nadlan_index.near_prefilter("p.centroid", "$2", "$1", "$3")
    assert "&&" in box and "ST_Expand" in box and "/ 90000.0" in box


def test_prefilter_box_always_contains_the_circle():
    """1 degree is at least 90 km in both directions anywhere in Israel, so
    radius / 90 km degrees never cuts a parcel the exact test would keep."""
    import math
    from app.services.nadlan_index import NEAR_DEG_M
    for lat in (29.4, 31.5, 33.4):
        lat_deg_m = 111_132.0
        lon_deg_m = 111_320.0 * math.cos(math.radians(lat))
        assert NEAR_DEG_M <= lat_deg_m and NEAR_DEG_M <= lon_deg_m


def test_govmap_street_keys_are_resolved_per_street():
    from app.services import address_govmap_parcels as gp
    sql = gp._keyed_cte()
    assert sql.count("over_street_key(") == 1
    assert "FROM streets" in sql and "LEFT JOIN street_keys sk" in sql
    merge = inspect.getsource(gp.merge)
    assert merge.count("_keyed_cte()") == 1     # built once, into _gp_doorways
