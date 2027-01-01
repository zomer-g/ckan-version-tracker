"""A building model and the parcel (גוש/חלקה) it stands on.

The model's footprint is laid on the parcel layer and every parcel holding a real
part of it is kept in ``building_model_parcels`` with ``share``, the part of the
footprint inside it. נדל"ן לעם reads the links by parcel, one indexed query, so a
property lookup never does geometry for this.

``link_pending`` runs on the scheduler: a new or moved model within two minutes,
every model again once in ``AGAIN`` (the parcel layer changes too).
"""
import logging
import re
from datetime import datetime, timedelta, timezone

from sqlalchemy import delete, func, or_, select, update

from app.database import async_session, background_session
from app.models.building_model import (BuildingModel, BuildingModelParcel, BuildingModelPlan,
                                       BuildingPlan)
from app.services import building_models as B

logger = logging.getLogger(__name__)

SITE = "https://www.over.org.il"
BATCH = 20
AGAIN = timedelta(days=30)
#: A neighbour that holds less than this is the plan's and the parcel layer's
#: inaccuracy (a metre or two), not a building that stands on two parcels.
MIN_SHARE = 0.1
MAX_PER_PARCEL = 60
REACH_DEG = 0.012            # no model reaches further than this from its point


def link_sql() -> str:
    """$1 model ids, $2 footprints as WKT -> every parcel a footprint touches, and on each row the
    footprint as one shape (``outline``). A model on no parcel comes once, with no parcel."""
    from app.services import postgis_schema
    from app.services.index_mirror import GEOM_SRID
    from app.services.nadlan_index import PARCELS_SRC, _t
    pg = postgis_schema.qschema()
    return f"""
        WITH m AS (SELECT * FROM unnest($1::text[], $2::text[]) AS t(id, wkt)),
        g AS MATERIALIZED (
            SELECT id, {pg}.ST_UnaryUnion({pg}.ST_MakeValid(
                       {pg}.ST_SetSRID({pg}.ST_GeomFromText(wkt), {GEOM_SRID}))) AS geom FROM m),
        p AS (SELECT g.id, x.pk AS parcel_key, max(x.a / nullif({pg}.ST_Area(g.geom), 0)) AS share
        FROM g CROSS JOIN LATERAL (
            SELECT public.over_parcel_key(s."GUSH_NUM", s."GUSH_SUFFI", s."PARCEL") AS pk,
                   {pg}.ST_Area({pg}.ST_Intersection({pg}.ST_MakeValid(s.geom), g.geom)) AS a
            FROM {_t(PARCELS_SRC)} s
            WHERE s.geom OPERATOR({pg}.&&) g.geom) x
        WHERE x.a > 0 AND x.pk IS NOT NULL
        GROUP BY 1, 2)
        SELECT g.id, p.parcel_key, p.share, CASE WHEN NOT {pg}.ST_IsEmpty(g.geom) THEN
               {pg}.ST_AsText({pg}.ST_Multi({pg}.ST_CollectionExtract(g.geom, 3)), 7) END AS outline
        FROM g LEFT JOIN p ON p.id = g.id"""


def parse_key(key: str) -> tuple[int, int, int] | None:
    m = re.fullmatch(r"(\d{1,9})-(\d{1,4})-(\d{1,9})", key or "")
    return (int(m[1]), int(m[2]), int(m[3])) if m else None


def choose(rows: list[tuple[str, float]]) -> list[tuple[str, float]]:
    """The parcels worth keeping for one model, the largest part first."""
    rows = sorted(((k, min(1.0, float(s or 0))) for k, s in rows if parse_key(k)),
                  key=lambda r: (-r[1], r[0]))
    return [r for r in rows if r[1] >= MIN_SHARE]


async def _parcels(items: list[tuple[str, list]]) -> dict[str, tuple[list[tuple[str, float]], str | None]]:
    """model id -> (its parcels, its outline as WKT)."""
    from app.services import nadlan_query
    rows = await nadlan_query._fetch(
        link_sql(), [i for i, _ in items], [B.footprint_wkt(f) for _, f in items])
    out: dict[str, list] = {i: [] for i, _ in items}
    shape: dict[str, str | None] = {}
    for r in rows:
        out[r["id"]].append((r["parcel_key"], r["share"]))
        shape[r["id"]] = r["outline"]
    return {i: (choose(v), shape.get(i)) for i, v in out.items()}


async def link_pending(limit: int = 2000) -> int:
    """Link the models that have no links yet, or old ones. Returns how many."""
    from app.services import nadlan_query
    now = datetime.now(timezone.utc)
    done = 0
    while done < limit:
        async with background_session() as db:
            rows = (await db.execute(
                select(BuildingModel.id, BuildingModel.body, BuildingModel.updated_at)
                .where(BuildingModel.status == "published",
                       or_(BuildingModel.parcels_at.is_(None), BuildingModel.parcels_at < now - AGAIN))
                .order_by(BuildingModel.parcels_at.is_not(None), BuildingModel.parcels_at, BuildingModel.id)
                .limit(BATCH))).all()
        if not rows or not await nadlan_query.is_ready():
            break
        items = [(r.id, B.footprint(r.body)) for r in rows]
        try:
            found = await _parcels(items)
        except Exception as e:  # noqa: BLE001 — one outline must not hold the others back
            logger.warning("building models: a batch of parcel links failed, one by one: %s", e)
            found = {}
            for it in items:
                try:
                    found.update(await _parcels([it]))
                except Exception as e1:  # noqa: BLE001
                    logger.warning("building model %s: no parcel link: %s", it[0], e1)
            if not found:
                break                        # the database, not the outlines: next tick
        async with background_session() as db:
            for (mid, prints), r in zip(items, rows):
                # Only if the model is still the one that was measured.
                hit = await db.execute(
                    update(BuildingModel)
                    .where(BuildingModel.id == mid, BuildingModel.updated_at == r.updated_at)
                    .values(footprint=prints, parcels_at=now))
                if not hit.rowcount or mid not in found:
                    continue
                keys, shape = found[mid]
                await db.execute(update(BuildingModel).where(BuildingModel.id == mid).values(outline_wkt=shape))
                await db.execute(delete(BuildingModelParcel).where(BuildingModelParcel.model_id == mid))
                for key, share in keys:
                    g, s, h = parse_key(key)
                    db.add(BuildingModelParcel(model_id=mid, parcel_key=key, gush=g, gush_suffix=s,
                                               helka=h, share=round(share, 4)))
            await db.commit()
        done += len(rows)
    if done:
        logger.info("building models: %d linked to parcels", done)
    return done


# ── reading ──────────────────────────────────────────────────────────────────

def summary(m: BuildingModel) -> dict:
    """One model as נדל"ן לעם shows it. Addresses are whole, for API and MCP callers."""
    return {
        "id": m.id, "name": m.name, "city": m.city, "city_name": B.CITIES[m.city].name,
        "tik": m.tik, "year": m.year, "lon": m.lng, "lat": m.lat,
        "archive": B.CITIES[m.city].archive, "source_url": m.source_url,
        "missing_plan": m.missing_plan, "no_plan": not m.tik, "note": m.missing_plan if not m.tik else B.BRIDGE_NOTE if m.id.startswith("br-") else B.PLAN_NOTE,
        "updated_at": m.updated_at.isoformat() if m.updated_at else None,
        "page_url": f"{SITE}/projects/models/{m.id}",
        "api_url": f"{SITE}/api/building-models/{m.id}",
        "geojson_url": f"{SITE}/api/building-models/{m.id}/geojson",
    }


async def _plans(db, ids: list[str]) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {}
    for p, link in (await db.execute(
            select(BuildingPlan, BuildingModelPlan)
            .join(BuildingModelPlan, BuildingModelPlan.plan_id == BuildingPlan.id)
            .where(BuildingModelPlan.model_id.in_(ids), BuildingPlan.ready.is_(True))
            .order_by(BuildingModelPlan.model_id, BuildingModelPlan.position))).all():
        v = B.plan_view(p, link)
        out.setdefault(link.model_id, []).append({**v, "download_url": SITE + v["download_url"]})
    return out


def _order(point: tuple[float, float] | None):
    return lambda v: (not v.get("at_point", False), -v.get("share", 0), v["name"], v["id"])


async def for_parcels(keys: list[str], point: tuple[float, float] | None = None,
                      floors: bool = False) -> dict[str, list[dict]]:
    """parcel_key -> its models, each with its plan files. With ``point`` (lat, lon)
    the model standing on that very point comes first, marked ``at_point``."""
    keys = list(dict.fromkeys(keys))
    if not keys:
        return {}
    async with async_session() as db:
        rows = (await db.execute(
            select(BuildingModelParcel.parcel_key, BuildingModelParcel.share, BuildingModel)
            .join(BuildingModel, BuildingModel.id == BuildingModelParcel.model_id)
            .options(*_light(floors))
            .where(BuildingModelParcel.parcel_key.in_(keys), BuildingModel.status == "published")
            .order_by(BuildingModelParcel.share.desc()))).all()
        plans = await _plans(db, list({m.id for _, _, m in rows})) if rows else {}
    out: dict[str, list[dict]] = {k: [] for k in keys}
    for key, share, m in rows:
        v = {**summary(m), "share": share, "plans": plans.get(m.id, [])}
        if point:
            v["at_point"] = B.inside(m.footprint, point[1], point[0])
        if floors:
            v["model"] = m.body
        out[key].append(v)
    return {k: sorted(v, key=_order(point))[:MAX_PER_PARCEL] for k, v in out.items()}


def _light(floors: bool):
    from sqlalchemy.orm import defer
    light = (defer(BuildingModel.facts), defer(BuildingModel.outline_wkt))
    return light if floors else (*light, defer(BuildingModel.body))


async def at_point(lat: float, lon: float) -> list[dict]:
    """The models whose outline covers the point, parcel or not."""
    async with async_session() as db:
        ms = (await db.execute(
            select(BuildingModel).options(*_light(False)).where(
                BuildingModel.status == "published",
                BuildingModel.lat.between(lat - REACH_DEG, lat + REACH_DEG),
                BuildingModel.lng.between(lon - REACH_DEG, lon + REACH_DEG)))).scalars().all()
        ms = [m for m in ms if B.inside(m.footprint, lon, lat)]
        plans = await _plans(db, [m.id for m in ms]) if ms else {}
    return sorted(({**summary(m), "at_point": True, "plans": plans.get(m.id, [])} for m in ms),
                  key=_order(None))


async def parcels_of(db, model_id: str) -> list[dict]:
    return [{"parcel_key": p.parcel_key, "gush": p.gush, "gush_suffix": p.gush_suffix,
             "helka": p.helka, "share": p.share,
             "nadlan_url": f"/projects/nadlan?tab=gush&g={p.gush}&h={p.helka}"}
            for p in (await db.execute(
                select(BuildingModelParcel).where(BuildingModelParcel.model_id == model_id)
                .order_by(BuildingModelParcel.share.desc()))).scalars()]
