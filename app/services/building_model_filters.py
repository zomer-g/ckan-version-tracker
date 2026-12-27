"""The building models' list: its filters, its search, and filling the catalogue's columns.

The categories and the rules are in ``building_model_catalog``; here they meet the database.
"""
import asyncio
import logging
import re

from sqlalchemy import and_, false, func, or_, select, update

from app.database import background_session
from app.models.building_model import BuildingModel, BuildingModelParcel, BuildingModelPlan
from app.services.building_model_catalog import FACETS, RULES, UNKNOWN, values
from app.services.hebrew_search import keys, normalize, tokens

logger = logging.getLogger(__name__)

BATCH = 200
COLUMNS = {"committee": BuildingModel.city, "use": BuildingModel.uses,
           **{k: getattr(BuildingModel, k) for k in FACETS if k not in ("committee", "use")}}


async def backfill(limit: int = 20_000) -> int:
    """Fill the rows that were not filled by these rules. ``updated_at`` stays: nothing that
    מפה לעם reads has changed."""
    done = 0
    while done < limit:
        async with background_session() as db:
            n = (select(func.count()).select_from(BuildingModelPlan)
                 .where(BuildingModelPlan.model_id == BuildingModel.id).scalar_subquery())
            rows = (await db.execute(
                select(BuildingModel.id, BuildingModel.city, BuildingModel.body, BuildingModel.stated,
                       BuildingModel.updated_at, n.label("plans"))
                .where(BuildingModel.catalog_rules.is_distinct_from(RULES))
                .order_by(BuildingModel.id).limit(BATCH))).all()
            hit = 0
            for r in rows:                               # a row replaced meanwhile was filled by its PUT
                new = await asyncio.to_thread(values, r.city, r.body, r.plans, r.stated)
                hit += (await db.execute(update(BuildingModel).where(
                    BuildingModel.id == r.id, BuildingModel.updated_at == r.updated_at)
                    .values(**new))).rowcount
            await db.commit()
        if not hit:
            break
        done += hit
    if done:
        logger.info("building models: %d catalogued by rules %d", done, RULES)
    return done


# ── reading ──────────────────────────────────────────────────────────────────

def split(facet: str, given: str | None) -> list[str]:
    """The values asked for, "a,b". ValueError names the allowed ones."""
    vs = list(dict.fromkeys(x.strip() for x in (given or "").split(",") if x.strip()))
    allowed = FACETS[facet][1]
    if any(v not in allowed for v in vs):
        raise ValueError(f"{facet} must be one or more of {', '.join(allowed)}")
    return vs


def _is(facet: str, value: str):
    col = COLUMNS[facet]
    if facet == "use":
        hit = col.contains(f" {value} ", autoescape=True)
    else:
        hit = col == value
    # A row the backfill has not reached yet is unknown, not missing.
    return or_(hit, col.is_(None)) if value == UNKNOWN else hit


def where(chosen: dict[str, list[str]], but: str | None = None) -> list:
    """Any of the values within a category, and all the categories together."""
    return [or_(*(_is(f, v) for v in vs)) for f, vs in chosen.items() if vs and f != but]


async def facets(db, base: list, chosen: dict[str, list[str]]) -> list[dict]:
    """Every category with the number of models behind each value, under all the other choices:
    what the list would hold if that value were chosen too."""
    asked = [(f, v) for f, (_, vs) in FACETS.items() for v in vs]
    row = (await db.execute(select(
        *(func.count().filter(_is(f, v), *where(chosen, but=f)) for f, v in asked))
        .select_from(BuildingModel).where(*base))).one()
    n = dict(zip(asked, row))
    return [{"id": f, "name": name, "values": [
        {"id": v, "name": label, "n": n[f, v]} for v, label in vs.items()
        if n[f, v] or v in chosen.get(f, ())]} for f, (name, vs) in FACETS.items()]


def tags(m: BuildingModel) -> list[dict]:
    """The row's known values with their labels, each a filter of the list."""
    out = []
    for f, (name, labels) in FACETS.items():
        raw = getattr(m, COLUMNS[f].key) or UNKNOWN
        for v in raw.split() if f == "use" else [raw]:
            if v != UNKNOWN:
                out.append({"facet": f, "facet_name": name, "value": v, "label": labels[v]})
    return out


#: Words around an address or a number that names seldom hold.
_SKIP = {normalize(w) for w in ("רחוב", "ברחוב", "רח", "תיק", "ועדה", "ועדת", "הוועדה", "המקומית", "גוש", "חלקה", "חלקת")}

#: Plurals that keep no common start with their word ("בתי ספר" for "בית ספר"), normalised.
_FORMS = {"בתי": "בית", "בתימ": "בית", "בית": "בתי", "גני": "גנ", "גנימ": "גנ", "גנ": "גני"}


def _on_parcel(gush: int, helka: int | None):
    on = select(BuildingModelParcel.model_id).where(BuildingModelParcel.gush == gush)
    return BuildingModel.id.in_(on if helka is None else on.where(BuildingModelParcel.helka == helka))


def matches(q: str) -> list:
    """The conditions of a free search: name, address, building file, place, committee, archive
    system or parcel ("גוש 30001 חלקה 5", "30001/5"). Every word has to be found."""
    q = q.strip()
    if not q:
        return []
    out = []
    asked = re.search(r"גוש\s*(\d{1,8})(?:\D{0,3}חלקה\s*(\d{1,6}))?", q)
    pair = re.fullmatch(r"(\d{4,8})\s*[/\\-]\s*(\d{1,6})", q)
    text = q[:asked.start()] + " " + q[asked.end():] if asked else q
    if asked:
        out.append(_on_parcel(int(asked[1]), int(asked[2]) if asked[2] else None))
    words = tokens(text)
    words = ([w for w in words if w not in _SKIP] or ([] if asked else words))[:8]
    if not words and not asked:
        return [false()]                                 # only signs: nothing is called that
    col, each = BuildingModel.search, []
    for w in words:
        hit = [col.contains(" " + w)]                    # a word that starts so
        if w in _FORMS:
            hit.append(col.contains(f" {_FORMS[w]} "))
        hit += [col.contains(f" {k} ") for k in sorted(keys(w))]
        if len(w) >= (4 if w.isdigit() else 3):
            hit.append(col.contains(w))
        if w.isdigit() and 4 <= len(w) <= 8:
            hit.append(_on_parcel(int(w), None))
        each.append(or_(*hit))
    if pair:
        return [or_(and_(*each), _on_parcel(int(pair[1]), int(pair[2])))]
    return out + each
