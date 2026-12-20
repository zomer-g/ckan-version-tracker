"""GovMap layer index: ``public.over_govmap_layers`` + ``over_govmap_layer_changes``.

Every layer in GovMap's catalog, one row each, with what the site shows under
"אודות השכבה": name, description, source (office or local authority), last
update, category, keywords. No layer data. Each layer's features are a
separate govmap dataset on their own schedule (govmap_coverage.py).

It is an index OF the catalog, built by גרסאות לעם, so it sits with the other
``over_*`` processed indexes in /data rather than being a tracked dataset. The
point is following which layers exist, so the table is never truncated. A
layer that leaves the catalog keeps its row with ``removed_at`` set, and every
difference between two reads goes to ``over_govmap_layer_changes`` (added,
removed, returned, renamed, republished, metadata).

A layer out of the catalog also carries ``successor_id`` / ``successor_basis``:
the present layer that most likely carries it on, matched from names alone (see
estimate_successor). The site shows it as an estimate, never as a fact.

Built from the same catalog response ``populate_from_catalog`` already fetches
daily (catalog_watch), so it costs no extra request.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone

from app.services import append_store, data_catalog
from app.services.append_store import _qi

logger = logging.getLogger(__name__)

LAYERS_TABLE = "over_govmap_layers"
CHANGES_TABLE = "over_govmap_layer_changes"

LAYER_URL = "https://www.govmap.gov.il/?lay={id}"

# A read with far fewer layers than the table holds is a GovMap deploy window
# or a schema change, not hundreds of layers deleted overnight. Below this
# fraction of the present layers, nothing is marked removed.
MIN_PRESENT_FRACTION = 0.8

# Catalog fields that, when they change, are logged as a "metadata" change.
# caption has its own kind (renamed), update_date its own (republished).
_METADATA_FIELDS = ("description", "publisher", "publisher_type", "category",
                    "keywords", "layer_groups", "wfs_name", "needs_credentials")

_LAYERS_DDL = f"""
CREATE TABLE IF NOT EXISTS public.{_qi(LAYERS_TABLE)} (
    layer_id           text PRIMARY KEY,
    caption            text,
    description        text,
    publisher          text,
    publisher_type     text,
    category           text,
    keywords           text,
    layer_groups       text,
    technical_name     text,
    wfs_name           text,
    data_version       integer,
    layer_kind         integer,
    needs_credentials  boolean,
    source_updated_at  timestamptz,
    layer_url          text,
    in_catalog         boolean,
    first_seen_at      timestamptz,
    last_seen_at       timestamptz,
    removed_at         timestamptz,
    refreshed_at       timestamptz,
    successor_id       text,
    successor_basis    text
)
"""

# Added after the table first shipped; CREATE TABLE IF NOT EXISTS does not add
# columns to the live table.
_LAYERS_MIGRATE = [
    f"ALTER TABLE public.{_qi(LAYERS_TABLE)} ADD COLUMN IF NOT EXISTS successor_id text",
    f"ALTER TABLE public.{_qi(LAYERS_TABLE)} ADD COLUMN IF NOT EXISTS successor_basis text",
]

_CHANGES_DDL = f"""
CREATE TABLE IF NOT EXISTS public.{_qi(CHANGES_TABLE)} (
    changed_at  timestamptz,
    layer_id    text,
    caption     text,
    change      text,
    field       text,
    old_value   text,
    new_value   text
)
"""

_LAYER_COLS = [
    "layer_id", "caption", "description", "publisher", "publisher_type",
    "category", "keywords", "layer_groups", "technical_name", "wfs_name",
    "data_version", "layer_kind", "needs_credentials", "source_updated_at",
    "layer_url",
]

# publicPublishType → the groups table publisherId indexes into. The key
# spaces overlap, so the type is load-bearing (see govmap_coverage).
_PUBLISHER_TABLE = {0: "offices", 1: "settlements"}


def parse_source_date(raw) -> datetime | None:
    """``updateDate`` as aware UTC. GovMap writes it naive, in UTC: layer 414's
    "2024-07-30 07:47:33" is shown on the site as 10:47 (IDT)."""
    if not raw or not isinstance(raw, str):
        return None
    try:
        dt = datetime.fromisoformat(raw.strip().replace(" ", "T").replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _name(table, key) -> str | None:
    if key is None or not isinstance(table, dict):
        return None
    entry = table.get(str(key))
    name = entry.get("name") if isinstance(entry, dict) else None
    return (str(name).strip() or None) if name else None


def _int(v) -> int | None:
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def layer_rows(catalog: dict) -> list[dict]:
    """One dict per catalog layer (keys = ``_LAYER_COLS``), sorted by id."""
    if not isinstance(catalog, dict):
        return []
    groups = catalog.get("groups") or {}
    sources = catalog.get("sources") or {}

    in_groups: dict[str, list[str]] = {}
    for g in catalog.get("userGroups") or []:
        if not isinstance(g, dict):
            continue
        gname = str(g.get("groupName") or "").strip()
        for node in g.get("nodes") or []:
            if gname and node.get("nodeType", "layer") == "layer" and node.get("nodeId") is not None:
                in_groups.setdefault(str(node["nodeId"]), []).append(gname)

    out: dict[str, dict] = {}
    for e in catalog.get("catalog") or []:
        if not isinstance(e, dict) or e.get("id") is None:
            continue
        lid = str(e["id"]).strip()
        ptype = e.get("publicPublishType")
        kw = e.get("keywords") or []
        if isinstance(kw, str):
            kw = [kw]
        out[lid] = {
            "layer_id": lid,
            "caption": (str(e.get("caption") or "").strip() or None),
            "description": (str(e.get("description") or "").strip() or None),
            "publisher": _name(groups.get(_PUBLISHER_TABLE.get(ptype, "")), e.get("publisherId")),
            "publisher_type": _name(sources, ptype),
            "category": _name(groups.get("categories"), e.get("categoryId")),
            "keywords": ", ".join(str(k).strip() for k in kw if str(k).strip()) or None,
            "layer_groups": ", ".join(in_groups.get(lid, [])) or None,
            "technical_name": (str(e.get("name") or "").strip() or None),
            "wfs_name": (str(e.get("serviceLayerId") or "").strip() or None),
            "data_version": _int(e.get("featureVersion")),
            "layer_kind": _int(e.get("layerKind")),
            "needs_credentials": bool(e.get("needCredentials")),
            "source_updated_at": parse_source_date(e.get("updateDate")),
            "layer_url": LAYER_URL.format(id=lid),
        }
    return sorted(out.values(),
                  key=lambda r: (0, int(r["layer_id"])) if r["layer_id"].isdigit() else (1, 0))


def _text(v) -> str | None:
    if v is None:
        return None
    if isinstance(v, datetime):
        return v.astimezone(timezone.utc).isoformat()
    return str(v)


def diff(old: dict[str, dict], new: list[dict], now: datetime,
         *, allow_removals: bool) -> list[tuple]:
    """Change-log records between the stored rows and a fresh read.

    ``old`` is layer_id → stored row (with ``in_catalog``). An empty ``old`` is
    the first build: the baseline, not 900 additions, so it logs nothing."""
    if not old:
        return []
    out: list[tuple] = []
    seen = set()
    for r in new:
        lid = r["layer_id"]
        seen.add(lid)
        prev = old.get(lid)
        cap = r["caption"]
        if prev is None:
            out.append((now, lid, cap, "added", None, None, None))
            continue
        if not prev.get("in_catalog"):
            out.append((now, lid, cap, "returned", None, None, None))
        if prev.get("caption") != cap:
            out.append((now, lid, cap, "renamed", "caption", prev.get("caption"), cap))
        if (r["source_updated_at"] and prev.get("source_updated_at") != r["source_updated_at"]) \
                or (r["data_version"] is not None and prev.get("data_version") != r["data_version"]):
            out.append((now, lid, cap, "republished", "source_updated_at",
                        _text(prev.get("source_updated_at")), _text(r["source_updated_at"])))
        for f in _METADATA_FIELDS:
            if prev.get(f) != r[f]:
                out.append((now, lid, cap, "metadata", f, _text(prev.get(f)), _text(r[f])))
    if allow_removals:
        for lid, prev in old.items():
            if lid not in seen and prev.get("in_catalog"):
                out.append((now, lid, prev.get("caption"), "removed", None, None, None))
    return out


# ── Likely successors ────────────────────────────────────────────────────────
#
# Most layers that leave the catalog do not disappear: GovMap publishes the same
# layer again under a new id, and every link to the old id breaks. Measured on
# the first 67 days of the index (2026-10-13 → 12-19), 25 of the 40 removals
# were that. So for every layer out of the catalog we name the present layer
# that most likely carries it on. It is an ESTIMATE from names alone, and the
# site must say so wherever it is shown.
#
# successor_basis says what matched, and whether the match is a republication:
#   republished  a layer that first appeared within REPUBLISH_WINDOW of the
#                removal (the same layer, re-issued under a new id)
#   parallel     a layer of the same name that was already in the catalog
#                (the removed one was a duplicate; the other stays)
# ``<basis>:<match>`` where match is technical_name, wfs_name or caption.

REPUBLISH_WINDOW_DAYS = 30

# Hebrew spells the same word with and without vowel letters (תוכניות /
# תכניות, יריה / ירייה, סטאטוס / סטטוס), so captions are compared with them
# dropped, as sets of words, ignoring the connective "של".
_VOWEL_LETTERS = str.maketrans("", "", "אוי")
_STOPWORDS = {"של"}


def caption_key(caption: str | None) -> frozenset[str] | None:
    """A caption reduced to what two spellings of it share."""
    if not caption:
        return None
    clean = "".join(c if c.isalnum() else " " for c in caption.lower())
    words = {w.translate(_VOWEL_LETTERS) for w in clean.split() if w not in _STOPWORDS}
    words.discard("")
    return frozenset(words) or None


def _generic_tech(name: str | None, layer_id: str) -> bool:
    """GovMap names many layers after their own id (``layer_244566``); such a
    technical name says nothing about which layer replaced it."""
    if not name:
        return True
    n = name.strip().lower()
    return n in ("0", "") or n == f"layer_{layer_id}" or n == f"govmap:layer_{layer_id}"


def _aware(dt):
    if dt is None:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def estimate_successor(gone: dict, present: list[dict]) -> tuple[str, str] | None:
    """(successor_id, basis) for one layer out of the catalog, or None.

    ``present``: rows of layers in the catalog now. A technical or WFS name
    match is taken whatever the publisher (GovMap moves layers between
    publishers: "העתקים פעילים" went from the Geological Survey to the Survey
    of Israel). A caption match needs the same publisher, since many
    publishers have a layer called "ייעודי קרקע"."""
    gid = gone["layer_id"]
    removed = _aware(gone.get("removed_at"))
    gkey = caption_key(gone.get("caption"))
    gtech = None if _generic_tech(gone.get("technical_name"), gid) else gone["technical_name"].strip().lower()
    gwfs = None if _generic_tech(gone.get("wfs_name"), gid) else gone["wfs_name"].strip().lower()

    best = None
    for p in present:
        pid = p["layer_id"]
        if pid == gid:
            continue
        match = None
        if gtech and not _generic_tech(p.get("technical_name"), pid) \
                and p["technical_name"].strip().lower() == gtech:
            match = "technical_name"
        elif gwfs and not _generic_tech(p.get("wfs_name"), pid) \
                and p["wfs_name"].strip().lower() == gwfs:
            match = "wfs_name"
        elif gkey and caption_key(p.get("caption")) == gkey \
                and (p.get("publisher") or None) == (gone.get("publisher") or None):
            match = "caption"
        if not match:
            continue
        first = _aware(p.get("first_seen_at"))
        republished = bool(removed and first and abs((first - removed).days) <= REPUBLISH_WINDOW_DAYS)
        # Prefer a republication, then a name match over a caption match, then
        # the newest layer.
        rank = (republished, match != "caption", first or datetime.min.replace(tzinfo=timezone.utc))
        if best is None or rank > best[0]:
            best = (rank, pid, f"{'republished' if republished else 'parallel'}:{match}")
    return (best[1], best[2]) if best else None


def estimate_successors(rows: list[dict]) -> dict[str, tuple[str | None, str | None]]:
    """layer_id → (successor_id, basis) for every layer out of the catalog."""
    present = [r for r in rows if r.get("in_catalog")]
    out: dict[str, tuple[str | None, str | None]] = {}
    for r in rows:
        if r.get("in_catalog"):
            continue
        est = estimate_successor(r, present)
        out[r["layer_id"]] = est if est else (None, None)
    return out


async def _update_successors(conn) -> int:
    """Recompute every estimate; write the ones that changed. A successor can
    itself leave the catalog, so earlier estimates are not kept."""
    rows = [dict(r) for r in await conn.fetch(
        f"SELECT layer_id, caption, publisher, technical_name, wfs_name, in_catalog, "
        f"first_seen_at, removed_at, successor_id, successor_basis "
        f"FROM public.{_qi(LAYERS_TABLE)}")]
    est = estimate_successors(rows)
    changed = []
    for r in rows:
        want = est.get(r["layer_id"], (None, None))
        if (r.get("successor_id"), r.get("successor_basis")) != want:
            changed.append((r["layer_id"], want[0], want[1]))
    if changed:
        await conn.executemany(
            f"UPDATE public.{_qi(LAYERS_TABLE)} SET successor_id = $2, successor_basis = $3 "
            f"WHERE layer_id = $1", changed)
    return len(changed)


async def removed_layers(layer_id: str | None = None) -> list[dict]:
    """Layers out of the catalog now, newest removal first, each with its
    estimated successor. ``layer_id`` narrows to one layer."""
    if not append_store.is_configured():
        return []
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        if not await conn.fetchval("SELECT to_regclass($1)", f"public.{LAYERS_TABLE}"):
            return []
        cols = {r["column_name"] for r in await conn.fetch(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'public' AND table_name = $1", LAYERS_TABLE)}
        if "successor_id" not in cols:
            return []
        sql = (
            f"SELECT g.layer_id, g.caption, g.category, g.publisher, g.first_seen_at, g.removed_at, "
            f"g.successor_id, g.successor_basis, s.caption AS successor_caption, "
            f"s.publisher AS successor_publisher, s.first_seen_at AS successor_first_seen_at "
            f"FROM public.{_qi(LAYERS_TABLE)} g "
            f"LEFT JOIN public.{_qi(LAYERS_TABLE)} s ON s.layer_id = g.successor_id "
            f"WHERE g.in_catalog = false"
        )
        args: list = []
        if layer_id is not None:
            sql += " AND g.layer_id = $1"
            args.append(str(layer_id))
        sql += " ORDER BY g.removed_at DESC NULLS LAST, g.layer_id"
        out = []
        for r in await conn.fetch(sql, *args):
            d = {k: (_text(v) if isinstance(v, datetime) else v) for k, v in dict(r).items()}
            d["layer_url"] = LAYER_URL.format(id=d["layer_id"])
            d["successor_url"] = LAYER_URL.format(id=d["successor_id"]) if d["successor_id"] else None
            out.append(d)
        return out


async def refresh(catalog: dict) -> dict:
    """Merge one catalog read into the index. Never truncates."""
    if not append_store.is_configured():
        return {"skipped": "append DB not configured"}
    rows = layer_rows(catalog)
    if not rows:
        return {"error": "no layers in catalog"}
    now = datetime.now(timezone.utc)

    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        await conn.execute(_LAYERS_DDL)
        for stmt in _LAYERS_MIGRATE:
            await conn.execute(stmt)
        await conn.execute(_CHANGES_DDL)
        from app.services.index_mirror import _readonly_role
        role = _readonly_role()
        if role:
            for t in (LAYERS_TABLE, CHANGES_TABLE):
                await conn.execute(f"GRANT SELECT ON public.{_qi(t)} TO {_qi(role)}")

        old = {
            rec["layer_id"]: dict(rec)
            for rec in await conn.fetch(f"SELECT * FROM public.{_qi(LAYERS_TABLE)}")
        }
        present = sum(1 for r in old.values() if r.get("in_catalog"))
        allow_removals = len(rows) >= MIN_PRESENT_FRACTION * present
        if not allow_removals:
            logger.warning("govmap_layer_index: read has %d layers vs %d present; "
                           "not marking any removed", len(rows), present)
        changes = diff(old, rows, now, allow_removals=allow_removals)

        cols = ", ".join(_qi(c) for c in _LAYER_COLS)
        params = ", ".join(f"${i}" for i in range(1, len(_LAYER_COLS) + 1))
        n = len(_LAYER_COLS)
        updates = ", ".join(f"{_qi(c)} = EXCLUDED.{_qi(c)}" for c in _LAYER_COLS[1:])
        upsert = (
            f"INSERT INTO public.{_qi(LAYERS_TABLE)} ({cols}, in_catalog, first_seen_at, "
            f"last_seen_at, removed_at, refreshed_at) "
            f"VALUES ({params}, true, ${n + 1}, ${n + 1}, NULL, ${n + 1}) "
            f"ON CONFLICT (layer_id) DO UPDATE SET {updates}, in_catalog = true, "
            f"last_seen_at = EXCLUDED.last_seen_at, removed_at = NULL, "
            f"refreshed_at = EXCLUDED.refreshed_at"
        )
        removed = [lid for (_, lid, _, kind, *_r) in changes if kind == "removed"]
        async with conn.transaction():
            await conn.executemany(upsert, [
                tuple(r[c] for c in _LAYER_COLS) + (now,) for r in rows
            ])
            if removed:
                await conn.execute(
                    f"UPDATE public.{_qi(LAYERS_TABLE)} SET in_catalog = false, "
                    f"removed_at = $1, refreshed_at = $1 WHERE layer_id = ANY($2::text[])",
                    now, removed)
            if changes:
                await conn.copy_records_to_table(
                    CHANGES_TABLE, schema_name="public",
                    columns=["changed_at", "layer_id", "caption", "change",
                             "field", "old_value", "new_value"],
                    records=changes)
        try:
            successors = await _update_successors(conn)
        except Exception:  # noqa: BLE001 — an estimate must never fail the read
            logger.exception("govmap_layer_index: successor estimate failed")
            successors = None
        await conn.execute(f"ANALYZE public.{_qi(LAYERS_TABLE)}")

    if not old:
        # New tables ⇒ the /data catalog must not serve a stale list.
        data_catalog.invalidate_catalog_cache()
    summary: dict = {"layers": len(rows), "changes": len(changes),
                     "successors_updated": successors}
    for c in changes:
        summary[c[3]] = summary.get(c[3], 0) + 1
    logger.info("govmap_layer_index: %s", summary)
    return summary
