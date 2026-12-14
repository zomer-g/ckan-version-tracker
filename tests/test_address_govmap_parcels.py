"""נדל"ן לעם — folding GovMap's swept parcel addresses into the spine.

The third external address source, and the one whose coordinate is the WEAKEST
while its parcel link is the strongest. Both halves of that are pinned here,
because the merge is only an improvement if it keeps them apart: every row it
carries is a parcel centroid (353 addresses were measured sharing one point),
and every row also carries the parcel GovMap itself says the address sits on.
"""
import os

os.environ.setdefault("JWT_SECRET_KEY", "test")

import inspect  # noqa: E402

from app.services import address_govmap_parcels as gp  # noqa: E402


# ── never overwrite a better point ────────────────────────────────────────────
def test_an_existing_point_is_never_overwritten():
    """The register is exact to the centimetre and the geocoder measured a
    median 1.5 m. A parcel centroid is "somewhere on the plot" and has no
    business displacing either."""
    src = inspect.getsource(gp.merge)
    assert "o.point IS NULL" in src, "the point UPDATE must be restricted to empty points"


def test_the_point_is_stamped_apart_from_the_geocoder():
    """'govmap' is the geocoder's stamp. Reusing it here would erase the only
    signal that tells a 1.5 m geocode from a whole-parcel centroid — which is
    the entire reason point_source exists."""
    assert gp.POINT_SOURCE == "govmap_parcel"
    src = inspect.getsource(gp.merge)
    assert "point_source = '" in src
    assert "'govmap'" not in src


def test_the_insert_cannot_clobber_an_existing_row():
    src = inspect.getsource(gp.merge)
    assert "ON CONFLICT (address_key) DO NOTHING" in src


# ── the parcel, which is what this source is actually authoritative about ─────
def test_the_parcel_link_is_filled_only_where_there_is_none():
    src = inspect.getsource(gp.merge)
    assert "o.parcel_key IS NULL" in src


def test_the_parcel_link_is_labelled_and_not_passed_off_as_point_in_polygon():
    """parcel_match already means 'pip' (exact) or 'street' (approximate). A
    link that came from GovMap's own answer is neither, and a reader auditing a
    parcel has to be able to tell which of the three produced it."""
    src = inspect.getsource(gp.merge)
    assert "parcel_match = '" in src
    assert "'pip'" not in src


def test_a_parcel_is_resolved_once_per_parcel_not_once_per_address():
    """Up to 353 addresses share one parcel centroid, and over_parcel_at() is a
    spatial lookup. Resolving per address would multiply the cost by the number
    of doorways on the plot."""
    src = inspect.getsource(gp.resolve_parcels)
    assert "DISTINCT ON (parcel_object_id)" in src


def test_an_unanswered_parcel_is_still_marked_resolved():
    """GovMap's index and the shape layer are separate publications; a parcel
    in one and not the other resolves to NULL legitimately. Without the flag,
    every merge would ask about it again forever."""
    src = inspect.getsource(gp.resolve_parcels)
    assert "parcel_resolved = true" in src
    assert "NOT parcel_resolved" in src


def test_resolution_happens_before_the_merge_reads_parcel_keys():
    """A merge that ran before resolution would fill no parcel — and then find
    nothing left to fill next time, because the POINT is already set and the
    row is no longer new."""
    src = inspect.getsource(gp.merge)
    assert "await resolve_parcels()" in src
    assert src.index("await resolve_parcels()") < src.index("UPDATE public")


# ── keying ────────────────────────────────────────────────────────────────────
def test_the_settlement_joins_on_the_cbs_code_not_on_a_name():
    """438 of 439 swept settlement codes resolve in over_settlements and the
    names agree exactly. So the seam the municipal layers have to work around
    — matching a town by its spelling — simply does not exist here, and
    reintroducing it would be a regression."""
    src = inspect.getsource(gp._keyed_cte)
    assert "g.settlement_code" in src
    assert "over_settlement_code(" not in src


def test_an_unresolvable_street_is_dropped_rather_than_invented():
    """11% of swept rows name their street 'רח' 7002' — GovMap's street code as
    a name. The spine's own build owns the xy:/zip: fallback keys for
    street-less addresses; minting more of them from here would create rows a
    rebuild cannot reconcile."""
    src = inspect.getsource(gp._distinct_cte)
    assert "street_key IS NOT NULL" in src


def test_the_address_key_matches_the_spine_format():
    """`{settlement}|{street_key}|{house}{suffix}|{entrance}` — anything else
    creates a duplicate row ON CONFLICT cannot catch."""
    src = inspect.getsource(gp.merge)
    assert "d.sc || '|' || d.street_key || '|' ||" in src
    assert "d.house_num::text || '|'" in src


def test_the_settlement_name_comes_from_the_code():
    src = inspect.getsource(gp.merge)
    assert "over_settlements t ON t.code = d.sc" in src


def test_one_doorway_cannot_be_inserted_twice_in_one_pass():
    """Two address objects can name the same doorway; DISTINCT ON collapses
    them on the key the insert uses."""
    src = inspect.getsource(gp._distinct_cte)
    assert "DISTINCT ON (sc, street_key, house_num)" in src


def test_the_distinct_prefers_the_copy_that_has_a_parcel():
    """DISTINCT ON without ORDER BY keeps an arbitrary member of the group — so
    a doorway listed twice could keep the parcel-less copy and lose the link
    this source exists to supply."""
    src = inspect.getsource(gp._distinct_cte)
    assert "ORDER BY sc, street_key, house_num, (parcel_key IS NULL)" in src


# ── ingest ────────────────────────────────────────────────────────────────────
def test_ingest_is_idempotent_on_govmaps_own_address_id():
    """The sweep is restartable and re-walks ids after a crash, so the same
    address WILL arrive twice. It must land on the same row."""
    src = inspect.getsource(gp.record_batch)
    assert "ON CONFLICT (address_objectid) DO UPDATE" in src


def test_resending_an_address_does_not_reset_its_parcel_resolution():
    """A parcel's geometry does not change because the sweep walked past it
    twice, and re-resolving hundreds of thousands of parcels on every restart
    would be the entire cost of this feature."""
    src = inspect.getsource(gp.record_batch)
    # The assignment, not the word — the docstring says why it is absent.
    assert "parcel_resolved =" not in src
    assert "parcel_resolved=" not in src


def test_a_row_without_both_ids_is_dropped_not_stored_half_keyed():
    assert gp._row({"parcel_object_id": 1}) is None
    assert gp._row({"address_objectid": 1}) is None
    row = gp._row({"address_objectid": "485659", "parcel_object_id": "17",
                   "settlement_code": "1349", "house_num": "6",
                   "lat": "31.3003588", "lon": "35.0780688"})
    assert row is not None and row[0] == 485659 and row[1] == 17


def test_garbage_numbers_do_not_abort_a_batch():
    """One malformed field in a 15-row checkpoint must not cost the other 14."""
    row = gp._row({"address_objectid": "1", "parcel_object_id": "2",
                   "settlement_code": "", "house_num": "לא ידוע", "lat": None})
    assert row is not None
    assert row[2] is None and row[6] is None and row[7] is None


# ── what must not happen ──────────────────────────────────────────────────────
def test_a_dry_run_writes_nothing():
    src = inspect.getsource(gp.merge)
    assert "if dry_run:" in src
    assert src.index("if dry_run:") < src.index("UPDATE public")


def test_the_report_does_not_write():
    src = inspect.getsource(gp.report)
    for verb in ("INSERT", "UPDATE ", "DELETE"):
        assert verb not in src, f"{verb} has no business in a report"


def test_the_raw_ledger_is_kept_out_of_the_public_console():
    """The console runs free-form SQL, so hiding the table from /data hides the
    signpost and not the table. What the public gets is the reconciled result
    in over_re_addresses."""
    src = inspect.getsource(gp._ensure_tables)
    assert "_revoke_from_public_console" in src


# ── a rebuild must not delete what the merge added ────────────────────────────
def test_the_merge_is_a_build_stage():
    """`addresses` TRUNCATE+INSERTs the spine from the two source files alone,
    so a rebuild deletes every address this source discovered and nothing else
    puts them back."""
    from app.services import nadlan_index as ni
    assert "govmap_parcels" in ni.STAGES
    assert "govmap_parcels" in ni._BUILDERS


def test_it_is_in_the_default_set():
    from app.services import nadlan_index as ni
    assert "govmap_parcels" not in ni.DEFAULT_SKIP


def test_it_runs_after_the_better_point_sources_and_before_pip():
    """Each filler only fills a NULL point, so between two sources for the same
    doorway the earlier stage wins. A parcel centroid must therefore come after
    the municipal registers — and before `pip`, which links the rows it adds."""
    from app.services import nadlan_index as ni
    assert ni.STAGES.index("addresses") < ni.STAGES.index("govmap_parcels")
    assert ni.STAGES.index("municipal") < ni.STAGES.index("govmap_parcels")
    assert ni.STAGES.index("govmap_parcels") < ni.STAGES.index("pip")


# ── the forecast has to be able to forecast ──────────────────────────────────
def test_the_report_projects_the_parcels_it_has_not_resolved_yet():
    """The first live run filled 555 parcels against a dry run that had
    reported zero — because resolution only happens inside the real merge, so
    the report was reading a column that was still empty. A forecast that
    cannot see one of its own three effects is worth nothing."""
    src = inspect.getsource(gp.report)
    assert "_proj" in src
    assert "project_resolution=True" in src


def test_the_projection_is_costed_per_parcel_not_per_address():
    assert "DISTINCT ON (parcel_object_id)" in gp._PROJECTED_RESOLUTION
    assert "over_parcel_at(" in gp._PROJECTED_RESOLUTION


def test_the_projection_stays_out_of_the_real_merge():
    """The merge resolves and STORES first, so by the time it reads the table
    every parcel has its answer. Projecting again would pay for the lookup
    twice."""
    src = inspect.getsource(gp.merge)
    assert "_proj" not in src
    assert "project_resolution" not in src


def test_the_projection_writes_nothing():
    for verb in ("INSERT", "UPDATE ", "DELETE"):
        assert verb not in gp._PROJECTED_RESOLUTION


# ── the merge runs on its own ────────────────────────────────────────────────
def test_the_merge_is_scheduled_and_not_only_a_button():
    """The ingest is continuous; the merge was admin-only, so rows sat in the
    ledger until someone pressed a button. Half a pipeline is not a
    continuously-updated dataset."""
    import app.worker.scheduler as sch
    src = inspect.getsource(sch.init_scheduler)
    assert "govmap_parcels_merge" in src
    assert "address_govmap_parcels" in src


def test_the_scheduled_merge_is_single_flight_and_cannot_kill_the_job():
    """Two jobs merging at once would race the same three statements, and one
    raised exception inside an APScheduler job takes the job down for the life
    of the process."""
    import app.worker.scheduler as sch
    src = inspect.getsource(sch.init_scheduler)
    # Just this job's block: from its function to the start of the next job.
    block = src[src.index("async def govmap_parcels_merge_job"):]
    block = block[:block.index("# Knesset ODATA mirror")]
    assert "max_instances=1" in block
    assert "except Exception" in block
    assert "replace_existing=True" in block


# ── the address's own point (2026-10-28) ──────────────────────────────────────
def test_the_exact_point_has_its_own_stamp():
    """Not the geocoder's 'govmap' (whose repair clears points on its own
    criteria) and not the centroid's 'govmap_parcel'."""
    assert gp.EXACT_POINT_SOURCE == "govmap_address"
    assert gp.EXACT_POINT_SOURCE not in ("govmap", gp.POINT_SOURCE)


def test_only_our_own_centroids_are_upgraded():
    """The upgrade step may replace a point ONLY where this source put a
    centroid; a register, geocoder or municipal point is never touched."""
    src = inspect.getsource(gp.merge)
    assert "o.point_source = '{POINT_SOURCE}'" in src
    upgrade = src[src.index("points_filled = int"):src.index("points_upgraded = int")]
    assert "o.point IS NULL" not in upgrade
    assert "d.xlat IS NOT NULL" in upgrade


def test_a_new_address_prefers_its_exact_point():
    src = inspect.getsource(gp.merge)
    assert "coalesce(d.xlat, d.lat)" in src


def test_the_centroid_still_resolves_the_parcel():
    """A doorway point near a boundary may fall in the neighbour's polygon;
    the centroid cannot. Resolution keeps reading lat/lon, never exact_*."""
    src = inspect.getsource(gp.resolve_parcels)
    assert "exact_" not in src


def test_a_point_is_only_taken_from_a_found_verdict():
    found = gp._point_row({"address_objectid": "7", "status": "found",
                           "lat": "32.67", "lon": "35.25"})
    assert found[1:3] == (32.67, 35.25) and found[5] == "found"
    rejected = gp._point_row({"address_objectid": "7", "status": "mismatch",
                              "lat": "32.67", "lon": "35.25"})
    assert rejected[1] is None and rejected[5] == "mismatch"


def test_a_found_point_outside_israel_is_demoted():
    row = gp._point_row({"address_objectid": "7", "status": "found",
                         "lat": "51.5", "lon": "-0.1"})
    assert row[1] is None and row[5] == "mismatch"


def test_garbage_point_rows_are_dropped():
    assert gp._point_row({"address_objectid": "x", "status": "found"}) is None
    assert gp._point_row({"address_objectid": "7", "status": "maybe"}) is None


def test_points_attach_to_existing_rows_and_report_the_rest():
    src = inspect.getsource(gp.record_points)
    assert "UPDATE public" in src and "INSERT" not in src
    assert "unknown" in src


def test_adding_the_columns_can_never_break_ingest():
    src = inspect.getsource(gp._ensure_tables)
    assert "ADD COLUMN IF NOT EXISTS" in src and "except Exception" in src


# ── the postal file's own lookups (2026-11-06) ────────────────────────────────
def test_a_postal_doorway_fans_out_to_every_entrance_key():
    rows = gp._postal_rows({"address_key": "5000|5000-a|3|;5000|5000-a|3|א",
                            "status": "found", "lat": "32.08", "lon": "34.78",
                            "itm_x": "180000", "itm_y": "665000"})
    assert [r[0] for r in rows] == ["5000|5000-a|3|", "5000|5000-a|3|א"]
    assert all(r[1] == "found" and r[2] == 32.08 for r in rows)


def test_a_postal_verdict_without_a_usable_point_carries_no_point():
    assert gp._postal_rows({"address_key": "k", "status": "mismatch",
                            "lat": "32.08", "lon": "34.78"}) == [
        ("k", "mismatch", None, None, None, None)]
    # "found" outside Israel is demoted, exactly like the sweep's own points
    assert gp._postal_rows({"address_key": "k", "status": "found",
                            "lat": "51.5", "lon": "-0.1"})[0][1] == "mismatch"
    assert gp._postal_rows({"address_key": "", "status": "found"}) == []
    assert gp._postal_rows({"address_key": "k", "status": "bogus"}) == []


def test_a_postal_point_only_fills_or_upgrades_our_own_centroid():
    sql = gp._apply_postal()
    assert "o.point IS NULL OR o.point_source = 'govmap_parcel'" in sql
    assert "q.status = 'found'" in sql
    assert gp.EXACT_POINT_SOURCE in sql


def test_the_merge_re_applies_postal_points_after_a_rebuild():
    assert "_apply_postal()" in inspect.getsource(gp.merge)


def test_the_scheduled_merge_skips_when_nothing_it_reads_changed(monkeypatch):
    """A no-op full pass took 11 minutes of disk by 2026-12-14. The hourly job
    runs the merge once, then again only when a write counter moved."""
    import asyncio

    from app.services import address_govmap_parcels as gmp

    state = {"fp": ("a", 1), "merges": 0}

    async def noop():
        return None

    async def fingerprint():
        return state["fp"]

    async def merge(**kw):
        state["merges"] += 1
        return {"inserted": 0}

    monkeypatch.setattr(gmp, "ensure_tables", noop)
    monkeypatch.setattr(gmp, "resolve_parcels", noop)
    monkeypatch.setattr(gmp, "_fingerprint", fingerprint)
    monkeypatch.setattr(gmp, "merge", merge)
    monkeypatch.setattr(gmp, "_last_fingerprint", None)

    assert asyncio.run(gmp.merge_if_changed()) == {"inserted": 0}   # first run after boot
    assert asyncio.run(gmp.merge_if_changed()) is None             # nothing moved
    assert state["merges"] == 1
    state["fp"] = ("a", 2)                                         # a new row arrived
    assert asyncio.run(gmp.merge_if_changed()) == {"inserted": 0}
    assert state["merges"] == 2
