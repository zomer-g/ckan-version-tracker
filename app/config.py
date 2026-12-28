from urllib.parse import urlsplit

import logging
import os

from pydantic import model_validator
from pydantic_settings import BaseSettings


def parse_pg_target(dsn: str) -> tuple[str, int, str] | None:
    """Reduce a Postgres DSN to the (host, port, dbname) tuple that identifies
    the physical database, for comparing two DSNs.

    Normalizes the pieces that vary without changing WHICH database is addressed:
    strips the SQLAlchemy dialect suffix (``postgresql+asyncpg`` → ``postgresql``),
    lower-cases the host, defaults the port to 5432, and drops the leading slash
    from the path. Credentials and query params (sslmode, channel_binding…) are
    intentionally ignored — two URLs with different passwords but the same
    host+port+dbname still point at the same data. Returns None for an empty/
    unparseable DSN.

    NOTE: this is an EXACT identity check. It reliably catches the dangerous
    case (both env vars set to the literally-same endpoint) but cannot see that
    two *different* Neon hostnames (e.g. a ``-pooler`` endpoint vs. the direct
    one) resolve to the same underlying database — so a False here is "not
    proven identical", not "proven separate".
    """
    if not dsn or not dsn.strip():
        return None
    u = urlsplit(dsn.strip())
    host = (u.hostname or "").lower()
    port = u.port or 5432
    dbname = (u.path or "").lstrip("/")
    if not host and not dbname:
        return None
    return (host, port, dbname)


# Warn once per process, not on every token.
_short_secret_warned = False

class Settings(BaseSettings):
    database_url: str = "postgresql+asyncpg://localhost:5432/ckan_tracker"
    # The same database without xhostd's transaction-mode pooler, for what needs
    # its session to last (alembic). Set by xhostd-env.sh. Empty means
    # database_url is direct already.
    database_url_direct: str = ""

    jwt_secret_key: str = ""

    # Who is an admin. Comma-separated emails, and the ONLY source of truth for
    # it. Deliberately NOT a database column and NOT settable through any UI:
    # admin is re-derived from this value on every request, so granting it means
    # editing the platform secret and nothing else. `users.is_admin` still exists
    # in the schema but no longer authorizes anything — see get_admin_user().
    #
    # Empty means NOBODY is an admin. That is the correct failure: an unset
    # secret must not silently promote whoever signs in first.
    admin_emails: str = ""
    jwt_algorithm: str = "HS256"
    # Admin session lifetime. Kept SHORT (2h) so a token that somehow leaks is
    # useless within hours, not a full day. The SPA slides the session forward
    # via POST /api/auth/refresh (on load + on a timer), so an active admin is
    # never logged out mid-work. Was 1440 (24h). See app/api/auth.refresh.
    jwt_expiry_minutes: int = 120
    # However often a session is refreshed, it ends this long after the sign-in
    # it started from (POST /api/auth/refresh refuses past it). Without a cap a
    # stolen token could be slid forward forever.
    jwt_max_session_hours: int = 7 * 24
    # Signs the MCP OAuth tokens (access, refresh, Google-roundtrip state).
    # Empty: JWT_SECRET_KEY, as before. Set it to rotate the two independently.
    mcp_jwt_secret: str = ""

    data_gov_il_url: str = "https://data.gov.il"
    odata_url: str = "https://www.odata.org.il"
    odata_api_key: str = ""
    odata_owner_org: str = "zomer"

    # ── Object storage (independent file backend, decoupled from ODATA) ──
    # File archiving target — the GLOBAL DEFAULT for any dataset that hasn't
    # pinned its own destination (scraper_config.storage_backend). "r2" routes
    # file uploads to the S3-compatible object store configured below
    # (Cloudflare R2 — zero egress) and serves downloads straight from
    # S3_PUBLIC_BASE_URL. "odata" keeps the legacy CKAN-mirror behavior.
    # Default is "r2": every dataset not explicitly configured otherwise is
    # archived as a full independent snapshot on R2 (the user's storage model).
    # A per-dataset override (append, odata, local) still wins. The
    # STORAGE_BACKEND env var, if set, overrides this code default.
    # See app/services/storage_client.py.
    storage_backend: str = "r2"  # "odata" | "r2"
    s3_endpoint: str = ""            # e.g. https://<account>.r2.cloudflarestorage.com
    s3_bucket: str = ""
    s3_access_key: str = ""
    s3_secret_key: str = ""
    s3_region: str = "auto"          # R2 ignores region; "auto" is the convention
    # Public custom domain bound to the bucket for direct downloads
    # (e.g. https://files.over.org.il). Downloads 302-redirect here, so the
    # file bytes never pass through the OVER backend.
    s3_public_base_url: str = ""
    # xhostd RESERVES S3_ENDPOINT, S3_BUCKET and S3_REGION and injects its own
    # object store into them, so there those names cannot carry R2 and would
    # quietly point the archive at the platform's bucket. R2_* carry the same six
    # values and, when set, win over S3_* (_r2_names_win_over_platform_s3).
    # Render keeps using S3_*.
    r2_endpoint: str = ""
    r2_bucket: str = ""
    r2_access_key: str = ""
    r2_secret_key: str = ""
    r2_region: str = ""
    r2_public_base_url: str = ""

    # Max ZIP part size the worker splits attachments into, per destination.
    # ODATA stays small (CKAN/Cloudflare ~100MB upload edge limit); R2 has no
    # such limit (multipart streams GBs), so bigger parts ⇒ fewer parts. The
    # worker reads `max_zip_part_bytes` from the poll response and splits to it.
    zip_part_bytes_odata: int = 80 * 1024 * 1024     # 80 MB
    zip_part_bytes_r2: int = 1024 * 1024 * 1024      # 1 GB

    # ── Append archive DB (dedicated Postgres for data.gov.il datastore pulls) ──
    # Where the row-level APPEND archive lives. data.gov.il datastore-backed
    # datasets tracked as append_only stream their rows here — one table per
    # dataset, deduped by the DB (UNIQUE index + ON CONFLICT DO NOTHING), each
    # row stamped with first_seen DEFAULT now(). Decoupled from the app's
    # operational DB (and from the broken ODATA write path). Empty = feature
    # off (falls back to the legacy/metadata path). See app/services/append_store.py.
    #
    # This URL is the READ/WRITE connection the sync/poll pipeline uses (it runs
    # the CREATE SCHEMA / ALTER TABLE / INSERT DDL+DML), so its role has full
    # privileges on the append DB.
    append_database_url: str = ""

    # ── Least-privilege read-only role for the PUBLIC SQL consoles ──
    # The three public SQL consoles (append run_readonly_sql, knesset run_sql /
    # iter_sql_csv) must NOT run on the read/write role above — that role can
    # write, and the READ ONLY transaction is then the ONLY thing stopping a
    # write. This URL points at the SAME physical append DB but authenticates as
    # a dedicated role that has been GRANTed SELECT only (no INSERT/UPDATE/DDL,
    # not a superuser, not a member of pg_read_server_files) — so a write is
    # refused by Postgres itself, defense-in-depth beneath the app-layer guards.
    # Provision the role with scripts/create_append_readonly_role.sql. Empty ⇒
    # the consoles fall back to the read/write pool with a one-time log warning
    # (keeps dev/prod working until the role is created). See
    # app/services/append_store.get_readonly_pool.
    append_readonly_database_url: str = ""

    # ── Ocal ("יומן לעם") data connection ──
    # Where the ocal app reads/writes its DATA tables (diary_events, diary_sources,
    # people, organizations, event_entities, entity_cross_refs, similar_events,
    # mv_entity_counts, site_content, diary_exceptions). Points at the APPEND DB,
    # and app/services/ocal_db.py sets search_path=ocal so all access lands in
    # schema `ocal` there — co-located with the console so /data can live-query and
    # JOIN it (no copy, no refresh). ocal's AUTH tables (api_users/admin_users/
    # mcp_oauth_*) are deliberately NOT in the append DB, so the console's
    # read-only role (granted SELECT on schema `ocal` only) can never reach them.
    # Empty ⇒ the /projects/ocal feature is off (the /api/ocal router answers 503).
    # Set the VALUE in the Render dashboard (not in render.yaml).
    ocal_database_url: str = ""

    # ── יומן לעם (Ocal) diary auto-import ──
    # A scheduled job that discovers new diary resources on odata.org.il (CKAN
    # keyword "יומן"), fetches+parses them (reusing app/services/odata_import.py's
    # CSV/XLS/XLSX/ICAL parser, ported from OCAL), heuristically maps columns to
    # the diary_events schema, and upserts into the ocal DB — keeping the corpus
    # fresh once the legacy Ocal Node service is retired. Off ⇒ no discovery.
    # Rejected candidates are recorded in diary_exceptions so discovery converges.
    ocal_import_enabled: bool = True
    ocal_import_interval_hours: float = 6.0  # scan 4×/day for new diaries
    # How many NEW resources to IMPORT per scheduler tick. Imports are sequential
    # (one download+parse in memory at a time → dyno-safe); the cap bounds per-tick
    # time/LLM cost, not peak memory. Failing candidates are recorded as exceptions
    # and never re-evaluated, so discovery converges. At 20/tick × 4 ticks/day the
    # backlog clears within ~a day and steady-state new arrivals are covered easily.
    ocal_import_per_tick: int = 20
    # Auto-import gate: a discovered resource is imported only when title AND a
    # start-date column mapped (the real correctness guarantee) and it has at
    # least this many rows. The confidence floor is deliberately LOW — a valid
    # diary can be just two columns (נושא + תאריך, confidence ~0.27); requiring
    # more would reject legitimate minimal diaries. Others → auto_rejected.
    ocal_import_confidence: float = 0.25
    ocal_import_min_rows: int = 10
    # Contact-with-the-voter expenses layer on the diary owners (mk_expenses,
    # app/services/ocal_mk_expenses.py). Its rows come from OVER's own archive
    # of the Knesset's "הוצאות חברי הכנסת מתקציב קשר עם הציבור" dataset (the
    # tracked dataset below; its tables are read from the append DB), re-synced
    # after each Ocal scan when that dataset has changed. Off ⇒ the public owner
    # pages show diaries only.
    ocal_mk_expenses_enabled: bool = True
    ocal_mk_expenses_dataset_id: str = "6ee5fb22-749f-447b-b7b0-ccec5e258b6c"

    # ── OCOI ("ניגוד עניינים לעם") data connection ──
    # Where the ocoi app reads/writes its DATA tables (documents, persons,
    # companies, associations, domains, entity_relationships, registry_records,
    # sources, extraction_runs, suggestions, entity_match_proposals,
    # ignored_resources, site_content). Same arrangement as ocal above: it points
    # at the APPEND DB and app/services/ocoi_db.py sets search_path=ocoi, so the
    # data is co-located with the public console and /data can JOIN it live.
    #
    # ocoi's SIX auth/billing tables (users, oauth_clients,
    # oauth_authorization_codes, oauth_refresh_tokens, billing_accounts,
    # usage_events) are deliberately NOT migrated here — they hold hashed OAuth
    # codes, refresh tokens and Stripe customer ids. They are kept as a frozen
    # dump, and the console's read-only role is granted SELECT on schema `ocoi`
    # only, so it can never reach them. Admin identity comes from OVER's own
    # admin users; MCP access from OVER's api_users allow-list.
    #
    # Empty ⇒ the /projects/ocoi feature is off (the /api/ocoi router answers 503).
    # Set the VALUE in the Render dashboard (not in render.yaml).
    ocoi_database_url: str = ""

    # ── Knesset ODATA mirror ("מסד הנתונים של הכנסת") ──
    # Syncs all ~48 Knesset ODATA-v4 entity sets into a `knesset` schema in the
    # append DB above, with a public read-only SQL console at /knesset. Requires
    # append_database_url; this flag is the feature kill switch, and the
    # interval controls how often each table is refreshed incrementally.
    # See app/services/knesset_db.py.
    knesset_db_enabled: bool = True
    knesset_db_sync_interval_hours: float = 12.0
    # Per scheduler tick, how long the sync may work before yielding (the
    # initial ~3M-row load spans many ticks; each tick checkpoints).
    knesset_db_tick_budget_seconds: float = 240.0
    # Egress proxy for every server-side request to a knesset.gov.il host.
    # knesset.gov.il geo-blocks addresses outside Israel (a 303 to
    # /maintenance-page-geo), and production runs abroad — so without this the
    # mirror, the committee-URL validator and the protocol ZIPs all fail. Point
    # it at a small HTTP(S) forward proxy on a machine in Israel, e.g.
    # "http://user:secret@il-worker.example:8888" (credentials live in the env
    # VALUE, never in the repo). Empty ⇒ direct. Only knesset.gov.il and its
    # subdomains go through it; see app/services/knesset_http.py and
    # docs/knesset-geo-block.md.
    knesset_proxy_url: str = ""

    # ── Committee-protocol batch ZIP guards (the /knesset "אצוות" tab) ──
    # /api/knesset-db/protocols/batch.zip is public and unauthenticated: for
    # each matching row it fetches a file live from fs.knesset.gov.il, holds it
    # whole in memory, deflates it, and streams it. Without hard caps a single
    # broad filter turns one anonymous request into hundreds of MB–GB of egress,
    # memory pressure on the 512MB dyno, and a worker pinned for minutes. These
    # bound the anonymous ZIP path; oversized selections are pushed to the cheap
    # links.csv manifest (which streams row-by-row, no file bytes).
    # Max protocol files packed into one anonymous ZIP. Kept low deliberately;
    # larger selections must use links.csv or narrow the filter.
    knesset_zip_max_files: int = 200
    # How many ZIP builds may run CONCURRENTLY across ALL clients. Extra
    # requests get an immediate 429 rather than piling coroutines (each pulling
    # files into memory) onto the dyno. 1–2 keeps a single build's footprint.
    knesset_zip_max_concurrency: int = 2
    # Cumulative downloaded-bytes ceiling for one ZIP. When the running total of
    # fetched file bodies crosses this, the build stops early, notes it in
    # _errors.txt, and closes the archive with whatever it has. Bounds total
    # egress/RSS per request independent of the file COUNT (a few giant files
    # can blow past a small count). 400MB fits under the 512MB dyno.
    knesset_zip_max_total_bytes: int = 400 * 1024 * 1024

    large_dataset_threshold: int = 50000  # rows — datasets above this use lightweight versioning

    # ── Poll memory guards (512MB Render dyno) ──
    # Max dataset polls allowed to run CONCURRENTLY on the web dyno. Every poll
    # can parse a full CSV or stream a datastore into memory; without a global
    # cap, each deploy re-schedules every overdue dataset to fire at once (see
    # scheduler.add_poll_job → start_date=now+1s) and the resulting stampede
    # OOM-kills the 512MB dyno. Automatic polls only — a manual "דגום" (force)
    # bypasses this so a user click is never starved behind a long-running
    # stream (see poll_job.poll_dataset). 2 gives a light poll a lane alongside
    # one giant stream while still bounding the stampede; raise with more RAM.
    poll_max_concurrency: int = 2
    # Rows per datastore_search page when streaming a datastore-backed dataset.
    # Each page's row batch AND its JSON response are held in memory, so this is
    # the dominant per-poll peak. Lower = smaller RSS at the cost of more HTTP
    # round-trips. Tuned down from 32000 to fit under the 512MB dyno.
    datastore_page_size: int = 10000

    default_poll_interval: int = 604800  # 1 week
    min_poll_interval: int = 300

    # ── Auto-discovery of new data.gov.il datasets ──
    # A scheduled job that maps the FULL data.gov.il CKAN catalog, diffs it
    # against the CKAN datasets already tracked here, and onboards ONE random
    # untracked dataset per run — steadily growing coverage of the catalog
    # without manual curation. Onboarded datasets are archived NEON-only
    # (SQL-queryable rows into the /data console, no file/ODATA mirror) and
    # polled quarterly. Off by default — set AUTO_DISCOVER_ENABLED=true to run it.
    # See app/services/auto_discovery.py.
    # Index-CSV mirror: every scraper/govmap version carries a "נתוני הסורק"
    # CSV (a GovMap layer's feature table, an FOI dataset's item + file index).
    # Mirroring it into the `idx` schema is what lets /data search INSIDE the
    # collections instead of only over their metadata. LATEST VERSION ONLY —
    # history stays in R2. Sized from a 310-dataset pilot: ~7.9 GB and ~$2.8/mo
    # for the whole corpus (docs/neon-index-pilot/).
    # See docs/neon-index-pilot/README.md §10.9. Running this unbounded on the
    # 512MB web dyno OOM-killed it three times: the loader is memory-bounded on
    # its own (202MB peak streaming a 3.5GB CSV), but it shares the dyno with
    # FastAPI, the poll pipeline and the Knesset sync, whose baseline is already
    # ~280MB — and a large CSV's peak does not fit in what is left.
    #
    # The fix is a SIZE GATE rather than an off switch: the crash correlated
    # with size (a 395MB CSV took RSS to 427MB; everything ≤24.67MB loaded fine),
    # and size is extremely skewed — the cap covers the overwhelming majority of
    # datasets whatever tier it sits at (a 25MB cap covered 2,854 of 2,910, i.e.
    # 98.1%). The oversized ones are deferred, not lost: they are recorded as
    # such and wait for a run with real memory headroom (the over-worker
    # service, a one-off job, or an out-of-Render backfill) — or for the cap to
    # be raised a tier, which is what index_mirror_max_csv_mb below documents.
    index_mirror_enabled: bool = True
    # Insert only the rows a table does not already hold (identified by
    # `_row_hash`), instead of rebuilding the whole table on every sync. A
    # refresh then costs the size of the CHANGE, not the size of the table:
    # הסדרים מותנים משטרה is a 244MB CSV that gains ~45 rows a week, and the
    # replace path rewrote ~170MB of relation + indexes + WAL to record them.
    # First load of a table (and any load whose CSV columns changed) still
    # rebuilds. False restores replace-on-every-sync. See index_mirror.
    index_mirror_incremental: bool = True
    # Skip (and record as deferred) any index CSV larger than this. Checked with
    # a HEAD before a byte is downloaded.
    #
    # This gates the DOWNLOAD, which incremental mode does not make cheaper — R2
    # holds a full snapshot per version, so a refresh still streams the whole CSV
    # even when it writes 45 rows. Raise it in TIERS with the admin endpoints
    # (retry-deferred?max_csv_mb=… then sync?max_csv_mb=…) rather than in one
    # step: at 25MB, 54 datasets were deferred — 11.4GB of CSV, the largest 3.5GB.
    #
    # Raised 25 → 100 on 2026-08-19. What the 25 was costing: the deferred 54
    # are not a random tail, they are the LARGEST layers, and size here tracks
    # national coverage — חלקות (1.09M), יעודי קרקע מבא"ת (788k), רצף מגרשי
    # תב"ע רמ"י (1.09M), קווי גובה מפ"י (329k), מגרשים משרד הבינוי, סוג בעלות
    # בחלקות, אזורים סטטיסטיים. So `idx` served 812 of 868 GovMap layers and
    # missed nearly every layer a planning question actually needs, which reads
    # from outside as "OVER has no spatial data worth querying".
    #
    # Why 100 is safe and not a guess: index_mirror_refresh_max_csv_mb already
    # lets a LIVE table stream up to 120MB on this same dyno, and has been doing
    # so since the refresh ceiling was added. A first load and a refresh run the
    # identical streaming path (load_index_csv), so a 100MB first load cannot
    # cost more than a 120MB refresh already costs. This raise moves 28 of the
    # 54 into the console; the next tier (250 ⇒ 43 of 54) needs the same
    # evidence for the refresh ceiling first, and the largest few belong on the
    # worker service, not here.
    index_mirror_max_csv_mb: int = 100
    # GovMap features outside Israel's outline (app/services/govmap_abroad.py):
    # a feature within this many metres of the outline is NOT counted abroad,
    # so a point drawn a few metres off a border line doesn't flag its layer.
    # Changing it re-checks every layer on the next run.
    govmap_abroad_tolerance_m: float = 10.0
    # The ceiling for REFRESHING a table the console already serves. The cap
    # above decides what is worth starting to mirror; this one decides how big a
    # dataset may grow before we would rather freeze it than risk the dyno. In
    # between, a live table keeps up with its source — a query that silently
    # answers about last quarter is a worse outcome than a deferral nobody sees.
    index_mirror_refresh_max_csv_mb: int = 120
    # נדל"ן לעם: layers whose parcel crosswalk (app/services/nadlan_layer_links)
    # the scheduler builds on its own, comma-separated dataset ids, in order.
    # One first build per tick, and a failed one is not retried, so the rollout
    # is one layer at a time: add the next id once the previous one is measured.
    # מבא"ת (built 2026-10-28: 37,708 plans, 4.6 M links, 85 s, 149 MB), then
    # the rest one per hour, רצף מגרשי תב"ע — the largest — last.
    nadlan_layer_links_autobuild: str = ",".join((
        "b105ae22-a6f5-4cd0-b37e-c63dc5da40c3",   # mavat_plans
        "b85a7bc3-4455-4600-86f7-343b138fa6c7",   # controlled_price (300 m)
        "9ddf9d2f-d090-4596-8223-1bdbf4a0e305",   # moch_plots
        "295a8254-9135-44a2-814a-556350d69b8d",   # cadastre_processes
        "0dc57594-c352-4e3d-8cd4-00cafa7441f9",   # traffic_noise_day
        "7464913d-195d-4c04-b0a5-9c29f9ed7686",   # traffic_noise_night
        "2156f30e-cb97-4737-a2f5-bd030b61c944",   # taba_bounds
        "68b8e2fe-d757-4478-aa46-ee756001f6bc",   # taba_plots
    ))
    # Datasets per tick. Each is streamed one at a time, so this bounds how long
    # a tick runs, not how much memory it uses. Kept small because the tick
    # shares a 512MB dyno with the web app: a measured tick reached 427MB RSS.
    # Datasets per tick. Was 3, set when the OOM was fresh and the fear was that
    # more datasets per tick meant more memory. It does not: sync_due processes
    # them SEQUENTIALLY on purpose, so peak RSS is one dataset's streaming peak
    # no matter what this is — the chunk controls how long a tick RUNS, not how
    # much it holds. And that one dataset is now doubly bounded: the 25MB size
    # gate caps the CSV before download, COPY_BATCH_BYTES caps what is in flight.
    #
    # At 3 the mirror moved 18 datasets/hour against a backlog of 589, i.e. ~33
    # hours to catch up, for no safety gained. 12 is ~2 minutes of work inside a
    # 10-minute tick, and max_instances=1 means a long tick skips the next one
    # rather than overlapping it.
    index_mirror_chunk: int = 12
    index_mirror_interval_minutes: int = 10
    # Build a PostGIS `geom` column + GiST index on mirrored GovMap layers, so
    # /data can run spatial SQL instead of only matching geometry_wkt as text.
    # Measured on the append DB 2026-07-23 (see docs/neon-postgis/README.md §5
    # stage 1): conversion is ~21µs per geometry and the GiST index ~40 bytes
    # per row, so the cost is storage — about +80% on a geometry table,
    # ~$0.20/month across the whole corpus.
    #
    # ON by default since 2026-08-04. It was off while `CREATE EXTENSION postgis
    # SCHEMA extensions` might not have been run on the append DB — but a
    # SETTING is the wrong place to encode "the database might not support
    # this", because it makes every layer's geometry depend on an operator
    # remembering to flip a flag. index_mirror._postgis_available() now asks the
    # database directly, once per process, and the whole geometry step degrades
    # to a recorded no-op when the extension is absent. So this reads as "we
    # want geometry wherever it is possible", which is the invariant.
    #
    # NOTE the asymmetry: turning this ON adds geom to each table as it next
    # syncs, and turning it OFF removes it the same way, because every sync
    # rebuilds the table from scratch (COPY to staging, then swap). Neither
    # direction is retroactive, so `postgis_rows` in the checkpoint is what
    # tells you which tables actually have it.
    index_mirror_postgis_enabled: bool = True
    # The same capability for `public.append_*`, on its own switch and OFF by
    # default. Deliberately NOT sharing the flag above: the two run over
    # different corpora with different geometry shapes, and the append side
    # writes to LIVE tables (an append never rebuilds and swaps), so turning it
    # on is not the reversible non-event that turning on the idx side is.
    # `index_mirror_postgis_enabled` itself shipped off for the same reason and
    # was only enabled once its corpus had been measured. See
    # app/services/append_geometry.py.
    # ON now that there is something to build from. The census that preceded
    # this (2026-08-07) found NO append table carrying geometry_wkt — the
    # rescued SHP/KML corpora are the first, and they arrive with it. The seven
    # coordinate-pair tables already there get their geom on their next append,
    # from a classifier verified against production: 2,995/2,999 and 446/447
    # placed, every point inside the country.
    #
    # One thing to watch on the big ones: if the worker emits geometry_wkt in
    # ITM (its own report says the SOURCE is EPSG:6991), _ensure_degrees
    # rewrites the WHOLE column and recomputes row hashes before building geom.
    # Correct, and cheap on 18k rows; on נחלים's 1.5M it is a real operation.
    # Hence the order this was turned on in: smallest dataset first.
    append_postgis_enabled: bool = True

    # Row validity (docs/history-phase1-plan.md). A FULL pass of a source that
    # no longer returns an open archive row stamps its ``last_seen`` with the
    # poll's start time. Off until the partial dedup indexes are migrated and the
    # prod protocol (plan section 4.3) has been run; each dataset can still opt
    # out with scraper_config.append_closes_rows = false.
    append_close_rows_enabled: bool = False
    # A pass that would close more than this share of a table's open rows is
    # refused and logged (scraper_config.allow_shrink overrides), the same
    # reasoning as the push shrink guard: half a source vanishing at once is
    # far more often a broken read than a purge.
    append_close_max_fraction: float = 0.5

    # History export (docs/history-phase2-plan.md): closed rows to Parquet on
    # R2 by closing month, verified against SQL, recorded in app.history_parts.
    # Off for the first deploy; the admin storage tab can still run it by hand.
    # Rows are deleted from SQL only for a dataset with
    # scraper_config.history_window_days, never by default.
    history_export_enabled: bool = False
    # A table with fewer closed rows than this is not exported at all.
    history_min_rows: int = 100_000
    # Rows per Parquet part (and per SQL hash, which is a string_agg in memory).
    history_part_rows: int = 500_000
    # When the daily job runs (minute 30, UTC). The audit runs weekly, Sunday.
    history_export_hour_utc: int = 3

    # History query engine (docs/history-phase3-plan.md): DuckDB in-process,
    # reading the hot tables (as the read-only console role) together with the
    # parts that exist only in R2. Off for the first deploy: include_history and
    # old as_of then answer from SQL alone, with a note saying so.
    history_query_enabled: bool = False
    # DuckDB memory_limit per query (it spills to a temp directory beyond it).
    history_query_memory_mb: int = 1536
    # Interrupted after this many seconds.
    history_query_timeout_s: int = 30
    # Cap on hot rows pulled into memory when the postgres extension is unavailable.
    history_query_hot_max_rows: int = 2_000_000
    # One query runs at a time; this many may wait, the next gets a 429.
    history_query_queue: int = 3

    # A "full" pass that carried fewer than this share of the open rows is
    # refused even with allow_shrink, unless append_closes_rows is declared
    # true (docs/history-phase4-plan.md 0.3): a fifth of a source is almost
    # always a source that publishes only changes, not a mass deletion.
    history_close_min_pass_fraction: float = 0.2

    # Hand data.gov.il's blocked FILES to the worker fleet, which can run a
    # headful browser and get past the wall (see poll_job._queue_blocked_files_task).
    #
    # Shipped OFF while nothing could claim the `ckan_blocked_files` kind: a
    # task no worker executes fails, and a failed task no longer counts as
    # active, so the next poll would queue another — a treadmill across every
    # affected dataset. govil-scraper now dispatches the kind (ahead of the
    # manifest registry, with the CKAN path untouched), so the reason is gone.
    #
    # The default is the switch rather than an env var: the same value was put
    # in render.yaml and never reached the service, because Render does not sync
    # a Blueprint's envVars on an ordinary deploy. Code deploys demonstrably do
    # arrive; that is the path this rides on.
    ckan_blocked_files_enabled: bool = True
    # Layers per tick for the in-place geometry backfill (see
    # index_mirror.backfill_geometry). Only relevant while the corpus is
    # catching up: once every layer has the column the query finds nothing and
    # the tick is free.
    #
    # Was 10, chosen before there were measurements. With them: a conversion is
    # ~1 second of DATABASE-side work (ALTER + UPDATE + CREATE INDEX; the dyno
    # only issues the SQL and never touches a geometry), and the largest layer
    # in the corpus converted 31,849 rows without the dyno moving. 10/tick left
    # ~250 layers needing four hours for no reason. 40 keeps a tick around
    # ~40 seconds of DB time — still comfortably inside the tick and the pool's
    # 180s command timeout, and max_instances=1 means ticks cannot overlap.
    index_mirror_geom_backfill_chunk: int = 40

    auto_discover_enabled: bool = False
    auto_discover_interval_hours: float = 6.0
    # Skip any candidate whose largest datastore resource exceeds this many
    # rows — random selection would otherwise occasionally pick a multi-million
    # -row registry and spike the dyno's memory / the NEON archive. Oversized
    # candidates are passed over and another is drawn.
    auto_discover_max_rows: int = 2_000_000
    # ...and the SUM over the dataset's resources. The per-resource cap alone let
    # through "נתונים חזויים- גשם" (2026-08-14): 60 resources of 1.04M rows each,
    # 62M rows and 15.5 GB in one unattended pick, a quarter of the database.
    auto_discover_max_total_rows: int = 3_000_000
    # Poll cadence assigned to each auto-onboarded dataset. QUARTERLY (90d):
    # these are bulk-onboarded at 4/day with no human curating them, so a
    # weekly re-poll of an ever-growing set would keep re-streaming hundreds of
    # datastores into NEON for little gain — most of this long tail changes
    # rarely. Manually-tracked datasets keep their own (default_poll_interval)
    # cadence; this only applies to auto-discovered ones.
    auto_discover_poll_interval: int = 7_776_000  # 90 days
    # How many random candidates to evaluate per run before giving up (each
    # evaluation is a package_show + a datastore probe per resource).
    auto_discover_max_attempts: int = 30
    # Hard cap per resource. Even with stream-to-disk downloads we still
    # have to PARSE every CSV in memory (csv_parser.parse_csv loads the
    # whole record set), so the cap has to fit comfortably below the
    # 512MB Render dyno. 200MB covers ~99% of data.gov.il resources;
    # bigger ones are skipped with a clean error rather than OOM-killing
    # the worker.
    max_resource_download_size: int = 200_000_000

    worker_api_key: str = ""  # API key for govil-scraper worker

    # Ceilings (USD) on what the building-models worker may spend on the language
    # model, counted at each call's highest price (app/api/building_jobs.py).
    modelgen_usd_building: float = 0.5
    modelgen_usd_day: float = 2.0
    modelgen_usd_month: float = 15.0

    # LLM keys for the natural-language CBS search endpoint (POST /api/cbs/ask —
    # app/api/cbs_ask.py). The provider is chosen by whichever key is set:
    # DeepSeek is preferred (cheaper), then Anthropic. Both empty ⇒ the endpoint
    # returns 503 (feature off). Set the VALUE in the Render dashboard.
    deepseek_api_key: str = ""
    anthropic_api_key: str = ""
    # Hard ceilings for the PUBLIC LLM calls (nl_query, cbs/ask). The SDK
    # defaults are a 600s timeout and 2 retries, and a request waiting that long
    # holds its slot; ten of them during a provider slowdown took every route
    # down. One retry, and an overall deadline that covers it.
    llm_request_timeout_s: float = 30.0
    llm_max_retries: int = 1
    llm_call_deadline_s: float = 45.0

    # Server-side ceilings on the APP engine (app/database.py
    # install_app_timeouts). 0 turns one off. A path that needs longer sets its
    # own SET LOCAL statement_timeout.
    app_statement_timeout_ms: int = 120_000
    app_idle_in_transaction_timeout_ms: int = 600_000
    # The APP engine's pool (app/database.py). xhostd's write role allows 15
    # server connections in all, shared with the archive (5), ocal (2) and
    # ocoi (2) pools: do not raise size + overflow without checking that.
    app_db_pool_size: int = 5
    app_db_max_overflow: int = 5
    # How long a request waits for a pooled connection before giving up. It
    # used to be SQLAlchemy's 30 s, then a 500; now a 503 with Retry-After
    # (app/main.py _db_pool_busy), sooner.
    app_db_pool_timeout_s: float = 10.0
    # At most this many of the pool's connections are taken by background work
    # at once (boot warm-ups, scheduler jobs: app/database.background_session),
    # so the rest always serve requests. Poll jobs have their own cap
    # (poll_max_concurrency).
    app_db_background_slots: int = 3
    # Seconds after startup before the heavy boot warm-ups run, one after
    # another (app/services/boot_warmup.py): past the deploy overlap with the
    # old container (~15 s) and the burst of workers reconnecting.
    boot_warmup_delay_s: float = 20.0
    # Boot migrations (alembic/env.py): give up on a lock instead of queueing
    # behind the old container's transactions during a deploy overlap.
    migration_lock_timeout_ms: int = 15_000

    # ── יומן לעם (Ocal) Stage-3 AI-NER (LLM entity extraction) ──
    # The legacy Ocal pipeline ran the two FREE stages (owner-link + participant
    # parse) on every auto-import, and only ran the paid LLM NER on ADMIN demand
    # (pipeline.ts imports with skipAI=true; the admin "run entity extraction"
    # button and manual PDF uploads pass skipAI=false). We mirror that exactly:
    # ``ocal_ai_ner_auto`` stays OFF so the scheduler keeps doing free stages
    # only, and AI-NER is triggered per-source from the admin panel. It reuses
    # deepseek_api_key/anthropic_api_key (DeepSeek's deepseek-chat matches the
    # model the old service used); with neither key it is a no-op.
    ocal_ai_ner_enabled: bool = True     # allow admin-triggered AI-NER at all
    ocal_ai_ner_auto: bool = False       # ALSO run it automatically after each import
    ocal_ai_ner_batch: int = 50          # events per LLM call (Ocal AI_BATCH)
    ocal_ai_ner_max_tokens: int = 4000   # per-call output cap (Ocal used 4000)

    # LLM-assisted FIELD MAPPING for table files (CSV/XLS/ICAL) — ports Ocal's
    # fieldMapper.mapFields: heuristic first, and only when heuristic confidence
    # < 0.8 AND a key is set, ask the LLM to map columns→schema (used iff it beats
    # heuristic). This is the diary DATA-STRUCTURING step (NOT the PDF path, which
    # stays unported). Reuses deepseek_api_key/anthropic_api_key; no key ⇒ heuristic
    # only. On the same auto path as Ocal (it ran mapFields on every import).
    ocal_llm_mapping_enabled: bool = True

    # ── MCP machine-to-machine service token ──
    # Optional shared secret that lets a trusted machine — the "חיפוש רוחבי"
    # discovery gateway — call /mcp WITHOUT the interactive Google OAuth flow.
    # A request whose Bearer token equals this value is authenticated as the
    # fixed "service-gateway" principal (see app/mcp/auth.py), bypassing JWT
    # verification and the api_users allow-list. Empty ⇒ this path is OFF
    # entirely (no bypass possible). Equivalent to full MCP access — keep it in
    # secrets only, never in the repo. Rotate by changing it here AND in the
    # gateway. Human users keep using OAuth; this is a parallel path, not a
    # replacement. See docs (mcp-service-token) for the gateway side.
    mcp_service_token: str = ""

    # ── TAG-IT (tag-it.biz) MCP — OUTBOUND, for the ממ״מ "deep search" ──
    # The ממ״מ tab's default search runs against our fast SQL metadata mirror
    # (knesset.mmm_documents). The optional "deep/slow" mode instead does a
    # full-text search INSIDE the converted document bodies on TAG-IT, via its
    # MCP service-token bypass (search_documents + text_query on a scope).
    # tagit_mcp_token is the shared secret TAG-IT issued us (its MCP_SERVICE_TOKEN)
    # — set the VALUE in Render; empty ⇒ deep search returns 503 (feature off).
    # tagit_mmm_scope is the TAG-IT workspace/scope id holding the ממ״מ corpus.
    # See docs/service-integration.md. NOT related to mcp_service_token above
    # (that is our own INBOUND token).
    tagit_mcp_url: str = "https://tag-it.biz/mcp"
    tagit_mcp_token: str = ""
    tagit_mmm_scope: int = 14
    # Two more corpora on the SAME TAG-IT workspace, surfaced as their own
    # columns in the חיפוש רוחבי (app/services/deep_search_sources.py). They
    # reuse tagit_mcp_token — no new secret.
    tagit_mevaker_scope: int = 13          # דוחות מבקר המדינה
    tagit_gov_decisions_scope: int = 16    # החלטות הממשלה
    # TAG-IT scope holding the Knesset committee-protocols corpus (indexed like
    # the ממ״מ one). Currently only Knesset-25 protocols are loaded; the full
    # corpus of all committees is being backfilled gradually.
    tagit_protocols_scope: int = 15

    # Worker version gate: refuse to dispatch tasks to a worker whose git
    # commit doesn't match what's on the upstream repo's master branch.
    # Prevents stale workers from picking up tasks and producing opaque
    # errors that newer code would have surfaced clearly. Set
    # WORKER_VERSION_CHECK_ENABLED=false to disable (e.g. local dev).
    # WORKER_REQUIRED_VERSION pins to a specific SHA, skipping the GitHub
    # fetch entirely.
    worker_version_check_enabled: bool = True
    # Only meaningful alongside an explicit worker_required_version pin (see
    # below). Without a pin there is no server-side SHA to be undetermined.
    worker_version_fail_closed: bool = True
    worker_repo: str = "zomer-g/govil-scraper"
    worker_branch: str = "master"
    # A running task whose phase / percentage / message has not changed for this
    # many hours is reset as STALLED, even though its worker still heartbeats
    # (app/models/scrape_task.PHASE_STALLED). 0 disables. The longest healthy
    # step seen without any progress change is minutes, so hours leave a wide
    # margin; the case it exists for sat 8 days at one step.
    scrape_stall_hours: float = 6.0
    # EMPTY BY DEFAULT — and that is the point.
    #
    # This used to hold the worker's full git SHA, hardcoded here, and
    # bumping it was the worker deploy lever: push govil-scraper, then edit
    # this line and deploy OVER, or the fleet was refused. That coupling made
    # sense when a new source needed matching code in both repos. It doesn't
    # any more — sources ship as manifests from the worker repo alone (see
    # app/services/source_registry.py) — and in practice the pin was simply
    # forgotten, stranding every worker behind a SHA nobody had bumped.
    #
    # Freshness is now self-reported: the worker compares its HEAD against
    # origin/master (which it already fetches to self-update) and sends
    # X-Worker-Upstream: current | behind | unknown. Only an explicit
    # "behind" is refused. The worker knows this better than we can — the
    # repo is PRIVATE, so the GitHub commits API answers 404 here and the
    # server cannot discover the upstream SHA at all.
    #
    # Set this to a full SHA only as an emergency override — to freeze the
    # fleet on a known-good commit while a bad one is reverted. Remember to
    # clear it afterwards, or you are back to the manual lever.
    worker_required_version: str = ""
    # SHA-256 of legacy_engine.py the worker's loaded module must match.
    # Defends against WORKER_VERSION env spoofing and the "pulled but
    # didn't restart" failure mode where git HEAD moved but the running
    # process still has the old module in memory. Empty = fetch latest
    # bytes from GitHub raw and hash them.
    worker_required_engine_hash: str = ""

    # Conditional archiver: cheap HEAD / datastore_info probe before
    # the full download+hash pipeline. When all resources are confirmed
    # unchanged via HTTP headers, a metadata-only version is created
    # that reuses the previous version's ODATA resource_ids (zero new
    # uploads, zero new downloads). On any unverifiable signal the
    # legacy snapshot path runs unchanged. Kill switch for the rare
    # case it misbehaves on a particular dataset shape.
    conditional_archive_enabled: bool = True

    # How many govmap-coverage scrape tasks may be ACTIVE (pending/running)
    # at once. Sized to the worker fleet PLUS a small buffer: the operator
    # runs 4 OVER workers on 3 machines, and keeping a couple of tasks
    # pending means a worker that finishes claims the next one instantly
    # instead of idling until the next top-up tick. Regular (non-coverage)
    # datasets' tasks share the same queue and interleave.
    # Set GOVMAP_COVERAGE_CONCURRENCY=1 to restore the old one-at-a-time pace.
    govmap_coverage_concurrency: int = 6
    # Maintenance-mode cadence (took effect once the initial 859-layer bulk
    # import finished, 2026-07-11). Coverage datasets are skipped by the
    # per-dataset scheduler — the rollout tick is their ONLY refresh driver —
    # so these knobs, not deletion of the rollout, are how the "proactive
    # scraping" is throttled. A layer is DUE when never triggered, when its
    # last trigger is older than REFRESH_DAYS (routine re-scrape), or when its
    # latest attempt FAILED and RETRY_HOURS passed (bounded retry). A fresh &
    # healthy inventory makes every tick a no-op.
    # Extra slots, on top of GOVMAP_COVERAGE_CONCURRENCY, reserved for layers
    # we hold no copy of at all; their tasks go in at PRIORITY_NEW_LAYER, ahead
    # of the refresh band. 0 folds them back into the ordinary rollout.
    govmap_new_layer_slots: int = 3
    govmap_coverage_refresh_days: float = 90.0
    govmap_coverage_retry_hours: float = 6.0

    # Engine epoch: the moment the GovMap scraper started producing materially
    # RICHER output (2026-07-30 16:00 Israel time = 13:00Z — many more fields
    # per feature, plus each layer's symbology). Every layer whose last scrape
    # predates this was captured by the old engine and is therefore stale in a
    # way `refresh_days` can't see: its data is recent, but it's missing
    # columns that now exist.
    #
    # So the rollout's DUE test is `last_triggered_at < max(refresh_cutoff,
    # epoch)` — which makes the ENTIRE catalog due at once, exactly the bulk
    # re-scrape we want, without a second queue or a one-shot script. It's
    # self-terminating: each pick stamps last_triggered_at, so a layer crosses
    # the epoch once and the tick goes back to being a no-op when the catalog
    # has caught up. Those tasks are enqueued at PRIORITY_BACKFILL so they
    # never delay routine polling.
    #
    # Set to "" to switch the epoch backfill off (the routine 90-day refresh
    # keeps working). Bump it whenever a future engine change again makes every
    # existing capture obsolete.
    govmap_engine_epoch: str = "2026-07-30T13:00:00Z"

    # Daily catalog watch (app/services/catalog_watch.py). Once a day, and a
    # few minutes after every boot: re-read GovMap's layer catalog so a new
    # layer enters the coverage rollout the day it appears, and walk the
    # watched data.gov.il organizations for packages and resources nobody
    # added. Before this the GovMap catalog was read only when an admin pressed
    # "populate", and 83 layers — the new national cadastre among them — sat
    # outside the inventory.
    catalog_watch_enabled: bool = True
    # OpenStreetMap layers (app/services/osm_layers.py): Geofabrik's Israel
    # extract loaded into public.osm_* once a week (cron below, UTC). The
    # extract runs in a child process with pyosmium; the load COPYs here.
    osm_layers_enabled: bool = True
    osm_layers_cron: str = "30 2 * * sun"
    # Tables NOT to load, comma-separated (e.g. "osm_buildings": 1.03M rows,
    # ~300 MB with its index). A table already loaded stays until dropped.
    osm_layers_skip: str = ""
    catalog_watch_interval_hours: float = 24.0
    # A layer GovMap republished since we last scraped it is re-scraped, but
    # no more often than this. The cadastre republishes daily from 2026-09.
    govmap_republish_min_days: float = 7.0
    # data.gov.il organizations whose every package should be tracked. Comma
    # separated slugs. israel_mapping_center = מפ"י (the cadastre, תצ"ר, תת"ג).
    catalog_watch_ckan_orgs: str = "israel_mapping_center"
    # Only packages touched on or after this date are onboarded automatically.
    # MAPI's catalog also holds ~80 aerial-photo sheets from 2023 that nobody
    # asked for; everything published or edited since is taken whole.
    catalog_watch_ckan_since: str = "2026-01-01"
    catalog_watch_ckan_poll_interval: int = 604_800  # weekly
    # Files data.gov.il has not yet given a worker, in ANY tracked package —
    # not only the watched orgs. Each daily pass re-polls at most this many
    # (oldest-polled first), this many seconds apart: data.gov.il answers a
    # burst with empty files (2026-09-27, again twice on 2026-10-01), so the
    # backlog drains over days instead of failing in one go.
    catalog_watch_blocked_retry_limit: int = 20
    catalog_watch_blocked_retry_gap_s: float = 360.0

    cors_origins: str = ""

    # ── Public-API data budget (anti-abuse) ──
    # Caps how many bytes a single client IP may pull from the bulk public data
    # API (/api/v1, /api/append) within a rolling window, on top of slowapi's
    # per-minute request limit. Over the cap → HTTP 429 + a "contact us to
    # arrange access" message. Sized well below the cost-pain threshold (Render
    # egress ~$0.3/GB, so "tens of shekels" ≈ 25-80GB) so a scraper is stopped
    # long before it costs real money, while normal research never hits it.
    api_budget_enabled: bool = True
    api_daily_byte_budget: int = 2 * 1024 ** 3   # 2 GB per IP per window
    api_budget_window_seconds: int = 86400        # rolling 24h
    api_contact_email: str = "guy@z-g.co.il"

    # ── Per-minute request limits (app/rate_limit.py) ──
    # A caller with a valid site token (Authorization: Bearer, from signing in)
    # is limited per user instead of per IP, at this multiple of every route's
    # anonymous limit — the sanctioned way to collect at scale. 1 = no tier.
    signed_in_rate_multiplier: int = 10

    # ── API access log (admin "גישה ל-API" tab) ──
    # One row per request to /api/* and every MCP server, written in batches off
    # the request path (app/services/api_access_log.py). Rows older than the
    # retention are deleted daily.
    api_access_log_enabled: bool = True
    api_access_log_retention_days: int = 180
    # Query strings (search terms, questions) are blanked sooner than the row.
    api_access_log_query_retention_days: int = 30
    # The client IP is replaced by a keyed pseudonym (same address → same
    # value, not reversible) once a row is this old. 0 keeps it for the row's life.
    api_access_log_ip_retention_days: int = 7

    # ── Looker Studio community-connector API (/api/connector) ──
    # All Looker Studio traffic egresses from a small pool of Google IPs, so it
    # cannot ride the per-IP budget above — a valid X-Connector-Key routes it to
    # one shared "connector" bucket with its own (larger) cap instead. Empty key
    # = feature off (the router answers 503).
    connector_api_key: str = ""
    connector_daily_byte_budget: int = 10 * 1024 ** 3   # shared bucket, 10 GB/window
    # Apps Script traffic is recognised by Google's own ranges: goog.json less
    # cloud.json (what Google Cloud customers rent). False admits all of
    # goog.json again — only if Apps Script is ever seen egressing from a
    # customer range (refusals are logged; see app/services/google_ips.py).
    connector_exclude_cloud_ranges: bool = True

    # ── Client-IP derivation (app/client_ip.py) ──
    # Forwarding headers (X-Forwarded-For) are believed only from a trusted
    # immediate peer: loopback/private ranges always, plus these CIDRs
    # (comma-separated) for a proxy with a public address. Keep uvicorn's
    # --forwarded-allow-ips (launch.sh) no wider than this.
    trusted_proxy_cidrs: str = ""
    # Believe Cloudflare's CF-Connecting-IP / CF-IPCountry when the client hop
    # is a Cloudflare edge. Off: nothing is in front of xhostd but Caddy, so
    # anyone could send those headers. Turn on only with a CDN back in front.
    trust_cloudflare: bool = False

    # ── Global daily hard cap on paid-LLM calls (anti-abuse) ──
    # The public natural-language endpoints (/api/cbs/ask + /api/cbs/resolve)
    # invoke a paid LLM on EVERY request. The per-IP request limiter throttles a
    # single client, but an attacker rotating IPs could still drive unbounded
    # spend. This is a SINGLE global counter, persisted per calendar day in
    # Postgres (table llm_daily_usage) and keyed ONLY by the day — never by IP —
    # so it caps total spend across ALL callers and cannot be reset by rotating
    # X-Forwarded-For or by a process restart/deploy. Enforced BEFORE the LLM
    # call, so a blocked request costs nothing. Authenticated MCP callers are
    # exempt. Set the budget to 0 (or llm_budget_enabled=False) to disable.
    # See app/services/llm_budget.py.
    llm_budget_enabled: bool = True
    cbs_ask_daily_budget: int = 2000   # max LLM parses/day, summed over everyone
    # Each caller's share of it: a signed-in user, or one client IP. Without
    # it, one client at the per-IP rate limit (20/min) spent the whole day's
    # budget in under two hours. 0 disables the per-caller cap.
    llm_client_daily_calls: int = 100
    # Second ceiling, on OUTPUT tokens. A call count alone stopped bounding
    # spend once /api/nl/query joined the same budget: its prompt carries a
    # retrieved slice of the semantic model, so per-call cost varies by an order
    # of magnitude, and output (billed ~5x input, and inflated by thinking) is
    # both the dominant term and the one a crafted question can drive up. At the
    # default 1.5M output tokens/day the worst case is roughly $37/day on an
    # Opus-tier model — deliberately set near the whole site's monthly infra
    # bill, not above it. 0 disables this half. See migration 050.
    llm_daily_output_token_budget: int = 1_500_000

    # Free-text query over the semantic model (/api/nl/query — see
    # app/services/nl_query.py). Most questions never reach a model at all: the
    # fingerprint cache and the deterministic template matcher answer first, for
    # free. This is the model used when they don't.
    #
    # ESCALATION LADDER, cheapest first: deepseek-chat → the Anthropic model
    # below. Built from whichever API keys are configured, so one key means one
    # tier and no escalation. A question is attempted on the cheap model and
    # promoted only when that model FAILS DETECTABLY — unparseable output, a
    # query naming a field that is not in the declared model, or a provider
    # error. See app/services/nl_query.py.
    #
    # What escalation does NOT catch: a cheap model emitting a query that
    # validates cleanly and answers the wrong question. That failure is
    # invisible to every check in the pipeline and only an eval set finds it.
    # The ladder buys back COVERAGE, not accuracy.
    nl_query_escalate: bool = True
    # Whether a cheap model saying "I can't answer that" is worth a second,
    # expensive opinion. This is the cost-driving switch, because out-of-scope
    # is a COMMON outcome on a semantic layer, not a rare one — if it is ~30% of
    # traffic, turning this on adds ~30% more expensive-tier calls. On:
    # the cheapest model does not get to set the site's coverage ceiling.
    # Off: cheaper, and the weakest model's judgement becomes final.
    nl_query_escalate_on_unanswerable: bool = True
    # The upper rung. Opus-tier because this path decides which dataset a public
    # transparency answer comes from, and the refuse/answer judgement is exactly
    # what degrades first on a smaller model. claude-sonnet-5 is roughly 40% of
    # the cost per query if that trade is worth making; measure with an eval set
    # before switching, not after.
    nl_query_anthropic_model: str = "claude-opus-5"
    # How many candidate entities are retrieved into the prompt. This is the
    # schema-linking step, and it is not optional: with the full ~440-table
    # catalog there is nothing to send, and published measurements put
    # schema-linking recall at 0% without retrieval at this scale. Bigger k buys
    # recall and costs input tokens linearly; 6 keeps the prompt around 4k.
    nl_query_top_k: int = 6

    # ── חיפוש רוחבי / "שאלות לעם" (app/services/deep_search.py) ──
    # One query fanned out to every corpus OVER exposes over MCP. The v1 sources
    # are all servers of THIS process, dispatched in-process, so the feature
    # needs no token and no outbound network — deep_search_enabled is a kill
    # switch for the two public endpoints, not a configuration gate.
    # deep_search_source_timeout is a HARD per-source ceiling: the page runs one
    # request per column and a user is watching, so a stuck corpus must lose its
    # own column rather than hold the page. Deliberately far below tagit_mcp's
    # 100s wake budget, which exists for a spin-down tier nobody is watching.
    deep_search_enabled: bool = True
    deep_search_source_timeout: float = 25.0
    deep_search_max_limit: int = 50
    # מפתח התקציב (BudgetKey) — a genuinely PUBLIC third-party MCP, no token.
    # Unlike TAG-IT's and our own stateless endpoints, this one is a SESSION
    # server: it rejects a bare tools/call with "Missing session ID", so the
    # source is declared handshake=True (initialize → Mcp-Session-Id).
    obudget_mcp_url: str = "https://next.obudget.org/mcp"

    # Table profiler (app/services/table_profiler.py). When auto is on, a poll
    # that lands a new version for a NEON-backed dataset re-runs the (free) SQL
    # profile of its table(s); the LLM enrichment layer runs only for a brand-new
    # dataset or a schema change (auto_enrich). The worker path bypasses the
    # public cbs budget (it is trusted, not an anonymous endpoint).
    profiler_auto_enabled: bool = True   # profile after each poll that changes data
    profiler_auto_enrich: bool = True    # allow the LLM layer on new/changed schemas

    # ── System health checks (app/services/health_checks.py, docs/health-checks.md) ──
    # A daily light pass and a weekly full one over every component (DB,
    # archive, R2, scheduler, worker fleet, queues, every scraper source, the
    # public site), each kept as a row in app.health_runs for the admin
    # "בדיקות מערכת" tab. Times are Israel time.
    # HEALTH_ALERT_WEBHOOK_URL: optional incoming-webhook (Slack / Discord /
    # Google Chat / any JSON receiver). POSTed only when a run finds a problem
    # that the previous run of that tier did not have, so it never repeats daily.
    health_checks_enabled: bool = True
    health_daily_hour: int = 7
    health_daily_minute: int = 12
    health_weekly_day: str = "sat"
    health_weekly_hour: int = 4
    health_weekly_minute: int = 37
    health_retention_days: int = 180
    health_alert_webhook_url: str = ""
    # The process memory check warns at 80% and fails at 92% of the container's
    # own cgroup limit. Set this only to override it (0 = read the cgroup).
    health_memory_limit_mb: int = 0
    # Once a month, inside the weekly pass: ask odata.org.il whether a file in the
    # crime sources list changed (app/services/crime/sources_watch.py). Reports only.
    crime_sources_watch_enabled: bool = False

    # SSO
    app_base_url: str = "http://localhost:8000"
    google_client_id: str = ""
    google_client_secret: str = ""

    # ── Running a second instance, and moving a database ──
    # SCHEDULER_ENABLED=false boots the web app without the poll scheduler and
    # its one-time boot writers: an instance that serves but does not write
    # (wave 2, xhostd serving while Render still polls production).
    # MAINTENANCE_MODE=true does the same and also refuses API writes and pauses
    # the worker fleet with 503 + Retry-After, for the minutes a database is being
    # copied. /healthz reports both.
    scheduler_enabled: bool = True
    maintenance_mode: bool = False
    # VERSION_FREEZE=true, for the days the archive is copied to xhostd: nothing
    # may create or change a version, so the copy is an exact snapshot. Stops the
    # scheduler and the boot writers like SCHEDULER_ENABLED=false, and answers 503
    # to the worker fleet, to dataset create/edit/delete/poll and to every admin
    # action that writes. Unlike MAINTENANCE_MODE it leaves sign-in, the SQL
    # consoles and the rest of the public site alone, because it may last days.
    version_freeze: bool = False

    # ── Free SQL per dataset (POST /api/append/{id}/sql, GET …/datastore_search_sql) ──
    # SQL_SERVICE_TOKEN: a secret a trusted service presents as
    # `Authorization: Bearer …` (TAG-IT / SMART DMS imports through these). Kept
    # separate from MCP_SERVICE_TOKEN, which opens every MCP resource. Empty
    # means no service token is accepted.
    # APPEND_SQL_REQUIRE_AUTH: when true, anonymous callers get 401; the service
    # token and signed-in users get through. Turn on only after every service
    # client sends the token. See app/auth/sql_access.py.
    sql_service_token: str = ""
    # A trusted site that forwards its own visitors' queries (the Nadlan site).
    # Same access as SQL_SERVICE_TOKEN, but rate limits and the running-query
    # cap key on the visitor id it sends in X-Over-Client, not on its one IP.
    sql_proxy_token: str = ""
    append_sql_require_auth: bool = False

    model_config = {"env_file": ".env", "extra": "ignore"}

    @property
    def on_xhostd(self) -> bool:
        # Both spellings: xhostd renamed XHOST_* to XHOSTD_* (2026-10).
        return any(os.environ.get(k) for k in ("XHOSTD_SHA", "XHOSTD_HTTP_PORT", "XHOST_SHA", "XHOST_HTTP_PORT"))

    @property
    def writers_enabled(self) -> bool:
        return self.scheduler_enabled and not self.maintenance_mode and not self.version_freeze

    @model_validator(mode="after")
    def _r2_names_win_over_platform_s3(self):
        for name in ("endpoint", "bucket", "access_key", "secret_key", "region", "public_base_url"):
            value = getattr(self, f"r2_{name}")
            if value:
                setattr(self, f"s3_{name}", value)
        return self

    def get_jwt_secret(self) -> str:
        if not self.jwt_secret_key:
            raise RuntimeError(
                "JWT_SECRET_KEY is not set. Set it in .env or as an environment variable."
            )
        global _short_secret_warned
        if len(self.jwt_secret_key) < 32 and not _short_secret_warned:
            _short_secret_warned = True
            # Not fatal (a short production secret must not stop the site), but
            # an HS256 key this short can be brute-forced offline from any token.
            logging.getLogger(__name__).error(
                "JWT_SECRET_KEY is shorter than 32 characters; replace it with "
                "a random value of 64 characters or more")
        return self.jwt_secret_key

    def get_admin_emails(self) -> set[str]:
        """The admin allow-list, lower-cased. Empty set when unset."""
        return {
            e.strip().lower()
            for e in (self.admin_emails or "").split(",")
            if e.strip()
        }

    def is_admin_email(self, email: str | None) -> bool:
        return bool(email) and email.strip().lower() in self.get_admin_emails()

    def get_cors_origins(self) -> list[str]:
        if not self.cors_origins:
            return []
        return [o.strip() for o in self.cors_origins.split(",") if o.strip()]

    def append_db_shares_main_db(self) -> tuple[bool, dict]:
        """True if APPEND_DATABASE_URL and DATABASE_URL address the SAME physical
        Postgres (host+port+dbname).

        This is a security invariant: the PUBLIC SQL consoles
        (/api/append/{id}/sql, /api/knesset-db/sql) run against the append DB,
        while the sensitive tables (api_users with bearer tokens, users) live in
        the operational DB. If both env vars point at one Neon database, those
        consoles can read the tokens. The two URLs MUST resolve to two separate
        databases. See app/main.py startup guard.

        Returns (collides, details) where details carries the parsed targets for
        logging. collides is False when the append DB is not configured (feature
        off — nothing exposed) or the two targets differ.
        """
        main = parse_pg_target(self.database_url)
        append = parse_pg_target(self.append_database_url)
        details = {
            "main": None if main is None else {"host": main[0], "port": main[1], "dbname": main[2]},
            "append": None if append is None else {"host": append[0], "port": append[1], "dbname": append[2]},
        }
        if main is None or append is None:
            return False, details
        return (main == append), details

    def neon_database_urls(self) -> list[str]:
        """The database settings that still address a Neon host.

        Neon is gone (2026-09-11: everything lives in the xhostd channel's own
        Postgres). The code keeps "neon" in NAMES — ``storage_backend: "neon"``,
        ``archive_neon``, log lines — meaning "the SQL archive", which is that
        same local database. An actual Neon ADDRESS in any of these settings is
        therefore always a mistake, and app/main.py refuses to start on one."""
        out = []
        for name in _DATABASE_URL_SETTINGS:
            target = parse_pg_target(getattr(self, name, "") or "")
            if target and any(target[0] == h or target[0].endswith("." + h)
                              for h in NEON_HOST_SUFFIXES):
                out.append(name)
        return out


# Every setting that holds a Postgres address.
_DATABASE_URL_SETTINGS = (
    "database_url", "append_database_url", "append_readonly_database_url",
    "ocal_database_url", "ocoi_database_url",
)
NEON_HOST_SUFFIXES = ("neon.tech", "neon.build")

settings = Settings()
