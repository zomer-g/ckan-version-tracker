# Public API — `gov-versions` v1

A read-only HTTP API for the **גרסאות לעם** project. Use it to discover
which Israeli government datasets are being version-tracked, browse their
version history, and follow links back to the original source on
data.gov.il / gov.il and to the snapshotted mirror on
[odata.org.il](https://www.odata.org.il).

- **Base URL:** `https://<your-deployment>/api/v1`
- **Auth:** none, except free SQL. `POST /api/append/{id}/sql`,
  `GET /api/append/{id}/datastore_search_sql`, `POST /api/tables/sql`,
  `/api/tables/export.csv` and `POST /api/knesset-db/sql` answer 401 to anonymous
  callers (`APPEND_SQL_REQUIRE_AUTH`, see `app/auth/sql_access.py`); send
  `Authorization: Bearer <token>` (a sign-in token, or a service token from the site).
- **Format:** JSON. UTF-8. No trailing slash on paths.
- **CORS:** allowed by the server config. Calls from the browser are fine.
- **Stability:** the `/api/v1` namespace is the stable public surface.
  Endpoints under `/api/...` (no version prefix) are internal to the SPA
  and may change without notice.

If you find a bug or want a field added, open an issue on the
[GitHub repo](https://github.com/zomer-g/ckan-version-tracker).

> **Need a whole dataset? Download the file. Do not page through the API.**
> Every version of every dataset is a complete file (CSV, GeoJSON, GPKG,
> Parquet) in the object store, one GET away:
>
> 1. `GET /api/v1/datasets/{id}/versions/latest`, then fetch
>    `resources[].download_url`.
> 2. The rows in force now, as one CSV:
>    `GET /api/append/{id}/download.csv?current=true`.
>
> Paging `/api/append/{id}/rows` or `/datastore_search` to rebuild a table is
> slow, runs into the rate limits and loads the server. The row endpoints are
> for lookups: a few rows, a filter, a search, `as_of` history. Every row
> answer carries a [`bulk_download`](#bulk_download-on-every-row-answer) block
> and a `Link` header that point at the files. AI agents: offer the user the
> file. `/llms.txt` says the same in one page.

---

## Endpoints at a glance

| Method | Path | Purpose |
|---|---|---|
| GET | `/api/v1/datasets` | List datasets, with filters |
| GET | `/api/v1/datasets/{id}` | One dataset by UUID |
| GET | `/api/v1/datasets/{id}/versions` | Version history of a dataset (newest first) |
| GET | `/api/v1/datasets/{id}/versions/latest` | The most recent version of a dataset |
| GET | `/api/v1/datasets/{id}/versions/{number}` | A specific version by its number |
| GET | `/api/v1/tags` | All tags + dataset counts |
| GET | `/api/v1/tags/{id}` | One tag + the datasets under it |
| GET | `/api/v1/organizations` | All organizations + dataset counts |
| GET | `/api/v1/organizations/{id}` | One organization |
| GET | `/api/append/{id}/rows?as_of=…` | Archived rows, optionally as they stood at a moment (see [Row archive](#row-archive-apiappendid-and-row-validity)) |
| GET | `/api/append/{id}/history/files` | Parquet files of the closed rows on R2 (see [Closed history](#closed-history-as-parquet-apiappendidhistoryfiles)) |
| GET | `/api/buildings/floors/{z}/{x}/{y}.geojson` | Cadastre parcels with a building floor count, one z 15 tile (see [Building floors](#building-floors-tiles-apibuildingsfloorszxygeojson)) |
| GET | `/api/tables/parcelref_{id8}/geo-info`, `/tiles/{z}/{x}/{y}.mvt` | A גוש/חלקה register drawn on the parcels it names (see [Parcel layers](#parcel-layers-parcelref_id8)) |
| GET | `/api/aviation/notams` | The NOTAMs listed by the Israel Airports Authority (Aeroinfo), each with its state now: `active`, `overdue`, `future`, `ended`, `replaced` |
| GET | `/api/aviation/notams.geojson` | The NOTAMs in force that have a shape, as GeoJSON. Not for navigation. The MCP tool `search_notams` filters by state, place, time and drones |
| GET | `/api/aviation/layers`, `/layers/{key}.geojson` | The airspace layers of the domestic AIP and the planning limits around airfields, as GeoJSON. A layer with a `dataset_id` comes from that tracked dataset. Not for navigation |
| GET | `/api/aviation/sources/{key}.json`, `/sources/{key}/{file}` | The passages of the AIP a layer was read from, as pictures by `designator` (by `name` when it has none, by `designator\|name` when two share one): the clause and the row of the table, or the page. For `restricted_areas`, `drone_prohibited_areas`, `drone_flying_areas`, `lla_drone_activities`, `nature_areas`, `airfields`, `helipads` and `offshore_rigs` |
| POST | `/api/analysis/run` | A declarative analysis recipe (filter, group, spatial join...) run on the map layers. API key with the `analysis` scope only; see [analysis-api.md](analysis-api.md) |

Every UUID returned by the API is a stable identifier you can store
client-side. URLs returned in responses (`url`, `versions_url`,
`odata_url`, `download_url`, etc.) are absolute and safe to bookmark.

---

## `GET /api/v1/datasets`

List datasets. Returns a paginated envelope.

### Query parameters

| Name | Type | Default | Description |
|---|---|---|---|
| `organization_id` | UUID | — | Restrict to one organization. |
| `tag_id` | UUID, **repeatable** | — | Restrict to datasets carrying this tag. Repeat the parameter to require **multiple** tags (AND-logic). |
| `tag` | string, **repeatable** | — | Same as `tag_id` but matches by tag NAME (case-insensitive). Mix-and-match with `tag_id` is allowed. |
| `status` | `active` \| `pending` \| `all` | `active` | Default hides rejected and pending submissions. |
| `has_field` | string, **repeatable** or comma-separated | — | Content field the dataset's table holds: `locality` (יישוב), `authority` (רשות מקומית), `ministry` (משרד ממשלתי), `date` (תאריך), `geometry` (מידע מרחבי), `parcel` (גוש/חלקה), `address` (כתובת). Classified from column names, as on the /data console. **AND**-combined. Unknown name → 400. |
| `file_format` | string, **repeatable** or comma-separated | — | Type of file the dataset's versions hold: `csv`, `xlsx` (incl. xls), `json`, `geojson`, `shp`, `gpkg`, `parquet`, `kml`, `pdf`, `docx`, `xml`, `txt`, `zip`. **OR**-combined. Unknown format → 400. |
| `limit` | integer 1–500 | `100` | Page size. |
| `offset` | integer ≥ 0 | `0` | Page offset. |

### Tag AND-logic

Multiple tag filters are AND-combined. So:

```
GET /api/v1/datasets?tag=מערכת%20האכיפה&tag=הנחיות%20מינהליות
```

returns only datasets that carry **both** `מערכת האכיפה` **and**
`הנחיות מינהליות`. Unknown tag names produce an empty result rather
than an error, so callers can chain filters defensively.

### Response

```json
{
  "total": 42,
  "limit": 100,
  "offset": 0,
  "items": [
    {
      "id": "9d4c6e2a-3f1b-4c9d-9c7e-1234567890ab",
      "title": "פסקי דין מנהליים — תיקי אכיפה",
      "source_type": "ckan",
      "source_url": "https://data.gov.il/he/datasets/justice-ministry/enforcement-rulings",
      "odata_dataset_id": "abcd1234-...",
      "odata_url": "https://www.odata.org.il/dataset/abcd1234-...",
      "organization": {
        "id": "...",
        "name": "justice-ministry",
        "title": "משרד המשפטים",
        "url": "https://example.org/api/v1/organizations/..."
      },
      "tags": [
        { "id": "...", "name": "מערכת האכיפה", "url": "https://example.org/api/v1/tags/..." },
        { "id": "...", "name": "הנחיות מינהליות", "url": "https://example.org/api/v1/tags/..." }
      ],
      "poll_interval": 604800,
      "last_polled_at": "2026-04-25T08:00:00+00:00",
      "last_modified": "2026-04-22T09:14:11.000000",
      "status": "active",
      "version_count": 7,
      "versions_url": "https://example.org/api/v1/datasets/9d4c6e2a-.../versions",
      "content_fields": ["date"],
      "file_formats": ["csv", "pdf"]
    }
  ]
}
```

### Examples

```bash
# Datasets with both a locality field and a date field, published as CSV or Excel
curl 'https://example.org/api/v1/datasets?has_field=locality&has_field=date&file_format=csv,xlsx'

# Everything tracked from the Ministry of Health
curl 'https://example.org/api/v1/datasets?organization_id=<UUID>'

# Datasets tagged "transportation" — by name
curl 'https://example.org/api/v1/datasets?tag=%D7%AA%D7%97%D7%91%D7%95%D7%A8%D7%94'

# Datasets tagged BOTH "enforcement" AND "administrative guidelines"
curl 'https://example.org/api/v1/datasets?tag=enforcement&tag=guidelines'

# Same idea using UUIDs
curl 'https://example.org/api/v1/datasets?tag_id=<UUID-A>&tag_id=<UUID-B>'

# Page 2 of 50-item pages, all statuses
curl 'https://example.org/api/v1/datasets?limit=50&offset=50&status=all'
```

---

## `GET /api/v1/datasets/{id}`

Single dataset by UUID. Same shape as one item from the list endpoint.

```bash
curl 'https://example.org/api/v1/datasets/9d4c6e2a-3f1b-4c9d-9c7e-1234567890ab'
```

`404` if the UUID does not exist.

---

## `GET /api/v1/datasets/{id}/versions`

Full version history of a dataset, newest first. Each version describes
what changed and where to download the snapshot data on odata.org.il.

### Response

```json
[
  {
    "id": "...",
    "version_number": 7,
    "detected_at": "2026-04-22T09:14:11+00:00",
    "metadata_modified": "2026-04-22T09:13:55.123456",
    "change_summary": {
      "type": "data_changed",
      "delta": 142,
      "previous_count": 12500,
      "record_count": 12642
    },
    "odata_metadata_resource_id": "9b...c4",
    "odata_metadata_url": "https://www.odata.org.il/dataset/abcd1234-.../resource/9b...c4",
    "resources": [
      {
        "name": "main",
        "storage": "odata",
        "download_url": "https://www.odata.org.il/dataset/abcd1234-.../resource/33...e1/download",
        "odata_resource_id": "33...e1",
        "odata_resource_url": "https://www.odata.org.il/dataset/abcd1234-.../resource/33...e1",
        "format": null
      },
      {
        "name": "_zip",
        "storage": "r2",
        "download_url": "https://pub-63c02556dabd4956af9500eb8fe7198c.r2.dev/datasets/9d4c.../v7/ab12cd34_attachments.zip",
        "odata_resource_id": null,
        "odata_resource_url": null,
        "format": null
      }
    ]
  }
]
```

- `change_summary.type` distinguishes the kind of change. Common values:
  `data_changed`, `resources_added`, `resources_removed`,
  `resources_modified`, `metadata_only`.
- `odata_metadata_url` points at the **CKAN metadata snapshot** captured
  at this version (a JSON blob on odata.org.il). Use it for
  point-in-time metadata queries.
- `resources[]` lists the actual data files for the version. **Always use
  `download_url`** to fetch a file — it is correct regardless of where the
  bytes live. The `storage` field tells you where that is:
  - `"odata"` — legacy CKAN mirror; `odata_resource_id` / `odata_resource_url`
    are populated and `download_url` points at odata.org.il.
  - `"r2"` — independent object store; `download_url` is the object's public
    URL and the two `odata_*` fields are `null`. (Newer versions land in R2;
    older ones remain on ODATA. Both are served transparently.)

> **Send a User-Agent when downloading from the object store.** The R2 public
> domain sits behind a bot filter that rejects the Python standard library's
> default `Python-urllib/3.x` agent with **403**, on every file. `curl`, `wget`,
> `requests`, browsers — and even a request with no User-Agent at all — are
> served normally. This is worth knowing because the shortest possible snippet
> is the one that fails:
>
> ```python
> # 403
> urllib.request.urlopen(resource["download_url"])
>
> # 200
> req = urllib.request.Request(resource["download_url"],
>                              headers={"User-Agent": "my-tool/1.0"})
> urllib.request.urlopen(req)
> ```
>
> Going through `/api/versions/{id}/download/{name}` does not help: it redirects
> to the same domain, and the client re-sends the same agent.
- `name` is either the source's own resource name, or one of the
  underscore keys for files OVER adds alongside the data:

  | `name` | `format` | what it is |
  |---|---|---|
  | `_geojson` | `GeoJSON` | the layer's features, WGS84 (gzipped) |
  | `_gpkg` | `GPKG` | GeoPackage — heavy layers publish this instead of CSV+GeoJSON |
  | `_parquet` | `GeoParquet` | the same features as a columnar analytics file |
  | `_symbology` | `ZIP` | the layer's OGC SLD symbology + its field dictionary (machine name → Hebrew alias) |
  | `_zip`, `_zip_parts` | `ZIP` | files the source published as attachments |

  When one of these holds several files the name carries a 0-based index
  (`_zip_parts_0`, `_zip_parts_1`, …); `_geojson` alone keeps its bare name
  in the single-file case, as it always has.

> **`_symbology` is answered for every version of a layer**, not only the one
> that captured it. A GovMap style belongs to the layer, and the scraper
> re-uploads the bundle only when it changes, so
> `GET /api/versions/{id}/download/_symbology` falls back to the newest bundle
> the dataset has. The `resources` array above still lists only what a version
> literally holds — the fallback lives on the download route.

---

## `GET /api/versions/{version_id}/symbology.lyrx.zip`

The same symbology as an **ArcGIS Pro** bundle: one `.lyrx` (Esri CIM layer
file) per style, converted on the fly from the archived SLD, plus the field
dictionary, the original icons and a README. Works on any version of a GovMap
layer — including every version archived before this existed — under the same
newest-bundle fallback as `_symbology`.

```
GET /api/versions/f4df90c5-.../symbology.lyrx.zip   → application/zip
```

Apply it with *Apply Symbology From Layer*; the `.lyrx` deliberately points at
a placeholder data source, since it carries cartography, not features.

`404` when the dataset has no symbology archived at all, `422` when the bundle
holds no convertible SLD.

`404` if the dataset UUID does not exist. An empty array means the
dataset has been registered but no versions have been detected yet.

---

## `GET /api/v1/datasets/{id}/versions/latest`

The single most recent version of a dataset (the highest `version_number`).
Same object shape as one entry of the versions list above.

```
GET /api/v1/datasets/9d4c6e2a-.../versions/latest
```

`404` if the dataset does not exist, or if it has no versions yet.

---

## `GET /api/v1/datasets/{id}/versions/{number}`

A specific version addressed by its `version_number` (1-based, as shown in
the versions list). Same object shape as one entry of the list.

```
GET /api/v1/datasets/9d4c6e2a-.../versions/3
```

`404` if the dataset does not exist or has no version with that number.

---

## `GET /api/v1/tags`

List every tag with the count of `active`/`pending` datasets carrying
it. Useful for building a tag cloud or an autocomplete.

```json
[
  {
    "id": "...",
    "name": "מערכת האכיפה",
    "description": null,
    "dataset_count": 18,
    "url": "https://example.org/api/v1/tags/..."
  }
]
```

---

## `GET /api/v1/tags/{id}`

One tag, plus the full list of datasets under it (same `DatasetSummary`
shape as `/api/v1/datasets`). The list is ordered newest-first.

```bash
curl 'https://example.org/api/v1/tags/<UUID>'
```

`404` if the tag UUID does not exist.

---

## `GET /api/v1/organizations`

Every organization (ministry, office, sub-unit) along with its dataset
count. `parent_id` lets you reconstruct the hierarchy.

```json
[
  {
    "id": "...",
    "name": "ministry-of-justice",
    "title": "משרד המשפטים",
    "description": null,
    "dataset_count": 24,
    "parent_id": null,
    "url": "https://example.org/api/v1/organizations/..."
  }
]
```

To fetch the datasets of an org, use:

```
GET /api/v1/datasets?organization_id=<id>
```

---

## `GET /api/v1/organizations/{id}`

Single organization. Same shape as one entry from the list.

---

## CSV column conventions for scraped datasets

Datasets sourced from a scraper (`source_type == "scraper"`, e.g. the
gov.il DynamicCollector tracker) follow a small set of reserved column
names in their CSV resources. These are added by the scraper after
attachments are downloaded so that consumers can join a row to its
PDF inside the dataset ZIP without falling back to positional
ordering.

| Column | Type | Description |
|---|---|---|
| `attachment_filename` | string | Exact basename of the PDF file inside the ZIP that belongs to this row. Empty string when the row has no attachment. Multiple attachments are joined with `"; "` (e.g. `"a.pdf; b.pdf"`). |
| `attachment_url` | string | Direct download URL on gov.il for the same file(s). Same `"; "` join convention. |

**Filename guarantees.**

- The value is the **post-dedup basename** as it appears inside the
  ZIP, not the original filename on gov.il. Name collisions are
  resolved with `_1`, `_2`, … suffixes (`foo.pdf`, `foo_1.pdf`).
- For every non-empty `attachment_filename`, a file with exactly that
  basename exists inside the uploaded ZIP under
  `<base_name>/attachments/<basename>`.
- Rows without an attachment have `attachment_filename = ""`.

**How to use.** Resolve a row's PDF by reading the column directly —
no positional fallback needed:

```python
import zipfile

def open_pdf_for_row(zip_path: str, row: dict) -> bytes | None:
    name = row.get("attachment_filename", "")
    if not name:
        return None
    first = name.split("; ", 1)[0]
    with zipfile.ZipFile(zip_path) as zf:
        for info in zf.infolist():
            if info.filename.endswith("/attachments/" + first):
                return zf.read(info)
    return None
```

**Legacy columns to ignore.** Older snapshots of some scraped
datasets carried columns like `Data.file`, `Data.Document`, or
`Data.attachments` whose value was a literal placeholder string
(`"[1 קבצים]"`). Those columns are no longer produced. New consumers
should rely solely on `attachment_filename` / `attachment_url`.

---

## Row archive: `/api/append/{id}/…` and row validity

Datasets archived row by row (one SQL table per dataset) are read through
`/api/append/{id}/schema`, `/rows`, `/datastore_search`, `/download.csv`,
`/item` and the read-only SQL endpoints. Every row carries two timestamps:

| Column | Meaning |
|---|---|
| `first_seen` | When OVER first stored this exact row state. |
| `last_seen` | `null` while the row is in force. Set to the poll's start time when a **full** pass of the source no longer returned it. A row that comes back identical later is stored again as a new row with its own `first_seen`, so a gap stays visible. |

A row is in force at moment X when `first_seen <= X AND (last_seen IS NULL OR last_seen > X)`.

Only full passes close rows: a resumed scan, a sampled run, one batch of a
multi-batch run, an incremental archive's delta and the historical backfill
never do. A source that publishes only changes (the price-transparency feeds)
opts out, and its rows stay open. A pass that would close more than half of a
table's open rows is refused and logged.

### Parameters (on `/rows`, `/datastore_search`, `/download.csv`)

| Param | Meaning |
|---|---|
| `as_of` | ISO date (`2026-10-01`, read as the **end** of that day, UTC) or timestamp (`2026-10-01T08:30:00+03:00`; no zone = UTC). Returns the rows in force at that moment. |
| `current=true` | Only the rows in force now (`last_seen IS NULL`). |

Neither param: the whole history, exactly as before. Both at once, or an
`as_of` that does not parse: `400`. With either param, `last_seen` is added to
the returned columns; without, it is left out of `columns` (it is still a
normal column in the SQL console). `as_of` / `current` combine with `latest`,
`q`, the per-column filters and `table`; `latest=true&as_of=…` is "the newest
sample of each item among the rows in force then".

`/schema` advertises the feature: `"last_seen_column": "last_seen"` and
`"supports_as_of": true`. The MCP tool `query_dataset_rows` takes the same
`as_of` / `current` arguments.

```bash
# The register as it stood at the end of 1 October 2026
curl "https://over.org.il/api/append/<id>/rows?as_of=2026-10-01&limit=50"
# Only what is in force now, as CSV
curl -o now.csv "https://over.org.il/api/append/<id>/download.csv?current=true"
```

A table OVER has not polled since this shipped has no `last_seen` yet: every
row in it counts as in force, so `current=true` returns all of it and `as_of`
filters on `first_seen` alone.

### `bulk_download` on every row answer

`/rows`, `/datastore_search` (inside `result`) and the MCP tool
`query_dataset_rows` add a block that points at the whole dataset:

```json
"bulk_download": {
  "advice": "Need the whole dataset, or most of it? Do not page through this endpoint. ...",
  "advice_he": "צריך את כל המאגר או את רובו? ...",
  "latest_version": 14,
  "latest_version_detected_at": "2026-12-20T03:10:00+00:00",
  "files": [
    {"name": "main", "format": null, "download_url": "https://pub-….r2.dev/datasets/…/v14/….csv"},
    {"name": "_geojson", "format": "GeoJSON", "download_url": "https://pub-….r2.dev/…"}
  ],
  "csv_export": "https://over.org.il/api/append/<id>/download.csv?current=true",
  "versions_url": "https://over.org.il/api/v1/datasets/<id>/versions",
  "page_url": "https://over.org.il/versions/<id>"
}
```

The same pointers come as an HTTP `Link` header
(`rel="alternate"` for the first file and for the CSV export,
`rel="version-history"` for the version list). `files` are the latest
version's data files (at most 12; the symbology bundle is left out). The block
is left out only if it could not be built; the rows still come back.

### Closed history as Parquet: `/api/append/{id}/history/files`

Rows that were closed (`last_seen` set) in a month that has ended are exported
to Parquet files on R2, one closing month per file, split into numbered parts of
up to 500,000 rows:

```
history/<first 8 of the dataset id>/<table>/closed_month=YYYY-MM/part-NNNN.parquet
```

A file is never rewritten; rows closed in that month later arrive as a new part.
Columns: every source column as a string, `first_seen` and `last_seen` as
`timestamp[us, UTC]`, and `row_hash` (the row identity, hex). PostGIS `geom` is
not included; `geometry_wkt`, where the source has it, is. Only tables with at
least 100,000 closed rows are exported.

By default the rows stay in the SQL table too. A dataset whose admin set a
**history window** (`history_window_days`, at least 30) has its rows closed
before that window deleted from SQL, only after the file was read back from R2
and matched against the table. Those rows are then only in the files, and
`rows_only_in_r2` counts them; the history engine below reads them back.

```json
{
  "dataset_id": "…", "dataset_title": "…", "table": null,
  "parts": 3, "rows_in_r2": 1012345, "rows_only_in_r2": 512345,
  "from": "2026-07-01T00:12:00+00:00", "to": "2026-09-30T23:45:00+00:00",
  "files": [
    {"table": "append_…", "closed_month": "2026-07", "part": 1,
     "public_url": "https://…/history/…/part-0001.parquet",
     "rows": 500000, "bytes": 18234567, "content_hash": "…",
     "first_seen_min": "…", "first_seen_max": "…",
     "last_seen_min": "…", "last_seen_max": "…",
     "deleted_from_sql": true, "missing": false}
  ]
}
```

`?table=` narrows to one table of a multi-resource dataset. `content_hash` is
the md5 of the file's `row_hash` values sorted and joined with commas, so a
download can be checked. `missing: true` means the weekly audit did not find
the object in the bucket. `404` for a dataset with no row archive.

`/schema` carries the same totals for its table as a `history` block:
`{parts, rows_in_r2, rows_only_in_r2, from, to, files_url, queryable_via}`
(`null` when the catalog cannot be read). `queryable_via` is `"duckdb"` while
the history engine is on, `null` while it is off.

```bash
# Every closed row of one month, straight from the file, with DuckDB
duckdb -c "SELECT count(*) FROM read_parquet('https://…/closed_month=2026-07/part-0001.parquet')"
```

### Querying the closed history: `include_history` and `as_of`

The same SQL can read the rows that are only in the files. With
`"include_history": true` in the body of `POST /api/append/{id}/sql` or
`POST /api/tables/sql` (the /data console), the statement runs on the **history
engine**: DuckDB, inside OVER, over a view per table that unites the SQL table
with its parts whose rows were deleted from SQL. Same table and column names,
one SELECT/WITH, at most 1,000 rows, 30 seconds.

```bash
curl -X POST "https://over.org.il/api/append/<id>/sql" -H "Content-Type: application/json" \
  -d '{"sql": "SELECT count(*) FROM append_… ", "include_history": true}'
```

The answer has the usual shape (`columns`, `fields`, `rows`, `truncated`,
`row_count`) plus:

| Field | Meaning |
|---|---|
| `engine` | `"duckdb"` when the engine answered; `"postgres"` when none of the tables has rows only in the files (the answer is complete) or the engine is off |
| `cold_parts` | how many Parquet parts the views read |
| `elapsed_ms` | engine time |
| `history_note` | with `engine: "postgres"`: why, and whether rows are missing |
| `dialect_note` | a warning about a construct that means something else in DuckDB |

Without `include_history` nothing changes. On the per-dataset endpoint the
engine sees that dataset's tables; the /data console sees every table of the
catalog the statement names.

`as_of` on `/rows` and `/datastore_search` moves to the engine by itself when
some row that was in force at that moment exists only in the files (a part
deleted from SQL whose `last_seen_max` is later than `as_of`); otherwise it
stays on Postgres. The response then carries `engine: "duckdb"`. While the
engine is off such a read answers from SQL with a `history_note`.
`current=true` never needs the files. `download.csv` always reads SQL only.

**Dialect.** DuckDB is close to Postgres but not the same:

- in the views every source column is text and `first_seen` / `last_seen` are
  timestamps with zone; a column added later is `NULL` in older rows;
- no PostGIS (`geom` is not in the views; `geometry_wkt` is, as text);
- `~` is a **full** regex match; for a partial match use
  `regexp_matches(col, 'pattern')`, and `~*` / `!~` do not exist;
- `row_hash` is text: compare it as `row_hash = '…'`, not `::uuid`;
- dates are formatted with `strftime` / `strptime`, not `to_char`;
- functions that read files, URLs or settings (`read_*`, `*_scan`, `glob`,
  `current_setting`, `duckdb_*`…) and `ATTACH` / `SET` / `PRAGMA` are refused.

One query runs at a time and three may wait; beyond that `429` (try again in a
moment). The MCP tools take the same switch: `run_sql` has `include_history`,
and `query_dataset_rows` routes an old `as_of` the same way.

### Cold datasets: `history_tier`

A dataset that nothing updates and nobody reads can be moved whole to the cold
tier: every row, open ones included, goes to Parquet parts on R2 (verified by
count and content hash before anything is deleted) and the SQL table stays
**empty with the same columns**. `/schema` says so with
`"history_tier": "cold"` (`"hot"` otherwise), and `history.rows_only_in_r2` is
then every row of the table.

For a cold dataset `/rows`, `/datastore_search` and `POST /api/append/{id}/sql`
read through the history engine on their own, without `include_history`;
`as_of` and `current=true` work there as usual. While the engine is off they
answer from the empty SQL table with a `history_note`. `download.csv` reads SQL
only and is therefore empty; the files are at `history/files`.

On the `/data` console (`POST /api/tables/sql`) a cold table still needs the
`include_history` switch; without it the query runs on SQL (zero rows) and the
answer carries a `history_note` naming the cold table. The rain forecast's
union view `rain_forecast_stations` is rebuilt inside the engine over the
parts of its 60 station tables, with the same `station` column.

Files of a cold table are listed by `history/files` like closed parts; their
key has `full_month=YYYY-MM` (the month of the move) instead of
`closed_month=`, and they contain rows whose `last_seen` is null.

---

## Layer features: `/api/tables/{table}/features`

One mapped table's rows as a GeoJSON FeatureCollection (WGS84), optionally
clipped with `bbox=min_lon,min_lat,max_lon,max_lat`. Paged with `limit` (up to
the server cap) and `offset`.

- **`columns` omitted:** every column of the table comes back in `properties`,
  except `geom` (it is the feature's geometry), `geometry_wkt` (the same shape
  as text) and `_row_hash` (bookkeeping). A table with history is read from its
  current view, so `last_seen` / `_last_seen` and `row_hash` are not there
  either, and the view's derived columns (such as `city`, below) are;
  `history=1` reads the whole table, without the derived columns.
- **`columns=a,b`:** only those, each checked against the table's column
  list (400 on an unknown name).
- **Errors:** 404 for an unknown table or one without `geom`; 400 for a bad
  `bbox`, an unknown column or a query error; **503 with `Retry-After`** when
  the server has no database connection to spare (retry after that many
  seconds). Never a 500 for a busy pool: until 2026-12-18 the optional
  `import_warning` lookup could wait on a full pool and answer 500, whatever
  `columns` was.

## Parcel layers: `parcelref_{id8}`

A register that names parcels by number (גוש / חלקה) rather than by location is
drawn as a map layer: the parcels it names get their cadastre polygon. One layer
per register that is linked (`ok`) and names at least one parcel; the id is
`parcelref_` and the first eight hex digits of the dataset id (the register's
cube is `reg_` and the same eight). Code: `app/services/parcelref.py`; how the
layers are built: [nadlan.md](nadlan.md#map-layers-of-the-registers-parcelref).

- **In `/api/tables/geo/layers`** with `kind: "parcel_join"`, `dataset_id` and
  `source_table` on top of the usual fields. `n` is the number of parcels placed
  on the map, `mz` the lowest zoom served. `owner`, `credit`, `open_twin` and
  `lic` come from the source dataset, by the usual rules: a government source
  (any `gov.il` host) has `lic` and `lic_url` null and records the source only.
- **Not a table.** A layer is not in `/api/tables`, the SQL console or the MCP
  table list, and `/features` and `/api/analysis/run` answer 404 for it. The
  rollups behind it (`over_re_parcelref*`, `over_re_ownership`) are left out of
  the catalogue too.
- **`GET /api/tables/parcelref_{id8}/geo-info`**: `gt` `Polygon` (from
  `polygon_z`, 14) and `gt_low` `Point` (below it); `bbox`; `mz`; `pz`, the zoom
  from which points are single parcels (below it, one point per block); `props`
  and their Hebrew `labels`; `domains.lvl`; `legend` (`{t: "uv", f: "cls", c:
  [{v, l, c, n}]}`) for a register with a class; `counts` (`parcels`,
  `parcels_placed`, `gushes`, `gushes_placed`, `rows`, `rows_by_parcel`,
  `rows_by_gush`, `rows_unplaced`); `last_date`, `date_col`, `built_at`;
  `tiles`, `maxzoom`.
- **`mz` follows the parcels**: up to 20,000 parcels z8, up to 200,000 z9, more
  z10. `pz` is `mz` up to 50,000 parcels, then z11, and z13 above 200,000. The
  supervisors' verdicts (`parcelref_9628311a`, ~625 parcels) are z8 / z8; סוג
  בעלות (`parcelref_c3432698`, ~1.08M parcels) is z10 / z13.
- **Tiles**, source layer `f`, every property as text or a number:
  - from z14, polygons: the parcel's polygon (`lvl: "parcel"`), and for rows
    that name only the block, the block's polygon from גושים shape
    (`lvl: "gush"`, drawn first, beneath). At most 6,000 features; a capped
    tile carries the `_over` layer with `capped: 1`.
  - below z14, points, merged on a 64 × 64 grid of the tile, so at most 4,356
    features (with the buffer). A cell with one feature keeps it whole; a cell
    with several is one point with `lvl: "cluster"`, `k` (parcels), `n` (rows,
    summed), `d` (the latest) and `cls` (the commonest), without the per-row
    fields. Below `pz` each block is one point (`lvl: "cluster"`, or `gush`
    when the register names only the block there).
  - per feature: `n` rows, `d` the latest date (`YYYY-MM-DD`, from the
    register's date column, never in the future), `lvl`, `k`, `gush`, `helka`,
    and `cls` where the register has a class.
  - **`parcelref_c3432698`** (סוג בעלות בטאבו): `cls` is the parcel's
    ownership: פרטית, מדינה, רשות מקומית, מעורב or אחר. A parcel whose
    sub-parcels (תת חלקה) have different types is מעורב. `n` is the number of
    sub-parcels.
  - **`parcelref_9628311a`** (פסקי הדין של המפקחים על רישום המקרקעין): `cls`
    is the latest decision's `Data.PsakDinType` (פסיקה / פסק דין / החלטה), and
    from it `folder`, `office`, `url` (the decision's file; the first address
    when `attachment_url` holds two), `summary` (300 characters),
    `prosecutors`, `defendants`, `representatives`. These are state-published
    records and are shown as published.
- **Not placed**: rows that name no readable גוש, or a parcel that is not in
  today's cadastre (renumbered, or a גוש שומה), and the unsettled parcels' polygons (they
  are points below z14 only). `counts.rows_unplaced` has the number.
- **Fresh** after each nightly build of the links (04:53); the tile cache key
  carries `built_at`.

## Current rows of collection indexes (`idx`): `current.<table>`

The `idx` schema mirrors each scraper/GovMap dataset's index CSV, one table per
dataset, synced by append: rows whose hash the table lacks are added. Until
2026-12 nothing was ever closed, so a source whose rows all change between
loads stacked every load. GovMap renumbers `objectId` on each load of a layer,
so the bus-stop layer (`govmap_20_42de706b_41734d96`, "תחנות אוטובוס — משרד
התחבורה") held 173,755 rows over 8 loads for about 35,000 stops, and every count
on it was about five times too large.

- **`_last_seen`** (timestamptz, bookkeeping): set when a sync's snapshot no
  longer carries the row, cleared if a later snapshot carries it again. Rows are
  never deleted; `_first_seen` still says when a row first arrived.
- A sync closes nothing when the snapshot is empty, or (from the second stamped
  sync on) under half of the rows open before it: that is a broken load more
  often than a layer that lost half its features. The response of the sync
  says so in `close_refused`. On a table's first stamped sync only the empty
  check applies, since its open rows are every load it ever stacked.
- **`current.<table>`**: a view of the rows with `_last_seen IS NULL`, under
  the same name, without `_last_seen` and `_row_hash`. In the catalog
  (`/api/tables`, `/api/tables/geo/layers`, the MCP SQL server's table info) it
  is the record's `current_table`; map tiles, `/features` and
  `/api/analysis` read it instead of the table. `idx.<table>` keeps every state.
- **Derived columns.** A view adds `city` where the table has `stop_desc` and
  no `city` of its own: the text between `עיר:` and the next label
  (`רציף:` / `קומה:`) or the end, trimmed, NULL when empty. In the catalog it is
  flagged `"derived": true`; it exists in the view only. Measured on production
  (2026-12-18): all 5,401 stops of the latest bus-stop load have a city, 426
  distinct (ירושלים 1,753).
- **Existing tables:** a table gets `_last_seen` and its view on its next sync.
  Until then it has no `current_table` and reads as before. A forced rebuild
  (admin, `force_rebuild`) loads only the latest snapshot and heals a stacked
  table at once.

## Building floors tiles: `/api/buildings/floors/{z}/{x}/{y}.geojson`

One map tile of cadastre parcels (Survey of Israel) whose assets in the assets
gazetteer (גזטיר הנכסים) carry a floor count, for raising buildings on a 3D map.
Source: `over_re_parcel_gazetteer.floors_max` (the highest `BuildingFloors`
among the parcel's assets) joined to the parcel shape in
`current.append_shape_ff3176b1`. Code: `app/api/building_floors.py`.

- Answered at **z 15 only**; any other zoom, or x/y outside the zoom, is 400.
- `application/geo+json`, a `FeatureCollection`. Each feature's `id` and
  `properties.id` is `"gush-parcel"` (integers, no gush suffix: the same key as
  `gp_key` and the price map's parcel id). Properties: `f` floors, `y0`/`y1`
  earliest/latest building year, `d` dwellings; a null field is left out.
- A parcel crossing a tile edge comes back whole in each tile it touches, with
  the same id: keep one copy per id.
- A parcel with several buildings carries its tallest one: the gazetteer knows
  גוש/חלקה, not the building.
- CORS open (`Access-Control-Allow-Origin: *`), 240 requests a minute per IP,
  `Cache-Control: public, max-age=604800` (the gazetteer is rebuilt rarely).
- `capped: true` if a tile had more than 8,000 parcels (none does today; the
  densest Tel Aviv tile has 1,290).

```bash
curl https://www.over.org.il/api/buildings/floors/15/19549/13297.geojson
```

---

## Building models and permit plans: `/api/building-models`

Volume models of buildings, read from the permit plans in municipal building files,
and the plan files themselves. Open to everyone, no key needed.

- `GET /api/building-models?city=&q=&gush=&helka=&lat=&lon=&radius_m=&limit=&offset=`
- `GET /api/building-models/{id}`: the whole model, `plans` (each with
  `download_url`), `parcels` (gush, helka, share)
- `GET /api/building-models/{id}/geojson`: a WGS84 polygon per floor
- `GET /api/building-models/plans/{plan_id}/download`: 302 to the file
- `GET /api/building-models/export`: all of them; send `If-None-Match`

By parcel: `GET /api/nadlan/parcel/{gush}/{helka}/models`, and `building_models` in
every נדל"ן לעם answer. Details: [building-models-api.md](building-models-api.md).

## Recipes

### "Give me datasets tagged X **and** Y"

```bash
curl 'https://example.org/api/v1/datasets?tag=enforcement&tag=guidelines'
```

The response's `total` field tells you how many matched; `items` holds
the page. Pass `limit` and `offset` for the rest.

### "All version download URLs for a dataset"

```bash
curl 'https://example.org/api/v1/datasets/<id>/versions' \
  | jq '[.[].resources[].download_url]'
```

### "Download every file of the latest version"

```bash
curl 'https://example.org/api/v1/datasets/<id>/versions/latest' \
  | jq -r '.resources[].download_url' \
  | xargs -n1 curl -LO
```

### "Fetch one specific version by number"

```bash
curl 'https://example.org/api/v1/datasets/<id>/versions/3'
```

### "All datasets in one organization that carry a specific tag"

```bash
curl 'https://example.org/api/v1/datasets?organization_id=<ORG>&tag_id=<TAG>'
```

### "Resolve a tag name to its UUID"

```bash
curl 'https://example.org/api/v1/tags' | jq '.[] | select(.name == "תחבורה")'
```

### "Walk a tag from URL"

Every tag and organization in a dataset response includes a `url` field.
Follow it directly — no need to construct anything client-side:

```bash
curl 'https://example.org/api/v1/datasets?limit=1' \
  | jq -r '.items[0].tags[0].url' \
  | xargs curl
```

---

## Errors

Standard HTTP status codes; the body is always
`{"detail": "<message>"}`.

| Status | When |
|---|---|
| `400` | Malformed UUID in path or query. |
| `404` | UUID is well-formed but no such row. |
| `422` | Query param failed validation (e.g. `limit=0`). |
| `5xx` | Bug or upstream outage. Retry with backoff. |

The list endpoints never return `404` — an empty `items: []` is the
correct way to say "no matches".

---

## Rate limits

The open API is for people, including people working with an AI assistant.

| Caller | Across all of `/api` |
|---|---|
| No sign-in, no key | 20 calls a minute, 150 an hour, 400 a day per IP address |
| Signed in (`Authorization: Bearer`) | 1,200 a minute, 6,000 an hour, 30,000 a day per account |
| Personal API key (`X-API-Key`) | no general ceiling; per-endpoint limits at 10 to 50 times the open ones |

Each endpoint also has its own per-minute limit. The site's own pages and map
tiles are counted separately. The MCP servers require signing in and allow 120
messages a minute per user (each message of a batch counts). A network that
sends an unusual volume may be limited as a whole.

Over a limit you get `429` with `Retry-After`: wait that long, do not rotate
addresses. For volume, download the whole file (see the top of this page) or
ask for a personal API key: <https://over.org.il/api#limits>.

---

## Versioning policy

- Adding fields to existing responses is **not** a breaking change.
  Treat unknown fields as forward-compatible.
- Removing or renaming fields, changing types, or changing endpoint
  semantics are breaking changes and will land under a new prefix
  (`/api/v2`, …) with both versions running in parallel during a
  deprecation window.
- The unversioned `/api/...` endpoints (used by the SPA) are not part
  of this contract — do not rely on them.
