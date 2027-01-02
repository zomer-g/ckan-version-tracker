# Building models and permit plans

`/projects/models` shows volume models of buildings that were read from the permit
plans in municipal building files, and always offers the plan files themselves.
omap.org.il ("מפה לעם") draws the same models from here.

- Tables (schema `app`, alembic 088): `building_plans` (one file of a building
  file), `building_models` (`body` is the whole model), `building_model_plans`
  (which plan, which pages), `building_model_parcels` (alembic 090, see "Parcels").
  In the SQL console: the views `over_building_models`,
  `over_building_plans`, `over_building_model_plans`,
  `over_building_model_parcels`, published rows only. Their Hebrew captions are in
  `app/services/building_model_views.py`; a new column of a view needs one there.
- The same table is a dataset of its own in the catalog (`over-building-models`, marked "מידע מעובד";
  `app/services/building_model_dataset.py`): a CSV and a GeoPackage of the outlines, without the `model` JSON.
  Looked at nightly, a new version only when something changed. `POST /api/admin/building-models/snapshot`
  publishes at once.
- `over_building_models` is the full table, one row per model (alembic 097): Hebrew names of the categories,
  height, area, basement, roof, main parcel, main plan file, how it was placed and how accurately, sources of a
  model with no plan, links, and `geometry_wkt`. What is not a column of its own comes from `facts`
  (`building_model_catalog.facts`, filled like the categories: change it and raise `RULES`), and the outline from
  `outline_wkt`, made with the parcels. `model` is the whole body and is heavy.
- Files are in R2 at `building-plans/<sha256[:2]>/<sha256>.<ext>`, so the same file
  is stored once.
- There are **no versions**: a PUT replaces the model for good. It is checked first
  (`app/services/building_models.check_model`) and nothing changes when a check fails.
- A model is published only with a plan file to download. Jerusalem models that were
  on the map before may be published without one, with `missing_plan` saying why.
- So may a model built without any plan, in any place: `noplan: 1`, an empty `tik`, and `vol.outline` and
  `vol.heights` must each be `[words, https address]` (`services/building_models.no_plan`). It has `no_plan` true and
  a `note` that names both sources (written by the server, kept in `missing_plan`); the pages show it in bold.
- **Building files** (`building_files`, alembic 091, view `over_building_files`): a building file published for its
  plans, before any model. It needs one ready plan of the same `city` and `tik`; its plans can be downloaded. The list
  leaves out plans a published model was read from, so a building file goes from it by itself once it is modelled.

## Reading (public)

| | |
|---|---|
| `GET /api/building-models?q=&basis=&place=&committee=&system=&use=&permit=&period=&storeys=&plan_file=&city=&gush=&helka=&lat=&lon=&radius_m=&sketch=&limit=&offset=` | published models, with the counts of every category (see "Categories"). `sketch=1` adds to each a small shape of the building to draw a picture from: `{u: metres in a unit, f: [[kind, base, top, storeys, [[x, y, x, y, ...]]], ...]}`, kinds 0 to 5: basement, ground, upper, roof_room, roof, balcony |
| `GET /api/building-models/{id}` | one model with its plans and parcels |
| `GET /api/building-models/{id}/geojson` | its floors as a WGS84 file |
| `GET /api/building-models/plans/{plan_id}/download` | 302 to the file |
| `GET /api/building-models/files?city=&q=&gush=&helka=&limit=&offset=` | building files with plans and no model yet; `city` takes a settlement too |
| `GET /api/building-models/export` | all models, whole; send `If-None-Match`, 304 while unchanged |

Reading needs no API key. A valid key of any scope reads too, at its own rate
(`api_keys.READ_FOR_ALL`); writing takes the `models` scope.

The same models, with their plan files, are in נדל"ן לעם: `building_models` on every
property (`/api/nadlan/*`, `docs/nadlan.md`), `/api/nadlan/parcel/{g}/{h}/models`,
the parcel card, and the MCP tool `building_models` on `/nadlan/mcp`.

## Categories

Fixed lists with Hebrew labels, `FACETS` in `app/services/building_model_catalog.py` (rules, no database);
filters, counts and the backfill are in `app/services/building_model_filters.py`. Columns: alembic 092, also at
the end of the view `over_building_models`.

| | from | values |
|---|---|---|
| `basis` | `noplan`, `vol`, the address of the plan | `permit_plan` `mavat_plan` `plan_and_map` `no_plan` `unknown` |
| `place` | the id and the city | the cities and settlements |
| `committee` | the city | the cities, each one planning committee |
| `system` | the address of the plan, else the city's archive | `complot` `bartech` `own` `mavat` `none` `unknown` |
| `use` (several) | words of the name | `home` `education` `religion` `health` `culture` `office_trade` `hotel` `industry` `farm` `government` `transport` `bridge` `shelter` `unknown` |
| `permit` | the file's status `st` (Jerusalem only today) | `issued` `draft` `in_process` `closed` `not_a_request` `unknown` |
| `period` | `year`, of the file or the plan and not of the building | `to_1969` `1970s` `1980s` `1990s` `2000s` `2010s` `from_2020` `unknown` |
| `storeys` | `floors` | `1` `2` `3_5` `6_10` `11_20` `from_21` `unknown` |
| `plan_file` | the linked plans | `attached` `not_attached` `no_plan` |

- What the data does not say is `unknown`, never a guess. `no_plan` says how the model was made; it does **not** say
  that the building has no permit, and no text on the site may say so.
- A parameter takes one value or several (`use=home,hotel`: either). Different categories narrow each other. A value
  that is not in the list is a 422 that names the list.
- The answer has `facets` (`id`, `name`, `values` with `id`, `name`, `n`), where the counts of a category follow every
  other choice but not its own; `chosen`; and `tags` on every row.
- `q` finds words of the name, the address, the file number (with or without signs), the committee, the settlement and
  the archive, and a parcel ("גוש 30127 חלקה 5" or "30127/5"). Quotes, prefixes and common forms do not matter.
- `city` takes a settlement or a committee, as before the categories.
- **Backfill**: the scheduler fills every row whose `catalog_rules` is not `RULES`, from about a minute and a half after
  a start. After changing a rule raise `RULES` and deploy. It leaves `updated_at` alone, so the export's ETag stays.

## Bridges

Models of bridges read from statutory plans in mavat live in the same table and pages, with `use` `transport` and
`bridge`. Floors of three more kinds: `deck`, `pier`, `abutment`. The deck comes in short pieces, in order, each one
ring of exactly four points `[left start, left end, right end, right start]` with `b` its underside and `t` the rail or
the road; `floors` is 0, and `zero` is the lowest ground under the bridge. Ids are `br-<plan number>`, one for an
interchange with all its branches. One row of `CITIES` is one district committee, the interchanges are in `PLACES`.
The model's page walks along the deck. The levels, what passes below and the clear heights are in the table
`over_bridge_plan_elements` (`services/bridge_elements.py`), which the map draws from; a model here is made from it by
`scripts/bridge_models.py`. Nothing keeps the two in step: after a change there, run the script and upload again.

## Parcels

`app/services/building_model_links.py` lays the outline of the floors above the ground
on the parcel layer and keeps every parcel that holds at least a tenth of it, with
`share`. The scheduler looks for models without links every two minutes (a PUT clears
them) and links every model again after 30 days. A building on land with no
registered parcel has no link; a point lookup still finds it by its outline.

## Writing (API key with scope `models`)

An admin creates the key in the admin page, API tab. It is sent as `X-API-Key`.

1. `POST /api/building-models/plans` with `city, tik, ext, size, sha256, source_url`
   and optionally `doc_no, source_id, name, doc_date, pages`. The answer has `id`
   and `upload`: null when the bytes are already stored, else PUT the file to
   `upload.url` with exactly `upload.headers`.
2. `POST /api/building-models/plans/{id}/complete`: the server reads the file back
   and accepts it only when size, sha256 and type match. `ext` is one of `pdf`,
   `dwf`, `dwfx`, `tif`, `jpg`.
3. `PUT /api/building-models/{id}` with
   `{city, model, plans: [{plan_id, pages, role}], status, missing_plan}`.
   Leave `pages` out when the exact page is not known; never guess it.
   Add `catalog: {basis, system, use: [...], permit, period, storeys}` with what is known of the categories. It is
   optional: a missing one is derived by the rules, so that older uploaders go on working, and the answer's `unknown`
   lists what stayed unknown (`tags` has the rest). A wrong key or value is a 422. What was stated wins over the rules
   and stays when a later PUT has no `catalog`; `catalog: {}` takes it back. `place`, `committee` and `plan_file` always
   follow from the id, the city and the plans, and cannot be stated.
4. `POST /api/building-models/files` with `{city, tik, name, source_url, place, at, gush, helka}` (the first four are
   required) publishes a building file for its plans; `DELETE /api/building-models/files?city=&tik=` takes it off.
5. `DELETE /api/building-models/{id}?city=` takes a model off the site. A PUT brings it back.

Cities and the start of their ids: `jerusalem` `p-` / `r-`, `telaviv` `tlv-`, `haifa`
`hfa-`, `il-haifa-`, `beersheva` `b7-`, `ramatgan` `rg-`, `givatayim` `gv-`, `negev` (the Western Negev planning committee: Be'eri, Nir Oz, Kfar Aza, Kerem Shalom) `neg-`, `il-kerem-shalom-`, `hof-ashkelon` (the Hof Ashkelon planning committee: Netiv HaAsara, Zikim) `hof-`, `golan` (the Golan planning committee: Alonei HaBashan, the Hermon site) `il-alonei-habashan-`, `il-hermon-`, `etzba-hagalil` (the Etzba HaGalil planning committee: Metula) `il-metula-`, `bridges-center` (bridges, see below) `br-420-`, `br-413-`. Towns with single buildings, `nof-hagalil`, `beit-shemesh`, `ashkelon`, `dimona`, `betar-illit`, `bat-yam`, `eilat`, `rishon-lezion`, `herzliya`, `rehovot`, `akko`, `kfar-saba`, `givat-shmuel`, `ganei-tikva`, `yehud`, `ashdod`, `nahariya`, `raanana`, `ramat-hasharon`, `binyamina`, `merav`, `neta`, have ids `il-<town>-`; a further town is one row of `_TOWNS`, or its own `City` when its committee has another name (`binyamina`: Yishuvei HaBaron, `merav`: Emek HaMaayanot, `neta`: Lachish). Outside Jerusalem `model.url` (the building file's page) is required.

Settlements inside a committee's area are in `PLACES` (`app/services/building_models.py`), known by the start
of the id (`neg-beeri-`, `neg-nir-oz-`, `neg-kfar-aza-`, `hof-netiv-haasara-`, `hof-zikim-`, `il-kerem-shalom-`, `il-alonei-habashan-`, `il-hermon-`, `il-metula-`): the list answers `places` beside `cities`, each row has
`place` and `place_name`, and `?city=` takes a settlement too. Uploads still name the committee.

`scripts/push_building_models.py` does all of it from a manifest, checks everything
before sending, and may be stopped and run again. An item of the manifest may have `catalog` beside `model`; the script
prints how many models have a category that is not known.

## New models on request: the queue

A visitor of omap.org.il asks for a model, its owner approves, and the building file
goes into this queue. The worker is `omap_models.py` in GOVSCRAPER (it needs PyMuPDF,
memory and the archive); nothing of it runs here. Tables `building_model_jobs` and
`building_model_spend` (schema `app`, alembic 089), code `app/api/building_jobs.py`.

States: `wait`, `busy`, `mark` (a person frames on coarse previews what may go to the
language model), `wait`, `busy`, `answer` (the numbers), or `failed` with `err` in Hebrew.

**The map site**, an API key with scope `models`, under `/api/building-jobs`:

| | |
|---|---|
| `PUT /{id}` | `{city, tik, context}`; id is the request's, 16 hex digits. `context` is the site's own and the worker never sees it. Any city; outside Jerusalem the worker usually reads the drawing from its inbox folder, and the plan's source is the document's own address in the archive |
| `GET /{id}` | state, note, documents, cost, plan ids; with `answer` also `answer`, `crops`, `context` |
| `GET /{id}/sheets` | the previews |
| `POST /{id}/marks` | `{marks, scale, ask}`; `ask` is the model, prompt and schema. Starts the paid step |
| `POST /{id}/refuse` | no model could be made from the answer; the sheets can be marked again |
| `DELETE /{id}` | the job and its previews. The spending and a stored plan file stay |
| `GET /budget` | caps, what was spent, seconds since a worker asked for work |

Then `PUT /api/building-models/{id}` publishes the model with the job's plan ids.

**The worker**, the fleet's key, under `/api/worker/building-jobs`: `GET waiting`,
`POST claim`, and with the job's `lease` `{id}/beat|fail|sheets|plans|plans/{plan}/complete|reserve|settle|result`.

- 15 minutes of silence end a lease: reading is tried again (3 times), a paid step never.
- No price is reserved, and no answer taken, before the plan file is stored.
- Caps in USD: `MODELGEN_USD_BUILDING` 0.5, `MODELGEN_USD_DAY` 2, `MODELGEN_USD_MONTH` 15. Every call counts
  at its highest possible price until it is settled.
- A job nobody touched for 90 days is deleted.
