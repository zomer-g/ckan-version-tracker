# Building models and permit plans

`/projects/models` shows volume models of buildings that were read from the permit
plans in municipal building files, and always offers the plan files themselves.
omap.org.il ("מפה לעם") draws the same models from here.

- Tables (schema `app`, alembic 088): `building_plans` (one file of a building
  file), `building_models` (`body` is the whole model), `building_model_plans`
  (which plan, which pages), `building_model_parcels` (alembic 090, see "Parcels").
  In the SQL console: the views `over_building_models`,
  `over_building_plans`, `over_building_model_plans`,
  `over_building_model_parcels`, published rows only.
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
| `GET /api/building-models?city=&q=&gush=&helka=&lat=&lon=&radius_m=&limit=&offset=` | published models, counts by city |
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
4. `POST /api/building-models/files` with `{city, tik, name, source_url, place, at, gush, helka}` (the first four are
   required) publishes a building file for its plans; `DELETE /api/building-models/files?city=&tik=` takes it off.
5. `DELETE /api/building-models/{id}?city=` takes a model off the site. A PUT brings it back.

Cities and the start of their ids: `jerusalem` `p-` / `r-`, `telaviv` `tlv-`, `haifa`
`hfa-`, `beersheva` `b7-`, `ramatgan` `rg-`, `givatayim` `gv-`, `negev` (the Western Negev planning committee: Be'eri, Nir Oz, Kfar Aza) `neg-`, `hof-ashkelon` (the Hof Ashkelon planning committee: Netiv HaAsara, Zikim) `hof-`. Outside Jerusalem `model.url` (the building file's page) is required.

Settlements inside a committee's area are in `PLACES` (`app/services/building_models.py`), known by the start
of the id (`neg-beeri-`, `neg-nir-oz-`, `neg-kfar-aza-`, `hof-netiv-haasara-`, `hof-zikim-`): the list answers `places` beside `cities`, each row has
`place` and `place_name`, and `?city=` takes a settlement too. Uploads still name the committee.

`scripts/push_building_models.py` does all of it from a manifest, checks everything
before sending, and may be stopped and run again.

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
