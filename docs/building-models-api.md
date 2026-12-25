# Building models and permit plans

`/projects/models` shows volume models of buildings that were read from the permit
plans in municipal building files, and always offers the plan files themselves.
omap.org.il ("מפה לעם") draws the same models from here.

- Tables (schema `app`, alembic 088): `building_plans` (one file of a building
  file), `building_models` (`body` is the whole model), `building_model_plans`
  (which plan, which pages). In the SQL console: the views `over_building_models`,
  `over_building_plans`, `over_building_model_plans`, published rows only.
- Files are in R2 at `building-plans/<sha256[:2]>/<sha256>.<ext>`, so the same file
  is stored once.
- There are **no versions**: a PUT replaces the model for good. It is checked first
  (`app/services/building_models.check_model`) and nothing changes when a check fails.
- A model is published only with a plan file to download. Jerusalem models that were
  on the map before may be published without one, with `missing_plan` saying why.

## Reading (public)

| | |
|---|---|
| `GET /api/building-models?city=&q=&limit=&offset=` | published models, counts by city |
| `GET /api/building-models/{id}` | one model with its plans |
| `GET /api/building-models/plans/{plan_id}/download` | 302 to the file |
| `GET /api/building-models/export` | all models, whole; send `If-None-Match`, 304 while unchanged |

Send no API key when reading: a key without the `models` scope is refused here (403).

## Writing (API key with scope `models`)

An admin creates the key in the admin page, API tab. It is sent as `X-API-Key`.

1. `POST /api/building-models/plans` with `city, tik, ext, size, sha256, source_url`
   and optionally `doc_no, source_id, name, doc_date, pages`. The answer has `id`
   and `upload`: null when the bytes are already stored, else PUT the file to
   `upload.url` with exactly `upload.headers`.
2. `POST /api/building-models/plans/{id}/complete`: the server reads the file back
   and accepts it only when size, sha256 and type match.
3. `PUT /api/building-models/{id}` with
   `{city, model, plans: [{plan_id, pages, role}], status, missing_plan}`.
   Leave `pages` out when the exact page is not known; never guess it.
4. `DELETE /api/building-models/{id}?city=` takes a model off the site. A PUT brings it back.

Cities and the start of their ids: `jerusalem` `p-` / `r-`, `telaviv` `tlv-`, `haifa`
`hfa-`, `beersheva` `b7-`. Outside Jerusalem `model.url` (the building file's page) is required.

`scripts/push_building_models.py` does all of it from a manifest, checks everything
before sending, and may be stopped and run again.
