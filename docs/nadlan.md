# נדל"ן לעם — the property-level spatial crosswalk

Four heavy layers already live in OVER, each holding **one leg** of Israeli
property identity and none of them joined to the others. This project derives the
thin crosswalk between them, so any one spatial identity resolves to all the
others.

| layer | table | rows | size | identifies |
|---|---|---|---|---|
| חלקות shape | `public.append_shape_ff3176b1` | 1,100,209 | 4,584 MB | גוש-חלקה → polygon |
| גזטיר הנכסים | `odata.gaztir_41720377` | 3,680,555 | 524 MB | גוש-חלקה → יישוב + רחוב |
| קובץ המיקוד | `odata."00a9749e…_2a021675"` | 515,311 | 60 MB | כתובת → מיקוד |
| רשימת כתובות | `odata."ac1ae1fa…_19c5be7f"` | 548,156 | 57 MB | כתובת → נקודה (ITM) |

Public page: `/projects/nadlan`. Public API: `/api/nadlan/*`.
Crosswalk tables: `public.over_re_*` (queryable from `/data` and the MCP).

## What the sources actually are

Each of these was measured against production, and each one invalidated an
approach that looked obvious first:

1. **The parcels layer is already PostGIS-ready** — `geom geometry(Polygon,4326)`
   with a GiST index plus a btree on `"GUSH_NUM"`. Nothing needs building; its
   4.58 GB simply must stay out of the crosswalk.
2. **Point-in-parcel linking is precise.** A 3,000-point sample resolved in 5.1 s
   with **90.4 %** landing inside a parcel. אבימלך 8 פתח תקווה → gush 6319
   parcel 225.
3. **The postal file uses a foreign codespace.** `LocationID` is Israel Post's
   own id: **0** of its (code, name) pairs match `public.over_settlements`. It is
   bridged by NAME once, into `over_re_postal_localities`; nothing downstream
   joins on the raw id.
4. **The gazetteer uses the CBS codespace** — 1,208 of 1,227 distinct
   `SettlmentID` values are valid CBS codes.
5. **The gazetteer has no house number**, so it resolves to a *street*, never to
   a building. The precise address→parcel link therefore has to be spatial.
6. **The gazetteer also has no gush suffix.** Parcels carry `GUSH_SUFFI` (~3 % of
   rows are non-zero); the gazetteer does not. So it attaches on the suffix-less
   `gp_key`, and the **0.63 %** of gush/parcel pairs covering more than one real
   parcel are flagged `gp_ambiguous` and downgraded to `confidence:
   "approximate"` rather than silently collapsed.
7. **Zip granularity is two-tiered, and reading only one file hides that.** The
   street file gives a zip per street+house for **91 localities** — because only
   the big cities have one. The SAME dataset publishes a locality file (1,451
   rows, 1,135 localities, every one with a ZIP7) giving each smaller locality
   ONE zip. Loading only the street file left 98,139 addresses zip-less and made
   the caveat read "מיקוד ל-91 יישובים בלבד", which was a property of the import,
   not of the data. Both are loaded now, distinguished by `zip_level`
   (`'address'` vs `'locality'`) so a town-wide zip is never presented as the
   doorway's own. That file also carries `Location Symbol` = the **CBS code**
   (981/995 resolve), so Israel Post → CBS is an authoritative crosswalk rather
   than the name match the street file alone forced.
8. **The address list covers 325 cities and 30 % of it has no coordinates**
   (164,089 rows at `X='0'`). Its `number` column is dirty — `'דוד אבידן 10'`.
9. **Both files use `'?'` as "street unknown"** — 43,004 postal rows and 7,055
   address rows. These must NOT collapse into one bucket per house number:
   אבן יהודה `'?'` 1 carries **three different ZIP7s**, i.e. three real
   addresses. An unresolvable street therefore keys on whatever actually
   distinguishes the row — its zip, else its coordinate, else the raw text.
10. **The existing settlement resolver already closes the locality seam** —
    `over_settlement_code()` resolves **325/325** address-list cities and
    **91/91** postal localities.

## The street index, and why it earns its place

The naming gap is narrow and directed. Distinct (locality, street) pairs: postal
24,170 · gazetteer 35,989 · address list 33,009. Raw-name overlap:

- address list ∩ postal = 24,170 = **100 %** (same naming universe)
- postal ∩ gazetteer = 13,444 (**56 %**), address ∩ gazetteer = 21,152 (**64 %**)

So the canonical spelling is taken from the postal/address side (it is also what
a user types) and the gazetteer's spellings become weighted aliases.

### The authoritative layer: רשות האוכלוסין's street file

data.gov.il `israel-streets-synom` (resource `bf185c7f…`, 152,130 rows,
**1,312 localities**, keyed by the **CBS** code — 1,270/1,312 resolve in
`over_settlements`) publishes each street once as `official` and again under
every `synonym of <code>` spelling. For Petah Tikva alone that is 1,166 official
streets and **2,395 synonyms**, including both name orders (`יוסף ספיר` /
`ספיר יוסף`), the type-prefixed form (`דרך ספיר`) and the bare surname (`ספיר`) —
the entire heuristic ladder, as published fact.

It does **not** replace the ladder: the two fail on different names.

**Country-wide** (the file is now tracked, so this is the whole corpus —
30,995 canonical, 34,734 gazetteer, 152,130 official rows):

| matching the gazetteer | all localities | localities the address/postal files cover |
|---|---|---|
| raw name | 61.1 % | — |
| heuristic ladder alone | 72.7 % | 79.4 % |
| **ladder + official file** | **75.6 %** | **82.6 %** |

⚠ **These supersede the two-city figures this section used to quote**
(96.5 % / 91.9 % for פתח תקווה and חיפה). Those were real for those cities and
badly unrepresentative: the big cities are exactly where all three sources are
richest. Measure on the corpus, not on Tel Aviv-sized samples.

**The remaining gap is coverage, not naming.** 2,938 gazetteer streets (8.5 %)
sit in localities the address list and postal file do not cover *at all* — the
address list has 321 localities and the gazetteer 430 — so they cannot match a
canonical street by construction. **99.7 % of them are in the official file's
1,312 localities**, which is precisely what the file adds beyond the match rate:
those streets now get a canonical name and a real code instead of nothing.

The file also **merges duplicate canonical streets** the ladder kept apart —
39,825 → 37,815 country-wide (2,010 duplicates), and **35,168 of the 37,815
streets now carry a real `official_code`**, the first genuine street identifier
in the project.

What only the file can reach: 373 Petah Tikva synonym pairs share **no token**
with their official name — transliteration variants (`ברנדייס` / `בראנדיס` /
`ברנדס`), landmarks (`מלון עדן` → `שטמפפר יהושע`) and historical names
(`בתי בורשטיין` → `המכבים`). No normalization rule could infer any of them.

Weights: a published `official` name is trusted like an exact match (100); a
published `synonym` sits at 92 — above every heuristic guess, below an exact hit.

The table is found by **column signature**, not by name
(`find_official_streets_table()`), because the resource can arrive either as a
tracked CKAN dataset or through the admin odata import. If it is absent the
build silently falls back to the ladder alone.

**Tracked as** `public.append_israel_streets_synom_bf185c7f` — OVER dataset
`bf185c7f-0000-4000-8000-57fb2bd99088`, 152,130 rows, all columns `text` with
trailing spaces on every value (`'official '`, `'ירושלים '`), which the loader
strips. Note the dataset's **XML** sibling (`e3a63f81-…`) is a decoy: the
scraper misrouted it as a KML, archived it raw and loaded **0 rows**.

**Petah Tikva, for reference** (822 canonical streets, 876 gazetteer names) —
a best case, not a typical one:

| approach | matched | |
|---|---|---|
| raw name | 538 | 61.4 % |
| normalization only | 547 | 62.4 % |
| heuristic ladder | 821 | 93.7 % |

The 267 cross-spelling links are overwhelmingly a systematic **name-order**
convention difference — the gazetteer writes `אברהם הרצפלד`, the other files
write `הרצפלד אברהם` — caught by the `token_set` rule. In that city the riskiest
rule (`last_token`) produced **zero** links.

The alias ladder (`nadlan_text.street_aliases_for`), strongest first:
`official` 100 · `no_paren` 90 · `no_type` 85 · `no_he` 70 · `token_set` 60 ·
`last_token` 40.

`last_token` is the lever that closes the remaining gap and also the one that can
mis-fire — `דוד המלך` and `שלמה המלך` both end in `המלך`. So a variant that could
designate either street designates **neither**: the builder poisons ambiguous
keys instead of arbitrating them (`tests/test_nadlan_index.py`).

Everything unmatched lands in `over_re_street_unmatched` — a visible, shrinkable
work queue rather than a silent loss.

## Tables

| table | grain |
|---|---|
| `over_re_parcels` | one row per חלקה; PK `parcel_key` = `gush-suffix-parcel` |
| `over_re_parcel_gazetteer` | the gazetteer rolled up to parcel grain |
| `over_re_streets` / `_street_aliases` / `_street_unmatched` | canonical street (+ `official_code`) + inflections |
| `over_re_postal_localities` | Israel-Post locality id → CBS code |
| `over_re_addresses` | the address spine (postal ∪ address list) |
| `over_re_zip5` | zip → locality rollup |
| `over_re_build_state` | per-stage watermark, timing, row counts |

### Locating a property on the map

The polygons are not copied into the spine (that is the 4.58 GB), but every mode
can return them: pass `geometry=true` to `/parcel`, `/point`, `/zip` or
`/address` and each result carries its parcel outline as GeoJSON **on the same
envelope as its identity**. So a property found by מיקוד or by כתובת is exactly
as locatable on the map as one found by clicking — the identity and the shape
never diverge.

Bounded twice so this stays cheap: the gush list drives the source table's
existing `"GUSH_NUM"` btree (a text equality, so no cast defeats the index), then
the key list narrows to the exact parcels. `ST_SimplifyPreserveTopology` at ~2 m
takes a real 3,067-char urban polygon down to 257 — 200 parcels cost ~60 KB
rather than megabytes. `MAX_GEOMETRIES` caps it at 200.

On the page the map is shown for **every** tab, not just the map tab, and fits
itself to the results when the search carried no map pin. A parcel without a
polygon falls back to a centroid marker, and the page says how many of the
results are drawn with real boundaries rather than leaving it to be guessed.

Two deliberate choices:

- **`ST_PointOnSurface`, not `ST_Centroid`** — a concave parcel's centroid can
  fall outside it, which would quietly make "the point of this property" wrong.
- **`lat`/`lon` stored alongside `centroid`** — the asyncpg geometry codec hands
  back hex EWKB, so the API reads the two floats and only spatial predicates
  touch the geometry.
- **TRUNCATE+INSERT, never DROP** — the read-only console role keeps its grant
  (the `site_index` rationale) and `over_gush_helka()` keeps its return type.

## SQL functions (visible in every `/data` schema dump and to the MCP)

`append_store.sql_helper_functions()` reads `over_%` live from `pg_proc`, so
these need no further wiring:

```
over_parcel_key(gush, suffix, parcel) / over_parcel_key(gush, parcel)
over_house_num(q)            over_house_suffix(q)
over_street_key(sc, q)       over_street(sc, q)
over_parcel_at(lat, lon)     over_parcels_near(lat, lon, radius_m)
over_gush_helka(gush, helka) -> SETOF over_re_parcels
over_zip(city, street, house)  over_address_parcel(city, street, house)
```

Every parameter is prefixed `p_`. In a `LANGUAGE sql` function an unqualified
name matching both a parameter and a column resolves to the **column**, so
`WHERE p.gush = gush` would be a tautology returning the whole table.

## Building it

```bash
# default set — skips the two expensive opt-ins
curl -X POST 'https://www.over.org.il/api/admin/nadlan/build' -H "Authorization: Bearer $TOKEN"
# one-off, and the only stage with material Neon compute cost
curl -X POST 'https://www.over.org.il/api/admin/nadlan/build?stages=source_indexes' -H "Authorization: Bearer $TOKEN"
curl -X POST 'https://www.over.org.il/api/admin/nadlan/build?stages=pip' -H "Authorization: Bearer $TOKEN"
curl 'https://www.over.org.il/api/admin/nadlan/state' -H "Authorization: Bearer $TOKEN"
```

Stages run in dependency order: `source_indexes → parcels → gazetteer →
postal_localities → streets → addresses → zip5 → pip`.

`source_indexes` and `pip` are **excluded from the default** on purpose. The
first is a one-off that never needs repeating; the second is 384k point-in-polygon
probes and the only stage whose cost is material on a compute-billed Neon plan
(~98 % of the bill is compute). `pip` is batched (2,000 rows), **geohash-ordered**
so consecutive batches touch spatially adjacent polygon pages and the buffer
cache actually hits, and resumable — a row is done once `parcel_match` is set.

None of the three `odata` source tables had a single index before this; a
one-gush gazetteer aggregate took 6.3 s. `ensure_source_indexes()` fixes that for
every `/data` user, not just this project.

## The first production build (2026-08-11)

Every stage, as measured — not estimated:

| stage | rows out | time | note |
|---|---|---|---|
| `source_indexes` | 7 | 19 s | 7/7 created |
| `parcels` | 1,097,775 | 145 s | `gp_ambiguous` = 2,923 (**0.27 %**) |
| `gazetteer` | 758,864 | 16 s | parcels carrying gazetteer data |
| `postal_localities` | 91 | 1 s | **unresolved = 0** — all 91 bridged to CBS by name |
| `streets` | 37,814 | 17 s | 98,537 aliases; gazetteer matched **26,270/34,734 = 75.6 %** |
| `addresses` | 622,135 | 50 s | 357,806 with a point, 514,625 with a zip |
| `zip5` | 14,450 | 1 s | |
| `pip` | 340,317 | ~120 s | **95.1 %** of geocoded addresses landed in a parcel |

After the locality-zip fix was loaded (second run): `addresses` 622,135 with
**612,764 carrying a zip — 98.5 %**, split `address=514,625 / locality=98,139 /
none=9,371`; `zip5` grew 14,450 → 14,627.

Two estimates in this document were wrong in the good direction: `pip` was
predicted at 15–60 minutes and took about two (geohash ordering plus the GiST
index did the work), and the point-in-parcel hit rate came in at 95.1 % against
the 90.4 % measured on a 3,000-row sample. The street match rate landed at
exactly the 75.6 % predicted from the offline corpus run.

Published coverage (`/api/nadlan/stats`): 57.5 % of addresses have a point,
**98.5 % a zip** (82.7 % of them the address's own, 15.8 % locality-wide),
54.7 % a parcel link, 69.1 % of parcels have gazetteer data.

**Known asymmetry.** The alias ladder expands STORED names; a query is only
normalized. So for the 308 streets whose canonical name carries a type word
(`שדרות X`), the full form resolves 308/308 but the bare form only 282/308
(**91.6 %**) — the gap is where the stripped variant was poisoned as ambiguous.
Stripping the type on the query side too would close it.

## Filling the coordinate gap: GovMap geocoding

~260k addresses have no point, and without a point there is no parcel. GovMap's
search service geocodes them. Verified against 40 of our own confirmed addresses:
**median 1.5 m** from the point we already had (33/36 within 10 m) — effectively
the same MAPI source. Two outliers at ~2.2 km (`דרך בית לחם 16/34 ירושלים`).

**The endpoint** (anonymous, no token; contract extracted from the site's own
bundle): `POST https://www.govmap.gov.il/api/search-service/autocomplete` with
`{searchText, language, filterType:"address", isAccurate:true, maxResults}` and
the `x-fingerprint-id` / `x-user-id` / `x-trace-id` / `Referer` headers — without
them it 400s. `shape` is a POINT in **EPSG:3857**. Hard cap of **100 results**
and **no paging** (`from`/`offset`/`skip`/`page`/`startIndex` all return the same
page), so the layer cannot be dumped — only geocoded address by address. GovMap's
WFS has been shut to anonymous callers since their 2026 rebuild.

**It runs on the WORKER, through the scrape queue**, in batches of 10,000 at
~2 req/s (~85 min a batch). Two endpoints: `GET /api/worker/geocode/batch/{task_id}`
and `POST /api/worker/geocode/results`.

`PRIORITY_GEOCODE = -10` sits below **both** GovMap bands (`COVERAGE 10`,
`BACKFILL 0`), so a GovMap layer entering the queue is always claimed before the
next geocoding batch. Enrichment must never delay the catalogue work.

Three rules that keep work from vanishing:

* **The batch selection is idempotent** — re-derived from `point IS NULL` on
  every call, never reserved. The worker keeps no checkpoint on purpose, so an
  aborted batch recovers purely by those addresses being selected again. A
  reservation would be a second copy of that state, free to disagree.
* **`failed` is recorded nowhere.** It means "we could not ask", not "there is
  nothing there"; writing it would retire an available address permanently.
* **`not_found` is recorded** (terminal after `MAX_ATTEMPTS` refusals), or the
  same address is handed to every future batch and the queue never drains.

The merge accepts a geocoded point only if it falls within 3 km of a parcel in
the address's **own locality** — that, not a score threshold, is what rejects the
2.2 km outliers. It never overwrites a point that already exists.

Off until switched on: the worker's scraper is inert until a `tracked_dataset`
with `scraper_config.kind = "govmap_geocode"` exists, which
`POST /api/admin/nadlan/geocode/enqueue` creates.

## Verifying

```bash
pytest tests/test_nadlan_text.py tests/test_nadlan_index.py tests/test_nadlan_api.py
```

Golden fixtures, all confirmed against production:

- אבימלך 8, פתח תקווה → gush 6319 parcel 225
- gush 14271 parcel 2 → כרם בן זמרה, `LEGAL_AREA` 66277, `LOCALITY_I` 664
- חפץ חיים 43, פתח תקווה → ZIP7 `4935048`

After a build, `/api/nadlan/stats` publishes the coverage percentages, and the
page shows them. Showing the gaps is the point of the project, not an
embarrassment.

## Later

Real-estate transactions attach as one more thin table pointing at `parcel_key`
and/or `address_key` — both deterministic text derived from source values, so
they survive every rebuild. The alias layer *is* the matcher that will resolve a
raw transaction row to them, which is the strongest reason the street index is a
general resolver rather than a one-off join.


## GovMap's address index is sparse, and that is not a failure

The first night of geocoding looked like a soft block: a batch returned 0 hits
out of 1,075, and the recorded misses climbed past 30,000. It was not a block.
Measured against GovMap directly on 2026-08-13:

* 40 addresses recorded as `not_found` were re-asked one by one — **0 of 40**
  resolved, while three control addresses asked in the same session resolved
  immediately (6, 10 and 203 results). The misses are real.
* `חטיבת הנגב 10 שדרות` returns nothing, but `חטיבת הנגב שדרות` returns 2,184
  results including `חטיבת הנגב 3 שדרות`. The street is there; that doorway is
  not. GovMap's index thins out at the house-number level away from the centre.
* Per-locality hit rates form a smooth gradient — מזכרת בתיה 64.4%, ירושלים
  35.5%, שדרות 17.4%, קריית שמונה 6.9% — with nothing at 0% or 100%. A block
  produces flat zeroes over a time window; this is coverage.

Overall: 16,360 hits of 46,810 asked, **34.9%**.

The consequence for the guards is the important part. A hit-rate threshold
cannot separate a refusal from the periphery: anything high enough to catch a
block (15%) also stalls קריית שמונה forever. So the queue asks GovMap instead —
`CANARIES`, three addresses it is known to resolve. A batch with almost no hits
is only quarantined if those controls fail too, which costs three requests and
only on a batch that already looks wrong. `attempts` is never incremented for an
`aborted` payload.


### The locality guard is what makes the geocoder safe

Asked for **גדרה**, GovMap answers **חדרה** — one letter apart (ג/ח), 69 km
away, high score, no hedging. 196 of those arrived in that one locality. The
same shape appears wherever an Israeli place name has a near twin, and no score
threshold separates them, because the wrong answer is a perfectly good match for
a different town. Only the locality does: a point is accepted if it lands within
3 km of a parcel in the address's **own** locality.

Two refinements the first version needed, both found in production:

* A locality with **no parcels at all** (אחוזת ברק, 66 points) could never
  satisfy the guard and had everything rejected — a guard failing closed on
  missing evidence rather than on bad evidence. Those are now accepted.
* A rejected point used to stay `status='hit', merged=false` indefinitely: it
  could not be used, was never retried, and still counted toward `hits`. It now
  becomes `wrong_locality`, a terminal status the selection excludes. Re-asking
  would be pointless — GovMap answers חדרה every time.


### Retries have to be spaced, or the queue re-asks itself

A batch came back 0 for 1,800. Nothing was broken: every one of those 1,800 was
an address GovMap had already refused. `ORDER BY address_key` put them at the
head of the queue — misses accumulate at low keys, because that is where earlier
passes walked — and `MAX_ATTEMPTS = 3` meant each one was worth two more asks of
a deterministic API that had already answered. Two thirds of the throughput was
re-confirming known misses while 165k never-asked addresses waited behind them.

So a miss is now only re-offered after `RETRY_AFTER_DAYS = 30`, which is the
timescale on which GovMap's index could actually change, and never-asked
addresses sort ahead of previously-asked ones.


## What a field report found (2026-09-20)

Three complaints from one user, each a real property of the data rather than a
bug in the request path, and each now answered rather than swallowed.

**A tap between parcels.** Parcels do not tile the country: roads, open ground
and unregistered land sit between them, and how much sits between them varies
enormously. Measured on random points inside a settlement's own envelope,
**149/150 fall inside a parcel in Tel Aviv and 94/150 in Dimona.** So "nothing
here" is the normal answer over a third of a desert town, and returning it bare
reads as a broken map. An explicit radius of 0 that finds nothing now widens
ONCE, to 150 m, and the envelope reports `radius_used` and `widened` so the page
can say which of the two questions it answered. An explicit radius is never
widened: a caller that asked for 500 m has been answered.

**No lookup was submittable from a phone.** All three forms committed on `blur`
alone, inside a form with no button — so on a phone you type, press Go, and
nothing happens, because the keyboard closes without a blur the page can act on.
Each form now keeps a draft and commits on submit as well as on blur, with
`enterKeyHint="search"` and 16px fields (anything smaller and iOS Safari zooms
the page in on focus and never back out).

**A street the register knows and nothing else does.** הר הצופים 1, דימונה
returned an empty list. It is in רשות האוכלוסין's official street register
(code 391) and in NONE of the gazetteer, the postal file or the address list —
so nothing we hold can place it. The index made that invisible, because the
canonical street universe was the address list ∪ the postal file only:
**29,454 of 63,567 official streets (46.3%), across 1,314 localities, were
missing from `over_re_streets` entirely.** They are now seeded from the register
with `in_postal`/`in_address_list`/`in_gazetteer` all false, which is precisely
what distinguishes them, and `explain_address_miss()` reads that combination to
tell the four cases apart: unknown settlement, unknown street (with near
matches), a street nothing can place, and a house number with no match.

⚠ The street count therefore changes at the next `streets` build, from 37,814
to roughly 67,000. Most of the new rows are streets that cannot answer a
lookup — `suggest_streets` returns `located` so a caller can tell, and ranks the
ones that can answer first.

## An address without a parcel is still an answer

Found 2026-09-20 by doing what the field report described instead of trusting
that the fixes covered it: 14 REAL Dimona addresses, sampled out of the index so
every one of them is known to be there, run through the live API. Nine answered.
Three of the five that did not are rows the index holds — `שד יגאל אלון 221` is
in there with **nine zip codes** — and the API returned a blank screen with a
`miss` that blamed the house number.

The cause is structural, not a bug in the lookup: `property_envelope` is built
from PARCELS. `by_address` finds the address rows and hands them back in
`envelope.addresses`, and then `data` comes out empty because there is no parcel
to build a property from. So:

| | |
|---|---|
| addresses with no `parcel_key` | **187,819 of 617,876 (30.4%)** |
| …of those, carrying a zip | 186,313 |
| Dimona alone | 2,403 of 5,622 (43%) |

Every one of them answered nothing while the index held its street, its house
number and its postcode.

`explain_address_miss` now takes the rows the lookup matched and answers from
them FIRST, before any probe query — if there are rows, the settlement and the
street resolved by construction, and the reader is owed them whether or not a
second query succeeds. The reason is `addresses_without_parcel`, which is
deliberately distinguishable from `no_house_match`: one is our gap, the other is
the reader's typo, and they have different next moves.

## `pip` is not optional, and the day it looked optional

2026-09-20. The default six stages ran green, and the address spine came out
with **617,876 rows and `parcel_key` NULL on every one of them.** A real lookup
(אבימלך 8, פתח תקווה) went from answering to returning nothing, site-wide, with
nothing in the build state to suggest why.

`addresses` TRUNCATE+INSERTs the spine. Only `pip` writes `parcel_key`. So the
documented, blessed way to rebuild the crosswalk deleted the entire
address→parcel link set and reported success.

`pip` was an opt-in because it was believed to be the one stage with material
Neon compute cost, on an estimate of 15-60 minutes. That estimate was already
known to be wrong by more than an order of magnitude — the first production run
took ~2 minutes, and the restore measured **62.9 s for 340,190 links** — but the
opt-in outlived the estimate that justified it. It is in the default set now,
and `DEFAULT_SKIP` is a named constant so the reason lives next to the decision.

The restore also showed the pair is stable: 340,190 of 357,679 points linked,
**95.1%**, the same rate as the original build.

⚠ One more thing an address rebuild throws away: the **geocoded** points. The
~94k GovMap points live in `over_re_geocode` and reach the spine only through
`merge_into_addresses()`, so after an `addresses` run they have to be merged
again.

That merge is **automatic**: `geocode_enqueue_job` runs on a 15-minute
`IntervalTrigger` and calls it at the end of every tick, gated on the
`govmap-geocode` tracked dataset — which exists (status `hidden`, migration
063, so it is deliberately absent from the public dataset list; a query that
does not pass `status=all` will report it missing and I did exactly that once).
So a rebuild self-heals within 15 minutes. The admin button added beside the
build stages only brings that forward, which is worth having right after a
rebuild, but it is not a step anyone has to remember.

## The two layers that describe a property

Added 2026-09-20. Everything above identifies a property; these two say
something about it, and they ride the SAME envelope rather than sitting behind
another call, because they are what someone who clicks a point actually wants.

### א"ס — the CBS statistical area

Resolved **spatially**: the parcel centroid inside an area polygon. A settlement
holds dozens of areas, so its code cannot answer this, and the 2022 layer
(`append_cbs_pub_file_42a1e1f0_693e114c`, dataset `693e114c`) is the only place
the division is drawn. The population file is published on the same geometry, so
it attaches by code — 3,847 of 3,857 areas match.

**The socio-economic cluster is a separate block on purpose.** `eshkol_madad2021`
exists only on the **2011** division (`append_cbs_pub_file_afb48290_5fa5cab4`),
which draws different boundaries: parcel `6319-0-225` sits in area 517 of 2022
and area 516 of 2011. So it gets its own point-in-polygon against its own
polygons, and carries both its index year and its division year. Joining the two
divisions by code would read as one fact when it is two.

Not stamped onto the spine. 200 centroids against a GiST index is milliseconds,
and a build stage over 1.1 M parcels would buy nothing but a compute bill and a
column that goes stale when CBS republishes.

### Deals — מיסוי מקרקעין

3.84 M reported deals from 1998, in a table that is **found rather than named**
(`find_deals_table()`, by column signature): its physical name carries the
dataset id and the corpus moved once already, from 47 per-settlement partitions
into one table. The register publishes **no gush suffix**, so a deal
attaches on the suffix-less `gp_key`, exactly like the gazetteer, and carries the
same ambiguity caveat: where a גוש/חלקה pair covers several real parcels, the
same deals are reported against each.

The envelope carries a **summary** (count, span, sub-parcels, the latest deal);
the full list is its own paged endpoint, because one parcel in a condo tower
holds up to 1,850 deals — `7104-289` on Rothschild, across 392 sub-parcels.

Every numeric column in the register parses as a clean integer, measured over all
3.84 M rows, and every date is DD/MM/YYYY. That is what makes `_deal_row()` able
to drop a field that fails to parse rather than guess: a failure means the
publisher changed the format.

**`to_date` is only STABLE**, so it can carry neither an expression index nor a
correct ORDER BY. Both go through `nadlan_index.DEAL_SORT_KEY` — the same
immutable `substr` rearrangement into sortable YYYYMMDD — which the index is
built on and every query imports rather than retypes.

### One endpoint for all of it

`GET /api/nadlan/lookup` takes whichever identity the caller holds (`lat`+`lon`,
`city`+`street`+`number`, `zip`, `gush`+`helka`, or free-text `q`) and returns
whichever parts `fields=` asks for: `identity, point, zip, streets, addresses,
stat_area, deals, building_models, geometry, sources, match`, or `all`. Two rules that are load
bearing:

* **An explicit identifier beats `q`.** A caller that named a גוש and a חלקה has
  said what it means; sniffing over that could only get it wrong.
* **An unknown field name is a 422, not a shrug.** A typo that quietly drops a
  block is the worst failure mode an API shaped like this has.

The four dedicated endpoints remain and return exactly the same envelope. The
field selection also skips the *reads* it did not ask for, so `fields=identity`
costs neither the statistical-area PIP nor the deals lookup.

### The registers of one parcel (`/api/nadlan/parcel/{g}/{h}/registers`)

The גוש/חלקה registers that name the parcel, by number, never by location:
`{parcel_key, data: [{id, title, dataset_id, hits, hits_parcel, hits_gush,
has_geometry, last_date, summary, built_at}], processed}`. `?rows=1..5` adds each
one's first rows.

- **Order: by `last_date`, the latest first.** `last_date` is the latest date among
  the register's rows that name this parcel or its block (`YYYY-MM-DD`), never a
  date in the future. Registers with no date (no date column, or no row with a
  date) come last. Among equal dates, and among the undated, the order is the old
  one: the parcel's own rows first (`hits_parcel`), then the most rows, then the
  title.
- **The date column** is picked at build time from the column names (`*date*`,
  `תאריך*`, `taarich*`). An event's date comes first: a decision, publication,
  approval, signature, deal or start. Next comes any other date. Last comes a
  system stamp (update, creation, sampling) or an end date. A validity's end or a
  deadline ("תאריך סיום תוקף", "בתוקף עד", "תאריך אחרון להגשת השגה") is never
  picked. The value is parsed in SQL into `over_re_register_links.d`. It may be
  ISO (`2024-01-31`, with or without a time), `DD/MM/YYYY` (`/`, `.` or `-`), or
  epoch milliseconds (GovMap). Anything else is NULL, never an error. A day past
  the end of its month rolls over ("31/02/2024" is 2 March), and a month outside
  1–12 is NULL.
- **`summary`**, the register as a whole, summed over its source tables:
  - `parcels`: the distinct parcels (גוש + חלקה) it names.
  - `matched`: of them, how many exist in `over_re_parcels`.
  - `unplaced_rows`: the source rows (current rows only, on an append table) that
    name no readable גוש.
  - `last_date`: its latest date, not in the future.
  - `date_col`: the column it was read from.

  These are computed when the links are built and kept in `over_re_register_tables`
  (`date_col`, `parcels`, `matched`, `unplaced_rows`, `last_date`). They are also
  in `GET /api/admin/nadlan/registers/state`.
- **חלקה "0" is no חלקה.** A row whose חלקה is "0" (or a range or list that starts
  at 0) links to the block (`helka` NULL) and counts in `hits_gush`. It is never
  linked to a חלקה 0. This holds for a plain חלקה column, a from/to pair, and a
  combined column ("6638/0", "(6638:0)").

- **Budget: one second.** Two index reads: the parcel in `over_re_parcels`, and
  its gush's rows in `over_re_register_links`. They run through a gate of their own
  (`registers`, 4 at a time, 16 waiting) with an 800 ms statement timeout, never
  through nadlan's shared gate, where they used to queue behind `/layers`' spatial
  probes. There is no readiness probe and no spatial probe. `has_geometry` is read
  once per catalogue refresh, from `pg_attribute`. Past one second the answer is
  **503 with `Retry-After`**. Retry it; don't fall back to `/layers`. With
  `?rows=`, the first rows are read from the source tables, outside the budget.
- **The list of registers is never read inside the budget.** Which tables have
  links, and which of them carry a geometry, is a list each server process keeps
  in memory. It is filled at boot, served as is while it is fresh (10 minutes),
  and after that served as is while a refresh runs in the background. A failed
  refresh keeps the last good list. Only the very first request of a process can
  find no list: it waits for the fill, and if the second runs out the fill still
  finishes, so the next request has it. Until 2026-12-18 the fill ran inside the
  request and was cancelled with it, so the list stayed empty and `/registers`
  answered 503 until one request happened to fit in the second, then 200 for ten
  minutes, then 503 again. A 503 now means the parcel or link read itself was
  slow or the database was unreachable, not a cold list.
- **No maps of blocks.** A table with a גוש and a geometry but no חלקה ("גושים shape",
  "שכבת גושים", "תת\"ג", "מפתחות גושים") is a map of blocks. Its one row per block
  would show up on every parcel of the block. The build marks it `block_layer` and
  links nothing (on 2026-12-18 all 15 such tables had 0 links). The answer also drops
  a register with `hits_parcel = 0` whose tables are all such maps, in case links
  predate the rule.
- The block maps that omap.org.il saw on parcels came from `/layers`, its fallback
  when `/registers` was slow. `/layers` probes GovMap's layers in space, and a map of
  blocks intersects every parcel of its block.

### Map layers of the registers (`parcelref`)

Every linked register is also a map layer, `parcelref_<id8>` (the API contract:
[API.md](API.md#parcel-layers-parcelref_id8)). Built in `app/services/parcelref.py`
right after the links, nightly and after a boot-time catch-up that linked
something. Each table is built under `<name>__new` and swapped in with `RENAME`
in one transaction, then granted to the console role (the tiles read through
it):

- `over_re_parcelref`: one row per (register, גוש, חלקה) it names (`helka` NULL:
  rows that name only the block). `n` rows, `d` the latest date, `cls` / `x` from the
  latest row for a register with a profile (`PROFILES`), and `pt`, the parcel's
  point from `over_re_parcels` (the block's point when there is no חלקה).
  A dataset with several linked tables (the same rows in two formats) is read
  from the one with the most links. A register with more than 50,000 parcels
  gets a partial GiST index of its own.
- `over_re_ownership`: סוג בעלות בטאבו, one row per parcel of the cadastre
  (`parcel_key` PK, `gush`, `helka`, `cls` smallint 1–5, `n` sub-parcels).
  A parcel whose sub-parcels differ is מעורב (4). No polygon is copied: tiles
  join it to the parcel shape by `parcel_key`.
- `over_re_parcelref_gush`: per register and block, parcels, rows, the latest
  date, the commonest class and a point (the centroid of its parcels' points). This is what the low
  zooms draw.
- `over_re_parcelref_meta`: per layer, the counts by placement, bbox and classes.

**The supervisors' verdicts are drawn whatever their flag.**
`nadlan_registers.ALWAYS` links `9628311a` even when the field-flags recompute
does not mark it גוש/חלקה.

**Measured on production (2026-12-19, single read-only queries):**

| Tile | Result |
|---|---|
| verdicts, z9 over גוש דן (305/207), points | 63 KB |
| verdicts, z15 (19554/13297), polygons | 14 parcels, every one with `url` and `summary` |
| ownership-sized, z14, densest Tel Aviv tile (9774/6649) | 5,644 polygons, 250 KB; 3.2 s, 0.7 s with the pre-simplify (finding the rows: 0.11 s) |
| ownership-sized, z13 (4887/3324), parcel points on the grid | 0.86 s, 68 KB |

The "ownership-sized" rows were measured against a stand-in of the same cost
(every parcel of `over_re_parcels` joined by `parcel_key`) before the tables
existed. Tiles run inside the existing tile semaphore (4 at a time) and LRU.

**Verdicts (2026-12-19):** 1,772 rows. 723 placed by parcel and 3 by block
only; 57 name a parcel not in today's cadastre and 989 have no גוש
(`Data.Block` "0"), so 1,046 are not on the map. Placing by address
(`over_address_parcel`, `lvl: "address"`) is not built.

### The parcel card (`/api/nadlan/card`)

`GET /api/nadlan/card?lat=&lon=` (or `?gush=&helka=[&suffix=]`) answers a map
that opens a card when a building is clicked (topo-il), in one request:
`parcel` (identity, addresses, מיקוד, simplified polygon; a click that misses
every parcel takes the nearest centroid within 30 m and says `near_m`),
`building` (the gazetteer fields), `deals` (the 15 newest deals, the yearly
median normalised price per sqm of the parcel's home deals over ten years from
`over_re_ppsqm`, and the three-year median for the parcel, its 2022 א"ס and its
settlement), `area` (the א"ס block plus crime) and `building_models` (below). A section that fails is
`null` and named in `unavailable`. Cached in memory per parcel for six hours,
`Cache-Control: public, max-age=21600`, 60/minute plus the nadlan bucket.

Crime comes from the Israel Police files (data.gov.il `crime_records_data`, one
table per year, `services/crime_index.CRIME_TABLES`), grouped once a day into
memory. A row is an **offence**; a case (`FictiveIDNumber`) can hold several
(2023: 423,624 rows, 303,290 cases), so cases are counted by distinct id, and
offence groups by distinct id within the group. The police key a case on the
**2011** CBS division, the socio-economic one, as `settlement * 10000 + area`.
Population is only published on the 2022 division, so each 2022 area's
residents (2024) go to the 2011 area holding its point-on-surface (3,838 of
3,857 place) and serve every year.

Each 2011 area also gets its point-on-surface, cluster, main use and
neighbourhood (GovMap layer 22, latest load; 1,718 of 3,187 areas lie in one).
The card compares the area's cases per 1,000 residents with its neighbourhood,
the other areas within 1 km, its settlement, the areas of its socio-economic
cluster and the country (`compare`), ranks it in its settlement, the country
and its neighbourhood, compares each offence group with the neighbourhood,
settlement and country, and gives a `trend` from 2023. Areas under 300
residents get no rate; areas with no cases count as zero where their
settlement is in the file. About 15% of cases carry no area: they count in
`cases_total` only. 2021 and 2022 are left out: those files hold about half
the cases (Tel Aviv 20,220 and 17,345 rows against 36,573 in 2023), a change
in what is published.

### Indexes it needs

`ensure_source_indexes()` (stage `source_indexes`, opt-in) now also covers the
deal register:

| index | why |
|---|---|
| `…_gush_chelka_idx (gush, chelka)` | the per-property lookup |
| `…_settlement_idx (settlement, DEAL_SORT_KEY)` | the browse, keyed on the **name**: 674,340 rows (17.5%) carry an empty `settlement_code` and only 2,171 lack a name |
| `…_date_idx (DEAL_SORT_KEY)` | date ranges and ordering across the whole register |

They are named after the discovered table rather than declared statically, for
the same reason the table is. The first already exists in production; run the
stage to create the other two.

## The MCP resource (`/nadlan/mcp`)

Added 2026-09-20. A protected resource of its own on the shared authorization
server, beside `/data/mcp`, `/elections/mcp` and the rest — one login, one
`api_users` row (created on the first Google sign-in), one usage log.

**Why not a corner of the generic SQL MCP.** Answering "what is at גוש 6319
חלקה 225" from a SQL console means knowing four things that are not visible in
the schema, each of which returns a plausible wrong answer to a caller who was
not told:

* gush/parcel pairs are ambiguous 0.63% of the time;
* address→parcel is point-in-polygon, not a string join;
* the statistical area is a spatial lookup, and its socio-economic index is
  published on a **different** division;
* the deal register carries no gush suffix.

So the knowledge is the product. `SERVER_INSTRUCTIONS` states all four as rules
the caller must apply before presenting an answer, and every tool result carries
`match.confidence` and the measured `caveats` rather than leaving them to be
remembered.

| tool | answers |
|---|---|
| `lookup_property` | any identifier in (gush+helka / city+street+number / zip / lat+lon / free text `q`), everything else out |
| `parcel_deals` | that parcel's full deal history, paged, optionally one תת-חלקה |
| `suggest_streets` | the official spelling, which is what an address lookup that returned nothing usually needs |
| `parcel_geometry` | the polygon as GeoJSON |
| `coverage_stats` | the counters and the real coverage percentages |

The tools call the same functions as the REST API and the page, so the three
surfaces cannot disagree about one property. `_caveats()` imports the REST
router's list rather than keeping a second copy, which would drift the first
time one is corrected.

## The deal register itself

The two tabs that were not lookups — the nadlan.gov.il gap report and the quiz
built on it — moved to a project of their own at `/projects/deals` on
2026-09-20, together with a browse over the whole register. See
[docs/deals.md](deals.md).

## The address spine is a published dataset (2026-09-20)

`over_re_addresses` used to exist only as a console table: queryable at `/data`,
but with no page, no version history, no download and nothing archiving it over
time. It is now a tracked dataset in its own right — slug `over-re-addresses`,
one CSV resource per version in R2.

### Both grids, and where each point came from

Three columns landed on the table first, and they are the reason publishing it
is worth anything:

| column | what it is |
|---|---|
| `itm_x`, `itm_y` | רשת ישראל, EPSG:6991. `GENERATED ALWAYS AS (ST_X\|ST_Y(ST_Transform(point, 6991))) STORED` |
| `point_source` | `address_register` or `govmap` — written by whichever code set the point |

The ITM was always in the data and was being thrown away: the official register
publishes X/Y in Israeli TM, `build_addresses` converts it to WGS84 to store
`point`, and every consumer that wanted the grid the country actually uses had
to convert it back on each export. The round trip is lossless — for
לויד ג'ורג' 4 ירושלים the stored point returns 221117.92 / 630263.29 against the
register's raw 221117.92502654 / 630263.2939939, i.e. within a centimetre.

`point_source` cannot be reconstructed after the fact: `over_re_geocode` is
`permission denied` for the console role, so a reader joining the two tables
cannot tell the two kinds of point apart. It matters because they differ by more
than an order of magnitude. Measured against the register's raw X/Y on 45,863
addresses: **87.2% agree within 10 cm, 9.4% within 5 m, 3.0% are 5–50 m out, and
0.38% (175) are over 50 m, the worst at 5.5 km.** A confident wrong point lands
inside somebody else's parcel and nothing downstream notices — which is exactly
why the column is published next to the coordinate.

Current split, from production: **357,689 `address_register` (79.2%) /
93,978 `govmap` (20.8%)** of 451,667 points, over 617,876 addresses. That split
is also why the dataset is filed under גרסאות לעם as a processed product and not
under GovMap: four fifths of it is the state's own register.

### The gate: a version is decided by counts, never by a schedule

The table passes through states that look finished and are not, and both would
publish a version that is quietly, plausibly wrong:

* `addresses` TRUNCATEs the spine and rebuilds from the two source files alone —
  **357,679 points against 451,667** once the geocoded ones are folded back.
* `pip` links only the points that exist when it runs, and
  `merge_into_addresses` runs on its own 15-minute tick independent of the
  build. So "after pip" is not sufficient either: a build finishing pip before
  the next merge tick leaves 357,679 points *and* links for only those.

Every stage reports `ok` in both cases. What separates them from a finished
corpus is the row count, so `address_dataset.gate()` reads counts and refuses
below 98% of the previous version's points or parcel links.

**A refusal is never silent, and that is deliberate.** A bare high-water mark
has no way down: a legitimate permanent shrink — a locality dropped from the
address list, a dedupe, a source correction — would freeze the dataset for good,
and a silent freeze is indistinguishable from "nothing has changed since the
last version". That is [the mevaker failure](WEEKLY_HEALTH_CHECK.md) wearing
different clothes. So each refusal is written to `last_error`, and three in a row
raise `import_warning`, which the dataset page shows to readers. A human then
decides whether the corpus really shrank and passes `force`.

### Running it

The scheduler asks every 6 hours (`address_dataset_snapshot`); the interval is
not a publish schedule, because the gate answers "not yet" for most of them.

```
GET  /api/admin/nadlan/dataset/state       → counts, previous counts, `blocked`
POST /api/admin/nadlan/dataset/snapshot    → publish now
POST /api/admin/nadlan/dataset/snapshot?force=true   → override the gate
```

`state` returns the refusal without performing it, so a panel can show the
reason rather than offering a button that silently does nothing.


## The extended address gazetteer (2026-12-30)

A second dataset beside the spine: slug `over-address-gazetteer`, table
`over_address_gazetteer`, built by `app/services/address_extended.py`. It is
marked "מידע מעובד" on the home card and on its page. `over-re-addresses` is
only read: its file, columns, schedule and versions are unchanged.

It parallels the Survey of Israel gazetteer (`odata.gaztir_41720377`): the
shared columns keep its names and its text type (`GushNum`, `ParcelNum`,
`SettlmentID`, `StreetCode` …), so the two join directly. The gazetteer stops at
the street; here a row is an address, so a parcel with five addresses has five.

* **A view, not a table.** Only rows with a street and a house number. Two small
  side tables, refreshed by the job, hold the postal codes that cover a whole
  locality or street (`over_address_zip_areas`) and the doorways listed under
  two street names (`over_address_twins`).
* **What is inferred, and what is not.** `Zip7` is the address's own, or the one
  code the postal file gives the whole locality (`ZipLevel` says which). It is
  never copied from a neighbour: of 51,857 parcels with several doors, 113 share
  one. The `0000000` placeholder is blank. `Location Symbol` in the locality file
  is zero-padded on part of its rows; comparing it as text loses 174 localities.
* **Certainty.** `PointKind` separates an address from a parcel centroid;
  `MatchConfidence` is `medium` where the parcel came from a point found by
  GovMap's free-text search.
* **Versions.** Nightly at 04:40, published only when the SHA-256 of the CSV
  changed and the spine's own shrink gate agrees. CSV with every row, GeoPackage
  with the located ones (`gpkg_points.py`, standard library only).
* **By hand.** `POST /api/admin/nadlan/gazetteer/snapshot` (`force=true` skips
  the gate).

Measured on 2026-12-30: 846,460 addresses; 745,671 with a point (23,227 of them
parcel centroids); 725,254 with a parcel; 616,088 with a ZIP7 (163,104 of them
locality-wide).

## Information cubes: everything else known about one parcel

The envelope says what a property IS. `app/services/nadlan_layers.py` adds what
is known ABOUT its ground, as **cubes** that load only when opened, one parcel
at a time. There are about twenty of them, and a lookup can return 200 parcels,
so none of them rides the envelope.

```
GET /api/nadlan/layers                       the registry + availability here
GET /api/nadlan/parcel/{g}/{h}/layers        same, with a hit count per cube
GET /api/nadlan/parcel/{g}/{h}/layer/{id}    one cube (?year= for crime)
```

### Crosswalk layers by bbox (רמ"י תב"ע: `taba_plots`, `taba_bounds`)

```
GET /api/nadlan/layer/{cube_id}/features?bbox=minLon,minLat,maxLon,maxLat&limit=2000&offset=0
GET /api/nadlan/layer/{cube_id}/tiles/{z}/{x}/{y}.mvt   MVT, source layer f; taba_plots only, z>=12, <=4000 largest per tile
```

A GeoJSON FeatureCollection in WGS84 (lon, lat) for the national layers too big
to mirror. `cube_id` is any cube of the registry that has a finished crosswalk
(`taba_plots` = מגרשי תב"ע, GovMap 11; `taba_bounds` = גבולות, GovMap 357).
`limit` 1–2000 (default 500), `offset` pages.

* Paging: `more` and `exceededTransferLimit` say the same thing (another page
  exists, continue with `offset += limit`); `numberReturned` counts this page.
* Only features that touch a registered parcel are kept (`taba_plots`: 642,517
  of the source's 1,092,211), so this is the layer as the property index sees it,
  not the whole national layer. Vacant land outside any parcel is absent.
* Properties are the source's own columns, as text, captioned in `labels`.
  `taba_plots`: `migrash` (מספר מגרש, text such as "2131" or "צ-7"), `mig_id`,
  `kodyeud` + `targumyeud` (ייעוד, code and name), `kvuz_trg`, `tochnit` (the
  plan number as text, e.g. "תא/58"), `mishasava` (מספר הסבה), `sugtochnit`,
  `kodishuv`, `retzefdate`.
* `area_m2` is measured on the outline in ITM (EPSG:2039), not copied from the
  source: the source's own `shape_area` is dropped when the layer is built.
* There is NO field named `planId`. `mishasava` is a candidate (one value per
  plan number in a 20,000-feature sample) but it is not confirmed to be רמ"י's
  plan id.

Per parcel: `GET /api/nadlan/parcel/{g}/{h}/layer/taba_plots` (up to 25 plots).

Two grains:

* **spatial**: a GovMap layer mirrored into `idx` with a PostGIS `geom`. The
  parcel centroid is tested for being *inside* the layer's polygons (`radius_m =
  0`), or the layer's features *within* `radius_m` are listed, nearest first.
  This covers תב"ע plots and boundaries (רמ"י 11/357, משהב"ש 336), municipal
  land-use layers, urban renewal compounds, every רמ"י layer (tenders, plans for
  marketing, plans in preparation, master plans, surveys, regions, assessment
  appeals), airport and traffic noise, soil-test zones, declared antiquities,
  preservation lists and school shelters. The table is found by the dataset-id
  suffix `index_mirror.table_name` gives it, never by a hardcoded name. Columns
  are all published columns minus GIS bookkeeping, labelled from
  `over_column_aliases`.
* **stat_area**: the police crime register (`append_crime_records_data_*`,
  one table per year, found by column signature). Its `StatisticAreaKod` is the
  national 8-digit code (`62000113` = area 113 of בת ים), the same value as the
  א"ס block's `yishuv_stat`, so it joins by equality. Area, settlement and
  country are counted from ONE scan of the year's table and shown per 1,000
  residents, with the raw counts kept beside the rates.

The hit counts on closed cubes come from one `UNION ALL` of GiST bbox probes, so
the page can show "3" without reading a single attribute.

* **gush_helka** (added 2026-11-03): the רמ"י tenders register, which lists per
  lot every גוש/חלקה it was marketed on. `rmi_tender_lots` joins on the numbers
  by equality — a polygon exists for ~1% of the 51k lots — and reports the
  numbers are as marketed (a quarter were re-parcelled since). See
  [docs/michrazim.md](michrazim.md).

**Where a layer is found.** `idx` first, then `public.append_*` — both carry a
`geom` with a GiST index. The national רצף layers (רצף מגרשי תב"ע: 1,092,211
plots) are too large for the idx mirror's size gate, so the archive table can be
their only geometry. An archive table keeps every version of a row, so it is
read with `last_seen IS NULL` (current rows only), and identical features are
collapsed.

**Links.** A field whose value is a URL opens it. מבא"ת addresses a plan by its
*internal* id (`mavat.iplan.gov.il/SV4/1/{id}/310`), never by the public plan
number, so a plan link is built only from a field named as that id (`pl_id`,
`mavat_code`, …) holding a 10-digit value — no link rather than a guessed one.

Planning cubes since the first cut: מבא"ת's own blue lines (lay 203, 37,708
plans), משהב"ש plots (335), municipal plan boundaries and plots, every
planning-area layer, מחיר מפוקח plots (200558), and a קדסטר ושיפוט group —
cadastre processes (240040), תצ"ר (81), jurisdiction (212192), village lands
(187).

### Layers too large for the idx mirror: the crosswalk

Checked on production 2026-10-27: 24 of 32 cubes are answerable, and the 8
that are not are exactly the national planning layers — מבא"ת's blue lines,
both רצף layers, משהב"ש plots, מחיר מפוקח, cadastre processes, traffic noise.
None of them has a table anywhere (idx or public): the mirror's size gate
(`index_mirror_max_csv_mb`, 100 MB) keeps them out, and it cannot be raised on
a container that peaks at 7.7 of its 8 GB.

`app/services/nadlan_layer_links.py` answers them without storing the layer:

* The version's index CSV is read as a **stream** from R2 (never downloaded),
  in batches bounded by rows and bytes.
* Each batch is COPYed into a temp table, and Postgres matches it against the
  1.1 M parcel centroids through their GiST index (containment, or the cube's
  radius).
* Only features that touch a parcel are kept, in `over_re_layer_features`:
  their attributes (no geometry) and the **array** of parcels they touch, with a
  GIN index. A row per (parcel, plan) pair was the first design and did not
  survive measurement — a city-wide plan covers tens of thousands of parcels,
  and 11,000 synthetic plans already made 10 M pairs.
* A layer published without the index CSV — רצף מגרשי תב"ע (1.09 M plots, a
  627 MB GeoParquet) and משהב"ש plots — is read from its **GeoParquet** instead,
  one row group (2,000 rows) at a time over ranged GETs (`R2RangeFile`), so the
  file is neither downloaded nor held; the geometry arrives as WKB and its CRS
  comes from the file's `geo` metadata. משהב"ש plots has a GeoParquet only in
  version 2, so that is the version built (the lookup goes back five versions).
* Builds write a new `generation` and flip `over_re_layer_link_state` only when
  done; a failed build leaves readers on the previous one.

The cubes use a layer's own table when it has one and the crosswalk otherwise.
What is lost: the plan's outline cannot be drawn, because no geometry is kept.

```bash
# one layer, or several in order (stops at the first failure)
curl -X POST 'https://www.over.org.il/api/admin/nadlan/layer-links/build?dataset_id=b105ae22-a6f5-4cd0-b37e-c63dc5da40c3' -H "Authorization: Bearer $TOKEN"
curl 'https://www.over.org.il/api/admin/nadlan/layer-links/state' -H "Authorization: Bearer $TOKEN"
```

The scheduler builds them on its own too, so no admin token is needed: every
hour the `nadlan_layer_links` job makes the first build of the next layer listed
in `NADLAN_LAYER_LINKS_AUTOBUILD` (comma-separated dataset ids, in order; the
default lists all eight, רצף מגרשי תב"ע last), one per tick. A failed layer stops the list — it is not
retried, and the layers after it wait — a layer with neither an index CSV
nor a GeoParquet is passed over, and a build a restart cut short is
started over. The build logs a progress line every 20 batches and its summary
(time, counts, `table_bytes`) at the end, so the runtime log is enough to
measure it. מבא"ת, the first, took 85 s for 37,708 plans: 28,858 touch a
parcel centroid, 4.6 M links, 149 MB on disk. The same job rebuilds a built layer when a newer version lands. The integration tests run against a real
PostGIS when `NADLAN_PG_TEST_URL` names a throwaway database.

**Not yet verified against production.** The registry was built from the OVER
catalog. This session could not reach the SQL console, so two things should be
checked on a live parcel: that each layer's `idx` table has a `geom` (a layer
without one reports `available: false`), and that police area codes match the
2022 division (if they follow 2011, the area count is 0 and the cube says so in
its notes).

## 3D models of the buildings (`building_models`)

Every property carries the models of the buildings that stand on it
(`/projects/models`, `docs/building-models-api.md`): name, building file, year, `share`
(the part of the building inside this parcel), links to the page, the API and the
GeoJSON file, and `plans`, every permit plan file with its `download_url`. `[]` means
there are none, null that they were not asked for or could not be read. The outlines
are not in the envelope: `GET /api/nadlan/parcel/{gush}/{helka}/models?floors=true`,
or `api_url`. A point lookup marks the building under the point `at_point`, puts it
first, and repeats it at the top level of the answer (`building_models`), which is how
a building on land with no registered parcel is still found.
