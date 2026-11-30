# שאלות לעם — API and MCP

The cross-source deep search behind `/projects/questions`. One free-text query,
fanned out to every corpus OVER reaches, one column of results per source.

Code:

| Piece | File |
|---|---|
| Source registry (ids, filters, normalizers) | `app/services/deep_search_sources.py` |
| Fan-out engine (local / remote transport, timeouts) | `app/services/deep_search.py` |
| Query operators and highlighting | `app/services/deep_search_query.py` |
| Filter resolution and validation | `app/services/deep_search_filters.py` |
| Public API + the shared `catalog()` / `run_search()` core | `app/api/deep_search.py` |
| MCP server `/questions/mcp` | `app/mcp/questions_server.py`, `app/mcp/questions_routes.py` |
| Page | `frontend/src/pages/QuestionsPage.tsx`, `frontend/src/components/DeepSearchResults.tsx` |

The page, the API and the MCP all go through `run_search()`, so they validate
and answer identically.

## `GET /api/deep-search/sources`

Every active source: `id`, `name`, `color`, `attribution`, `server`, `local`,
`public`, `external`, `configured`, `hint`, `native_operators`, and `filters`.

Each filter:

```json
{"id": "date_from", "label": "מתאריך", "type": "date", "format": "YYYY-MM-DD",
 "param": "f_date_from", "scoped_param": "f_mevaker.date_from"}
```

Select filters also carry `options` (`[{value, label}]`) and `strict`: `true`
means only a listed value is accepted. The מידע לעם `organization` filter is
`strict: false`, because its list is read live from the catalog and only
suggests values. Free-text filters may carry a `help` line.

The response also has a `usage` block: query syntax, the `limit` default and
maximum, paging, the two filter spellings, highlight markers, `merge`, and what
`total: null` means.

Rate limit: 60/minute per route (`app/rate_limit.py`).

## `GET /api/deep-search/search`

| Param | Meaning |
|---|---|
| `q` | Free text, up to 200 chars. `"phrase"`, `-exclude`, `a OR b` |
| `sources` | Comma-separated source ids; empty means all active sources |
| `limit` | Results per source, 1–50 (default 15) |
| `f_<filter>` | Sent to every chosen source that declares this filter |
| `f_<source>.<filter>` | Sent to that one source only; overrides `f_<filter>` |
| `highlight` | `true` (default) keeps the `«…»` marks around matches; `false` strips them |
| `merge` | `true` adds `merged`: one round-robin list across columns, the page's "לאורך" view. It is not a cross-source relevance ranking |

Why the scoped form exists: filter ids repeat with different meanings.
`dataset` is a registry on `entities`, a report type on `mevaker_reports` and a
dataset on `obudget`. One request naming all three needs
`f_entities.dataset=…&f_obudget.dataset=…`.

**Validation (400, Hebrew message listing what is allowed):**

- the query is blank or too long;
- a source id is unknown;
- a flat filter is declared by none of the chosen sources;
- a scoped filter names a source that was not chosen, or a filter that source
  does not declare;
- a date is not `YYYY-MM-DD` or does not exist;
- a number is not an integer, or a year is outside 1900–2100;
- a strict select value is not in `options`;
- a text value is longer than 100 characters;
- `date_from` is after `date_to`, or `year_from` is after `year_to`.

Before this, an unknown filter was dropped silently, so a typo returned
unfiltered results.

Each column has `id`, `name`, `color`, `attribution`, `server`, `configured`,
`external`, `error`, `total`, `results` and `filters` (what that source
actually received). Each card has `title`, `snippet`, `url`, `date` and
`badges`.

- `error` set: the source did not answer. It does not mean "no results".
- `total: null`: the count was not taken. It is never zero.
- There is no paging. Narrow the query or add filters.

## MCP — `/questions/mcp`

Same OAuth server and `api_users` gate as the other OVER MCP servers. A Google
login self-registers. The service token also works.

| Tool | What it does |
|---|---|
| `list_sources` | The `/sources` payload: every source with its filters, plus `usage`. An optional `source` returns one source |
| `search` | `query`, `sources` (array), `filters`, `limit`, `merge`, `highlight`. Returns the same columns as the API |

How `filters` is read in the MCP:

- a scalar value is flat: `{"date_from": "2020-01-01"}`;
- an object value is scoped to the source named by its key:
  `{"entities": {"dataset": "…"}}`.

Filter ids and source ids never collide (a test pins this), so the shape of
the value decides which is which.

Usage logging:

- each tool call writes one `mcp_usage_events` row under server `questions`
  for the calling user;
- the in-process calls the fan-out makes into the other servers are logged as
  `deep_search`, under the service principal, as before. They are not counted
  a second time under `questions`.
