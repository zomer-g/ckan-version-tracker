"""שאלות לעם — the public API's filter contract and the /questions/mcp server.

No DB and no network: the in-process transport is replaced by a scripted one,
and the TAG-IT / odata catalog enrichment of /sources is stubbed out.

What is pinned here:
  * every filter is discoverable from /sources with its type, format and
    allowed values, plus a usage block (operators, limits, highlight, merge);
  * filters are validated — unknown ids, malformed values and inverted ranges
    are a 400 that says what is allowed, never a silently unfiltered answer;
  * the scoped spelling (f_<source>.<filter>) reaches one source only;
  * highlight=false and merge=true do what the page does;
  * the MCP server exposes the same core through list_sources / search, and
    is listed wherever the other MCP servers are.
"""
import asyncio
import os

os.environ.setdefault("JWT_SECRET_KEY", "test")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://u:p@localhost/x")

import pytest  # noqa: E402
from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from slowapi import _rate_limit_exceeded_handler  # noqa: E402
from slowapi.errors import RateLimitExceeded  # noqa: E402

from app.api import deep_search as api  # noqa: E402
from app.mcp import questions_server as Q  # noqa: E402
from app.rate_limit import limiter  # noqa: E402
from app.services import deep_search, deep_search_filters, deep_search_sources  # noqa: E402
from app.services.deep_search_sources import active_sources, source_by_id  # noqa: E402


def _client() -> TestClient:
    app = FastAPI()
    app.state.limiter = limiter
    app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)
    app.include_router(api.router)
    limiter.reset()
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture(autouse=True)
def _no_enrichment(monkeypatch):
    """/sources normally asks TAG-IT and odata.org.il for live coverage."""
    async def _noop(sources):
        return None
    monkeypatch.setattr(api, "_describe_full_text_sources", _noop)
    monkeypatch.setattr(api, "_list_odata_publishers", _noop)


@pytest.fixture
def stub(monkeypatch):
    calls: list[tuple[str, str, dict]] = []
    payloads: dict = {}

    def _factory(request, source):
        async def call(tool, args):
            calls.append((source.id, tool, args))
            p = payloads.get(tool, {"items": []})
            return p(args) if callable(p) else p
        return call

    monkeypatch.setattr(deep_search, "_local_caller", _factory)
    return {"calls": calls, "payloads": payloads}


def _search(**params):
    return _client().get("/api/deep-search/search", params=params)


# ── discoverability ─────────────────────────────────────────────────────────

def test_sources_publishes_every_filter_with_type_format_and_params():
    body = _client().get("/api/deep-search/sources").json()
    assert {s["id"] for s in body["sources"]} == {s.id for s in active_sources()}
    seen = 0
    for s in body["sources"]:
        assert "native_operators" in s
        for f in s["filters"] or []:
            seen += 1
            assert f["type"] in ("text", "date", "number", "select")
            assert f["format"]
            assert f["param"] == f"f_{f['id']}"
            assert f["scoped_param"] == f"f_{s['id']}.{f['id']}"
            if f["type"] == "select":
                assert f["options"] and isinstance(f["strict"], bool)
    assert seen > 20


def test_sources_carries_a_usage_block():
    usage = _client().get("/api/deep-search/sources").json()["usage"]
    assert usage["query"]["max_chars"] == api.MAX_QUERY_CHARS
    assert usage["limit"]["max"] == deep_search.settings.deep_search_max_limit
    assert usage["highlight"]["markers"] == ["«", "»"]
    assert {"flat", "scoped", "validation"} <= set(usage["filters"])
    assert "paging" in usage and "merge" in usage and "total" in usage


def test_filter_ids_and_source_ids_never_collide():
    # The MCP tells flat from scoped filters by the value's shape; this keeps
    # the key itself from ever being ambiguous too.
    fids = {f.id for s in deep_search_sources.SOURCES for f in s.filters}
    sids = {s.id for s in deep_search_sources.SOURCES}
    assert not fids & sids


# ── validation ──────────────────────────────────────────────────────────────

@pytest.mark.parametrize("params,needle", [
    ({"sources": "protocols", "f_date_from": "01/02/2020"}, "YYYY-MM-DD"),
    ({"sources": "protocols", "f_date_from": "2020-02-31"}, "date_from"),
    ({"sources": "cbs", "f_year_from": "abc"}, "year_from"),
    ({"sources": "cbs", "f_year_from": "1066"}, "1900"),
    ({"sources": "cbs", "f_year_from": "2020", "f_year_to": "2010"}, "year_to"),
    ({"sources": "protocols", "f_date_from": "2021-01-01", "f_date_to": "2020-01-01"}, "date_to"),
    ({"sources": "datasets", "f_source_type": "excel"}, "ckan"),
    ({"sources": "datasets", "f_tag": "x" * 101}, "100"),
    ({"sources": "datasets", "f_date_form": "2020-01-01"}, "source_type"),
    ({"sources": "datasets", "f_cbs.year_from": "2020"}, "cbs"),
    ({"sources": "datasets", "f_datasets.nope": "1"}, "nope"),
    ({"sources": "datasets,nope"}, "nope"),
])
def test_bad_requests_are_a_400_that_says_what_is_allowed(stub, params, needle):
    r = _search(q="x", **params)
    assert r.status_code == 400, r.text
    assert needle in r.json()["detail"]
    assert stub["calls"] == []


def test_a_non_strict_select_accepts_a_value_off_the_list(stub):
    r = _search(q="x", sources="odata", f_organization="some-new-org")
    assert r.status_code == 200
    assert stub["calls"][-1][2]["organization"] == "some-new-org"
    assert source_by_id("odata").filters[0].strict is False


def test_values_are_normalised_before_they_reach_the_tool(stub):
    _search(q="x", sources="protocols", f_knesset_num="25", f_date_from="2020-01-01")
    _, _, args = stub["calls"][-1]
    assert args["knesset_num"] == 25 and args["date_from"] == "2020-01-01"


# ── flat vs scoped ──────────────────────────────────────────────────────────

def test_a_flat_filter_reaches_only_the_sources_that_declare_it(stub):
    stub["payloads"]["list_tables"] = {"tables": []}
    r = _search(q="x", sources="datasets,tables,cbs", f_source_type="ckan")
    assert r.status_code == 200
    by_source = {sid: args for sid, _, args in stub["calls"]}
    assert by_source["datasets"]["source_type"] == "ckan"
    assert by_source["tables"]["source_type"] == "ckan"
    assert "source_type" not in by_source["cbs"]
    cols = {c["id"]: c for c in r.json()["sources"]}
    assert cols["datasets"]["filters"] == {"source_type": "ckan"}
    assert cols["cbs"]["filters"] == {}


def test_a_scoped_filter_reaches_one_source_and_beats_the_flat_one(stub):
    stub["payloads"]["list_tables"] = {"tables": []}
    params = {"q": "x", "sources": "datasets,tables", "f_source_type": "ckan",
              "f_tables.source_type": "govmap"}
    _search(**params)
    by_source = {sid: args for sid, _, args in stub["calls"]}
    assert by_source["datasets"]["source_type"] == "ckan"
    assert by_source["tables"]["source_type"] == "govmap"


def test_the_shared_dataset_id_resolves_per_source():
    # `dataset` means a registry on entities and a report type on
    # mevaker_reports; only the scoped spelling can say both in one request.
    ent, mev = source_by_id("entities"), source_by_id("mevaker_reports")
    ent_v = next(o["value"] for o in ent.filters[0].options if o["value"])
    mev_v = next(o["value"] for o in mev.filters[0].options if o["value"])
    out = deep_search_filters.resolve(
        [ent, mev], {}, {"entities": {"dataset": ent_v}, "mevaker_reports": {"dataset": mev_v}})
    assert out == {"entities": {"dataset": ent_v}, "mevaker_reports": {"dataset": mev_v}}
    # The flat spelling validates against EVERY declaring source, so a value
    # that is only one source's is refused rather than misapplied.
    with pytest.raises(deep_search_filters.FilterError):
        deep_search_filters.resolve([ent, mev], {"dataset": ent_v}, {})


# ── highlight / merge / column shape ───────────────────────────────────────

def _items(n, word="מכרז"):
    return {"items": [{"title": f"{word} {i}", "description": f"על ה{word} מספר {i}"}
                      for i in range(n)], "total": n}


def test_highlight_false_strips_the_markers(stub):
    stub["payloads"]["search_datasets"] = _items(2)
    marked = _search(q="מכרז", sources="datasets").json()["sources"][0]["results"]
    assert any("«" in (c["title"] + c["snippet"]) for c in marked)
    plain = _search(q="מכרז", sources="datasets", highlight="false").json()
    for c in plain["sources"][0]["results"]:
        assert "«" not in c["title"] + c["snippet"] and "»" not in c["title"] + c["snippet"]


def test_merge_interleaves_round_robin_in_request_order():
    cols = [{"id": "a", "results": [{"title": "a1"}, {"title": "a2"}, {"title": "a3"}]},
            {"id": "b", "results": [{"title": "b1"}]}]
    merged = api.merge_interleaved(cols)
    assert [(m["source"], m["title"]) for m in merged] == [
        ("a", "a1"), ("b", "b1"), ("a", "a2"), ("a", "a3")]


def test_merge_is_returned_only_when_asked(stub):
    stub["payloads"]["search_datasets"] = _items(2)
    assert "merged" not in _search(q="מכרז", sources="datasets").json()
    body = _search(q="מכרז", sources="datasets", merge="true").json()
    assert [m["source"] for m in body["merged"]] == ["datasets", "datasets"]


def test_columns_say_whether_the_source_is_external(stub):
    body = _search(q="x", sources="datasets,odata").json()
    ext = {c["id"]: c["external"] for c in body["sources"]}
    assert ext == {"datasets": False, "odata": True}


# ── MCP server ──────────────────────────────────────────────────────────────

class _Req:
    headers = {"host": "over.org.il"}


class _User:
    id = None
    client_id = None


def _tool(name, args=None):
    return asyncio.run(Q._IMPL[name](_Req(), None, None, args or {}))


def test_every_declared_tool_is_implemented_and_described():
    assert {t["name"] for t in Q.TOOLS} == set(Q._IMPL) == {"list_sources", "search"}
    for t in Q.TOOLS:
        assert t["inputSchema"]["type"] == "object" and t["description"].strip()


def test_the_search_description_names_every_source_and_its_filters():
    desc = next(t for t in Q.TOOLS if t["name"] == "search")["description"]
    for s in active_sources():
        assert s.id in desc
        for f in s.filters:
            assert f.id in desc


def test_initialize_and_tools_list():
    async def go():
        init = await Q.handle_message(_Req(), None, _User(), None, {
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": "2025-06-18"}})
        listed = await Q.handle_message(_Req(), None, _User(), None,
                                        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
        note = await Q.handle_message(_Req(), None, _User(), None,
                                      {"jsonrpc": "2.0", "method": "notifications/initialized"})
        bad = await Q.handle_message(_Req(), None, _User(), None,
                                     {"jsonrpc": "2.0", "id": 3, "method": "nope"})
        return init, listed, note, bad
    init, listed, note, bad = asyncio.run(go())
    assert init["result"]["serverInfo"]["name"] == "over-questions-mcp"
    assert "list_sources" in init["result"]["instructions"]
    assert {t["name"] for t in listed["result"]["tools"]} == set(Q._IMPL)
    assert note is None
    assert bad["error"]["code"] == -32601


def test_list_sources_returns_the_catalog_and_can_narrow_to_one():
    data, n = _tool("list_sources")
    assert n == len(active_sources()) and "usage" in data
    one, n1 = _tool("list_sources", {"source": "engagements"})
    assert n1 == 1 and one["sources"][0]["id"] == "engagements"
    with pytest.raises(ValueError, match="engagements"):
        _tool("list_sources", {"source": "nope"})


def test_search_tool_takes_flat_and_scoped_filters(stub):
    stub["payloads"]["list_tables"] = {"tables": []}
    data, _ = _tool("search", {
        "query": "x", "sources": ["datasets", "tables"],
        "filters": {"source_type": "ckan", "tables": {"source_type": "govmap"}},
        "limit": 5, "merge": True})
    by_source = {sid: args for sid, _, args in stub["calls"]}
    assert by_source["datasets"]["source_type"] == "ckan"
    assert by_source["tables"]["source_type"] == "govmap"
    assert by_source["datasets"]["limit"] == 5
    assert "merged" in data and data["limit"] == 5


def test_search_tool_accepts_a_boolean_for_a_one_value_select(stub):
    stub["payloads"]["search_engagements"] = {"items": []}
    _tool("search", {"query": "x", "sources": ["engagements"],
                     "filters": {"exempt": True, "year_from": 2024}})
    _, _, args = stub["calls"][-1]
    assert args["exempt"] is True and args["year_from"] == 2024


@pytest.mark.parametrize("args,needle", [
    ({"query": ""}, "חסר"),
    ({"query": "x", "sources": ["nope"]}, "nope"),
    ({"query": "x", "sources": ["cbs"], "filters": {"year_from": "abc"}}, "year_from"),
    ({"query": "x", "sources": ["cbs"], "filters": {"year_from": [2020]}}, "year_from"),
    ({"query": "x", "sources": ["cbs"], "filters": "year_from=2020"}, "filters"),
])
def test_search_tool_errors_are_messages_not_crashes(stub, monkeypatch, args, needle):
    logged = []

    async def _log(**kw):
        logged.append(kw)
    monkeypatch.setattr(Q, "log_usage", _log)
    res = asyncio.run(Q._run_tool(_Req(), None, _User(), "s1", "search", args))
    assert res["isError"] is True
    assert needle in res["content"][0]["text"]
    assert logged[-1]["status"] == "error" and logged[-1]["tool_name"] == "search"
    assert stub["calls"] == []


def test_a_successful_call_logs_one_row_with_the_result_count(stub, monkeypatch):
    stub["payloads"]["search_datasets"] = _items(3)
    logged = []

    async def _log(**kw):
        logged.append(kw)
    monkeypatch.setattr(Q, "log_usage", _log)
    res = asyncio.run(Q._run_tool(_Req(), None, _User(), "s1", "search",
                                  {"query": "מכרז", "sources": ["datasets"]}))
    assert "isError" not in res
    assert len(logged) == 1 and logged[0]["result_count"] == 3


def test_the_mcp_honours_the_kill_switch(monkeypatch):
    monkeypatch.setattr(Q.settings, "deep_search_enabled", False)
    with pytest.raises(ValueError):
        _tool("search", {"query": "x"})


def test_inner_gateway_calls_are_not_counted_as_questions_traffic(monkeypatch):
    """The fan-out's own usage rows must stay `deep_search`, even when the
    outer request was stamped `questions` by the MCP's authenticate()."""
    import sys
    import types

    from app import database
    from app.mcp import usage

    fake = types.ModuleType("fake_srv")

    async def _impl(request, db, user, args):
        return {"items": []}, 0
    fake._IMPL = {"search_datasets": _impl}
    sys.modules["fake_srv"] = fake
    monkeypatch.setitem(deep_search.LOCAL_MODULES, "over", "fake_srv")

    class _S:
        async def __aenter__(self):
            return None

        async def __aexit__(self, *a):
            return False
    monkeypatch.setattr(database, "async_session", lambda: _S())

    seen = []

    async def _log(**kw):
        seen.append(usage.current_server.get())
    monkeypatch.setattr(usage, "log_usage", _log)

    async def go():
        usage.current_server.set("questions")
        call = deep_search._local_caller(None, source_by_id("datasets"))
        await call("search_datasets", {})
        return usage.current_server.get()

    after = asyncio.run(go())
    assert seen == [None]           # → log_usage falls back to "deep_search"
    assert after == "questions"     # and the outer stamp is restored


# ── listed wherever the other MCP servers are ──────────────────────────────

def test_questions_mcp_is_registered_like_its_siblings():
    from app.mcp import config, routes
    from app.mcp.questions_routes import questions_mcp_router
    from app.mcp.usage import server_from_path
    from app.services import api_access_log

    assert config.QUESTIONS_MCP_PREFIX == "/questions/mcp"
    assert config.QUESTIONS_MCP_PREFIX in routes._MCP_PREFIXES
    assert routes._is_mcp_path("/questions/mcp")
    assert routes._is_mcp_path("/.well-known/oauth-protected-resource/questions/mcp")
    assert "/questions/mcp" in api_access_log.MCP_PREFIXES
    assert server_from_path("/questions/mcp") == "questions"
    assert {r.path for r in questions_mcp_router.routes} >= {
        "/questions/mcp", "/questions/mcp/.well-known/oauth-protected-resource"}


def test_frontend_lists_the_server():
    root = os.path.join(os.path.dirname(__file__), "..", "frontend", "src")
    api_page = open(os.path.join(root, "pages", "ApiPage.tsx"), encoding="utf-8").read()
    panel = open(os.path.join(root, "components", "McpUsersPanel.tsx"), encoding="utf-8").read()
    assert 'path: "/questions/mcp"' in api_page
    assert "questions:" in panel
