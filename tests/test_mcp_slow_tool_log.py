"""A slow MCP tool call leaves a line in the runtime log saying which tool it was."""
import logging

from app.mcp import usage


def test_a_slow_call_is_logged_with_its_tool_and_params(caplog):
    token = usage.current_server.set("deals")
    try:
        with caplog.at_level(logging.INFO, logger="app.mcp.usage"):
            usage._log_if_slow("price_series", {"settlement": "חיפה"}, 4200, "ok")
            usage._log_if_slow("search_deals", {"gush": "1"}, 150, "ok")
    finally:
        usage.current_server.reset(token)
    lines = [r.getMessage() for r in caplog.records]
    assert len(lines) == 1
    assert "server=deals tool=price_series ms=4200" in lines[0] and "חיפה" in lines[0]


def test_long_params_are_cut(caplog):
    with caplog.at_level(logging.INFO, logger="app.mcp.usage"):
        usage._log_if_slow("x", {"q": "a" * 1000}, 9000, "error")
    assert len(caplog.records[0].getMessage()) < 450
