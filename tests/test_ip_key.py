"""Per-IP counters key an IPv6 client by its /64 (app/ip_key.py), and the
site-wide request ceiling evicts least-recently-used keys instead of clearing
everyone's counts when it is full (app/api_request_budget.py)."""
import os

os.environ.setdefault("JWT_SECRET_KEY", "test")

from types import SimpleNamespace

from app import api_request_budget as b
from app.ip_key import ip_bucket

LIMITS = (1000, 1000, 1000)


def _req(peer, xff=None):
    return SimpleNamespace(headers={"x-forwarded-for": xff} if xff else {},
                           client=SimpleNamespace(host=peer),
                           state=SimpleNamespace())


def test_ip_bucket():
    assert ip_bucket("2a00:1450:4001:81c::200e") == "2a00:1450:4001:81c::/64"
    assert ip_bucket("2a00:1450:4001:81c:ffff:1:2:3") == "2a00:1450:4001:81c::/64"
    assert ip_bucket("2a00:1450:4001:81d::1") == "2a00:1450:4001:81d::/64"
    assert ip_bucket("::ffff:8.8.8.8") == "8.8.8.8"
    assert ip_bucket("8.8.8.8") == "8.8.8.8"
    assert ip_bucket("unknown") == "unknown"
    assert ip_bucket("testclient") == "testclient"


def test_two_addresses_in_one_64_share_every_per_ip_key():
    from app.api_budget_middleware import _budget_bucket
    from app.client_ip import client_ip_key
    from app.rate_limit import rate_limit_key
    from app.sql_concurrency import sql_client_key

    a = _req("10.0.0.1", "2a00:1450:4001:81c::1")
    c = _req("10.0.0.1", "2a00:1450:4001:81c:dead:beef:0:1")
    other = _req("10.0.0.1", "2a00:1450:4001:81d::1")
    for key_of in (client_ip_key, rate_limit_key, sql_client_key,
                   lambda r: _budget_bucket(r, "/api/v1/x")[0]):
        assert key_of(a) == key_of(c) == "2a00:1450:4001:81c::/64"
        assert key_of(other) != key_of(a)


def test_two_addresses_in_one_64_share_a_request_budget(monkeypatch):
    from app.rate_limit import rate_limit_key
    b.reset()
    k1 = rate_limit_key(_req("10.0.0.1", "2a00:1450:4001:81c::1"))
    k2 = rate_limit_key(_req("10.0.0.1", "2a00:1450:4001:81c::2"))
    limits = (3, 100, 100)
    assert b.take(k1, limits, now=0) is None
    assert b.take(k2, limits, now=1) is None
    assert b.take(k1, limits, now=2) is None
    assert b.take(k2, limits, now=3) is not None   # the /64's minute is full


def test_full_table_evicts_old_keys_but_keeps_a_recent_one(monkeypatch):
    monkeypatch.setattr(b, "_MAX_KEYS", 100)
    b.reset()
    for _ in range(5):
        assert b.take("8.8.8.8", LIMITS, now=0) is None
    for i in range(99):
        b.take(f"old-{i}", LIMITS, now=1)
    assert b.take("8.8.8.8", LIMITS, now=2) is None    # used again: most recent
    for i in range(150):                                 # a flood of new keys
        b.take(f"new-{i}", LIMITS, now=3)
        b.take("8.8.8.8", LIMITS, now=3) if i % 50 == 0 else None
    assert len(b._counts) <= 100
    assert "old-0" not in b._counts                      # oldest went first
    assert b._counts["8.8.8.8"][0][1] == 9               # its count survived
    b.reset()


def test_full_table_is_never_cleared_wholesale(monkeypatch):
    monkeypatch.setattr(b, "_MAX_KEYS", 10)
    b.reset()
    limits = (2, 100, 100)
    b.take("victim", limits, now=0)
    b.take("victim", limits, now=0)
    for i in range(8):
        b.take(f"x{i}", limits, now=0)
    b.take("victim", limits, now=0)  # refused, but counts as recent use
    b.take("x-final", limits, now=0)  # table full: evicts x0, not victim
    assert b.take("victim", limits, now=1) is not None  # still over its limit
    b.reset()
