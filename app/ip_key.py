"""One bucket key per client address, for every per-IP counter.

An IPv6 end user is normally handed a whole /64 (often far more), so keying a
counter by the full /128 lets one subscriber mint 2^64 fresh buckets — a new
rate limit, request ceiling, byte budget and set of SQL slots per address. Every
per-IP key is therefore built here: an IPv6 address counts as its /64, an
IPv4-mapped IPv6 address as the IPv4 address it carries, IPv4 as itself.
Anything that is not an IP (``"unknown"``, a test client name) is kept as is.

Only the KEY is coarsened. Where the address itself matters (the Looker
connector's Google-range check, logs) use the full ``get_client_ip``.
"""
from __future__ import annotations

import ipaddress

IPV6_PREFIX = 64


def ip_bucket(ip: str) -> str:
    """The counter key for client address ``ip``."""
    try:
        addr = ipaddress.ip_address((ip or "").strip())
    except ValueError:
        return ip
    if addr.version == 6:
        if addr.ipv4_mapped is not None:
            return str(addr.ipv4_mapped)
        return str(ipaddress.IPv6Network((addr, IPV6_PREFIX), strict=False))
    return str(addr)
