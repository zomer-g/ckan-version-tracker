"""Road levels read from plans: the file, the statements and the catalogue wiring (no database)."""
import asyncio
import json

import pytest

from app.services import layer_licences, road_plans as R


def test_the_file_is_sound():
    rows = R.rows()
    assert len(rows) > 50 and {r[0] for r in rows} == {
        "101-0186346", "352-0243907", "304-0098590", "102-0557025", "605-0927764", "תתל/33", "תתל/16", "תתל/108", "2004/0659", "00541440"}
    axes = {}
    for r in rows:
        axes.setdefault((r[0], r[5]), []).append((r[7], r[8]))
    for q in axes.values():             # no road of these plans is steeper than 10%
        assert all(abs(b[1] - a[1]) <= .1 * (b[0] - a[0]) for a, b in zip(sorted(q), sorted(q)[1:]))


def test_a_bad_row_is_refused():
    f = json.loads(R.FILE.read_text(encoding="utf-8"))["features"][0]
    for change in ({"height": 9000}, {"url": "https://example.com/"}, {"road": ""}):
        bad = {**f, "properties": {**f["properties"], **change}}
        with pytest.raises(ValueError):
            R.rows(json.dumps({"features": [bad]}).encode())
    with pytest.raises(ValueError):
        R.rows(json.dumps({"features": [f, f]}).encode())


class Conn:
    def __init__(self, mark=None):
        self.mark, self.sql, self.data = mark, [], None

    async def fetchval(self, *_):
        return self.mark

    async def execute(self, s):
        self.sql.append(s)
        if s.startswith("COMMENT"):
            self.mark = s.split("'")[1]

    async def executemany(self, s, data):
        self.sql.append(s)
        self.data = data

    def transaction(self):
        class T:
            async def __aenter__(self): ...
            async def __aexit__(self, *_): ...
        return T()


def test_loaded_once_per_file():
    c = Conn()
    assert asyncio.run(R.load(c, ext="public", role="ro")) == len(R.rows()) == len(c.data)
    assert all(len(r) == 11 for r in c.data) and any("GRANT SELECT" in s for s in c.sql)
    n = len(c.sql)
    assert asyncio.run(R.load(c, ext="public")) is None and len(c.sql) == n


def test_licence_names_the_source():
    out = layer_licences.auto_licence({"table": R.TABLE, "source_type": "over", "source_url": R.SOURCE_URL})
    assert out["owner"] == R.OWNER and "מבא״ת" in out["credit"]
