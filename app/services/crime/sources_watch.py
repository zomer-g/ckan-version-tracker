"""Once a month: did a listed file in מידע לעם change, is there a new one?

Asks odata.org.il's catalogue only (no file is downloaded), some 15 requests
with a pause between them, and compares it with the crime sources table:

* a listed file that was replaced, or is gone;
* a file added to a listed package;
* a new package whose title looks like crime data.

It reports for a person to review and changes nothing. It is a health check
(``crime.sources``), so the report is kept in app.health_runs and shown in the
admin tab "בדיקות מערכת". The weekly pass runs it only when
CRIME_SOURCES_WATCH_ENABLED is on and four weeks have gone by; otherwise that
pass repeats the last report. "הרץ שוב" on the check always asks again.
"""
import asyncio
import re
from datetime import datetime, timedelta, timezone

import httpx
from sqlalchemy import select

from app.config import settings
from app.services.crime import sources as lib
from app.services.health_checks import OK, SKIP, WARN, CheckResult, Ctx, check

KEY = "crime.sources"
EVERY = timedelta(days=27)  # the pass is weekly, so in practice every fourth one
PAUSE = 2.0
BATCH = 40                  # packages per request; the filter goes in the URL
PAGE = 100
MAX_NEW_PAGES = 10
MAX_ITEMS = 200

# The terms the inventory was collected with, over package titles.
INCLUDE = re.compile(
    r'פשיע|עבירו?ת|עבירה|תיקי חקירה|תיקים|מעצר|עצור|עציר|אישום|אישומ|אלימות|תקיפ|רצח|המתה|גניב|פריצ|סמים'
    r'|קנאביס|נשק|ירייה|תאונות דרכים|תאונ.*(נפגע|דרכים)|אסיר|כלוא|כליא|סוהר|מח"ש|הטרד|הסתה|גזענ|השחתת|הפגנ'
    r'|מצלמות|תביעה משטרתית|התביעה המשטרתית|תיקי תביעה|תיקי פער|הסדרים מותנים|מאסר|תסקיר|שירות המבחן'
    r'|דוחות קורונה|תקנות הקורונה|אכיפת קורונה|מוקד 100|נתוני משטרה|אתיופית|שריפות|מסתננ|הריסת|חילוט|האזנ'
    r'|עתירות.*שב|מוות לא טבעי|איזוק|תקנים ואיוש|שיטור בתשלום|זנות|שב"חים|תנועה.*משטר|נתונים אודות.*משטר'
    r'|תיקי משטרה|תיקי המשטרה|הסכמון|ימ"ר|מרד(ף|פים)|שוחד|עבריינ')
EXCLUDE = re.compile(
    r'יומן|נוהל|נהלי|תאונות עבודה|מכרז|התקשרו|ניגוד|ועדת חקירה|חפיפה|שמאים|תיק השקעות|ארכיון|פסיקת הוצאות'
    r'|גיוס|נסיעות|טיסות|בדיקות איכות|השכלה|הרצאות|ספרי|מאפים|תנועות נוער|מרכזי נוער|לוח |סקרים|לוחות'
    r'|פרוטוקול|תביעות קטנות|אגרות|קמפיין|דוחות תברואה|חנייה|חניה|תמיכ|נט המשפט|נכסי עמידר'
    r'|תקציב משרד החינוך|יורופול|תלונות על מייצגי|אמנות|תחקירי|כתב החשדות|תמלילי|מסמכי החקירה|הנחיה|הנחיית'
    r'|הנחיות|בתי העסק|פוליגרף|פעילות המועצה|אמות מידה|תיקים רפואיים|חוזים|מתמחים|השתלמויות|ייצוג'
    r'|מצב הלחימה|זיהום ים|הכנסות הטוטו|ביקורת פנים|תוויות|התוויות|עליית מחירים|סלילה|מתנות|ניידת')
_UUID = re.compile(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")


def looks_like_crime(package: dict) -> bool:
    if "gov-versions" in (package.get("name") or ""):
        return False  # our own mirror
    title = re.sub(r'["“”״]', '"', package.get("title") or "")
    title = title.replace('דו"ח', "דוח")
    return bool(INCLUDE.search(title)) and not EXCLUDE.search(title)


def _stamp(res: dict) -> str:
    return res.get("last_modified") or res.get("created") or ""


def _slug(link: str) -> str:
    return link.split("/dataset/", 1)[1].split("/")[0]


def compare(rows: list[dict], packages: list[dict], created: list[dict],
            reviewed: str = lib.REVIEWED) -> list[dict]:
    """What a person should look at. ``packages``: the catalogue's current
    answer for the listed packages; ``created``: every package made since."""
    by_slug = {s: p for p in packages for s in (p["id"], p["name"])}
    items: list[dict] = []

    def add(kind, ident, label, message, link):
        items.append({"key": f"{kind}:{ident}", "label": label, "status": WARN,
                      "message": message, "link": link})

    seen_files, seen_packages = set(), set()
    for r in rows:
        if r["kind"] not in ("sheet", "documents") or "/dataset/" not in r["link"]:
            continue
        slug = _slug(r["link"])
        p = by_slug.get(slug)
        if p is None:
            if slug not in seen_packages:
                seen_packages.add(slug)
                add("gone", slug, r["title"], "החבילה כבר לא במידע לעם", r["link"])
            continue
        if r["kind"] == "documents":
            seen_packages.add(slug)
            now = max((_stamp(x) for x in p["resources"]), default="")
            if now > (r["file_modified"] or ""):
                add("changed", p["id"], r["title"], f"קבצים בחבילה עודכנו ב-{now[:10]}", r["link"])
            continue
        rid = r["source_id"].split(":", 1)[1]
        if rid not in seen_files:
            seen_files.add(rid)
            res = next((x for x in p["resources"] if x["id"] == rid), None)
            if res is None:
                add("gone", rid, r["file"] or r["title"], "הקובץ כבר לא בחבילה", r["link"])
            elif _stamp(res) > (r["file_modified"] or ""):
                add("changed", rid, r["file"] or r["title"],
                    f"הקובץ הוחלף ב-{_stamp(res)[:10]}", r["link"])
        if slug not in seen_packages:
            seen_packages.add(slug)
            for x in p["resources"]:
                if (x.get("created") or "") > reviewed:
                    add("added", x["id"], x.get("name") or "קובץ ללא שם",
                        f"קובץ חדש בחבילה: {p['title']}",
                        f"{r['link'].split('/resource/')[0]}/resource/{x['id']}")
    base = settings.odata_url.rstrip("/")
    for p in created:
        if p["id"] not in by_slug and looks_like_crime(p):
            add("new", p["id"], p["title"], "חבילה חדשה שמתאימה למונחי החיפוש",
                f"{base}/dataset/{p['id']}")
    return items


async def _search(client: httpx.AsyncClient, fq: str, start: int = 0) -> dict:
    r = await client.get("/api/3/action/package_search", params={
        "fq": fq, "rows": PAGE, "start": start, "sort": "metadata_created asc"})
    if r.status_code == 429:
        raise RuntimeError("מידע לעם ביקש להאט (429); הבדיקה נעצרה ותחזור בפעם הבאה")
    r.raise_for_status()
    return r.json()["result"]


def _listed_query(slugs: list[str]) -> str:
    """A link holds a package's id or its name, and here a name is often a UUID
    too, so both fields are asked. An id must not be quoted."""
    ids = [s for s in slugs if _UUID.fullmatch(s)]
    names = " OR ".join(f'"{s}"' for s in slugs)
    return f"(id:({' OR '.join(ids)}) OR name:({names}))" if ids else f"name:({names})"


async def fetch(rows: list[dict], client: httpx.AsyncClient,
                reviewed: str = lib.REVIEWED) -> tuple[list[dict], list[dict], int]:
    """(listed packages, packages created since, number of requests)."""
    slugs = sorted({_slug(r["link"]) for r in rows
                    if r["kind"] in ("sheet", "documents") and "/dataset/" in r["link"]})
    packages: list[dict] = []
    n = 0
    for i in range(0, len(slugs), BATCH):
        if n:
            await asyncio.sleep(PAUSE)
        batch = slugs[i:i + BATCH]
        got = await _search(client, _listed_query(batch))
        # A misread filter answers with the whole catalogue, and every listed
        # package would then look removed.
        if got["count"] > len(batch):
            raise RuntimeError("מידע לעם החזיר חבילות שלא נשאלו; אין השוואה הפעם")
        packages += got["results"]
        n += 1
    created: list[dict] = []
    for page in range(MAX_NEW_PAGES):
        await asyncio.sleep(PAUSE)
        got = await _search(client, f"metadata_created:[{reviewed}Z TO NOW]", page * PAGE)
        n += 1
        created += got["results"]
        if not got["results"] or len(created) >= got["count"]:
            break
    return packages, created, n


async def _last_report(ctx: Ctx) -> dict | None:
    """This check's latest real answer, from the runs that can hold one."""
    from app.models.health_run import HealthRun
    async with ctx.session_factory() as db:
        runs = (await db.execute(
            select(HealthRun.results)
            .where(HealthRun.finished_at.isnot(None), HealthRun.tier != "daily")
            .order_by(HealthRun.started_at.desc()).limit(60))).scalars().all()
    for results in runs:
        for r in results or []:
            if r.get("key") == KEY and (r.get("details") or {}).get("asked_at"):
                return r
    return None


@check(KEY, component="מקורות חיצוניים", title="פשיעה לעם: מקורות במידע לעם",
       description=("פעם בחודש, אם הופעל: שואל את הקטלוג של מידע לעם אם קובץ מרשימת המקורות הוחלף או הוסר, "
                    "ואם נוספו חבילות שמתאימות למונחי החיפוש. מדווח לבדיקה של אדם ולא מייבא דבר."),
       tiers=("weekly",), timeout=300)
async def check_sources(ctx: Ctx) -> CheckResult:
    if ctx.deep:  # the weekly pass; a single manual run always asks
        last = await _last_report(ctx)
        due = last is None or (
            ctx.now - datetime.fromisoformat(last["details"]["asked_at"]) >= EVERY)
        if last and not (due and settings.crime_sources_watch_enabled):
            return CheckResult(last["status"], last["message"], last["details"], last.get("items"))
        if not settings.crime_sources_watch_enabled:
            return CheckResult(SKIP, "הבדיקה החודשית כבויה (CRIME_SOURCES_WATCH_ENABLED)")
    async with ctx.session_factory() as db:
        rows = await lib.all_rows(db)
    if not rows:
        return CheckResult(SKIP, "רשימת המקורות עוד לא נטענה")
    async with httpx.AsyncClient(
            base_url=settings.odata_url, timeout=60, follow_redirects=True,
            headers={"User-Agent": "Mozilla/5.0 (compatible; sources-check/1.0)"}) as client:
        packages, created, n = await fetch(rows, client)
    items = compare(rows, packages, created)
    today = ctx.now.astimezone(timezone.utc)
    details = {"asked_at": today.isoformat(), "requests": n, "listed_packages": len(packages),
               "new_packages": len(created), "findings": len(items)}
    when = f"{today:%d.%m.%Y}"
    if not items:
        return CheckResult(OK, f"אין שינוי ברשימת המקורות (נבדק ב-{when})", details)
    more = f"; מוצגים {MAX_ITEMS} הראשונים" if len(items) > MAX_ITEMS else ""
    return CheckResult(WARN, f"{len(items)} ממצאים לבדיקה (נבדק ב-{when}{more})", details,
                       items[:MAX_ITEMS])
