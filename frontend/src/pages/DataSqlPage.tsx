import { useState, useEffect, useMemo, useCallback, useRef, Fragment, type ReactElement } from "react";
import { SqlSignInNotice, isSignInRequired } from "../components/SqlSignInNotice";
import { Link, useSearchParams } from "react-router-dom";
import {
  dataCatalog,
  CatalogTable,
  CatalogTableDetail,
  KnessetDbSqlResult,
  HistoryEngineInfo,
  utf8ToBase64,
  base64ToUtf8,
} from "../api/client";
import { EngineBadge, HistoryToggle } from "../components/HistoryEngine";
import { sourceBadgeFor } from "../utils/sourceBadge";
import SourceChip from "../components/SourceChip";
import SqlChartPanel, { CHART_PARAM_KEYS } from "../components/SqlChartPanel";
import QuickChartBuilder from "../components/QuickChartBuilder";
import FilterBuilder from "../components/FilterBuilder";
import ProfilePanel from "../components/ProfilePanel";
import JoinBuilder from "../components/JoinBuilder";
import DataTabs from "../components/DataTabs";
import { useDocumentTitle } from "../hooks/useDocumentTitle";
import { PlainSummary } from "../components/a11y";
import Abbr from "../components/a11y/Abbr";
import SqlEditor, {
  SqlEditorHandle,
  SqlHelpNote,
  SqlSuggestion,
  SchemaReference,
  SchemaTable,
  CopySchemaButton,
} from "../components/SqlEditor";

// DD.MM.YYYY HH:MM (Israel-style, like the other pages).
function fmtDate(value: unknown): string {
  if (!value) return "";
  const d = new Date(String(value));
  if (isNaN(d.getTime())) return String(value).slice(0, 19);
  const p = (n: number) => String(n).padStart(2, "0");
  return `${p(d.getDate())}.${p(d.getMonth() + 1)}.${d.getFullYear()} ${p(d.getHours())}:${p(d.getMinutes())}`;
}

// Client-side CSV of an in-memory SQL result (utf-8 BOM for Excel/Hebrew).
function downloadRowsCsv(
  filename: string,
  columns: string[],
  rows: Array<Record<string, unknown>>,
) {
  const esc = (v: unknown) => {
    const s = v == null ? "" : String(v);
    return /[",\n\r]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
  };
  const lines = [columns.map(esc).join(",")];
  for (const r of rows) lines.push(columns.map((c) => esc(r[c])).join(","));
  const blob = new Blob(["﻿" + lines.join("\r\n")], { type: "text/csv;charset=utf-8" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}

// Colour/label for a table's source group. Dataset tables reuse the single
// source of truth (sourceBadgeFor); Knesset schema tables get a fixed pill
// (source_type "knesset" isn't a scraper badge, so synthesize it here).
interface Badge { id: string; label: string; bg: string; fg: string; accent: string }

// The Knesset ODATA mirror is its own group — NOT the "כנסת" scraper source
// (committee-protocol datasets), which is a different thing with the same name.
const KNESSET_DB_BADGE: Badge = {
  id: "knesset-db", label: "מסד הנתונים של הכנסת",
  bg: "var(--tint-indigo-bg)", fg: "var(--tint-indigo-fg)", accent: "var(--tint-indigo-bd)",
};

// Admin-imported מידע לעם tables (kind "odata"): PROCESSED data, not an original
// public source — a distinct amber source group so it never reads as one.
const ODATA_BADGE: Badge = {
  id: "odata", label: "מידע לעם (מידע מעובד)",
  bg: "var(--tint-warn-bg)", fg: "var(--tint-warn-fg)", accent: "var(--tint-warn-bd)",
};

// יומן לעם (kind "ocal"): live foreign-table view of the ocal DB — also PROCESSED.
const OCAL_BADGE: Badge = {
  id: "ocal", label: "יומן לעם (מידע מעובד)",
  bg: "var(--tint-note-bg)", fg: "var(--tint-note-fg)", accent: "var(--tint-note-bd)",
};

// גרסאות לעם (kind "over"): OVER's OWN processed index tables (settlement /
// authority reference + inflections, table profiles) — a series meant to be
// JOINed against the datasets. Also PROCESSED, not an original public source.
const OVER_BADGE: Badge = {
  id: "over", label: "גרסאות לעם (אינדקסים מעובדים)",
  bg: "var(--tint-pink-bg)", fg: "var(--tint-pink-fg)", accent: "var(--tint-pink-bd)",
};

// OpenStreetMap (kind "osm"): Israel's OSM data by theme, loaded weekly from
// Geofabrik. Not an official source: © OpenStreetMap contributors, ODbL 1.0.
const OSM_BADGE: Badge = {
  id: "osm", label: "OpenStreetMap (ODbL)",
  bg: "var(--tint-good-bg)", fg: "var(--success)", accent: "var(--tint-good-bd)",
};

// Table kinds that are not tracked datasets: no source page, no source_type that
// sourceBadgeFor knows (it would call them all DATA.GOV.IL). Read by both the
// table list and the header of the selected table, so the two cannot disagree.
const BADGE_BY_KIND: Partial<Record<CatalogTable["kind"], Badge>> = {
  knesset: KNESSET_DB_BADGE,
  odata: ODATA_BADGE,
  ocal: OCAL_BADGE,
  over: OVER_BADGE,
  osm: OSM_BADGE,
};

// The processed (non-official-source) badges, rendered below the divider.
const PROCESSED_BADGE_IDS = new Set(["odata", "ocal", "over", "osm"]);

// Does this table carry a queryable PostGIS column? Keyed on the column TYPE,
// not the name: append_store._ckan_type labels geometry distinctly, so this
// stays true if the column is ever renamed, and false for a layer that only has
// the plain-text geometry_wkt (no PostGIS, nothing spatial to ask).
function hasGeometry(t: CatalogTable): boolean {
  return t.columns.some((c) => c.type === "geometry");
}

// The spatial marker. An inline SVG rather than the 🗺 emoji: the emoji renders
// at wildly different sizes and styles per platform (and as a flat glyph on
// Windows), which is what made it read as noise next to the table name. This is
// a fixed 15px folded-map on a green chip — same shape everywhere, legible at a
// glance, and obviously an affordance rather than decoration.
const SPATIAL_TITLE =
  "נתמך ב-PostGIS — אפשר לתשאל מרחבית: ST_Intersects, ST_DWithin, ST_AsText(geom). המידע הגיאוגרפי שמור בעמודת geom (EPSG:4326).";

function SpatialMark({ size = 15 }: { size?: number }) {
  return (
    <span
      title={SPATIAL_TITLE}
      aria-label="שכבה נתמכת PostGIS — ניתנת לתשאול מרחבי"
      style={{
        display: "inline-flex", alignItems: "center", justifyContent: "center",
        width: size + 6, height: size + 6, borderRadius: 4, flex: "0 0 auto",
        background: "var(--tint-good-bg)", color: "var(--success)", cursor: "help",
        verticalAlign: "middle",
      }}
    >
      <svg width={size} height={size} viewBox="0 0 24 24" fill="none"
           stroke="currentColor" strokeWidth="2.2" strokeLinecap="round" strokeLinejoin="round" aria-hidden>
        <path d="M9 3 3 5.5v15L9 18l6 3 6-2.5v-15L15 6 9 3z" />
        <path d="M9 3v15M15 6v15" />
      </svg>
    </span>
  );
}

// ── Content field-flags ──────────────────────────────────────────────────────
// Boolean metadata about what KINDS of columns a dataset carries (a locality
// name, a local-authority name, a government-ministry name, a date), from
// field_flags (app/services/field_flags.py). Surfaced in the catalog like the
// spatial/PostGIS affordance: a tinted-chip glyph per dataset + a filter chip.
// Data-driven so adding the next flag is one array entry — nothing else changes.
interface FieldFacet {
  key: string;          // field_flags key
  short: string;        // chip label
  title: string;        // hover text / legend line
  aria: string;
  bg: string;
  fg: string;
  icon: ReactElement;    // inner <svg> paths (24x24, stroke=currentColor)
}

function flagTrue(t: CatalogTable, key: string): boolean {
  return t.field_flags?.[key] === true;
}

// A field marker: a fixed-size glyph on a tinted chip (same shape as SpatialMark
// so the two families read as one system, distinct colours so they never blur).
function FieldMark({ facet, size = 15 }: { facet: FieldFacet; size?: number }) {
  return (
    <span
      title={facet.title}
      aria-label={facet.aria}
      style={{
        display: "inline-flex", alignItems: "center", justifyContent: "center",
        width: size + 6, height: size + 6, borderRadius: 4, flex: "0 0 auto",
        background: facet.bg, color: facet.fg, cursor: "help", verticalAlign: "middle",
      }}
    >
      <svg width={size} height={size} viewBox="0 0 24 24" fill="none"
           stroke="currentColor" strokeWidth="2.2" strokeLinecap="round" strokeLinejoin="round" aria-hidden>
        {facet.icon}
      </svg>
    </span>
  );
}

const FIELD_FACETS: FieldFacet[] = [
  { key: "has_locality", short: "יישוב", bg: "var(--tint-warn-bg)", fg: "var(--tint-warn-fg)",
    title: "כולל עמודת שם יישוב — ניתן ל-JOIN לפי יישוב (אוכלוסייה, שלטון מקומי, בחירות).",
    aria: "מאגר עם עמודת שם יישוב",
    icon: (<><path d="M12 21s-6-5.1-6-10a6 6 0 1 1 12 0c0 4.9-6 10-6 10z" /><circle cx="12" cy="11" r="2.2" /></>) },
  { key: "has_authority", short: "רשות", bg: "var(--tint-sky-bg)", fg: "var(--tint-sky-fg)",
    title: "כולל עמודת רשות מקומית — ניתן ל-JOIN לפי רשות (תקציבים, ביקורת, מצב השלטון המקומי).",
    aria: "מאגר עם עמודת רשות מקומית",
    icon: (<><path d="M3 21h18M5 21V8l7-4 7 4v13" /><path d="M9 21v-5h6v5" /></>) },
  { key: "has_stat_area", short: "א״ס", bg: "var(--tint-neutral-bg)", fg: "var(--tint-neutral-fg)",
    title: "כולל עמודת אזור סטטיסטי (א״ס) — שם או סמל (סמל יישוב × 10000 + מספר האזור). ניתן לחבר לשכבות האזורים הסטטיסטיים של הלמ״ס דרך over_stat_area_code().",
    aria: "מאגר עם עמודת אזור סטטיסטי",
    icon: (<><path d="M3 3h18v18H3z" /><path d="M3 9h7v12M10 9l11 6" /></>) },
  { key: "has_ministry", short: "משרד", bg: "var(--tint-violet-bg)", fg: "var(--tint-violet-fg)",
    title: "כולל עמודת משרד ממשלתי — ניתן ל-JOIN לפי משרד.",
    aria: "מאגר עם עמודת משרד ממשלתי",
    icon: (<><path d="M4 21h16M4 10l8-6 8 6M6 10v11M10 10v11M14 10v11M18 10v11" /></>) },
  { key: "has_date", short: "תאריך", bg: "var(--tint-teal-bg)", fg: "var(--tint-teal-fg)",
    title: "כולל עמודת תאריך — ניתן לנתח לאורך זמן (מגמות, סדרות עתיות).",
    aria: "מאגר עם עמודת תאריך",
    icon: (<><rect x="3" y="4" width="18" height="17" rx="2" /><path d="M3 9h18M8 2v4M16 2v4" /></>) },
  // Computed from the data (app/services/govmap_abroad.py), not from column
  // names: at least one feature lies outside Israel, איו"ש and the sea area.
  // A cadastral key (גוש/חלקה): joinable to the parcel map, and through it to
  // every other dataset that carries one.
  { key: "has_parcel", short: "גוש/חלקה", bg: "var(--tint-indigo-bg)", fg: "var(--tint-indigo-fg)",
    title: "כולל עמודת גוש/חלקה — ניתן ל-JOIN למפת החלקות ולכל מאגר אחר עם גוש/חלקה.",
    aria: "מאגר עם עמודת גוש/חלקה",
    icon: (<><path d="M3 3h18v18H3z" /><path d="M3 12h18M12 3v18M7.5 3v9M16.5 12v9" /></>) },
  { key: "has_address", short: "כתובת", bg: "var(--tint-info-bg)", fg: "var(--tint-info-fg)",
    title: "כולל עמודת כתובת (רחוב ומספר בית) — ניתן לאתר על המפה ולהצליב עם מאגר הכתובות (over_re_addresses).",
    aria: "מאגר עם עמודת כתובת",
    icon: (<><path d="M3 11l9-7 9 7" /><path d="M5 10v10h14V10" /><path d="M10 20v-5h4v5" /></>) },
  { key: "has_abroad", short: "חו\"ל", bg: "var(--tint-lime-bg)", fg: "var(--tint-lime-fg)",
    title: "שכבת GovMap שחלק מהפריטים שלה נמצאים מחוץ לישראל, לאיו\"ש ולמרחב הימי של ישראל גם יחד (לפי over_israel_boundary, מפת ישראל) — הפריטים עצמם ב-over_govmap_abroad_features.",
    aria: "שכבה עם אלמנטים מחוץ לגבולות המדינה",
    icon: (<><circle cx="12" cy="12" r="9" /><path d="M3 12h18M12 3a14 14 0 0 1 0 18M12 3a14 14 0 0 0 0 18" /></>) },
];

// One row per filterable facet: the PostGIS capability (SpatialMark) + every
// content field-flag. Drives the filter chips, the per-row markers and the
// legend from a single source, so "won't hold all the filters" can't recur.
interface FilterFacet {
  key: string;
  short: string;
  title: string;
  bg: string;
  fg: string;
  test: (t: CatalogTable) => boolean;
  mark: (size: number) => ReactElement;
}

const FILTER_FACETS: FilterFacet[] = [
  { key: "__spatial", short: "מרחבי", title: SPATIAL_TITLE, bg: "var(--tint-good-bg)", fg: "var(--tint-good-fg)",
    test: hasGeometry, mark: (s) => <SpatialMark size={s} /> },
  ...FIELD_FACETS.map((f): FilterFacet => ({
    key: f.key, short: f.short, title: f.title, bg: f.bg, fg: f.fg,
    test: (t) => flagTrue(t, f.key), mark: (s) => <FieldMark facet={f} size={s} />,
  })),
];

function badgeOf(t: CatalogTable): Badge {
  const fixed = BADGE_BY_KIND[t.kind];
  if (fixed) return fixed;
  const b = sourceBadgeFor(t.source_type, t.organization, t.ckan_id);
  return { id: b.id, label: b.label, bg: b.bg, fg: b.fg, accent: b.accent };
}

// Where a group's header links to: the source page for tracked sources (the
// same /sources/:id hierarchy), the Knesset page for the ODATA mirror.
function groupLink(b: Badge): string {
  if (b.id === "knesset-db") return "/knesset?tab=sql";
  if (b.id === "odata") return "/projects/odata";
  if (b.id === "ocal") return "/projects/ocal";
  if (b.id === "over") return "/data";
  if (b.id === "osm") return "/data";
  return `/sources/${b.id}`;
}

// Human-readable table name. Knesset tables carry a Hebrew description that is
// far more useful than the entity-set name (KNS_Agenda) — and it's usually
// written as "שם — הסבר", so the part before the dash is the natural short
// name. Datasets use their title.
function displayName(t: CatalogTable): string {
  if (t.kind === "knesset") {
    const d = (t.description || "").trim();
    if (d) {
      const head = d.split(/\s+[—–-]\s+/)[0].trim();
      return head && head.length <= 40 ? head : d;
    }
    return t.title || t.table;
  }
  return t.title || t.table;
}

// Full text for the row tooltip: name, physical table, and the long description.
function rowTooltip(t: CatalogTable): string {
  const parts = [displayName(t), t.table];
  if (t.description && t.description !== displayName(t)) parts.push(t.description);
  if (hasGeometry(t)) parts.push("🗺 נתמך ב-PostGIS — ניתן לתשאל מרחבית (עמודת geom, EPSG:4326)");
  for (const f of FIELD_FACETS) if (flagTrue(t, f.key)) parts.push(f.title);
  return parts.join("\n");
}

// The query travels in the URL so a console session can be reloaded and shared,
// and it travels BASE64 (`?q=`) because the plain form (`?sql=`) put SELECT /
// FROM / UNION into the Referer header of every request the page made next —
// which Cloudflare's SQL-injection rules read and answered 403, leaving anyone
// who opened a shared link unable to run anything at all. Referrer-Policy fixes
// that at the browser (see app/main.py); encoding fixes it at the source, and a
// tab that never got the new policy is exactly the case that needs the second
// one. `sql=` is still READ, so every link already shared keeps working.
function sqlFromUrl(params: URLSearchParams): string {
  const q = params.get("q");
  if (q) {
    try { return base64ToUtf8(q); } catch { /* mangled link — fall through */ }
  }
  return params.get("sql") || "";
}

// How much encoded query the URL will carry. The cap is on the ENCODED length
// because that is what actually travels: base64 of UTF-8 inflates a Hebrew
// query ~2.7x (two bytes a letter) and an ASCII one ~1.33x, so the old cap on
// `sql.length` measured the wrong string in both directions — it let a Hebrew
// query through at 4,800 encoded characters and refused a plain one at 2,400.
// 4,000 keeps the whole URL inside 4 KB, well under every proxy and server
// limit in the path (Cloudflare, uvicorn), and covers the long multi-layer map
// queries that motivated raising it.
const MAX_URL_SQL_B64 = 4000;

/** The query as a URL-safe payload, or null when it is too long to travel. */
function encodedSql(sql: string): string | null {
  if (!sql) return null;
  const q = utf8ToBase64(sql);
  return q.length <= MAX_URL_SQL_B64 ? q : null;
}

// Keeps the two forms from ever coexisting: whoever writes the query writes `q`
// and clears the legacy key, so a stale `sql=` cannot linger in the URL and keep
// poisoning the Referer.
function putSqlInUrl(next: URLSearchParams, sql: string): void {
  next.delete("sql");
  next.delete("q");
  const q = encodedSql(sql);
  if (q) next.set("q", q);
}

const PLACEHOLDER_SQL =
  "-- בחרו טבלה מהרשימה, או כתבו שאילתה חופשית מעל כל טבלאות האתר.\n" +
  "SELECT table_schema, table_name\nFROM information_schema.tables\n" +
  "WHERE table_schema IN ('public', 'knesset')\nORDER BY 1, 2\nLIMIT 100";

// Example queries for the dropdown, ordered as a learning path: first how to
// find your way around (what tables/columns exist), then filtering and typing,
// and finally the point of this page — JOINs ACROSS sources that no single
// dataset can answer. Every one of these is verified to return rows live.
// The dataset tables are all-text with Hebrew column names (quoted, and note
// the gershayim ״ U+05F4 in "סה״כ"); the knesset tables are lower-case + typed.
//
// GovMap layers (idx.govmap_*) are the exception: they carry the source's
// MACHINE field names (shem_yishuv, pop_total, ata_shem), not the Hebrew
// display captions. The scraper switched to publishing fieldName rather than
// GovMap's alias — a Hebrew caption is not a joinable identifier — and every
// layer re-scraped into the mirror under the new names, which is what silently
// broke the four spatial examples here. If a layer example errors with
// `column "..." does not exist`, read the live column list rather than trusting
// the caption on GovMap's own map.
const EXAMPLES: { label: string; group: string; sql: string }[] = [
  // ── צעדים ראשונים ────────────────────────────────────────────────────────
  {
    group: "צעדים ראשונים",
    label: "אילו טבלאות יש במאגר?",
    sql: `-- רשימת כל הטבלאות: public = מאגרי האתר, knesset = מסד הכנסת.
SELECT table_schema, table_name
FROM information_schema.tables
WHERE table_schema IN ('public', 'knesset')
ORDER BY 1, 2`,
  },
  {
    group: "צעדים ראשונים",
    label: "הצצה לטבלה — 20 השורות הראשונות",
    sql: `-- הדרך המהירה להבין מה יש בטבלה: * = כל העמודות, LIMIT = כמה שורות.
SELECT *
FROM kns_faction
LIMIT 20`,
  },
  {
    group: "צעדים ראשונים",
    label: "אילו עמודות יש בטבלה?",
    sql: `-- החליפו את שם הטבלה כדי לראות את העמודות והטיפוסים שלה.
SELECT column_name, data_type
FROM information_schema.columns
WHERE table_name = 'kns_bill'
ORDER BY ordinal_position`,
  },
  {
    group: "צעדים ראשונים",
    label: "כמה שורות יש בטבלה?",
    sql: `-- count(*) סופר שורות. AS נותן לתוצאה שם קריא.
SELECT count(*) AS bills
FROM kns_bill`,
  },

  // ── סינון, חיפוש וקיבוץ ──────────────────────────────────────────────────
  {
    group: "סינון, חיפוש וקיבוץ",
    label: "חיפוש טקסט חופשי (ILIKE)",
    sql: `-- ILIKE = חיפוש ללא תלות ברישיות. % = "כל טקסט כאן".
SELECT knessetnum, name
FROM kns_bill
WHERE name ILIKE '%חופש המידע%'
ORDER BY knessetnum DESC
LIMIT 50`,
  },
  {
    group: "סינון, חיפוש וקיבוץ",
    label: "ספירה וקיבוץ (GROUP BY)",
    sql: `-- GROUP BY מקבץ שורות, ו-count(*) סופר כמה יש בכל קבוצה.
SELECT knessetnum, count(*) AS bills
FROM kns_bill
GROUP BY knessetnum
ORDER BY knessetnum DESC`,
  },
  {
    group: "סינון, חיפוש וקיבוץ",
    label: "עמודות בעברית — שימו לב לגרשיים",
    sql: `-- בטבלאות המאגרים שמות העמודות בעברית, ולכן חייבים גרשיים כפולים "כך".
SELECT "משרד", "שם השירות", "רמת דיגיטליות"
FROM append_servicescompass_services_fcfad5ad_4f92c758
WHERE "משרד" = 'משרד הבריאות'
LIMIT 50`,
  },
  {
    group: "סינון, חיפוש וקיבוץ",
    label: "טקסט למספר (::numeric) ומיון",
    sql: `-- במאגרים המגורדים הכל נשמר כטקסט, אז ממירים ל-numeric כדי למיין נכון.
SELECT "רשות", "סה״כ הכנסות"::numeric AS income
FROM append_munidata_budget_economy_total_income_6af4bfbf_757f42fe
WHERE "שנה" = '2024'
ORDER BY income DESC
LIMIT 20`,
  },

  // ── JOIN בין מאגרים שונים ────────────────────────────────────────────────
  {
    group: "JOIN בין מאגרים שונים",
    label: "משרדים: שירותים דיגיטליים מול שאילתות בכנסת",
    sql: `-- שני מקורות שונים לגמרי — "מצפן השירותים" של gov.il מול פיד ה-ODATA
-- של הכנסת — מחוברים לפי שם המשרד. היחס מראה כמה פיקוח פרלמנטרי סופג
-- כל משרד ביחס לגודל מערך השירותים שלו.
WITH services AS (
  SELECT "משרד" AS ministry, count(*) AS services
  FROM append_servicescompass_services_fcfad5ad_4f92c758
  GROUP BY "משרד"
),
queries AS (
  SELECT m.name AS ministry, count(*) AS queries
  FROM kns_query q
  JOIN kns_govministry m ON m.id = q.govministryid
  GROUP BY m.name
)
SELECT s.ministry, s.services, q.queries,
       round(q.queries::numeric / s.services, 2) AS queries_per_service
FROM services s
JOIN queries q USING (ministry)
ORDER BY queries_per_service DESC`,
  },
  {
    group: "JOIN בין מאגרים שונים",
    label: "רשויות מקומיות: הכנסות, ליקויי ביקורת וגרעון",
    sql: `-- שלושה מאגרים נפרדים של "מצב השלטון המקומי", מחוברים לפי רשות ושנה.
-- שימו לב: שם עמודת הגרעון נחתך ע"י Postgres (מגבלת אורך מזהה) — העתיקו כמו שהוא.
SELECT i."רשות" AS authority,
       i."סה״כ הכנסות"::numeric                       AS income,
       d.deficiencies,
       f."גרעון מצטבר נטו (גרעון מצטבר בניכו"::numeric AS net_deficit
FROM append_munidata_budget_economy_total_income_6af4bfbf_757f42fe i
JOIN (
  SELECT "רשות", sum("סה״כ מספר ליקויים"::numeric) AS deficiencies
  FROM append_munidata_budget_economy_audit_deficiencies_coun_f46b83a6
  GROUP BY "רשות"
) d ON d."רשות" = i."רשות"
JOIN append_munidata_budget_economy_net_accum_deficit_4aebd_48dad0c1 f
  ON f."רשות" = i."רשות" AND f."שנה" = i."שנה"
WHERE i."שנה" = '2024'
ORDER BY net_deficit DESC`,
  },
  {
    group: "JOIN בין מאגרים שונים",
    label: "מחוקק מול מבצע: הצבעות מליאה מול החלטות ממשלה",
    sql: `-- הכנסת שומרת תאריך אמיתי (timestamptz), והחלטות הממשלה נשמרות כטקסט
-- בפורמט DD.MM.YYYY — כאן מפרקים את שניהם לשנה ומחברים.
WITH votes AS (
  SELECT extract(year FROM votedatetime)::int AS yr, count(*) AS plenum_votes
  FROM kns_plenumvote
  GROUP BY 1
),
decisions AS (
  SELECT split_part("תאריך פרסום", '.', 3)::int AS yr, count(*) AS gov_decisions
  FROM append_policies_96dcbeac_03c59ca7
  WHERE "תאריך פרסום" ~ '^[0-9]{2}\\.[0-9]{2}\\.[0-9]{4}$'
  GROUP BY 1
)
SELECT v.yr, v.plenum_votes, d.gov_decisions,
       round(v.plenum_votes::numeric / d.gov_decisions, 2) AS votes_per_decision
FROM votes v
JOIN decisions d USING (yr)
WHERE v.yr BETWEEN 2010 AND 2026
ORDER BY v.yr`,
  },

  // ── נדל"ן לעם — ההצלבה ברמת הנכס ─────────────────────────────────────────
  {
    group: "JOIN בין מאגרים שונים",
    label: 'נדל"ן: כתובת → גוש/חלקה → מיקוד',
    sql: `-- טבלאות over_re_* מקשרות ארבע שכבות ברמת הנכס: חלקות, גזטיר הנכסים,
-- קובץ המיקוד ורשימת הכתובות. הקישור כתובת→חלקה נעשה גיאומטרית
-- (נקודה בתוך פוליגון), ולכן parcel_match='pip' הוא שיוך מדויק.
-- שימו לב ל-zip_level: 'address' = מיקוד של הבית; 'locality' = מיקוד כלל-יישובי.
SELECT a.settlement_name AS "יישוב", a.street_name AS "רחוב", a.house_num AS "מס׳",
       a.zip7 AS "מיקוד", a.zip_level AS "רמת המיקוד",
       p.gush AS "גוש", p.parcel AS "חלקה", p.legal_area AS "שטח רשום",
       g.n_dwellings AS "דירות בגזטיר", a.parcel_match AS "אופן השיוך"
FROM over_re_addresses a
JOIN over_re_parcels p            ON p.parcel_key = a.parcel_key
LEFT JOIN over_re_parcel_gazetteer g ON g.parcel_key = a.parcel_key
WHERE a.settlement_name = 'פתח תקווה' AND a.street_name = 'אבימלך'
ORDER BY a.house_num`,
  },
  {
    group: "שאילתות מרחביות (מפה)",
    label: 'נדל"ן: כל החלקות ברדיוס 300 מ׳ (עם גבולות)',
    sql: `-- over_parcels_near() מחזירה חלקות לפי מרחק אווירי ממרכז החלקה.
-- הגיאומטריה עצמה לא מועתקת לטבלאות ההצלבה — מושכים אותה מהשכבה המקורית
-- לפי גוש/חלקה, ולכן התוצאה ניתנת להצגה על המפה.
SELECT n.gush AS "גוש", n.parcel AS "חלקה", n.locality_name AS "יישוב",
       round(ST_Distance(n.centroid::geography,
             ST_SetSRID(ST_MakePoint(34.9171, 32.0789),4326)::geography)) AS "מרחק_מטר",
       ST_AsText(ST_SimplifyPreserveTopology(s.geom, 0.00002)) AS geometry_wkt
FROM over_parcels_near(32.0789, 34.9171, 300) n
JOIN public.append_shape_ff3176b1 s
  ON s."GUSH_NUM" = n.gush::text
 AND split_part(s."PARCEL",'.',1)::int = n.parcel
 AND coalesce(nullif(split_part(coalesce(s."GUSH_SUFFI",'0'),'.',1),'')::int,0) = n.gush_suffix
ORDER BY "מרחק_מטר"`,
  },

  // ── שאילתות מרחביות (PostGIS) ─────────────────────────────────────────────
  {
    group: "שאילתות מרחביות (מפה)",
    label: "מפה: אתרים לאומיים",
    sql: `-- שכבות ה-ממ"ג נושאות עמודת geom. כשהתוצאה כוללת גיאומטריה,
-- מופיע כפתור "הצג על מפה" מתחת לתוצאה. כאן: כל האתרים הלאומיים.
-- שמות העמודות בשכבות המפה הם שמות המכונה של המקור, לא הכיתוב בעברית.
SELECT name AS "שם האתר", city AS "יישוב", address AS "כתובת", geometry_wkt
FROM idx.govmap_286_0f8ac82b_796b6664`,
  },
  {
    group: "שאילתות מרחביות (מפה)",
    label: "מודלים תלת-ממדיים: הבניינים הגבוהים, על המפה",
    sql: `-- over_building_models: שורה לכל מודל של בניין, עם גובה, קומות, גוש וחלקה,
-- קישור למודל ולתוכנית המקורית. geometry_wkt היא מתאר הבניין, ולכן יש מפה.
-- בחרו עמודות ולא *: העמודה model מכילה את המודל השלם והיא כבדה.
SELECT height_m AS "גובה במטרים", floors AS "קומות", name AS "בניין", place_name AS "יישוב",
       gush AS "גוש", helka AS "חלקה", page_url AS "המודל", plan_url AS "התוכנית", geometry_wkt
FROM over_building_models
WHERE height_m >= 60
ORDER BY height_m DESC`,
  },
  {
    group: "שאילתות מרחביות (מפה)",
    label: "פוליגונים: אזורים סטטיסטיים + האתרים שבתוכם",
    sql: `-- בוחרים את הפוליגונים של כמה יישובים, ומוצאים אילו אתרים לאומיים
-- נופלים בתוכם. אין עמודה שמקשרת בין שני המאגרים — הקישור גיאומטרי בלבד.
-- ה-UNION מחזיר גם את הפוליגונים וגם את הנקודות, ולכן המפה מציירת את שניהם.
WITH areas AS (
  SELECT shem_yishuv AS muni, geom
  FROM idx.govmap_23_d882fbdb_493df16d
  WHERE shem_yishuv IN ('ירושלים','באר שבע','חדרה','רחובות','לוד','מזכרת בתיה')
)
SELECT 'אזור סטטיסטי' AS סוג, a.muni AS שם, ST_AsText(a.geom) AS geometry_wkt
FROM areas a
UNION ALL
SELECT 'אתר לאומי', h.name || ' (' || a.muni || ')', h.geometry_wkt
FROM idx.govmap_286_0f8ac82b_796b6664 h
JOIN areas a ON ST_Intersects(a.geom, h.geom)`,
  },
  {
    group: "שאילתות מרחביות (מפה)",
    label: "טבעת מרחק: אתרים 15–45 ק\"מ מת\"א + שני מעגלי הטווח",
    sql: `-- טבעת: רק מה שרחוק לפחות 15 ק"מ אבל לא יותר מ-45 — DWithin החיצוני
-- פחות הפנימי. ST_Buffer על ::geography מקבל מטרים, ו-ST_Boundary הופך
-- כל עיגון לקו — כך שני מעגלי הטווח נכנסים לתוצאה ומצטיירים על המפה.
WITH tlv AS (
  SELECT ST_SetSRID(ST_MakePoint(34.7818, 32.0853), 4326)::geography AS p
)
SELECT 'טווח 15 ק"מ' AS סוג, NULL AS שם, NULL::numeric AS מרחק_קמ,
       ST_AsText(ST_Boundary(ST_Buffer(p, 15000)::geometry)) AS geometry_wkt
FROM tlv
UNION ALL
SELECT 'טווח 45 ק"מ', NULL, NULL,
       ST_AsText(ST_Boundary(ST_Buffer(p, 45000)::geometry))
FROM tlv
UNION ALL
SELECT 'אתר לאומי', h.name,
       round((ST_Distance(h.geom::geography, p) / 1000)::numeric, 1),
       h.geometry_wkt
FROM idx.govmap_286_0f8ac82b_796b6664 h, tlv
WHERE ST_DWithin(h.geom::geography, p, 45000)
  AND NOT ST_DWithin(h.geom::geography, p, 15000)
ORDER BY 3 NULLS FIRST`,
  },
  {
    group: "שאילתות מרחביות (מפה)",
    label: "חיתוך: אתרים לאומיים בתוך אזורים סטטיסטיים",
    sql: `-- JOIN מרחבי: כל אתר לאומי + האזור הסטטיסטי (למ"ס) שהוא נופל בתוכו,
-- בלי שאף עמודה תקשר ביניהם — הקישור גיאומטרי בלבד (ST_Intersects).
-- NULLIF שומר מקריסה: באזורים בלי נתון אוכלוסייה הערך הוא מחרוזת ריקה.
SELECT h.name AS אתר, s.shem_yishuv AS יישוב, s.stat11 AS אזור_סטטיסטי,
       NULLIF(s.pop_total, '')::numeric AS אוכלוסיית_האזור,
       h.geometry_wkt
FROM idx.govmap_286_0f8ac82b_796b6664 h
JOIN idx.govmap_23_d882fbdb_493df16d  s
     ON ST_Intersects(s.geom, h.geom)
ORDER BY 4 DESC NULLS LAST`,
  },
  {
    group: "שאילתות מרחביות (מפה)",
    label: "השכן הקרוב: תחנת האוטובוס הקרובה לכל אתר לאומי",
    sql: `-- LATERAL + האופרטור <-> = "השכן הקרוב ביותר": לכל אתר, Postgres סורק
-- את 35 אלף התחנות לפי מרחק ועוצר בראשונה. בלי זה היה צריך להשוות כל
-- אתר לכל תחנה. ST_Distance על ::geography מחזיר מטרים אמיתיים.
SELECT n.name AS אתר, n.city AS יישוב,
       s.stop_name AS תחנה_קרובה,
       round((ST_Distance(n.geom::geography, s.geom::geography))::numeric) AS מרחק_מטר,
       n.geometry_wkt
FROM idx.govmap_286_0f8ac82b_796b6664 n
CROSS JOIN LATERAL (
  SELECT stop_name, geom
  FROM idx.govmap_20_42de706b_41734d96
  ORDER BY geom <-> n.geom
  LIMIT 1
) s
ORDER BY מרחק_מטר DESC`,
  },
  {
    group: "שאילתות מרחביות (מפה)",
    label: "מקלטים לכל 1,000 תושבים, לפי אזור סטטיסטי בחיפה",
    sql: `-- ספירת נקודות בתוך פוליגון: כמה מקלטים של פיקוד העורף נופלים בכל
-- אזור סטטיסטי, מחולק באוכלוסיית האזור. LEFT JOIN כדי שגם אזור בלי
-- מקלטים יופיע — הוא בדיוק הממצא המעניין. התוצאה נצבעת על המפה.
SELECT a.shem_yishuv AS יישוב, a.stat11 AS אזור_סטטיסטי,
       NULLIF(a.pop_total, '')::numeric AS תושבים,
       count(sh.*) AS מקלטים,
       round(1000.0 * count(sh.*) / NULLIF(NULLIF(a.pop_total, '')::numeric, 0), 1) AS מקלטים_ל1000,
       ST_AsText(a.geom) AS geometry_wkt
FROM idx.govmap_23_d882fbdb_493df16d a
LEFT JOIN idx.govmap_417_bbd1243d_ece1cf3b sh ON ST_Intersects(a.geom, sh.geom)
WHERE a.shem_yishuv = 'חיפה'
GROUP BY 1, 2, 3, a.geom
ORDER BY מקלטים_ל1000 DESC NULLS LAST`,
  },

  // ── הצלבה לפי יישוב ──────────────────────────────────────────────────────
  // Every register spells the same settlement differently, and some key it by
  // CBS code instead of by name at all. over_settlement()/over_settlement_code()
  // are the site's own index (CBS list + ~30.8k inflections) — they are what
  // makes a name from one source joinable to a code from another.
  {
    group: "הצלבה לפי יישוב",
    label: "מפתח היישובים: איך שם הופך לסמל למ\"ס",
    sql: `-- כל מאגר כותב את שם היישוב אחרת: קיצור, מקף, שם שהוחלף מאז.
-- over_settlement מחזיר את השם הקנוני של הלמ"ס, ו-over_settlement_code
-- את הסמל — וזה המפתח שמאפשר לחבר מאגר לפי שם למאגר לפי קוד.
SELECT v.raw                       AS "כפי שנכתב במאגר",
       over_settlement(v.raw)      AS "השם לפי הלמ״ס",
       over_settlement_code(v.raw) AS "סמל יישוב"
FROM (VALUES ('פ"ת'), ('תל אביב - יפו'), ('נצרת עילית'),
             ('מודיעין מכבים רעות'), ('קרית שמונה'), ('בית שאן'),
             ('אלעד'), ('מעלה אדומים')) v(raw)`,
  },
  {
    group: "הצלבה לפי יישוב",
    label: "עמותות וחברות לכל 1,000 תושבים",
    sql: `-- שלושה מקורות: רשם החברות (מזוהה בקוד יישוב), רשם העמותות (מזוהה
-- בשם חופשי) וקובץ היישובים של הלמ"ס. הקוד והשם נפגשים רק דרך המפתח.
WITH co AS (
  SELECT "קוד ישוב"::int AS code, count(*) AS companies
  FROM public.append_ica_companies_cc6286ac
  WHERE "סטטוס חברה" = 'פעילה' AND "קוד ישוב" IS NOT NULL
  GROUP BY 1
),
am AS (
  SELECT over_settlement_code("כתובת - ישוב") AS code, count(*) AS amutot
  FROM public.append_moj_amutot_73f3cd78
  WHERE "סטטוס עמותה" = 'רשומה'
  GROUP BY 1
)
SELECT s.name AS יישוב, s.population AS אוכלוסייה,
       co.companies AS חברות, am.amutot AS עמותות,
       round(1000.0 * am.amutot / s.population, 1) AS עמותות_ל1000,
       round(1000.0 * co.companies / s.population, 1) AS חברות_ל1000
FROM public.over_settlements s
JOIN co USING (code)
JOIN am USING (code)
WHERE s.population >= 20000
ORDER BY עמותות_ל1000 DESC`,
  },
  {
    group: "הצלבה לפי יישוב",
    label: "אחוז הצבעה מול הכנסות הרשות לתושב",
    sql: `-- ועדת הבחירות מפרסמת סמל יישוב, "מצב השלטון המקומי" מפרסם שם רשות,
-- והלמ"ס מחזיקה את האוכלוסייה. שלושתם נפגשים על הסמל: בצד הבחירות הוא
-- כבר בנתונים, ובצד התקציב הוא מחושב מהשם ע"י over_settlement_code.
WITH v AS (
  SELECT "סמל ישוב"::int AS code,
         sum("בזב"::numeric) AS bazab, sum("מצביעים"::numeric) AS voters
  FROM public.append_votes_knesset_0dd87a75
  WHERE "סמל ישוב" ~ '^[0-9]+$'
  GROUP BY 1
),
inc AS (
  SELECT over_settlement_code("רשות") AS code,
         max("סה״כ הכנסות"::numeric) AS income
  FROM public.append_munidata_budget_economy_total_income_6af4bfbf_757f42fe
  WHERE "שנה" = '2024'
  GROUP BY 1
)
SELECT s.name AS יישוב, s.population AS אוכלוסייה,
       round(100.0 * v.voters / v.bazab, 1) AS אחוז_הצבעה,
       round(inc.income / s.population)      AS הכנסה_לתושב
FROM v
JOIN inc USING (code)
JOIN public.over_settlements s ON s.code = v.code
WHERE s.population >= 20000
ORDER BY אחוז_הצבעה DESC`,
  },
  {
    group: "הצלבה לפי יישוב",
    label: "איך המאגרים כותבים את שם היישוב",
    sql: `-- למה בכלל צריך מפתח: אלה כל הכתיבים במאגר העמותות שאינם זהים לשם
-- הרשמי — כתיב מלא/חסר, רווחים תלושים, ושמות שהיישוב כבר החליף.
-- כל שורה כאן היא JOIN שהיה נכשל בהשוואת טקסט פשוטה.
SELECT "כתובת - ישוב"                     AS "כפי שכתוב במאגר העמותות",
       over_settlement("כתובת - ישוב")    AS "השם לפי הלמ״ס",
       count(*)                            AS עמותות
FROM public.append_moj_amutot_73f3cd78
WHERE over_settlement("כתובת - ישוב") IS NOT NULL
  AND over_settlement("כתובת - ישוב") <> "כתובת - ישוב"
GROUP BY 1, 2
ORDER BY עמותות DESC`,
  },
  {
    group: "הצלבה לפי יישוב",
    label: "מרפאות לכל 10,000 תושבים",
    sql: `-- הצלבה בין שכבת מפה למאגר טבלאי, בלי גיאומטריה בכלל: שכבת המרפאות
-- מחזיקה שם עיר, קובץ הלמ"ס מחזיק אוכלוסייה, והמפתח מחבר ביניהם.
WITH clinics AS (
  SELECT over_settlement_code(city_desc) AS code, count(*) AS clinics
  FROM idx.govmap_96_2837ebca_9bf332ee
  WHERE city_desc IS NOT NULL
  GROUP BY 1
)
SELECT s.name AS יישוב, s.district AS מחוז, s.population AS אוכלוסייה,
       c.clinics AS מרפאות,
       round(10000.0 * c.clinics / s.population, 1) AS מרפאות_ל10000
FROM clinics c
JOIN public.over_settlements s USING (code)
WHERE s.population >= 20000
ORDER BY מרפאות_ל10000 DESC`,
  },

  // ── מרחב על מאגרים שאינם מפות ────────────────────────────────────────────
  // A register with no coordinates still has a place in it: the settlement.
  // Resolve that to a CBS code, borrow the settlement's geometry from a map
  // layer, and an ordinary table answers a distance question.
  {
    group: "מרחב על מאגרים שאינם מפות",
    label: "חברות שנפתחו ברדיוס 20 ק\"מ מת\"א, במחצית השנייה של 2024",
    sql: `-- לרשם החברות אין קואורדינטות — יש לו קוד יישוב. כאן שואלים את
-- שכבת האזורים הסטטיסטיים אילו יישובים נמצאים ברדיוס 20 ק"מ מהנקודה,
-- ואז סופרים כמה חברות נפתחו בהם בחלון התאריכים. הסינון על התאריך נעשה
-- קודם כטקסט (LIKE) ורק אז ממירים ל-date — פי כמה מהיר על 727 אלף שורות.
WITH pt AS (
  SELECT ST_SetSRID(ST_MakePoint(34.7818, 32.0853), 4326)::geography AS p
),
near AS (
  SELECT over_settlement_code(a.shem_yishuv) AS code,
         round((min(ST_Distance(a.geom::geography, pt.p)) / 1000)::numeric, 1) AS km
  FROM idx.govmap_23_d882fbdb_493df16d a, pt
  WHERE ST_DWithin(a.geom::geography, pt.p, 20000)
  GROUP BY 1
),
new_co AS (
  SELECT "קוד ישוב"::int AS code, count(*) AS companies
  FROM public.append_ica_companies_cc6286ac
  WHERE "תאריך התאגדות" LIKE '%/2024'
    AND to_date("תאריך התאגדות", 'DD/MM/YYYY') >= DATE '2024-07-01'
  GROUP BY 1
)
SELECT s.name AS יישוב, n.km AS מרחק_קמ, c.companies AS חברות_חדשות
FROM near n
JOIN new_co c USING (code)
JOIN public.over_settlements s ON s.code = n.code
ORDER BY חברות_חדשות DESC`,
  },
  {
    group: "מרחב על מאגרים שאינם מפות",
    label: "החברות עצמן: 15 ק\"מ מהכנסת, שנפתחו ב-2025",
    sql: `-- אותה שאלה, אבל ברזולוציית השורה: שמות החברות עצמן ולא ספירה.
-- MATERIALIZED מכריח את Postgres לסרוק את מאגר החברות פעם אחת ולסנן,
-- במקום לחזור אליו לכל יישוב בנפרד — בלעדיו השאילתה חורגת מהזמן הקצוב.
WITH pt AS (
  SELECT ST_SetSRID(ST_MakePoint(35.2048, 31.7767), 4326)::geography AS p
),
near AS (
  SELECT over_settlement_code(a.shem_yishuv) AS code,
         round((min(ST_Distance(a.geom::geography, pt.p)) / 1000)::numeric, 1) AS km
  FROM idx.govmap_23_d882fbdb_493df16d a, pt
  WHERE ST_DWithin(a.geom::geography, pt.p, 15000)
  GROUP BY 1
),
co AS MATERIALIZED (
  SELECT "שם חברה" AS name, "תאור חברה" AS descr, "קוד ישוב"::int AS code,
         to_date("תאריך התאגדות", 'DD/MM/YYYY') AS dt
  FROM public.append_ica_companies_cc6286ac
  WHERE "תאריך התאגדות" LIKE '%/2025' AND "קוד ישוב" IS NOT NULL
)
SELECT co.name AS חברה, s.name AS יישוב, n.km AS מרחק_קמ,
       co.dt AS תאריך_התאגדות, co.descr AS תיאור
FROM co
JOIN near n USING (code)
JOIN public.over_settlements s ON s.code = n.code
ORDER BY co.dt DESC`,
  },
  {
    group: "מרחב על מאגרים שאינם מפות",
    label: "מפה: היישובים שבהם נפתחו הכי הרבה חברות ב-2025",
    sql: `-- הכיוון ההפוך: לוקחים ספירה ממאגר טבלאי ומחזירים אותה כפוליגונים,
-- כדי לצייר אותה על המפה. ST_Union מאחד את האזורים הסטטיסטיים של כל
-- יישוב לצורה אחת, כך שכל יישוב הוא שורה אחת ומצוירת פעם אחת.
WITH new_co AS (
  SELECT "קוד ישוב"::int AS code, count(*) AS companies
  FROM public.append_ica_companies_cc6286ac
  WHERE "תאריך התאגדות" LIKE '%/2025'
  GROUP BY 1
),
areas AS (
  SELECT over_settlement_code(shem_yishuv) AS code, shem_yishuv AS name,
         ST_AsText(ST_Union(geom)) AS geometry_wkt
  FROM idx.govmap_23_d882fbdb_493df16d
  WHERE over_settlement_code(shem_yishuv) IN (
    SELECT code FROM new_co ORDER BY companies DESC LIMIT 15
  )
  GROUP BY 1, 2
)
SELECT a.name AS יישוב, c.companies AS חברות_חדשות_2025, a.geometry_wkt
FROM areas a JOIN new_co c USING (code)
ORDER BY חברות_חדשות_2025 DESC`,
  },
  // Crime per capita: the police file is a case list with a CBS settlement code
  // and no geometry, so both the shape and the denominator are borrowed from the
  // CBS statistical-areas layer — the same layer answers "where is it" and "how
  // many people live there", which keeps the two sides of the rate consistent.
  // Two numbers belong in the reader's head: ~11% of 2025 cases carry no
  // settlement code at all, and the rate is cases-per-RESIDENT, so a city with a
  // large daytime or tourist population (אילת, ת"א) is measured against a
  // denominator that is not really who is there.
  {
    group: "מרחב על מאגרים שאינם מפות",
    label: "מפה: גניבות רכב ל-1,000 תושבים, 2025",
    sql: `-- קובץ תיקי הפשיעה של המשטרה (data.gov.il, 2025 — ארבעת הרבעונים,
-- 395 אלף תיקים) אינו מפה: יש בו סמל יישוב ולא גיאומטריה. שכבת האזורים
-- הסטטיסטיים של הלמ"ס נותנת גם את הצורה וגם את האוכלוסייה, ולכן המונה
-- והמכנה של השיעור מגיעים מאותו מקור.
--
-- "גניבת רכב" היא סוג עבירה אחד ומדויק — 'גניבה שמוש רכב ללא רשות'.
-- לא לבלבל עם 'גניבה מתוך רכב' או 'גניבת חלקי רכב': אלה עבירות אחרות.
--
-- ה-ST_Union מצומצם בכוונה לרשימת היישובים שכבר סוננו (CTE keep) ולא רץ
-- על כל היישובים בארץ — זה ההבדל בין 3.5 שניות ל-6.5.
--
-- כיסוי: 15,553 מתוך 17,536 תיקי גניבת רכב ב-2025 נושאים סמל יישוב,
-- ו-14,829 מהם ביישובים שמוצגים כאן (20 אלף תושבים ומעלה).
WITH theft AS (
  SELECT "YeshuvKod"::int AS code, count(*) AS cases
  FROM public.append_crime_records_data_69a37f7d
  WHERE "YeshuvKod" ~ '^[0-9]+$'
    AND "StatisticType" = 'גניבה שמוש רכב ללא רשות'
  GROUP BY 1
),
pop AS (
  SELECT "SEMEL_YISHUV"::int AS code, max("SHEM_YISHUV") AS name,
         sum(NULLIF("Pop_Total",'')::numeric) AS pop
  FROM public.append_cbs_pub_file_a74ad779_a13c151c
  WHERE "SEMEL_YISHUV" ~ '^[0-9]+$'
  GROUP BY 1
),
keep AS (
  SELECT p.code, p.name, p.pop, t.cases
  FROM pop p JOIN theft t USING (code)
  WHERE p.pop >= 20000
),
geo AS (
  SELECT "SEMEL_YISHUV"::int AS code, ST_Union(geom) AS geom
  FROM public.append_cbs_pub_file_a74ad779_a13c151c
  WHERE "SEMEL_YISHUV"::int IN (SELECT code FROM keep)
  GROUP BY 1
)
SELECT round(1000.0 * k.cases / k.pop, 2) AS "גניבות רכב ל-1000 תושבים",
       k.name AS "יישוב", k.cases AS "תיקי גניבת רכב", round(k.pop) AS "אוכלוסייה",
       ST_AsText(g.geom) AS geometry_wkt
FROM keep k JOIN geo g USING (code)
ORDER BY 1 DESC`,
  },
  {
    group: "מרחב על מאגרים שאינם מפות",
    label: "מפה: עבירות אלימות ל-1,000 תושבים, 2025",
    sql: `-- אותו שלד כמו מפת גניבות הרכב, אבל כאן ההגדרה היא ההחלטה: בקובץ
-- המשטרה אין קבוצה בשם "אלימות". מה שנספר כאן הוא עבירות נגד גוף
-- ונגד חיי אדם, בלי עבירות הרשלנות שנכללות באותן קבוצות, ובתוספת שוד
-- שמסווג אצל המשטרה כעבירת רכוש. רוצים הגדרה אחרת — משנים את ה-WHERE
-- ב-CTE הראשון, שם ורק שם.
--
-- עמודת "מתוכם עבירות נגד חיי אדם" (רצח, נסיון לרצח, הריגה) נשארת בנפרד
-- כי היא כמה סדרי גודל קטנה יותר ונבלעת בשיעור הכולל.
--
-- כיסוי: 53,195 מתוך 59,052 תיקי אלימות ב-2025 נושאים סמל יישוב,
-- ו-48,194 מהם ביישובים שמוצגים כאן.
WITH violent AS (
  SELECT "YeshuvKod"::int AS code, count(*) AS cases,
         count(*) FILTER (WHERE "StatisticGroup" = 'עבירות נגד אדם') AS life
  FROM public.append_crime_records_data_69a37f7d
  WHERE "YeshuvKod" ~ '^[0-9]+$'
    AND (
      ("StatisticGroup" IN ('עבירות נגד גוף', 'עבירות נגד אדם')
        AND "StatisticType" NOT IN ('רשלנות ופחזות פלילית',
                                    'גרימת מות ברשלנות', 'גרימת מות ברשלנות - ת.ד.'))
      OR "StatisticType" IN ('שוד', 'שוד בנסיבות חמורות')
    )
  GROUP BY 1
),
pop AS (
  SELECT "SEMEL_YISHUV"::int AS code, max("SHEM_YISHUV") AS name,
         sum(NULLIF("Pop_Total",'')::numeric) AS pop
  FROM public.append_cbs_pub_file_a74ad779_a13c151c
  WHERE "SEMEL_YISHUV" ~ '^[0-9]+$'
  GROUP BY 1
),
keep AS (
  SELECT p.code, p.name, p.pop, v.cases, v.life
  FROM pop p JOIN violent v USING (code)
  WHERE p.pop >= 20000
),
geo AS (
  SELECT "SEMEL_YISHUV"::int AS code, ST_Union(geom) AS geom
  FROM public.append_cbs_pub_file_a74ad779_a13c151c
  WHERE "SEMEL_YISHUV"::int IN (SELECT code FROM keep)
  GROUP BY 1
)
SELECT round(1000.0 * k.cases / k.pop, 2) AS "עבירות אלימות ל-1000 תושבים",
       k.name AS "יישוב", k.cases AS "תיקי אלימות",
       k.life AS "מתוכם עבירות נגד חיי אדם", round(k.pop) AS "אוכלוסייה",
       ST_AsText(g.geom) AS geometry_wkt
FROM keep k JOIN geo g USING (code)
ORDER BY 1 DESC`,
  },
  // The hardest version of the same idea: the register that has the place is
  // ALSO non-spatial. The ballot register (רשות האוכלוסין) holds street+house
  // per polling station but no coordinates, so the address itself has to be
  // matched — after normalising it — against two layers that do carry geometry.
  // Coverage is the finding, not a footnote: 87 of Haifa's 134 polling sites
  // match on the exact house number, 15 more fall back to the street centre,
  // and 32 have no donor address at all and are dropped by the final WHERE.
  {
    group: "מרחב על מאגרים שאינם מפות",
    label: "מפה: אחוז ההצבעה לרשימה ג׳ בחיפה, לפי מקום ההצבעה",
    sql: `-- שלושה מאגרים שאף אחד מהם אינו מפה של קלפיות: תוצאות האמת של הכנסת
-- ה-21, מרשם הקלפיות (רחוב+מספר בית, בלי קואורדינטות), ושתי שכבות ממ"ג
-- שמהן "שואלים" את הגיאומטריה לפי הכתובת.
--
-- מפתח החיבור בין התוצאות למרשם אינו שוויון: המרשם ממספר תחנה (1010)
-- והתוצאות מפצלות אותה לתת-קלפיות (101.1 … 101.4), ולכן
-- floor(מספר קלפי) מול סמל קלפי/10.
--
-- הכתובות מנורמלות לפני ההשוואה — הסרת "רח׳ / שד׳ / דרך / סמ׳", גרשיים
-- ורווחים כפולים — אחרת רוב הכתובות אינן נפגשות. קודם מנסים התאמה
-- לכתובת המדויקת, ורק אם אין נופלים למרכז הרחוב; עמודת "דיוק המיקום"
-- אומרת לכל נקודה מה קרה. 102 מתוך 134 מקומות ההצבעה בחיפה נמצאו כך.
WITH norm AS (SELECT '^(שד|רח|דרך|סמ)[[:space:]]+' AS pre),
v AS (
  SELECT floor(("מספר קלפי")::numeric) AS station,
         "מספר קלפי" AS kalpi, ("כשרים")::int AS kosher, ("ג")::int AS g
  FROM public.append_votes_knesset_1c9517e7
  WHERE "סמל ישוב" = '4000'
),
p AS (
  SELECT DISTINCT ON (("סמל קלפי")::numeric / 10)
         ("סמל קלפי")::numeric / 10 AS station,
         btrim("שם רחוב") AS street, btrim("מספר בית") AS hnum,
         btrim("תיאור מקום הקלפי") AS place
  FROM public.append_voting_polls_89252354
  WHERE "סמל ישוב" = '4000'
  ORDER BY 1
),
donor AS (
  SELECT btrim(regexp_replace(regexp_replace(translate(street_name,'"''״׳',''),
           (SELECT pre FROM norm),''),'[[:space:]]+',' ','g')) AS nstreet,
         btrim(house_num) AS hnum, geom
  FROM idx.govmap_401_19bf0a23_083d0295 WHERE citycode = '4000'
  UNION ALL
  SELECT btrim(regexp_replace(regexp_replace(translate(
           regexp_replace(address,'[[:space:]]+[0-9]+[א-ת]?$',''),'"''״׳',''),
           (SELECT pre FROM norm),''),'[[:space:]]+',' ','g')),
         substring(address from '([0-9]+)[א-ת]?$'), geom
  FROM idx.govmap_217784_6ad50db7_58154fe8
  WHERE address ~ '[0-9]+[א-ת]?$'
),
exact  AS (SELECT nstreet, hnum, ST_Centroid(ST_Collect(geom)) AS geom FROM donor GROUP BY 1,2),
street AS (SELECT nstreet,       ST_Centroid(ST_Collect(geom)) AS geom FROM donor GROUP BY 1),
site AS (
  SELECT p.place, p.street || ' ' || p.hnum AS addr,
         btrim(regexp_replace(regexp_replace(translate(p.street,'"''״׳',''),
           (SELECT pre FROM norm),''),'[[:space:]]+',' ','g')) AS nstreet,
         p.hnum,
         sum(v.kosher) AS kosher, sum(v.g) AS g, count(*) AS n_kalpi,
         string_agg(v.kalpi || ' (' || round(100.0*v.g/NULLIF(v.kosher,0),1) || '%)',
                    ', ' ORDER BY v.kalpi::numeric) AS kalpiot
  FROM v JOIN p USING (station)
  GROUP BY 1,2,3,4
)
SELECT round(100.0 * s.g / NULLIF(s.kosher,0), 2) AS "אחוז ג",
       s.g AS "קולות ג", s.kosher AS "קולות כשרים", s.n_kalpi AS "מספר קלפיות",
       s.place AS "מקום ההצבעה", s.addr AS "כתובת", s.kalpiot AS "פירוט לפי קלפי",
       CASE WHEN e.geom IS NOT NULL THEN 'כתובת מדויקת' ELSE 'מרכז הרחוב' END AS "דיוק המיקום",
       ST_AsText(COALESCE(e.geom, st.geom)) AS geometry_wkt
FROM site s
LEFT JOIN exact  e  ON e.nstreet  = s.nstreet AND e.hnum = s.hnum
LEFT JOIN street st ON st.nstreet = s.nstreet
WHERE COALESCE(e.geom, st.geom) IS NOT NULL
ORDER BY 1 DESC`,
  },
];

// Dropdown groups, in the learning order above.
const EXAMPLE_GROUPS = ["צעדים ראשונים", "סינון, חיפוש וקיבוץ", "JOIN בין מאגרים שונים",
                        "שאילתות מרחביות (מפה)", "הצלבה לפי יישוב", "מרחב על מאגרים שאינם מפות"];

export default function DataSqlPage() {
  useDocumentTitle("מאגר הנתונים — ממשק SQL");
  const [searchParams, setSearchParams] = useSearchParams();

  const [tables, setTables] = useState<CatalogTable[]>([]);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [filter, setFilter] = useState("");
  // Facet filters (PostGIS + content field-flags). A Set of active FILTER_FACETS
  // keys — AND-combined — kept out of the free-text search on purpose: these are
  // properties of the table, not words in its name. A Set (not a bool per facet)
  // so the list of facets can grow without new state.
  const [activeFacets, setActiveFacets] = useState<Set<string>>(new Set());
  const toggleFacet = useCallback((key: string) => {
    setActiveFacets((prev) => {
      const next = new Set(prev);
      next.has(key) ? next.delete(key) : next.add(key);
      return next;
    });
  }, []);
  const [selected, setSelected] = useState<string | null>(searchParams.get("table"));
  const [detail, setDetail] = useState<CatalogTableDetail | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  // Explicit per-source expand/collapse overrides (see isOpen below).
  const [openGroups, setOpenGroups] = useState<Record<string, boolean>>({});

  const [sqlText, setSqlText] = useState(() => sqlFromUrl(searchParams) || PLACEHOLDER_SQL);
  const [sqlResult, setSqlResult] = useState<(KnessetDbSqlResult & HistoryEngineInfo) | null>(null);
  // "כולל היסטוריה": read through a ref so runFetch keeps its stable identity.
  const [includeHistory, setIncludeHistory] = useState(false);
  const includeHistoryRef = useRef(false);
  includeHistoryRef.current = includeHistory;
  const [sqlError, setSqlError] = useState<string | null>(null);
  // The server-side export is a fetch now (it has to carry the bearer token),
  // so it has the two things a link never had: a pending state and an error
  // that lands in the same place as every other console error — which is what
  // makes the sign-in notice appear instead of a downloaded 401 page.
  const [exporting, setExporting] = useState(false);
  const runExport = async (go: () => Promise<void>) => {
    setExporting(true);
    setSqlError(null);
    try {
      await go();
    } catch (e) {
      setSqlError(e instanceof Error ? e.message : "הייצוא נכשל");
    } finally {
      setExporting(false);
    }
  };
  const [sqlRunning, setSqlRunning] = useState(false);
  // Post-run cooldown: keeps "run" locked briefly after each query so rapid
  // repeated runs (impatient clicking / holding Ctrl+Enter) can't machine-gun
  // the endpoint and trip Cloudflare's rate limit. busyRef is the SYNCHRONOUS
  // guard (state updates are async, so a burst could slip through before
  // sqlRunning flips) covering the button, the keyboard shortcut, and snippet
  // buttons alike.
  const [sqlCooldown, setSqlCooldown] = useState(false);
  const busyRef = useRef(false);
  const [runId, setRunId] = useState(0);
  // The SQL text that produced the current sqlResult (not the editor draft) —
  // drives the "which tables feed this query" indication.
  const [executedSql, setExecutedSql] = useState("");
  const sqlEditorRef = useRef<SqlEditorHandle>(null);
  const placeholderRef = useRef(!sqlFromUrl(searchParams));

  // ?share=<slug> — a short link (/s/<slug>) redirects here. The query lives
  // server-side, so the address bar never had to carry it. Once resolved the
  // console behaves exactly as if the long `?q=` link had been opened, EXCEPT
  // for a query too long to encode into a URL: there the slug stays in the
  // address bar as the only way back, which is strictly better than the old
  // behaviour of silently dropping the query on reload.
  const [shareError, setShareError] = useState<string | null>(null);
  const hydratedShare = useRef<string | null>(null);
  useEffect(() => {
    const slug = searchParams.get("share");
    if (!slug || hydratedShare.current === slug) return;
    hydratedShare.current = slug;
    dataCatalog
      .readShare(slug)
      .then(({ sql, params }) => {
        setShareError(null);
        setSqlText(sql);
        placeholderRef.current = false;
        const next = new URLSearchParams(params || "");
        putSqlInUrl(next, sql);
        // Only keep the slug when the query itself could not travel in the URL.
        if (!next.get("q")) next.set("share", slug);
        setSearchParams(next, { replace: true });
        setSelected(next.get("table"));
        runFetch(sql);
      })
      .catch(() => setShareError("הקישור המקוצר לא נמצא או שפג תוקפו"));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [searchParams]);

  useEffect(() => {
    dataCatalog
      .tables()
      .then((r) => { setTables(r.tables); setLoadError(null); })
      .catch((e) => setLoadError(e?.message || "שגיאה בטעינת רשימת הטבלאות"))
      .finally(() => setLoading(false));
  }, []);

  const byName = useMemo(() => {
    const m = new Map<string, CatalogTable>();
    for (const t of tables) m.set(t.table, t);
    return m;
  }, [tables]);

  // Autocomplete: every table + every distinct column (with the tables it's in).
  // A column also carries its Hebrew caption where the source documents one, so
  // the box can be searched in the language the data is in — GovMap layers name
  // their columns `shem_yishuv`, which nobody guesses. The first caption wins
  // when the same machine name means the same thing in several layers.
  const sqlSuggestions = useMemo<SqlSuggestion[]>(() => {
    const out: SqlSuggestion[] = [];
    const colTables = new Map<string, Set<string>>();
    const colAlias = new Map<string, string>();
    for (const t of tables) {
      out.push({ value: t.table, kind: "table", hint: displayName(t) });
      for (const c of t.columns) {
        if (!colTables.has(c.name)) colTables.set(c.name, new Set());
        colTables.get(c.name)!.add(t.table);
        if (c.alias && !colAlias.has(c.name)) colAlias.set(c.name, c.alias);
      }
    }
    for (const [name, ts] of colTables) {
      const arr = [...ts];
      out.push({
        value: name, kind: "column", alias: colAlias.get(name),
        hint: arr.length <= 3 ? arr.join(", ") : `${arr.length} טבלאות`,
      });
    }
    return out;
  }, [tables]);

  // Grouped + filtered table browser, mirroring the /sources hierarchy: one
  // collapsible group per source (by the same sourceBadgeFor id), sorted by size
  // like the Sources page. Search matches table name, title/description, source
  // label and tag names.
  const groups = useMemo(() => {
    const f = filter.trim().toLowerCase();
    const shown = tables.filter((t) => {
      for (const facet of FILTER_FACETS) {
        if (activeFacets.has(facet.key) && !facet.test(t)) return false;
      }
      if (!f) return true;
      const badge = badgeOf(t);
      return (
        t.table.toLowerCase().includes(f) ||
        t.title.toLowerCase().includes(f) ||
        (t.description || "").toLowerCase().includes(f) ||
        badge.label.toLowerCase().includes(f) ||
        t.tags.some((tag) => tag.toLowerCase().includes(f)) ||
        // …and by what the table's FIELDS are called in Hebrew. A layer titled
        // "אזורים סטטיסטיים" is the answer to a search for "אוכלוסייה", but the
        // word appears only in a column caption — never in its name or title.
        t.columns.some((c) => c.alias && c.alias.includes(filter.trim()))
      );
    });
    const m = new Map<string, { badge: Badge; list: CatalogTable[] }>();
    for (const t of shown) {
      const badge = badgeOf(t);
      if (!m.has(badge.id)) m.set(badge.id, { badge, list: [] });
      m.get(badge.id)!.list.push(t);
    }
    for (const g of m.values()) {
      g.list.sort((x, y) => displayName(x).localeCompare(displayName(y), "he"));
    }
    // Official public sources first (by size), then PROCESSED sources (odata /
    // ocal) always last — they render below a clear divider.
    const isProcessed = (g: { badge: Badge }) => (PROCESSED_BADGE_IDS.has(g.badge.id) ? 1 : 0);
    return [...m.values()].sort(
      (a, b) => isProcessed(a) - isProcessed(b) || b.list.length - a.list.length,
    );
  }, [filter, tables, activeFacets]);

  // Per-facet counts — shown on each chip so the number is visible before
  // clicking, and so "0" reads as "none yet" rather than a broken filter. A
  // facet with 0 matches is hidden entirely.
  const facetCounts = useMemo(
    () => Object.fromEntries(FILTER_FACETS.map((f) => [f.key, tables.filter(f.test).length])),
    [tables],
  );

  const shownTables = useMemo(() => groups.flatMap((g) => g.list), [groups]);

  // Index of the first PROCESSED source group — the divider goes above it.
  const firstProcessedIdx = useMemo(
    () => groups.findIndex((g) => PROCESSED_BADGE_IDS.has(g.badge.id)),
    [groups],
  );

  // Which source group the currently-selected table lives in (kept open).
  const selectedGroupId = useMemo(() => {
    const t = selected ? tables.find((x) => x.table === selected) : null;
    return t ? badgeOf(t).id : null;
  }, [selected, tables]);

  const filterActive = filter.trim().length > 0;
  // Collapsed by default so the page opens as a readable list of SOURCES; a
  // search (or the selected table's group) auto-opens, and an explicit toggle
  // always wins.
  const isOpen = (id: string) =>
    openGroups[id] !== undefined ? openGroups[id] : (filterActive || id === selectedGroupId);
  const toggleGroup = (id: string) =>
    setOpenGroups((p) => ({ ...p, [id]: !isOpen(id) }));
  const setAllGroups = (open: boolean) =>
    setOpenGroups(Object.fromEntries(groups.map((g) => [g.badge.id, open])));

  const sqlSchemaTables = useMemo<SchemaTable[]>(
    () => shownTables.slice(0, 80).map((t) => ({
      table: t.table,
      columns: t.columns.map((c) => c.name),
      description: displayName(t),
      aliases: Object.fromEntries(
        t.columns.filter((c) => c.alias).map((c) => [c.name, c.alias as string]),
      ),
    })),
    [shownTables],
  );

  const loadDetail = useCallback((table: string) => {
    setDetailLoading(true);
    setDetail(null);
    dataCatalog
      .tableDetail(table)
      .then(setDetail)
      .catch(() => setDetail(null))
      .finally(() => setDetailLoading(false));
  }, []);

  // Restore a deep-linked ?table= once the catalog is present.
  useEffect(() => {
    if (selected && byName.has(selected) && !detail && !detailLoading) {
      loadDetail(selected);
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [byName]);

  const pickTable = (t: CatalogTable) => {
    setSelected(t.table);
    loadDetail(t.table);
    const next = new URLSearchParams(searchParams);
    next.set("table", t.table);
    setSearchParams(next, { replace: true });
    // Seed the editor with a ready query (unless the user already typed one).
    if (placeholderRef.current || !sqlText.trim() || sqlText === PLACEHOLDER_SQL) {
      const ref = t.schema === "knesset" ? t.table : t.table;
      setSqlText(`SELECT *\nFROM ${ref}\nLIMIT 100`);
      placeholderRef.current = false;
    }
  };

  // The fetch half of "run" — no URL writes (callers own the searchParams
  // update; two setSearchParams in one tick clobber each other in react-router).
  const runFetch = useCallback((sql: string) => {
    if (busyRef.current) return;          // already running or in cooldown — ignore
    busyRef.current = true;
    setSqlRunning(true);
    setSqlError(null);
    dataCatalog
      .sql(sql, includeHistoryRef.current)
      .then((r) => { setSqlResult(r); setSqlError(null); setRunId((n) => n + 1); setExecutedSql(sql); })
      .catch((e) => { setSqlResult(null); setSqlError(e?.message || "שגיאה"); setExecutedSql(""); })
      .finally(() => {
        setSqlRunning(false);
        setSqlCooldown(true);
        // ~1s cooldown → caps runs at roughly 1/sec, well under any rate limit.
        setTimeout(() => { busyRef.current = false; setSqlCooldown(false); }, 1000);
      });
  }, []);

  // Catalog tables referenced by the executed query (word-boundary scan of the
  // SQL — catches FROM/JOIN/CTE references, quoted or schema-qualified alike).
  const usedTables = useMemo(() => {
    const used = new Set<string>();
    if (!executedSql || !sqlResult) return used;
    for (const t of tables) {
      const esc = t.table.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      if (new RegExp(`\\b${esc}\\b`, "i").test(executedSql)) used.add(t.table);
    }
    return used;
  }, [executedSql, sqlResult, tables]);

  const runSql = useCallback((sqlArg?: string) => {
    const sql = (typeof sqlArg === "string" ? sqlArg : sqlText).trim();
    if (!sql) return;
    setSearchParams((prev) => {
      const next = new URLSearchParams(prev);
      putSqlInUrl(next, sql);
      return next;
    }, { replace: true });
    runFetch(sql);
  }, [sqlText, setSearchParams, runFetch]);

  // "גרף מהיר" from the table cube: load the generated SQL into the editor, put
  // the chart config + sql in the URL in ONE write (SqlChartPanel opens the
  // chart when the result lands), run, and bring the console into view.
  const quickChart = useCallback((sql: string, chartParams: Record<string, string>) => {
    setSqlText(sql);
    placeholderRef.current = false;
    setSearchParams((prev) => {
      const next = new URLSearchParams(prev);
      for (const k of CHART_PARAM_KEYS) next.delete(k);
      for (const [k, v] of Object.entries(chartParams)) next.set(k, v);
      putSqlInUrl(next, sql);
      return next;
    }, { replace: true });
    runFetch(sql);
    window.scrollTo({ top: 0, behavior: "smooth" });
  }, [runFetch, setSearchParams]);

  // Clear: back to an empty console — editor, result, chart and error — and
  // strip the query out of the URL too, so a reload or a shared link does not
  // resurrect what was just cleared. One setSearchParams write, since two in a
  // tick clobber each other in react-router.
  //
  // The cleared text is kept so it can be put back. A console is where people
  // build a query over several minutes, and a clear button with no way back is
  // one misclick away from destroying that — which is how a button ends up
  // never being used.
  const clearedRef = useRef<string | null>(null);
  const [cleared, setCleared] = useState(false);
  const clearedTimer = useRef<number | undefined>(undefined);

  const clearConsole = useCallback(() => {
    clearedRef.current = sqlText;
    setSqlText("");
    setSqlResult(null);
    setSqlError(null);
    setExecutedSql("");
    placeholderRef.current = false;
    setSearchParams((prev) => {
      const next = new URLSearchParams(prev);
      next.delete("sql");
      next.delete("q");
      for (const k of CHART_PARAM_KEYS) next.delete(k);
      return next;
    }, { replace: true });
    // The offer to undo is temporary on purpose: it is for the misclick, not a
    // second clipboard.
    setCleared(true);
    window.clearTimeout(clearedTimer.current);
    clearedTimer.current = window.setTimeout(() => setCleared(false), 12000);
    sqlEditorRef.current?.focus();
  }, [sqlText, setSearchParams]);

  // Share: the link that reopens this console — the query AND whatever chart or
  // map settings are in the URL, so what the other person gets is the view, not
  // just the SQL.
  //
  // A query too long for a URL still has to be shareable, which is the case the
  // old silent cap left with nothing at all: the console simply stopped writing
  // `q` and the address bar quietly held a stale query (or none). So the button
  // degrades to copying the SQL itself and says which of the two it did.
  const [shared, setShared] = useState<"link" | "sql" | "failed" | null>(null);
  const sharedTimer = useRef<number | undefined>(undefined);
  useEffect(() => () => window.clearTimeout(sharedTimer.current), []);

  const shareQuery = useCallback(async () => {
    const sql = sqlText.trim();
    if (!sql) return;

    // Preferred form: store the view server-side and hand out /s/<slug>. The
    // link stops growing with the query, and a query too long for a URL becomes
    // shareable at all — which the `?q=` form could never do.
    let payload: string | null = null;
    let state: "link" | "sql" | "failed" = "sql";
    const view = new URLSearchParams();
    for (const k of [...CHART_PARAM_KEYS, "table"]) {
      const v = searchParams.get(k);
      if (v) view.set(k, v);
    }
    try {
      const { path } = await dataCatalog.createShare(sql, view.toString());
      payload = `${window.location.origin}${path}`;
      state = "link";
    } catch {
      // Share store unreachable (offline, rate-limited, migration not applied).
      // Fall back to the long self-contained link, and to the raw SQL when even
      // that cannot carry the query — the pre-existing behaviour, unchanged.
      const q = encodedSql(sql);
      if (q) {
        const next = new URLSearchParams(searchParams);
        next.delete("sql");
        next.delete("share");
        next.set("q", q);
        payload = `${window.location.origin}/data?${next.toString()}`;
        state = "link";
      } else {
        payload = sql;
        state = "sql";
      }
    }

    try {
      await navigator.clipboard.writeText(payload);
    } catch {
      // Clipboard blocked (insecure context, permission). Saying so beats a
      // button that looks like it worked.
      state = "failed";
    }
    setShared(state);
    window.clearTimeout(sharedTimer.current);
    sharedTimer.current = window.setTimeout(() => setShared(null), 6000);
  }, [sqlText, searchParams]);

  const undoClear = useCallback(() => {
    if (clearedRef.current === null) return;
    setSqlText(clearedRef.current);
    clearedRef.current = null;
    setCleared(false);
    window.clearTimeout(clearedTimer.current);
    sqlEditorRef.current?.focus();
  }, []);

  useEffect(() => () => window.clearTimeout(clearedTimer.current), []);

  // Load a generated snippet (from the profile's JOIN helper) into the editor,
  // scroll up, and optionally run it.
  const useSql = useCallback((sql: string, run = false) => {
    setSqlText(sql);
    placeholderRef.current = false;
    if (run) runSql(sql);
    window.scrollTo({ top: 0, behavior: "smooth" });
  }, [runSql]);

  const selectedTable = selected ? byName.get(selected) || null : null;
  // Hebrew caption of a column of the OPEN table (empty for every source that
  // already names its columns in Hebrew — most of them).
  const aliasOf = (col: string) =>
    selectedTable?.columns.find((c) => c.name === col)?.alias;

  return (
    <div className="container mt-3">
      <DataTabs active="console" />
      <div className="page-header" style={{ marginBottom: "0.75rem" }}>
        <h1 style={{ margin: 0 }}>מאגר הנתונים — ממשק SQL מרכזי</h1>
        <div className="text-sm text-muted" style={{ marginTop: "0.35rem", lineHeight: 1.7 }}>
          תשאול חופשי (קריאה בלבד) מעל <strong>כל הטבלאות של האתר</strong> במקום אחד — כל
          מאגר שנשמר כטבלה ניתנת-לתשאול ובנוסף 48 טבלאות מסד הנתונים של הכנסת.
          בחרו טבלה מהרשימה כדי לראות דוגמה מהתוכן, פרטי המקור, קישור למקור והורדת הקבצים
          הגולמיים — או כתבו SQL חופשי (כולל JOIN בין מאגרים).
        </div>
      </div>

      {/* SQL console */}
      <PlainSummary>
        העמוד הזה נותן לשאול שאלות על הנתונים של האתר. אפשר לבחור טבלה מהרשימה ולראות דוגמה מהתוכן שלה, ואפשר לכתוב שאילתה בשפת <Abbr>SQL</Abbr>. אי אפשר לשנות או למחוק כלום — הכול לקריאה בלבד. אם לא ברור מאיפה להתחיל, לחצו על אחת הדוגמאות המוכנות והיא תיכתב בשבילכם.
      </PlainSummary>

      <div className="card" style={{ padding: "1rem", marginBottom: "1rem" }}>
        <div className="flex" style={{ gap: "0.75rem", alignItems: "center", flexWrap: "wrap", marginBottom: "0.5rem" }}>
          <strong style={{ fontSize: "0.95rem" }}>{"</>"} קונסולת SQL</strong>
          {/* Mirrors data_catalog.CONSOLE_SEARCH_PATH. It drifted once already:
              this line still said "public, knesset" long after idx joined the
              path, so the console was telling users they had to qualify tables
              that in fact resolved bare. */}
          <span className="text-sm text-muted">SELECT בלבד · עד 1,000 שורות בתצוגה · search_path: public, knesset, idx, odata, ocal, extensions, postgis</span>
          <CopySchemaButton url={dataCatalog.schemaTxtUrl(selectedTable?.table)} />
          <select
            aria-label="שאילתות לדוגמה"
            value=""
            onChange={(e) => {
              const ex = EXAMPLES.find((x) => x.label === e.target.value);
              if (ex) { setSqlText(ex.sql); setSqlResult(null); setSqlError(null); placeholderRef.current = false; }
            }}
            style={{ marginInlineStart: "auto", padding: "0.3rem 0.5rem", border: "1px solid var(--border)", borderRadius: 4, fontSize: "0.82rem", maxWidth: 260 }}
          >
            <option value="">דוגמאות…</option>
            {EXAMPLE_GROUPS.map((g) => (
              <optgroup key={g} label={g}>
                {EXAMPLES.filter((ex) => ex.group === g).map((ex) => (
                  <option key={ex.label} value={ex.label}>{ex.label}</option>
                ))}
              </optgroup>
            ))}
          </select>
        </div>
        {/* The free-text ANSWER box that used to sit here is retired — it
            found the right dataset 87% of the time but correctly refused only
            56%, so out-of-scope questions came back as confident answers from
            unrelated datasets. Its retrieval now powers the guided explorer,
            where a person picks from a shortlist instead. */}
        <div className="text-sm" style={{ marginBottom: "0.6rem", padding: "0.45rem 0.7rem",
                                          background: "var(--surface-2)", borderRadius: 6 }}>
          לא בטוחים באיזה מאגר להשתמש?{" "}
          <Link to="/data/explore" style={{ color: "var(--primary)", fontWeight: 600 }}>
            תארו מה אתם מחפשים ונציע מאגרים →
          </Link>
        </div>
        <h2 className="sr-only">כתיבת שאילתה</h2>
        <SqlHelpNote casing="preserve" />
        <SchemaReference
          tables={sqlSchemaTables}
          onInsert={(n) => sqlEditorRef.current?.insertIdentifier(n)}
        />
        <SqlEditor
          ref={sqlEditorRef}
          value={sqlText}
          onChange={setSqlText}
          onRun={runSql}
          suggestions={sqlSuggestions}
          rows={6}
        />
        <div className="flex" style={{ gap: "0.75rem", alignItems: "center", marginTop: "0.5rem", flexWrap: "wrap" }}>
          <button
            type="button" onClick={() => runSql()} disabled={sqlRunning || sqlCooldown}
            title={sqlCooldown ? "המתנה קצרה בין הרצות (מניעת חסימת קצב)" : undefined}
            style={{
              padding: "0.4rem 1.1rem", borderRadius: 4, border: "none", fontWeight: 600,
              background: "var(--fill-brand)", color: "var(--on-fill-brand)",
              cursor: (sqlRunning || sqlCooldown) ? "wait" : "pointer",
              opacity: (sqlRunning || sqlCooldown) ? 0.7 : 1,
            }}
          >
            {sqlRunning ? "מריץ…" : sqlCooldown ? "רגע…" : "▶ הרץ"}
          </button>
          <span className="text-sm text-muted">Ctrl/⌘+Enter</span>
          <HistoryToggle checked={includeHistory} onChange={setIncludeHistory} general />
          {(sqlText.trim() || sqlResult || sqlError) && (
            <button
              type="button"
              onClick={clearConsole}
              title="ניקוי העורך, התוצאה והתרשים — והסרת השאילתה מכתובת העמוד"
              style={{
                fontSize: "0.82rem", padding: "0.3rem 0.7rem", borderRadius: 4,
                border: "1px solid var(--border)", background: "none",
                color: "var(--text-muted)", cursor: "pointer",
              }}
            >
              <span aria-hidden="true">✕</span> נקה
            </button>
          )}
          {shareError && (
            <span
              role="status"
              style={{
                fontSize: "0.78rem", padding: "0.2rem 0.5rem", borderRadius: 4,
                background: "var(--tint-bad-bg)", color: "var(--tint-bad-fg)",
                border: "1px solid var(--tint-bad-bd)",
              }}
            >
              {shareError}
            </span>
          )}
          {sqlText.trim() && (
            <button
              type="button"
              onClick={shareQuery}
              title="העתקת קישור קצר שפותח את הקונסולה עם השאילתה הזו (וגם עם הגדרות המפה/התרשים)"
              style={{
                fontSize: "0.82rem", padding: "0.3rem 0.7rem", borderRadius: 4,
                border: "1px solid var(--border)", background: "none",
                color: shared === "failed" ? "var(--danger)" : "var(--text-muted)",
                cursor: "pointer",
              }}
            >
              {shared === "link" ? "✓ הקישור הועתק"
                : shared === "sql" ? "✓ הועתק ה-SQL (ארוך מדי לקישור)"
                : shared === "failed" ? "העתקה נחסמה — סמנו והעתיקו ידנית"
                : "🔗 שיתוף"}
            </button>
          )}
          {cleared && (
            <button
              type="button"
              onClick={undoClear}
              style={{
                fontSize: "0.82rem", padding: "0.3rem 0.7rem", borderRadius: 4,
                border: "1px solid var(--primary)", background: "none",
                color: "var(--primary)", cursor: "pointer",
              }}
            >
              ↩ החזר את השאילתה
            </button>
          )}
          {sqlResult && (
            <span className="text-sm text-muted">
              {sqlResult.row_count.toLocaleString()} שורות{sqlResult.truncated ? " (נחתך ל-1,000)" : ""}
            </span>
          )}
          {sqlResult && sqlResult.rows.length > 0 && (
            <button
              type="button"
              onClick={() => downloadRowsCsv("over_query.csv", sqlResult.columns, sqlResult.rows)}
              style={{
                fontSize: "0.82rem", padding: "0.3rem 0.7rem", background: "none",
                color: "var(--primary)", border: "1px solid var(--primary)",
                borderRadius: 4, cursor: "pointer",
              }}
              title="הורדת התוצאה המוצגת כ-CSV"
            >
              &#8595; CSV — תוצאה
            </button>
          )}
          {sqlText.trim() && (
            <button
              type="button"
              className="card-export-link"
              disabled={exporting}
              onClick={() => void runExport(() => dataCatalog.exportCsv(sqlText))}
              style={{ fontSize: "0.82rem", color: "var(--text-muted)", textDecoration: "underline", background: "none", border: "none", padding: 0, cursor: "pointer" }}
              title="הרצת השאילתה בשרת וייצוא מלא (עד 200,000 שורות)"
            >
              {exporting ? "מייצא…" : "ייצוא מלא מהשרת (עד 200 אלף שורות)"}
            </button>
          )}
        </div>
        {/* Which tables feed this query — chips in the source's colors; click
            opens the table's cube. The browser list highlights the same set. */}
        {sqlResult && !sqlError && usedTables.size > 0 && (
          <div className="flex" style={{ gap: "0.35rem 0.4rem", alignItems: "center", flexWrap: "wrap", marginTop: "0.55rem" }}>
            <span className="text-sm text-muted" style={{ fontSize: "0.75rem" }}>
              {usedTables.size === 1 ? "הטבלה שבשאילתה:" : `${usedTables.size} טבלאות בשאילתה:`}
            </span>
            {[...usedTables].map((name) => {
              const t = byName.get(name)!;
              const b = badgeOf(t);
              return (
                <button
                  key={name}
                  type="button"
                  onClick={() => pickTable(t)}
                  title={`${displayName(t)} — ${b.label}. לחיצה פותחת את פרטי הטבלה.`}
                  style={{
                    display: "inline-flex", gap: "0.3rem", alignItems: "center",
                    fontSize: "0.72rem", fontWeight: 600, cursor: "pointer",
                    padding: "0.12rem 0.5rem", borderRadius: 9999,
                    border: `1px solid ${b.accent}`, background: b.bg, color: b.fg,
                  }}
                >
                  <code dir="ltr" style={{ unicodeBidi: "isolate", fontSize: "0.7rem", background: "none", color: "inherit" }}>{name}</code>
                </button>
              );
            })}
          </div>
        )}
        {sqlError && (
          isSignInRequired(sqlError)
            ? <SqlSignInNotice />
            : <div style={{ marginTop: "0.6rem", color: "var(--danger)", fontSize: "0.85rem", whiteSpace: "pre-wrap" }}>
                {sqlError}
              </div>
        )}
        {sqlResult && !sqlError && <EngineBadge result={sqlResult} />}
        {sqlResult && !sqlError && (
          <>
          <h2 className="sr-only">
            {`תוצאות השאילתה — ${sqlResult.rows.length} שורות, ${sqlResult.columns.length} עמודות`}
          </h2>
          <div tabIndex={0} role="region" aria-label="תוצאות השאילתה" className="scroll-region" style={{ marginTop: "0.6rem", overflowX: "auto", maxHeight: 420 }}>
            <table style={{ width: "100%", borderCollapse: "collapse", fontSize: "0.82rem", whiteSpace: "nowrap" }}>
              <caption className="sr-only">
                {`תוצאות השאילתה — ${sqlResult.rows.length} שורות, ${sqlResult.columns.length} עמודות`}
              </caption>
              <thead>
                <tr>
                  {sqlResult.columns.map((c) => (
                    <th scope="col" key={c} style={{ textAlign: "start", padding: "0.4rem 0.6rem", position: "sticky", top: 0, zIndex: 1, background: "var(--surface-2)", borderBottom: "2px solid var(--border)" }}>{c}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {sqlResult.rows.map((row, i) => (
                  <tr key={i} style={{ borderBottom: "1px solid var(--border)" }}>
                    {sqlResult.columns.map((c) => (
                      <td key={c} style={{ padding: "0.35rem 0.6rem" }}>{String(row[c] ?? "")}</td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          </>
        )}
      </div>

      {/* Charts over the current result */}
      {sqlResult && !sqlError && sqlResult.rows.length > 0 && (
        <>
          <h2 className="sr-only">תרשים מתוצאות השאילתה</h2>
          <SqlChartPanel columns={sqlResult.columns} rows={sqlResult.rows} resultId={runId} />
        </>
      )}


      {/* Table browser + detail cube */}
      <h2 className="sr-only">דפדוף בטבלאות האתר</h2>
      <div style={{ display: "flex", gap: "1rem", alignItems: "flex-start", flexWrap: "wrap" }}>
        <div className="card" style={{ flex: "1 1 340px", minWidth: 300, padding: "0.75rem", maxHeight: 620, overflowY: "auto" }}>
          <input
            type="search"
            value={filter}
            onChange={(e) => setFilter(e.target.value)}
            placeholder="חיפוש טבלה, מאגר, מקור או תגית…"
            aria-label="חיפוש טבלאות"
            style={{ width: "100%", padding: "0.4rem 0.6rem", border: "1px solid var(--border)", borderRadius: 4, marginBottom: "0.5rem" }}
          />
          {/* Expand/collapse all + total count */}
          {!loading && groups.length > 0 && (
            <div style={{ marginBottom: "0.5rem" }}>
              <div className="flex" style={{ gap: "0.5rem", alignItems: "center", marginBottom: "0.4rem" }}>
                <span className="text-sm text-muted" style={{ fontSize: "0.75rem" }}>
                  {groups.length === 1 ? "מקור אחד" : `${groups.length} מקורות`}
                  {" · "}
                  {shownTables.length === 1 ? "טבלה אחת" : `${shownTables.length.toLocaleString()} טבלאות`}
                </span>
                <button type="button" onClick={() => setAllGroups(true)}
                  style={{ marginInlineStart: "auto", fontSize: "0.72rem", background: "none", border: "none", color: "var(--primary)", cursor: "pointer", textDecoration: "underline" }}>
                  הרחב הכל
                </button>
                <button type="button" onClick={() => setAllGroups(false)}
                  style={{ fontSize: "0.72rem", background: "none", border: "none", color: "var(--text-muted)", cursor: "pointer", textDecoration: "underline" }}>
                  כווץ הכל
                </button>
              </div>
              {/* Facet filters — one wrapping chip per PostGIS/field-flag facet, so
                  the row grows to as many rows as needed instead of overflowing.
                  Each carries its own count; a facet with 0 matches is hidden. */}
              <div style={{ display: "flex", flexWrap: "wrap", gap: "0.35rem", alignItems: "center" }}>
                {FILTER_FACETS.filter((f) => facetCounts[f.key] > 0).map((f) => {
                  const on = activeFacets.has(f.key);
                  return (
                    <button
                      key={f.key}
                      type="button"
                      onClick={() => toggleFacet(f.key)}
                      aria-pressed={on}
                      title={on ? "בטל סינון" : f.title}
                      style={{
                        display: "inline-flex", gap: "0.3rem", alignItems: "center",
                        fontSize: "0.72rem", fontWeight: 600, cursor: "pointer",
                        padding: "0.15rem 0.45rem", borderRadius: 9999,
                        border: `1px solid ${on ? f.fg : "var(--border)"}`,
                        background: on ? f.bg : "transparent",
                        color: on ? f.fg : "var(--text-muted)",
                      }}
                    >
                      {f.mark(11)}
                      {f.short} ({facetCounts[f.key].toLocaleString()})
                    </button>
                  );
                })}
                {activeFacets.size > 0 && (
                  <button type="button" onClick={() => setActiveFacets(new Set())}
                    style={{ fontSize: "0.72rem", background: "none", border: "none", color: "var(--text-muted)", cursor: "pointer", textDecoration: "underline" }}>
                    נקה סינון
                  </button>
                )}
              </div>
            </div>
          )}

          {loading && <div className="text-sm text-muted" style={{ padding: "0.5rem" }}>טוען את רשימת הטבלאות…</div>}
          {loadError && <div className="text-sm" style={{ padding: "0.5rem", color: "var(--danger)" }}>{loadError}</div>}
          {!loading && shownTables.length === 0 && !loadError && (
            <div className="text-sm text-muted" style={{ padding: "0.5rem" }}>אין טבלאות תואמות.</div>
          )}

          {groups.map(({ badge, list }, idx) => {
            const open = isOpen(badge.id);
            // Tables the current query uses always render — even in a collapsed
            // group — so the user sees exactly what the result is built from.
            const usedInGroup = list.filter((t) => usedTables.has(t.table));
            const visible = open ? list : usedInGroup;
            const isProcessed = PROCESSED_BADGE_IDS.has(badge.id);
            // Divider before the FIRST processed source — everything below it is
            // derived data, not an original official source.
            const showDivider = idx === firstProcessedIdx;
            return (
              <Fragment key={badge.id}>
              {showDivider && (
                <div className="sql-processed-divider" role="separator">
                  <span>מאגרים מעובדים — אינם ממקור רשמי מקורי</span>
                </div>
              )}
              <div style={{ marginBottom: "0.4rem", borderInlineStart: `3px solid ${badge.accent}`, borderRadius: 4, background: isProcessed ? "var(--tint-warn-bg)" : "var(--surface-2)" }}>
                {/* Source header — click to expand/collapse; ↗ opens the source page */}
                <div className="flex" style={{ gap: "0.4rem", alignItems: "center", padding: "0.35rem 0.5rem" }}>
                  <button
                    type="button"
                    onClick={() => toggleGroup(badge.id)}
                    aria-expanded={open}
                    style={{
                      display: "flex", gap: "0.45rem", alignItems: "center", flex: "1 1 auto", minWidth: 0,
                      background: "none", border: "none", cursor: "pointer", textAlign: "start", padding: 0,
                    }}
                  >
                    <span aria-hidden style={{ color: "var(--text-muted)", fontSize: "0.7rem", width: 10, flex: "0 0 auto" }}>
                      {open ? "▼" : "◀"}
                    </span>
                    <span style={{
                      display: "inline-block", padding: "0.1rem 0.45rem", borderRadius: 9999,
                      background: badge.bg, color: badge.fg, fontWeight: 700, fontSize: "0.7rem",
                      whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis", maxWidth: "70%",
                    }}>
                      {badge.label}
                    </span>
                    <span className="text-muted" style={{ fontSize: "0.72rem", flex: "0 0 auto" }}>
                      {list.length === 1 ? "טבלה אחת" : `${list.length} טבלאות`}
                    </span>
                    {usedInGroup.length > 0 && (
                      <span style={{ fontSize: "0.66rem", fontWeight: 700, color: "var(--warning)", background: "var(--tint-warn-bg)", border: "1px solid var(--tint-warn-bd)", borderRadius: 9999, padding: "0.05rem 0.4rem", flex: "0 0 auto" }}>
                        בשאילתה
                      </span>
                    )}
                  </button>
                  <Link
                    to={groupLink(badge)}
                    title={`לעמוד המקור: ${badge.label}`}
                    className="chip-target"
                    style={{ fontSize: "0.72rem", color: "var(--text-muted)", textDecoration: "none", flex: "0 0 auto" }}
                  >
                    ↗
                  </Link>
                </div>

                {visible.length > 0 && (
                  <div style={{ padding: "0 0.25rem 0.3rem" }}>
                    {visible.map((t) => {
                      const active = selected === t.table;
                      const used = usedTables.has(t.table);
                      return (
                        <button
                          key={t.table}
                          type="button"
                          onClick={() => pickTable(t)}
                          title={rowTooltip(t)}
                          style={{
                            display: "flex", width: "100%", gap: "0.5rem", alignItems: "center",
                            textAlign: "start", padding: "0.3rem 0.45rem", borderRadius: 4, cursor: "pointer",
                            border: "none", marginBottom: 1,
                            background: active ? "var(--bg)" : used ? "var(--tint-note-bg)" : "transparent",
                            boxShadow: active ? `inset 2px 0 0 ${badge.accent}` : "none",
                          }}
                        >
                          <span style={{ flex: "1 1 auto", minWidth: 0 }}>
                            {/* Human name leads; the physical table name is the
                                secondary, LTR-isolated monospace line. */}
                            <span style={{
                              display: "block", fontSize: "0.8rem", color: "var(--text)",
                              fontWeight: active || used ? 700 : 500,
                              overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap",
                            }}>
                              {used && (
                                <span title="הטבלה משמשת את השאילתה הנוכחית" style={{
                                  fontSize: "0.62rem", fontWeight: 700, color: "var(--warning)",
                                  background: "var(--tint-warn-bg)", border: "1px solid var(--tint-warn-bd)",
                                  borderRadius: 9999, padding: "0.02rem 0.35rem",
                                  marginInlineEnd: "0.35rem", verticalAlign: "middle",
                                }}>
                                  בשאילתה
                                </span>
                              )}
                              {displayName(t)}
                              {/* Spatial marker. Deliberately a glyph and not a
                                  label: the row is tight and the name must keep
                                  its ellipsis. The legend above the list and the
                                  hover title carry the meaning. */}
                              {hasGeometry(t) && (
                                <span style={{ marginInlineStart: "0.35rem" }}>
                                  <SpatialMark size={13} />
                                </span>
                              )}
                              {FIELD_FACETS.filter((f) => flagTrue(t, f.key)).map((f) => (
                                <span key={f.key} style={{ marginInlineStart: "0.35rem" }}>
                                  <FieldMark facet={f} size={13} />
                                </span>
                              ))}
                            </span>
                            <code dir="ltr" style={{
                              display: "block", fontSize: "0.7rem", color: "var(--text-muted)",
                              unicodeBidi: "isolate", textAlign: "start",
                              overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap",
                            }}>
                              {t.table}
                            </code>
                          </span>
                          <span className="text-muted" style={{
                            fontSize: "0.7rem", flex: "0 0 auto", fontVariantNumeric: "tabular-nums",
                          }}>
                            {t.est_rows != null && t.est_rows > 0 ? `~${t.est_rows.toLocaleString()}` : ""}
                          </span>
                        </button>
                      );
                    })}
                  </div>
                )}
              </div>
              </Fragment>
            );
          })}
        </div>

        {/* Detail cube */}
        <div className="card" style={{ flex: "2 1 440px", minWidth: 320, padding: "1rem" }}>
          {!selectedTable && (
            <div className="text-sm text-muted" style={{ lineHeight: 1.7 }}>
              <p style={{ marginTop: 0 }}>בחרו טבלה מהרשימה כדי לראות דוגמה מהתוכן, פרטי המקור, קישור למקור והורדת הקבצים הגולמיים.</p>
              <p>הרשימה כוללת כל מאגר שנשמר כטבלה ניתנת-לתשאול, מקובצת לפי המקור. אפשר גם לכתוב SQL חופשי מעל הכל, כולל JOIN בין מאגרים ומעל טבלאות הכנסת.</p>
              <p>רוצים דשבורד קבוע על שאילתה כזו? אפשר לחבר את הנתונים ישירות ל-Looker Studio — פרטים ב<a href="/api#looker">עמוד ה-API</a>.</p>
              {/* Legend for the list marker. Without it the icon is a mystery:
                  a tooltip only helps someone who already suspects it means
                  something and bothers to hover. */}
              <div style={{ display: "flex", gap: "0.5rem", alignItems: "flex-start", padding: "0.6rem 0.7rem", borderRadius: 6, background: "var(--tint-good-bg)", border: "1px solid var(--tint-good-bd)", marginBottom: 0 }}>
                <SpatialMark size={15} />
                <div>
                  <strong style={{ color: "var(--success)" }}>שכבות מרחביות</strong> — טבלה שמסומנת בסמל הזה נתמכת ב-<strong>PostGIS</strong>,
                  כלומר אפשר לשאול עליה שאלות גיאוגרפיות ולא רק טקסטואליות: מה נמצא בתוך אזור מסוים, מה במרחק X מטרים מנקודה,
                  ואילו שתי שכבות חופפות. המידע שמור בעמודת <code dir="ltr" style={{ unicodeBidi: "isolate" }}>geom</code> ב-EPSG:4326.
                  <div style={{ marginTop: "0.35rem" }}>
                    דוגמה: <code dir="ltr" style={{ unicodeBidi: "isolate" }}>SELECT ST_AsText(geom) FROM …</code> ·
                    לסינון הרשימה לשכבות כאלה בלבד — הכפתור <strong>״מרחבי בלבד״</strong> מעל הרשימה.
                  </div>
                </div>
              </div>
              {FIELD_FACETS.some((f) => facetCounts[f.key] > 0) && (
                <div style={{ padding: "0.6rem 0.7rem", borderRadius: 6, background: "var(--surface-2)", border: "1px solid var(--border)", marginTop: "0.5rem" }}>
                  <strong style={{ display: "block", marginBottom: "0.4rem" }}>שדות תוכן — מפתחות ל-JOIN בין מאגרים</strong>
                  <div style={{ display: "flex", flexDirection: "column", gap: "0.35rem" }}>
                    {FIELD_FACETS.filter((f) => facetCounts[f.key] > 0).map((f) => (
                      <div key={f.key} style={{ display: "flex", gap: "0.45rem", alignItems: "center" }}>
                        <FieldMark facet={f} size={14} />
                        <span style={{ fontSize: "0.8rem" }}>
                          <strong style={{ color: f.fg }}>{f.short}</strong> — {f.title}
                        </span>
                      </div>
                    ))}
                  </div>
                  <div style={{ marginTop: "0.4rem", fontSize: "0.75rem", color: "var(--text-muted)" }}>
                    כל סמל מסמן שהמאגר כולל עמודה כזו (״חו״ל״ נקבע לפי מיקום הפריטים עצמם, לא לפי שם עמודה). לחצו על צ׳יפ הסינון מעל הרשימה כדי להציג רק מאגרים כאלה.
                  </div>
                </div>
              )}
            </div>
          )}
          {selectedTable && (
            <>
              <div className="flex-between" style={{ flexWrap: "wrap", gap: "0.5rem", alignItems: "flex-start" }}>
                <div>
                  <h2 style={{ margin: 0, fontSize: "1.05rem" }}>{displayName(selectedTable)}</h2>
                  <div className="text-sm text-muted" style={{ marginTop: "0.2rem" }}>
                    <code dir="ltr" style={{ unicodeBidi: "isolate" }}>{selectedTable.table}</code>
                    {selectedTable.kind === "knesset" && selectedTable.title && (
                      <> · <code dir="ltr" style={{ unicodeBidi: "isolate" }}>{selectedTable.title}</code></>
                    )}
                    {" · "}
                    {(detail?.row_count ?? selectedTable.est_rows) != null
                      ? `${(detail?.row_count ?? selectedTable.est_rows)!.toLocaleString()} שורות`
                      : ""}
                  </div>
                </div>
                <div className="flex" style={{ gap: "0.4rem", alignItems: "center", flexWrap: "wrap" }}>
                  {/* Kinds with a fixed badge get a plain pill; datasets and
                      mirrored idx layers carry a real source chip, which links
                      to the source's page. */}
                  {BADGE_BY_KIND[selectedTable.kind] ? (
                    <span style={{ display: "inline-block", padding: "0.3rem 0.7rem", borderRadius: 9999, fontSize: "0.8rem", fontWeight: 700, background: badgeOf(selectedTable).bg, color: badgeOf(selectedTable).fg }}>
                      {badgeOf(selectedTable).label}
                    </span>
                  ) : (
                    <SourceChip sourceType={selectedTable.source_type} organization={selectedTable.organization} ckanId={selectedTable.ckan_id} size="md" />
                  )}
                  {hasGeometry(selectedTable) && (
                    <span title={SPATIAL_TITLE}
                          style={{ display: "inline-flex", gap: "0.3rem", alignItems: "center", padding: "0.25rem 0.6rem", borderRadius: 9999, fontSize: "0.78rem", fontWeight: 700, background: "var(--tint-good-bg)", color: "var(--success)", cursor: "help" }}>
                      <SpatialMark size={13} />
                      נתמך ב-PostGIS
                    </span>
                  )}
                  {FIELD_FACETS.filter((f) => flagTrue(selectedTable, f.key)).map((f) => (
                    <span key={f.key} title={f.title}
                          style={{ display: "inline-flex", gap: "0.3rem", alignItems: "center", padding: "0.25rem 0.6rem", borderRadius: 9999, fontSize: "0.78rem", fontWeight: 700, background: f.bg, color: f.fg, cursor: "help" }}>
                      <FieldMark facet={f} size={13} />
                      {f.short}
                    </span>
                  ))}
                </div>
              </div>

              {/* Skip when the description is already the heading (Knesset tables). */}
              {selectedTable.description && selectedTable.description !== displayName(selectedTable) && (
                <p className="text-sm" style={{ margin: "0.5rem 0 0.5rem", lineHeight: 1.6 }}>{selectedTable.description}</p>
              )}

              {selectedTable.tags.length > 0 && (
                <div className="flex" style={{ gap: "0.35rem", flexWrap: "wrap", margin: "0.4rem 0" }}>
                  {selectedTable.tags.map((tag) => (
                    <span key={tag} style={{ fontSize: "0.72rem", padding: "0.1rem 0.5rem", borderRadius: 9999, background: "var(--surface-2)", color: "var(--text-muted)" }}>{tag}</span>
                  ))}
                </div>
              )}

              {/* Actions */}
              <div className="flex" style={{ gap: "0.5rem", flexWrap: "wrap", margin: "0.6rem 0 0.4rem" }}>
                <button
                  type="button"
                  onClick={() => { setSqlText(`SELECT *\nFROM ${selectedTable.table}\nLIMIT 100`); placeholderRef.current = false; }}
                  style={{ fontSize: "0.8rem", padding: "0.3rem 0.7rem", borderRadius: 4, border: "1px solid var(--primary)", background: "none", color: "var(--primary)", cursor: "pointer" }}
                >
                  {"</>"} שאילתה מוכנה
                </button>
                {selectedTable.current_table && (
                  <button
                    type="button"
                    title="רק השורות שבתוקף עכשיו במקור, בלי מצבים קודמים (last_seen ריק)"
                    onClick={() => { setSqlText(`SELECT *
FROM ${selectedTable.current_table}
LIMIT 100`); placeholderRef.current = false; }}
                    style={{ fontSize: "0.8rem", padding: "0.3rem 0.7rem", borderRadius: 4, border: "1px solid var(--primary)", background: "none", color: "var(--primary)", cursor: "pointer" }}
                  >
                    {"</>"} רק המצב הנוכחי
                  </button>
                )}
                <a href={selectedTable.source_url} target="_blank" rel="noreferrer"
                   style={{ fontSize: "0.8rem", padding: "0.3rem 0.7rem", borderRadius: 4, border: "1px solid var(--border)", color: "var(--text)", textDecoration: "none" }}>
                  ↗ מקור
                <span className="sr-only"> (נפתח בחלון חדש)</span></a>
                {selectedTable.kind === "dataset" && detail?.csv_url && (
                  <a href={detail.csv_url}
                     style={{ fontSize: "0.8rem", padding: "0.3rem 0.7rem", borderRadius: 4, background: "var(--fill-brand)", color: "var(--on-fill-brand)", textDecoration: "none", fontWeight: 500 }}>
                    &#8595; CSV — כל הנתונים
                  </a>
                )}
                {selectedTable.kind === "knesset" && (
                  <button
                    type="button"
                    disabled={exporting}
                    onClick={() => void runExport(
                      () => dataCatalog.exportCsv(`SELECT * FROM ${selectedTable.table}`))}
                    style={{ fontSize: "0.8rem", padding: "0.3rem 0.7rem", borderRadius: 4, background: "var(--fill-brand)", color: "var(--on-fill-brand)", border: "none", fontWeight: 500, cursor: "pointer" }}>
                    {exporting ? "מייצא…" : "\u2193 CSV — כל הנתונים"}
                  </button>
                )}
                {selectedTable.archive_url && (
                  <Link to={selectedTable.archive_url}
                        style={{ fontSize: "0.8rem", padding: "0.3rem 0.7rem", borderRadius: 4, border: "1px solid var(--border)", color: "var(--text)", textDecoration: "none" }}>
                    ארכיון מלא →
                  </Link>
                )}
                {selectedTable.page_url && (
                  <Link to={selectedTable.page_url}
                        style={{ fontSize: "0.8rem", padding: "0.3rem 0.7rem", borderRadius: 4, border: "1px solid var(--border)", color: "var(--text)", textDecoration: "none" }}>
                    עמוד הכנסת →
                  </Link>
                )}
              </div>

              {/* No-SQL chart tool over the selected table */}
              <QuickChartBuilder key={selectedTable.table} table={selectedTable} onCreate={quickChart} />

              {/* No-SQL filter/aggregate tool. Offers each column's REAL values
                  with row counts (from the profiler), so a filter cannot return
                  an unexplained zero. */}
              <FilterBuilder key={`f-${selectedTable.table}`} table={selectedTable}
                             profile={detail?.profile} onUseSql={useSql} />

              {/* Auto-computed profile: detected field types, min/max ranges,
                  date formats, recurring-entity classification, summary. */}
              {detail?.profile && <ProfilePanel profile={detail.profile} onUseSql={useSql} />}
              {detail?.profile && <JoinBuilder profile={detail.profile} tables={tables} onUseSql={useSql} />}

              {/* Raw source files */}
              {detail && detail.files.length > 0 && (
                <div className="text-sm" style={{ margin: "0.4rem 0" }}>
                  <span className="text-muted">קבצים גולמיים: </span>
                  {detail.files.map((f, i) => (
                    <span key={f.name}>
                      {i > 0 && " · "}
                      <a href={f.url} style={{ color: "var(--primary)" }}>{f.name}</a>
                    </span>
                  ))}
                  {selectedTable.versions_url && (
                    <> · <Link to={selectedTable.versions_url} style={{ color: "var(--text-muted)" }}>כל הגרסאות והקבצים →</Link></>
                  )}
                </div>
              )}
              {detail && detail.files.length === 0 && selectedTable.versions_url && selectedTable.kind === "dataset" && (
                <div className="text-sm text-muted" style={{ margin: "0.4rem 0" }}>
                  אין קבצי מקור נפרדים (המאגר נשמר כטבלה בלבד).{" "}
                  <Link to={selectedTable.versions_url} style={{ color: "var(--text-muted)" }}>גרסאות →</Link>
                </div>
              )}

              {/* Sample rows cube */}
              <div style={{ marginTop: "0.6rem" }}>
                <div className="text-sm text-muted" style={{ marginBottom: "0.3rem" }}>דוגמה מהתוכן (עד 20 שורות):</div>
                {detailLoading && <div className="text-sm text-muted">טוען דוגמה…</div>}
                {detail && detail.sample.rows.length === 0 && !detailLoading && (
                  <div className="text-sm text-muted">אין עדיין שורות בטבלה.</div>
                )}
                {detail && detail.sample.rows.length > 0 && (
                  <div tabIndex={0} role="region" aria-label="דוגמת שורות מהטבלה" className="scroll-region" style={{ overflowX: "auto", maxHeight: 360, border: "1px solid var(--border)", borderRadius: 4 }}>
                    <table style={{ width: "100%", borderCollapse: "collapse", fontSize: "0.8rem", whiteSpace: "nowrap" }}>
                      <thead>
                        <tr>
                          {detail.sample.columns.map((c) => (
                            <th scope="col" key={c} style={{ textAlign: "start", padding: "0.35rem 0.6rem", position: "sticky", top: 0, background: "var(--surface-2)", borderBottom: "2px solid var(--border)" }}>
                              {c}
                              {/* The caption under the name, where the source
                                  documents one: the header is the machine name
                                  you must type, the line below it is what the
                                  field actually holds. */}
                              {aliasOf(c) && (
                                <div dir="rtl" className="text-muted" style={{ fontSize: "0.72rem", fontWeight: 400 }}>
                                  {aliasOf(c)}
                                </div>
                              )}
                            </th>
                          ))}
                        </tr>
                      </thead>
                      <tbody>
                        {detail.sample.rows.map((row, i) => (
                          <tr key={i} style={{ borderBottom: "1px solid var(--border)" }}>
                            {detail.sample.columns.map((c) => (
                              <td key={c} style={{ padding: "0.3rem 0.6rem" }}>
                                {c === "first_seen" ? fmtDate(row[c]) : String(row[c] ?? "")}
                              </td>
                            ))}
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
                {/* Columns the preview deliberately skips (geometry — TOASTed,
                    and fetching it cost 46s on a large layer). Without this the
                    column is invisible here and users conclude the table has no
                    geometry at all. */}
                {detail && (detail.sample.omitted_columns?.length ?? 0) > 0 && (
                  <div className="text-sm text-muted" style={{ marginTop: "0.4rem" }}>
                    עמודות שלא נשלפו לדוגמה (כבדות מדי לתצוגה):{" "}
                    {detail.sample.omitted_columns!.map((c) => (
                      <code key={c} style={{ marginInlineEnd: "0.4rem" }}>{c}</code>
                    ))}
                    {detail.sample.omitted_columns!.includes("geom") && (
                      <> — עמודה מרחבית. לשליפה בקונסולה:{" "}
                        <code>SELECT ST_AsText(geom) FROM {detail.schema}.{detail.table} LIMIT 5</code>
                      </>
                    )}
                  </div>
                )}
              </div>
            </>
          )}
        </div>
      </div>
    </div>
  );
}
