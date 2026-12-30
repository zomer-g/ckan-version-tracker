import { useState, useEffect, Suspense, lazy, useMemo } from "react";
import { useTranslation } from "react-i18next";
import { useNavigate, useParams, Link } from "react-router-dom";
import {
  versions as versionsApi,
  publicApi,
  admin as adminApi,
  formatBytes,
  Version,
  TrackedDataset,
} from "../api/client";
import { useAuth } from "../auth/AuthContext";
import { sourceBadgeFor } from "../utils/sourceBadge";
import ArchiveChips from "../components/ArchiveChips";
import SourceGoneNotice from "../components/SourceGoneNotice";
import { GovmapLayerRemovedNotice, govmapLayerIdOf } from "../components/GovmapRemovedLayers";
import ImportWarningNotice from "../components/ImportWarningNotice";
import { AddressGazetteerNotice, ProcessedChip } from "../components/AddressGazetteer";
import BuildingModelsNotice from "../components/BuildingModelsNotice";
import SourceChip from "../components/SourceChip";
import TagChips from "../components/TagChips";
import DriveExportButton from "../components/DriveExportButton";
import CopyLookupLinkButton from "../components/CopyLookupLinkButton";
import SamplingRunPanel from "../components/SamplingRunPanel";
import SourceMethodology from "../components/SourceMethodology";
import ScrapeStatusBanner from "../components/ScrapeStatusBanner";
import DatasetIdCard from "../components/DatasetIdCard";
import CollectionCoverage from "../components/CollectionCoverage";

// Lazy so the Leaflet bundle is never pulled into the CKAN / scraper /
// idf code paths. Only govmap pages that actually have a GeoJSON
// resource load it.
const GovmapView = lazy(() => import("../components/GovmapView"));
import ErrorBoundary from "../components/ErrorBoundary";

import { useDocumentTitle } from "../hooks/useDocumentTitle";
import { Breadcrumbs } from "../components/a11y";
import { safeHref } from "../utils/safeHref";
const ODATA_BASE = "https://www.odata.org.il";

// What a partial version READ. A version's change_summary carries the mode's
// KEY and no label, so unlike the admin panel — which is handed
// sampling_runs.MODE_LABELS_HE with the options — this page has to hold its
// own copy. Worded generically where the server's wording is per-source
// ("תיק בודד" is a building file; this page also serves plans and layers).
//
// A mode with no entry — one the server grows and this build has not learned —
// still gets the badge, under a generic label: that the version is part of the
// corpus is the load-bearing half, and which part is the detail.
const RUN_MODE_LABELS_HE: Record<string, string> = {
  all: "כל הישויות במאגר",
  open: "רק ישויות שטרם נסגרו",
  new: "רק ישויות חדשות באתר",
  status: "לפי סטטוס",
  item: "ישות בודדת",
};

// Israeli date format DD.MM.YYYY (optionally with HH:MM). `toLocaleString()`
// renders the browser locale (e.g. US "6/21/2026, 8:12 PM"), which the team
// flagged as wrong — Israel uses day-first dotted dates.
function formatHebrewDate(value: string | null | undefined, withTime = true): string {
  if (!value) return "";
  const d = new Date(value);
  if (isNaN(d.getTime())) {
    // Non-ISO / partial strings (e.g. "local:<hash>") — show as-is.
    return value.slice(0, 19);
  }
  const p = (n: number) => String(n).padStart(2, "0");
  const date = `${p(d.getDate())}.${p(d.getMonth() + 1)}.${d.getFullYear()}`;
  return withTime ? `${date}, ${p(d.getHours())}:${p(d.getMinutes())}` : date;
}

// Downloadable files of a version, derived from resource_mappings. Returns the
// mapping KEY (what the backend /versions/{id}/download/{resource} endpoint
// looks up) plus a friendly label. Works for BOTH ODATA- and R2-backed
// versions — the backend redirects each to its real storage location.
//
// Label precedence: the version's `_names` map (the real resource title,
// captured from the source — see app/services/r2_backfill.repair_dataset_r2)
// wins over the generic per-key fallback. When several files share the same
// title (the source publishes many same-named resources with different
// content), a 1-based index is appended so each link is distinguishable.
// `versionId` overrides which version the download endpoint is asked for — set
// only on the symbology entry a version inherits from a later one (see
// symbologyCarry below). `href` short-circuits the endpoint entirely, for a
// derived file (the ArcGIS conversion) that is not a stored resource.
// `alternate` marks a file that is another FORM of one already in the list (the
// ArcGIS conversion of the same symbology): it gets its own link but stays out
// of "הורד הכל", which should hand over one copy of each thing, not two.
type VersionFile = {
  name: string;
  index: number;
  label: string;
  versionId?: string;
  href?: string;
  alternate?: boolean;
};

function versionFiles(
  mappings: Record<string, unknown> | null | undefined,
  onlyKeys?: Set<string> | null,
): VersionFile[] {
  if (!mappings) return [];
  const names = (mappings._names as Record<string, string> | undefined) || {};
  const skip = ["_hashes", "_resource_ids", "_appendonly_seen", "_names", "_filedates", "append_table", "_append_tables"];
  const include = (key: string) =>
    !skip.includes(key) && (!onlyKeys || onlyKeys.has(key));
  // Count how many DISPLAYED entries map to each friendly name, to decide when
  // to add a disambiguating (#n) suffix (only over the files actually shown).
  const nameCounts: Record<string, number> = {};
  for (const [key] of Object.entries(mappings)) {
    if (!include(key)) continue;
    const nm = names[key];
    if (nm) nameCounts[nm] = (nameCounts[nm] || 0) + 1;
  }
  const nameSeen: Record<string, number> = {};
  const out: VersionFile[] = [];
  for (const [key, val] of Object.entries(mappings)) {
    if (!include(key)) continue;
    const friendly = names[key];
    let base: string;
    if (friendly) {
      // Append (#n) only when the same title appears more than once.
      if (nameCounts[friendly] > 1) {
        nameSeen[friendly] = (nameSeen[friendly] || 0) + 1;
        base = `${friendly} (${nameSeen[friendly]})`;
      } else {
        base = friendly;
      }
    } else {
      base =
        key === "_geojson"
          ? "GeoJSON"
          : key === "_gpkg"
            ? "שכבה גיאוגרפית (GPKG)"
            : key === "_parquet"
              ? "GeoParquet (WGS84)"
              : key === "_symbology"
                ? symbologyLabelFor(firstValue(val))
              : key === "_zip" || key === "_zip_parts"
            ? "קבצים מצורפים (ZIP)"
            : key === "metadata"
              ? "מטא-דאטה"
              : key === "backfilled"
                ? "קובץ מאוחד (CSV)"
                : // The worker names the main tabular resource "נתוני הסורק"
                  // (worker.py resource_name default), which becomes the
                  // mapping key. As a download label that's opaque — it's the
                  // scraped records as a CSV table, so say so. Mapped here (not
                  // renamed in the backend) so existing versions' keys, which
                  // the download endpoint looks up, stay intact.
                  key === "נתוני הסורק"
                  ? "טבלת נתונים (CSV)"
                  : key;
    }
    if (Array.isArray(val)) {
      // List-valued (multi-part ZIP, multi-layer GeoJSON): one link per part,
      // each addressing its own element via the download endpoint's ?index=.
      const items = val.filter((x) => typeof x === "string" && x.length > 10);
      items.forEach((_, i) => {
        const label = items.length > 1 ? `${base} (חלק ${i + 1}/${items.length})` : base;
        out.push({ name: key, index: i, label });
      });
    } else if (typeof val === "string" && val.length > 10) {
      out.push({ name: key, index: 0, label: base });
    }
  }
  return out;
}

// The archive date (YYYY-MM-DD) a version was captured on. ISRAEL time, not
// UTC: `_filedates` and the "<title> — DD.MM.YYYY" labels are stamped in
// Asia/Jerusalem (snapshot_service), so comparing against a UTC date hid every
// file of every version detected between 21:00 and 24:00 UTC — the stamp said
// tomorrow, the filter asked for today, and the page rendered a version with no
// files at all. Explicit zone, not the viewer's locale, so the answer doesn't
// depend on where the page is opened from.
const _IL_DATE = new Intl.DateTimeFormat("en-CA", {
  timeZone: "Asia/Jerusalem",
  year: "numeric",
  month: "2-digit",
  day: "2-digit",
});

function versionDateIL(detectedAt: string | null | undefined): string | null {
  if (!detectedAt) return null;
  const d = new Date(detectedAt);
  if (isNaN(d.getTime())) return null;
  return _IL_DATE.format(d);
}

// Mapping KEYS that genuinely belong to THIS version, decided by the DATE in
// each file's source name (stored per-version as `_filedates`), NOT by the
// version number — carry-forward and content-hash recovery can attach files
// from other dates to a version's mapping, so date is the reliable signal.
// Keep only files whose `_filedates[key]` equals the version's own archive date.
function ownDateKeys(
  mappings: Record<string, unknown> | null | undefined,
  vDate: string | null,
): Set<string> | null {
  const fd = mappings?._filedates as Record<string, string> | undefined;
  if (!fd || !vDate) return null; // no date info → caller falls back
  const out = new Set<string>();
  for (const [k, d] of Object.entries(fd)) if (d === vDate) out.add(k);
  return out;
}

// Fallback for versions WITHOUT `_filedates` (e.g. new versions created by the
// forward poll): show keys whose value differs from the previous (older)
// version — the resources actually added/changed this version. The CKAN
// archiver carries unchanged resources forward verbatim (identical r2:<key>),
// so diffing against the previous version yields the 1–2 files that really
// changed. The oldest version (no previous) shows everything.
function changedKeys(
  curr: Record<string, unknown> | null | undefined,
  prev: Record<string, unknown> | null | undefined,
): Set<string> {
  const out = new Set<string>();
  if (!curr) return out;
  const norm = (x: unknown) => (Array.isArray(x) ? JSON.stringify(x) : x);
  for (const [k, val] of Object.entries(curr)) {
    if (["_hashes", "_resource_ids", "_appendonly_seen", "_names", "_filedates", "append_table", "_append_tables"].includes(k)) continue;
    if (!prev || norm(prev[k]) !== norm(val)) out.add(k);
  }
  return out;
}

// Build the backend download URL for one version file (same endpoint the
// per-file links use; it 302-redirects to the file's real storage).
function fileDownloadUrl(versionId: string, f: VersionFile): string {
  if (f.href) return f.href;
  const vid = f.versionId || versionId;
  return (
    `/api/versions/${vid}/download/${encodeURIComponent(f.name)}` +
    (f.index > 0 ? `?index=${f.index}` : "")
  );
}

// The newest version that actually carries the layer's symbology bundle.
//
// A GovMap layer's cartography belongs to the LAYER: the scraper attaches the
// bundle only when it changes (and only started attaching it at all in July
// 2026), so on most versions the date/diff filters below leave the file list
// holding the GeoJSON alone. Downloading a spatial layer without its
// symbology is downloading half of it — and there was no way to get both in
// one action — so every version offers the newest bundle, labelled as
// inherited when it is not the version's own. The backend applies the same
// fallback (app/api/versions.py::_resolve_symbology) so the link resolves even
// when it is asked for on a version that has none.
function firstValue(val: unknown): string | null {
  if (Array.isArray(val)) {
    const hit = val.find((x) => typeof x === "string" && x.length > 10);
    return (hit as string) ?? null;
  }
  return typeof val === "string" && val.length > 10 ? val : null;
}

function symbologyValueOf(v: Version): string | null {
  return firstValue((v.resource_mappings as Record<string, unknown> | null)?.["_symbology"]);
}

// The `_symbology` key carries TWO different bundles, told apart by the
// filename the worker uploaded: `<layer>_symbology.zip` holds the SLD (plus the
// dictionary), while `<layer>_fields.zip` is the dictionary ALONE — what a
// layer GovMap publishes no style for gets. Roughly one layer in twenty is the
// second kind, and offering it as "symbology" (or handing it to the ArcGIS
// converter, which has no SLD to convert) is a link that can only disappoint.
function hasSld(value: string | null): boolean {
  return !!value && /_symbology\.zip$/i.test(value);
}

function newestSymbologyVersion(versions: Version[], requireSld = false): Version | null {
  for (const v of versions) {
    const value = symbologyValueOf(v);
    if (value && (!requireSld || hasSld(value))) return v;
  }
  return null;
}

const SYMBOLOGY_LABEL = "סימבולוגיה ומילון שדות (ZIP · QGIS)";
const FIELDS_LABEL = "מילון שדות (ZIP)";
const LYRX_LABEL = "סימבולוגיה ל-ArcGIS Pro (LYRX)";

function symbologyLabelFor(value: string | null): string {
  return hasSld(value) ? SYMBOLOGY_LABEL : FIELDS_LABEL;
}

// The symbology entries to add to a version's file list: a bundle to download,
// plus the ArcGIS conversion of it.
//
// A version's OWN bundle always wins — this is a version archive, and offering
// v1 the style captured at v3 would show the reader today's cartography as
// though it were the one archived then. The newest bundle is a FALLBACK, for
// the (common) versions that carry none, and it says so in the label.
// `alreadyListed` — not identity — decides whether the download link is still
// needed, because the date/diff filters can drop a version's own bundle from
// the list even when it has one.
function symbologyFiles(
  v: Version,
  carry: Version | null,
  lyrxCarry: Version | null,
  alreadyListed: boolean,
): VersionFile[] {
  const out: VersionFile[] = [];
  const own = symbologyValueOf(v);
  const from = (c: Version) => (c.id === v.id ? "" : ` (מגרסה ${c.version_number})`);
  const zipFrom = own ? v : carry;
  if (zipFrom && !alreadyListed) {
    out.push({
      name: "_symbology",
      index: 0,
      label: symbologyLabelFor(symbologyValueOf(zipFrom)) + from(zipFrom),
      versionId: zipFrom.id,
    });
  }
  // Only where there is an SLD to convert — see hasSld.
  const lyrxFrom = hasSld(own) ? v : lyrxCarry;
  if (lyrxFrom) {
    out.push({
      name: "_symbology_lyrx",
      index: 0,
      label: LYRX_LABEL + from(lyrxFrom),
      href: `/api/versions/${lyrxFrom.id}/symbology.lyrx.zip`,
      alternate: true,
    });
  }
  return out;
}

// "Download all" — trigger each file's download in turn. We stagger the
// clicks (~500ms) so the browser treats them as one batch (it shows a
// single "allow multiple downloads" prompt) instead of dropping the
// rapid back-to-back navigations. Each file streams straight from its
// storage via the redirect, so this scales to large GeoJSON/ZIP parts
// without pulling bytes through the page.
// The whole version as ONE file. The server streams a ZIP (one member in
// memory at a time, never the whole archive), so this is a single navigation
// rather than N staggered clicks: 51 files was 25 seconds of clicking, 51
// entries in the download shelf and a browser permission prompt.
//
// It is also the only way to get the resources a version CARRIED FORWARD.
// downloadAllFiles below can only fetch what the page listed, and the list is
// the changelog — it leaves unchanged resources out on purpose.
function downloadVersionZip(versionId: string): void {
  // A plain navigation, not fetch(): the response is an attachment and can run
  // to hundreds of megabytes, so the browser should stream it to disk rather
  // than the page holding it in memory.
  window.location.href = `/api/versions/${versionId}/download.zip`;
}

function downloadAllFiles(versionId: string, files: VersionFile[]): void {
  files.forEach((f, i) => {
    window.setTimeout(() => {
      const a = document.createElement("a");
      a.href = fileDownloadUrl(versionId, f);
      // The href is same-origin but 302s to the object store, and whether the
      // browser then downloads or RENDERS depends on the type it is served
      // with. Without a target, the first file that renders navigates the page
      // away — and every later click in this batch dies with it. Reported as
      // "הורד הכל (3) מוריד רק csv": the CSV went first, and the GeoJSON and
      // the symbology ZIP never got the chance.
      //
      // _blank keeps this page alive whatever any one file does. A file that
      // downloads closes its tab immediately; one that renders opens in its
      // own tab, which is a reasonable outcome and not a lost download.
      a.target = "_blank";
      a.rel = "noopener";
      // Ignored cross-origin, and harmless — it still names the file on the
      // same-origin hop and states the intent.
      a.download = f.name;
      document.body.appendChild(a);
      a.click();
      a.remove();
    }, i * 500);
  });
}

export default function VersionsPage() {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const { user } = useAuth();
  const isAdmin = !!user?.is_admin;
  const { datasetId } = useParams<{ datasetId: string }>();
  const [versionsList, setVersionsList] = useState<Version[]>([]);
  const [dataset, setDataset] = useState<TrackedDataset | null>(null);
  useDocumentTitle(dataset?.title ? `גרסאות — ${dataset.title}` : "גרסאות מאגר");
  const [loading, setLoading] = useState(true);
  const [deleting, setDeleting] = useState<string | null>(null);
  // Admin-only: version_id -> total_bytes for the size annotation. Null
  // means "not loaded" (still fetching or non-admin).
  const [versionSizes, setVersionSizes] = useState<Map<string, number> | null>(null);
  const [datasetTotalBytes, setDatasetTotalBytes] = useState<number | null>(null);

  useEffect(() => {
    if (!datasetId) return;
    Promise.all([
      versionsApi.list(datasetId),
      publicApi.dataset(datasetId).catch(() => null),
    ])
      .then(([versions, ds]) => {
        setVersionsList(versions);
        setDataset(ds);
      })
      .catch(() => {})
      .finally(() => setLoading(false));
  }, [datasetId]);

  // Admin-only side-load for size annotations. Single endpoint returns
  // every active dataset; we pick the one matching this page. Fails open
  // (no annotation) on any error so the page still renders for admins
  // when the odata mirror is briefly unreachable.
  useEffect(() => {
    if (!isAdmin || !datasetId) return;
    adminApi
      .datasetSizes()
      .then((resp) => {
        const me = resp.datasets.find((d) => d.dataset_id === datasetId);
        if (!me) return;
        const m = new Map<string, number>();
        for (const v of me.versions ?? []) m.set(v.version_id, v.total_bytes);
        setVersionSizes(m);
        setDatasetTotalBytes(me.total_bytes);
      })
      .catch(() => {});
  }, [isAdmin, datasetId]);

  async function handleDeleteVersion(v: Version) {
    const label = `${t("versions.version")} ${v.version_number}`;
    if (!window.confirm(t("versions.delete_confirm", { label }))) return;
    setDeleting(v.id);
    try {
      await versionsApi.delete(v.id);
      setVersionsList((prev) => prev.filter((x) => x.id !== v.id));
    } catch (e: any) {
      alert(t("versions.delete_failed") + ": " + (e?.message || "unknown"));
    } finally {
      setDeleting(null);
    }
  }

  async function handleDeleteDataset() {
    if (!dataset) return;
    if (!window.confirm(t("tracked.delete_confirm", { title: dataset.title }))) return;
    try {
      const { datasets } = await import("../api/client");
      await datasets.untrack(dataset.id);
      navigate("/");
    } catch (e: any) {
      alert(t("tracked.delete_failed") + ": " + (e?.message || "unknown"));
    }
  }

  // The latest pass left rows open that it did not carry, because closing so
  // many at once is refused by default. Only an admin can say they are stale.
  const staleRowsKept = Object.values(versionsList[0]?.change_summary?.closed ?? {})
    .some((c) => /open rows/.test(c.close_skipped ?? ""));

  async function handleCloseStaleRows() {
    if (!dataset) return;
    if (!window.confirm(
      `לסגור את השורות הישנות של "${dataset.title}"?\n\n` +
      "יופעל איסוף, וכל שורה שלא תופיע בו תסומן בטבלה כלא בתוקף. " +
      "השורות לא נמחקות ונשארות בהיסטוריה. האישור חל על האיסוף המלא הבא בלבד.",
    )) return;
    try {
      const { datasets } = await import("../api/client");
      await datasets.update(dataset.id, { scraper_config_merge: { close_stale_once: true } });
      await datasets.poll(dataset.id);
      alert("האיסוף נשלח. השורות הישנות ייסגרו כשתיווצר הגרסה הבאה.");
    } catch (e: any) {
      alert(`שגיאה: ${e?.message || e}`);
    }
  }

  // For govmap datasets the worker uploads a GeoJSON resource and the
  // version index stores its odata id under resource_mappings._geojson
  // (a list — see app/api/worker.py push-version handler). Picking up
  // the FIRST id from the LATEST version covers the common case
  // (single-layer scrapes); multi-layer is rare and would need a
  // layer-selector dropdown we haven't built yet.
  const govmapGeojsonUrl = useMemo<string | null>(() => {
    if (!dataset || dataset.source_type !== "govmap") return null;
    if (versionsList.length === 0) return null;
    const latest = versionsList[0];
    // Suppress the in-browser map for HEAVY layers. A 100k+ feature GeoJSON
    // (layer 52 = 329,182 features → a ~3.9GB GeoJSON) OOM-crashes the
    // browser tab the moment GovmapView tries to download+parse it. Heavy
    // layers publish GPKG + GeoParquet for download instead of a preview —
    // mirrors the worker's GPKG_THRESHOLD. The download links below still
    // list every file (incl. any legacy GeoJSON) for tools that can handle it.
    const MAP_MAX_FEATURES = 100_000;
    const featureCount = latest.change_summary?.total_rows ?? 0;
    if (featureCount >= MAP_MAX_FEATURES) return null;
    const m = latest.resource_mappings as Record<string, unknown> | null;
    const ids = m?._geojson;
    let rid: string | null = null;
    if (Array.isArray(ids)) {
      rid = ids.find((x) => typeof x === "string" && x.length >= 30) ?? null;
    } else if (typeof ids === "string" && ids.length >= 30) {
      rid = ids;
    }
    if (!rid) return null;
    // R2-stored GeoJSON ("r2:<key>"): fetch via the backend download route,
    // which 302-redirects to the object store's public domain. This avoids
    // needing the R2 base URL on the client; downloadToBlob sniffs gzip by
    // magic bytes, so the stripped filename on the redirect target is fine.
    // (The object store must allow this app's origin via CORS for the
    // GovmapView fetch to read the body.)
    //
    // `inline=1` asks for the object's STABLE public URL. The download links
    // get a signed URL instead, so the file arrives named `<layer>.geojson.gz`
    // rather than `<hash>_geojson.gz` — but a signature is unique per request,
    // and a map that cannot reuse the browser cache re-downloads the whole
    // layer on every visit.
    if (rid.startsWith("r2:")) {
      return `/api/versions/${latest.id}/download/_geojson?inline=1`;
    }
    if (!dataset.odata_dataset_id) return null;
    return `${ODATA_BASE}/dataset/${dataset.odata_dataset_id}/resource/${rid}/download`;
  }, [dataset, versionsList]);

  // The version whose symbology bundle every version of this layer offers.
  // versionsList is newest-first (the API orders by version_number desc).
  const symbologyCarry = useMemo<Version | null>(
    () => newestSymbologyVersion(versionsList),
    [versionsList],
  );
  // The ArcGIS link needs a bundle that actually holds an SLD, which is not
  // every `_symbology` (a styleless layer archives its field dictionary alone).
  const lyrxCarry = useMemo<Version | null>(
    () => newestSymbologyVersion(versionsList, true),
    [versionsList],
  );

  // True when the dataset's latest version stores files on R2 (an "r2:<key>"
  // mapping). R2 versions have no ODATA mirror page, so the ODATA-archive CTAs
  // are hidden in favor of the per-version download links below.
  const latestIsR2 = useMemo<boolean>(() => {
    if (versionsList.length === 0) return false;
    const m = versionsList[0].resource_mappings as Record<string, unknown> | null;
    if (!m) return false;
    return Object.values(m).some(
      (val) =>
        (typeof val === "string" && val.startsWith("r2:")) ||
        (Array.isArray(val) &&
          val.some((x) => typeof x === "string" && x.startsWith("r2:"))),
    );
  }, [versionsList]);

  // True when this dataset has a row-level APPEND archive in Postgres (any
  // version of type "append_db" / carrying an append_table). Those datasets get
  // a "view & pull the accumulated rows" CTA → /archive/:id.
  const hasAppendArchive = useMemo<boolean>(
    () =>
      versionsList.some((v) => {
        const cs = v.change_summary as Record<string, unknown> | null;
        const rm = v.resource_mappings as Record<string, unknown> | null;
        return (
          cs?.type === "append_db" ||
          cs?.type === "append_db_multi" ||          // multi-resource NEON archive
          !!rm?.append_table ||
          !!rm?._append_tables                        // per-resource NEON tables
        );
      }),
    [versionsList],
  );
  // An append/NEON dataset: a completed append_db version exists, OR the dataset
  // is configured append_only, OR its storage plan archives rows to NEON
  // (neon / r2+neon / odata+neon). The last case covers a full-snapshot dataset
  // opted into r2+neon and seeded into NEON before its first forward dual-write
  // (append_db) version lands. These rows live in OVER's NEON Postgres, not
  // ODATA — so we surface the /archive CTA + a NEON note and hide ODATA.
  const isAppend =
    hasAppendArchive ||
    dataset?.storage_mode === "append_only" ||
    !!dataset?.storage_target?.includes("neon");

  if (loading) return <div className="loading" role="status" aria-live="polite">{t("common.loading")}</div>;

  return (
    <div>
      <Breadcrumbs
        items={[
          { label: "מאגרים", to: "/" },
          ...(dataset?.organization_title
            ? [{ label: dataset.organization_title }]
            : []),
          { label: dataset?.title || t("versions.title") },
        ]}
      />
      <div className="page-header flex-between">
        <div>
          <h1 style={{ margin: 0 }}>
            {dataset?.title || t("versions.title")}
          </h1>
          {dataset && (
            <div className="text-sm text-muted" style={{ marginTop: "0.25rem" }}>
              {t("versions.title")}
              {" · "}
              {versionsList.length} {t("home.versions_count")}
              {/* When the DATA last changed, per the publisher's own timestamp
                  on the newest version we hold. The version rows below carry it
                  too, but a visitor asking "is this current?" should not have to
                  scan a list — and the catalog cards that link here now say the
                  same thing, so the answer must not change on arrival.
                  formatHebrewDate, not the cards' fmtDateHe: it is what this
                  page already uses for metadata_modified (row 1 of the list is
                  this same value), and a page disagreeing with itself by a day
                  would be worse than either choice. */}
              {dataset.last_modified && (
                <> · {t("tracked.last_modified")}: {formatHebrewDate(dataset.last_modified, false)}</>
              )}
              {isAdmin && datasetTotalBytes !== null && (
                <> · סך גודל הקבצים: {formatBytes(datasetTotalBytes)}</>
              )}
            </div>
          )}
          {/* Belongs-to row: the collections this dataset is part of — its
              source, its organization, and its tags — each a link back to
              that collection, so the dataset page isn't a navigation
              dead-end. Mirrors the clickable chips on the catalog cards. */}
          {dataset && (
            <div
              className="flex"
              style={{ marginTop: "0.5rem", gap: "0.5rem", flexWrap: "wrap", alignItems: "center" }}
            >
              <SourceChip
                sourceType={dataset.source_type}
                organization={dataset.organization}
                ckanId={dataset.ckan_id}
              />
              <ProcessedChip ckanId={dataset.ckan_id} />
              {dataset.organization_title && (
                dataset.organization_id ? (
                  <Link
                    to={`/organizations/${dataset.organization_id}`}
                    className="text-sm"
                    style={{ color: "var(--primary)", textDecoration: "none" }}
                  >
                    {dataset.organization_title}
                  </Link>
                ) : (
                  <span className="text-sm text-muted">{dataset.organization_title}</span>
                )
              )}
              <TagChips tags={dataset.tags} />
            </div>
          )}
          {dataset && (
            <AddressGazetteerNotice
              ckanId={dataset.ckan_id}
              summary={versionsList[0]?.change_summary}
            />
          )}
          {dataset && (
            <BuildingModelsNotice
              ckanId={dataset.ckan_id}
              summary={versionsList[0]?.change_summary}
            />
          )}
          {/* What this dataset actually holds. Until now the page never said —
              a visitor inferred it from WHICH call-to-action appeared ("צפה
              בארכיון המצטבר" ⇒ NEON, "ארכיון הקבצים" ⇒ ODATA, download links ⇒
              R2). That inference is silent when there is nothing to download and
              nothing to query, which is exactly the case worth stating. */}
          {dataset && <ArchiveChips archive={dataset.archive} variant="public" />}
          {/* A source the publisher has removed. Placed with the archive facts,
              not with the errors: it is not a malfunction on our side, it is
              the reason this archive is now the only copy. */}
          {dataset && <SourceGoneNotice goneAt={dataset.source_gone_at} />}
          {/* A GovMap layer that left GovMap's catalog, and the layer that most
              likely carries it on — shown as an estimate. */}
          {dataset && (
            <GovmapLayerRemovedNotice
              layerId={govmapLayerIdOf(dataset.source_type, dataset.source_url)}
            />
          )}
          {/* Suspected faulty import. Separate from the "source removed" notice
              on purpose: that one says no NEW data is coming, this one says the
              data already here may be wrong. */}
          {dataset && (
            <ImportWarningNotice
              warning={dataset.import_warning}
              at={dataset.import_warning_at}
              showDetails={isAdmin}
            />
          )}
        </div>
        <div className="flex" style={{ alignItems: "center", gap: "1rem" }}>
          {isAppend && datasetId && (
            <Link
              to={`/archive/${datasetId}`}
              style={{
                fontSize: "0.85rem",
                padding: "0.4rem 0.9rem",
                background: "var(--fill-brand)",
                color: "var(--on-fill-brand)",
                borderRadius: 4,
                textDecoration: "none",
                fontWeight: 600,
              }}
              title="צפייה ושליפה מתוך הארכיון המצטבר"
            >
              צפה בארכיון המצטבר &#8599;
            </Link>
          )}
          {dataset?.odata_dataset_id && !latestIsR2 && !isAppend && (
            <a
              href={`${ODATA_BASE}/dataset/${dataset.odata_dataset_id}`}
              target="_blank"
              rel="noopener noreferrer"
              // Promoted to a filled primary button — this is the
              // canonical "see the actual files" CTA on the page and
              // was previously hiding as a faint underline. The
              // explanation card below the header now spells out
              // exactly what the user will find on the other side.
              style={{
                fontSize: "0.85rem",
                padding: "0.4rem 0.9rem",
                background: "var(--fill-brand)",
                color: "var(--on-fill-brand)",
                border: "none",
                borderRadius: 4,
                textDecoration: "none",
                fontWeight: 500,
              }}
            >
              {t("tracked.open_archive")} &#8599;
            <span className="sr-only"> (נפתח בחלון חדש)</span></a>
          )}
          {dataset && (() => {
            const sourceHref =
              dataset.source_type === "scraper" || dataset.source_type === "govmap"
                ? (safeHref(dataset.source_url) || "#")
                : (safeHref(dataset.source_url) || `https://data.gov.il/he/datasets/${dataset.organization}/${dataset.ckan_name}`);
            const sourceBadge = sourceBadgeFor(
              dataset.source_type,
              dataset.organization,
              dataset.ckan_id,
            );
            // A worker-declared source carries its own label (from its
            // manifest); everything else translates a bundled key.
            const linkLabel = sourceBadge.sourceLinkLabel ?? t(sourceBadge.sourceLinkKey);
            return (
              <a
                href={sourceHref}
                target="_blank"
                rel="noopener noreferrer"
                // This header is one non-wrapping row, so a source label with
                // no break opportunity in it — a bare URL from a manifest —
                // pushed the whole page 522px wide on a 375px phone. Breaking
                // only; deliberately NOT .card-source-link, whose 44px hit area
                // wants more room than this row's 12px gap gives it.
                className="source-link-breakable"
                style={{
                  textDecoration: "none",
                  fontSize: "0.85rem",
                  color: "var(--text-muted)",
                }}
              >
                {linkLabel} &#8599;
              <span className="sr-only"> (נפתח בחלון חדש)</span></a>
            );
          })()}
          {dataset && <CopyLookupLinkButton dataset={dataset} />}
          {isAdmin && staleRowsKept && (
            <button
              type="button"
              className="btn-secondary"
              onClick={handleCloseStaleRows}
              title="בטבלה נשארו בתוקף שורות שהמקור כבר לא מפרסם"
              style={{ fontSize: "0.8rem", padding: "0.3rem 0.7rem" }}
            >
              סגירת שורות ישנות
            </button>
          )}
          {isAdmin && (
            <button
              type="button"
              onClick={handleDeleteDataset}
              className="btn-danger"
              style={{
                fontSize: "0.8rem",
                padding: "0.3rem 0.7rem",
                background: "none",
                border: "1px solid var(--danger)",
                color: "var(--danger)",
                borderRadius: 4,
                cursor: "pointer",
              }}
              title={t("tracked.delete_dataset")}
            >
              {t("tracked.delete_dataset")}
            </button>
          )}
          <Link
            to="/"
            style={{
              textDecoration: "none",
              fontSize: "0.85rem",
              color: "var(--text-muted)",
            }}
          >
            &larr; {t("common.back")}
          </Link>
        </div>
      </div>

      {/* A collection in flight. Public, and only rendered while one is running
          — a dataset that takes days to collect otherwise looks abandoned. */}
      {datasetId && <ScrapeStatusBanner datasetId={datasetId} />}

      {/* The LLM-written ID card, framed as AI output. Renders nothing for a
          dataset that has none. */}
      {datasetId && <DatasetIdCard datasetId={datasetId} />}

      {/* The rest of the folder. A data.gov.il package holds many files and
          each becomes its own dataset here, so this page is one file of a
          collection — and the question "what else is in it" had nowhere to be
          asked. Public: anyone can request the missing files, one dataset per
          file. Renders nothing when the collection is fully collected. */}
      {dataset && (dataset.source_type || "ckan") === "ckan" && dataset.ckan_id && (
        <CollectionCoverage
          ckanId={dataset.ckan_id}
          collectionTitle={dataset.title}
        />
      )}

      {/* How this source is tracked and why — the cadence, what was measured to
          choose it, what it deliberately leaves to the full pass. Folded here:
          on a dataset page the versions are the subject and the method is the
          background to them. Renders nothing for a source that declares none. */}
      {dataset?.source_type === "scraper" && (
        <SourceMethodology
          sourceId={sourceBadgeFor(dataset.source_type, dataset.organization, dataset.ckan_id).id}
          collapsed
        />
      )}

      {/* Targeted re-sampling (admin, and only for a source that declares it):
          re-read the whole register, only what is new, only the items at one
          status, or a single item. Renders nothing for every other dataset. */}
      {datasetId && <SamplingRunPanel datasetId={datasetId} />}

      {/* NEON append archive card. For append/NEON datasets the data lives in
          OVER's own Postgres (queryable at /archive/:id), NOT ODATA — so this
          replaces the ODATA explanation card below. */}
      {isAppend && datasetId && (
        <NeonArchiveExplanation datasetId={datasetId} dataset={dataset} />
      )}

      {/* Archive explanation card. Visible only when the dataset has
          an ODATA mirror (almost always, but defensive). Surfaces the
          big "ארכיון הקבצים" CTA again — in case the user scrolled
          past the header — and a per-source-type explanation of what
          the user will find on the other side, so the ODATA page
          stops being a confusing wall of resources. Hidden for append/NEON
          datasets, which surface the NEON card above instead. */}
      {dataset?.odata_dataset_id && !latestIsR2 && !isAppend && (
        <ArchiveExplanation
          dataset={dataset}
          odataUrl={`${ODATA_BASE}/dataset/${dataset.odata_dataset_id}`}
          t={t}
        />
      )}

      {govmapGeojsonUrl && (
        // Error boundary is the hard guarantee that a map failure (a bad
        // feature Leaflet rejects, an OOM on a giant layer) degrades to a
        // notice and NEVER blanks the whole dataset page. The download links
        // below still work regardless.
        <ErrorBoundary
          label="GovmapView"
          fallback={
            <div
              className="card"
              role="alert"
              style={{
                padding: "1rem",
                color: "var(--text-muted)",
                marginBottom: "1.5rem",
                fontSize: "0.9rem",
              }}
            >
              {t("map.load_error")}
            </div>
          }
        >
          <Suspense
            fallback={
              <div
                className="card"
                role="status"
                style={{
                  height: 500,
                  display: "flex",
                  alignItems: "center",
                  justifyContent: "center",
                  color: "var(--text-muted)",
                  marginBottom: "1.5rem",
                }}
              >
                {t("common.loading")}
              </div>
            }
          >
            <GovmapView geojsonDownloadUrl={govmapGeojsonUrl} />
          </Suspense>
        </ErrorBoundary>
      )}

      {versionsList.length === 0 ? (
        <div className="empty-state">{t("versions.no_versions")}</div>
      ) : (
        <div style={{ display: "flex", flexDirection: "column", gap: "0.75rem" }} role="list" aria-label={t("versions.title")}>
          {versionsList.map((v, idx) => {
            const summary = v.change_summary;
            // versionsList is newest-first, so the previous (older) version is
            // the next item. Used to show only this version's changed files.
            const olderVersion = versionsList[idx + 1];

            return (
              <div
                key={v.id}
                className="card"
                role="listitem"
              >
                <div className="flex-between">
                  <div className="flex">
                    <h2 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>
                      {t("versions.version")} {v.version_number}
                    </h2>
                    <span className="text-sm text-muted">
                      {t("versions.detected")}: {formatHebrewDate(v.detected_at)}
                    </span>
                    {isAdmin && versionSizes && (
                      <span className="text-sm text-muted" title="גודל קבצי הגרסה (אדמין בלבד)">
                        · גודל: {formatBytes(versionSizes.get(v.id))}
                      </span>
                    )}
                  </div>
                  <div className="flex" style={{ alignItems: "center", gap: "0.75rem" }}>
                    <span className="text-sm text-muted">
                      {formatHebrewDate(v.metadata_modified)}
                    </span>
                    {isAdmin && (
                      <button
                        type="button"
                        onClick={() => handleDeleteVersion(v)}
                        disabled={deleting === v.id}
                        style={{
                          fontSize: "0.75rem",
                          padding: "0.2rem 0.55rem",
                          background: "none",
                          border: "1px solid var(--danger)",
                          color: "var(--danger)",
                          borderRadius: 4,
                          cursor: deleting === v.id ? "not-allowed" : "pointer",
                          opacity: deleting === v.id ? 0.6 : 1,
                        }}
                        title={t("versions.delete_version")}
                      >
                        {deleting === v.id
                          ? t("versions.deleting")
                          : t("versions.delete_version")}
                      </button>
                    )}
                  </div>
                </div>

                {/* A version that read PART of the corpus on purpose. Without
                    this the page renders a targeted re-sample and a full pass
                    identically — nothing here distinguished them at all, not
                    even by size, since a scraper version's row count was never
                    shown. So it carries the count too: the מבא"ת register
                    publishes 11,047 rows after 36,784 every week and is
                    entirely healthy, and a reader who finds that number
                    elsewhere (the API, the archive page) needs this line to be
                    the thing that already explained it. */}
                {summary?.partial_run && (
                  <div className="flex mt-1" style={{ gap: "0.5rem", flexWrap: "wrap", alignItems: "center" }}>
                    <span className="badge badge-info" title="הגרסה הזו דגמה חלק מהמאגר במכוון — היא אינה מעידה על צמצום שלו">
                      דגימה חלקית
                    </span>
                    <span className="text-sm text-muted">
                      {(summary.run_mode && RUN_MODE_LABELS_HE[summary.run_mode])
                        || "חלק מהמאגר"}
                      {summary.total_rows != null &&
                        ` · ${summary.total_rows.toLocaleString()} ${t("versions.rows")}`}
                    </span>
                  </div>
                )}

                {summary && summary.type === "large_dataset" ? (
                  <div className="flex mt-1" style={{ gap: "0.5rem", flexWrap: "wrap" }}>
                    <span className="badge badge-info">{t("versions.large_dataset")}</span>
                    <span className="text-sm">
                      {summary.record_count?.toLocaleString()} {t("versions.rows")}
                      {summary.delta != null && summary.delta !== summary.record_count && (
                        <span style={{ color: summary.delta >= 0 ? "var(--success)" : "var(--danger)", marginInlineStart: "0.3rem" }}>
                          ({summary.delta >= 0 ? "+" : ""}{summary.delta.toLocaleString()})
                        </span>
                      )}
                    </span>
                  </div>
                ) : summary && (
                  <div className="flex mt-1">
                    {(summary.resources_modified?.length ?? 0) > 0 && (
                      <span className="badge badge-warning">
                        {summary.resources_modified!.length} {t("versions.resources_modified")}
                      </span>
                    )}
                    {(summary.resources_added?.length ?? 0) > 0 && (
                      <span className="badge badge-success">
                        {summary.resources_added!.length} {t("versions.resources_added")}
                      </span>
                    )}
                    {(summary.resources_carried?.length ?? 0) > 0 && (
                      <span className="badge" title="משאבים שהגרסה מכילה אך לא הועלו בה מחדש — הם נותרו ללא שינוי מגרסה קודמת">
                        {summary.resources_carried!.length} ללא שינוי
                      </span>
                    )}
                    {(summary.resources_removed?.length ?? 0) > 0 && (
                      <span className="badge badge-danger">
                        {summary.resources_removed!.length} {t("versions.resources_removed")}
                      </span>
                    )}
                  </div>
                )}

                {/* Per-version file downloads. Each link hits the backend
                    download endpoint, which 302-redirects to the file's real
                    storage (R2 or ODATA) — so this works for every version
                    regardless of where its bytes live. */}
                {(() => {
                  // Authoritative: keep only files whose source-name date matches
                  // this version's archive date (_filedates). Falls back to the
                  // changed-vs-previous diff for versions without date info, and
                  // to the full set for the oldest version.
                  const mappings = v.resource_mappings as Record<string, unknown> | null;
                  let keyset: Set<string> | null = ownDateKeys(mappings, versionDateIL(v.detected_at));
                  // A date filter that matches NOTHING is a filter that's wrong,
                  // not a version without files: fall through to the diff (or to
                  // everything) rather than rendering an empty version.
                  if (keyset && keyset.size === 0) keyset = null;
                  if (!keyset && olderVersion) {
                    keyset = changedKeys(
                      mappings,
                      (olderVersion.resource_mappings as Record<string, unknown> | null) ?? null,
                    );
                  }
                  // Symbology rides along by default: the data files of a
                  // spatial layer are not the layer, and "הורד הכל" used to
                  // hand over a bare GeoJSON on every version but the one that
                  // happened to capture the style.
                  const own = versionFiles(v.resource_mappings, keyset);
                  const files = [
                    ...own,
                    ...symbologyFiles(
                      v, symbologyCarry, lyrxCarry,
                      own.some((f) => f.name === "_symbology"),
                    ),
                  ];
                  if (files.length === 0) return null;
                  const batch = files.filter((f) => !f.alternate);
                  // Everything the version CONTAINS, not just what changed in
                  // it. The list above is the changelog — right for a source
                  // that carries most of its resources forward untouched, and
                  // the reason a version of a 51-resource dataset shows the 10
                  // that moved. But the version does hold all 51, every one is
                  // downloadable, and a page that showed 10 with no sign of the
                  // rest — under a button labelled "download all" — was lying
                  // about both. So the full set gets its own count and its own
                  // button, and the default view stays readable.
                  const allFiles = versionFiles(v.resource_mappings, null)
                    .filter((f) => !f.alternate);
                  const carried = allFiles.length - batch.length;
                  return (
                    <div
                      className="mt-1 flex"
                      style={{ gap: "1rem", flexWrap: "wrap", alignItems: "center" }}
                    >
                      {batch.length > 1 && (
                        <button
                          type="button"
                          onClick={() => (carried > 0
                            ? downloadAllFiles(v.id, batch)
                            : downloadVersionZip(v.id))}
                          className="text-sm"
                          title={
                            carried > 0
                              ? `הורדת ${batch.length} הקבצים שהשתנו בגרסה זו`
                              : symbologyCarry
                                ? "הורדת כל הקבצים בגרסה זו — כולל קובץ הסימבולוגיה של השכבה"
                                : "הורדת כל הקבצים בגרסה זו"
                          }
                          style={{
                            color: "var(--primary)",
                            background: "none",
                            border: "1px solid var(--primary)",
                            borderRadius: "4px",
                            padding: "0.15rem 0.6rem",
                            cursor: "pointer",
                            fontWeight: 600,
                          }}
                        >
                          &#8595; {carried > 0 ? "הורד שהשתנו" : "הורד הכל כ-ZIP"} ({batch.length})
                        </button>
                      )}
                      {carried > 0 && (
                        <button
                          type="button"
                          onClick={() => downloadVersionZip(v.id)}
                          className="text-sm"
                          title={`הורדת כל ${allFiles.length} הקבצים שהגרסה מכילה כקובץ ZIP אחד, כולל ${carried} שנותרו ללא שינוי מגרסה קודמת`}
                          style={{
                            color: "var(--text-muted)",
                            background: "none",
                            border: "1px solid var(--border)",
                            borderRadius: "4px",
                            padding: "0.15rem 0.6rem",
                            cursor: "pointer",
                          }}
                        >
                          &#8595; הורד הכל כ-ZIP ({allFiles.length})
                        </button>
                      )}
                      {carried > 0 && (
                        <span className="text-sm text-muted">
                          {carried} משאבים נוספים בגרסה זו לא השתנו ואינם מוצגים כאן
                        </span>
                      )}
                      {isAdmin && (
                        <DriveExportButton
                          versionId={v.id}
                          fileCount={versionFiles(v.resource_mappings, null).length}
                        />
                      )}
                      {files.map((f) => (
                        <a
                          key={`${f.name}-${f.index}`}
                          href={fileDownloadUrl(v.id, f)}
                          target="_blank"
                          rel="noopener noreferrer"
                          className="text-sm"
                          style={{ color: "var(--primary)", textDecoration: "none" }}
                        >
                          &#8595; {f.label}
                        <span className="sr-only"> (נפתח בחלון חדש)</span></a>
                      ))}
                    </div>
                  );
                })()}
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}

/**
 * Per-source-type "what's in the archive" card.
 *
 * Picks the explanation paragraph based on:
 *   - GovMap layers → GeoJSON + matching CSV
 *   - Scraper sources (gov.il / IDF) → ZIP of documents + CSV index
 *   - CKAN data.gov.il datasets → original files with their original names
 *   - Anything else → a generic explanation
 *
 * The IDF detection mirrors sourceBadgeFor's logic (ckan_id starts
 * with "idf-scraper-" or organization is one of the IDF synonyms) so
 * the IDF copy fires in the same cases the IDF badge does.
 */
/**
 * "What's in the archive" card for append/NEON datasets — the row-level append
 * archive lives inside OVER on a NEON Postgres, browsable and pullable at
 * /archive/:id (filter, sort, search, CSV). Replaces the ODATA card.
 *
 * The row source is named from sourceBadgeFor — the same single source of truth
 * that paints the chip — because this card is NOT CKAN-only: every scraper in
 * TABULAR_SCRAPER_KINDS (registries, munidata, servicescompass, emun) also
 * archives row-level data here, and hardcoding "data.gov.il" told those
 * datasets' readers their rows came from a portal they never touch.
 */
function NeonArchiveExplanation({
  datasetId,
  dataset,
}: {
  datasetId: string;
  dataset: TrackedDataset | null;
}) {
  const rowSource =
    !dataset || dataset.source_type === "ckan"
      ? "ה-datastore של data.gov.il"
      : sourceBadgeFor(dataset.source_type, dataset.organization, dataset.ckan_id).label;
  return (
    <section
      className="card"
      aria-label="ארכיון מצטבר"
      style={{
        marginBottom: "1.5rem",
        padding: "1rem 1.25rem",
        background: "var(--surface-2)",
        borderInlineStart: "3px solid var(--primary)",
      }}
    >
      <div className="flex-between" style={{ alignItems: "flex-start", gap: "1rem", flexWrap: "wrap", marginBottom: "0.5rem" }}>
        <h2 style={{ margin: 0, fontSize: "1.05rem", fontWeight: 600 }}>הארכיון המצטבר (APPEND)</h2>
        <Link
          to={`/archive/${datasetId}`}
          style={{
            fontSize: "0.9rem",
            padding: "0.5rem 1rem",
            background: "var(--fill-brand)",
            color: "var(--on-fill-brand)",
            borderRadius: 4,
            textDecoration: "none",
            fontWeight: 600,
            whiteSpace: "nowrap",
          }}
        >
          צפה ושלוף &#8599;
        </Link>
      </div>
      <p style={{ margin: "0 0 0.6rem 0", fontSize: "0.9rem", lineHeight: 1.5, color: "var(--text)" }}>
        בכל סריקה נשמרות השורות החדשות מתוך {rowSource} לטבלה מצטברת
        שיושבת <strong>בתוך OVER</strong> (מסד נתונים PostgreSQL ייעודי). כל שורה נושאת
        חותמת <code>first_seen</code> — מתי נקלטה לראשונה — כך שנשמרת ההיסטוריה גם אחרי
        שהמקור החי מתעדכן.
      </p>
      <p style={{ margin: 0, fontSize: "0.9rem", lineHeight: 1.5, color: "var(--text-muted)" }}>
        בעמוד הארכיון אפשר לעיין, לסנן, למיין, לחפש ולהוריד את הנתונים כ-CSV.
      </p>
    </section>
  );
}

function ArchiveExplanation(props: {
  dataset: TrackedDataset;
  odataUrl: string;
  t: (k: string, opts?: Record<string, unknown>) => string;
}) {
  const { dataset, odataUrl, t } = props;
  const isIdf =
    (dataset.ckan_id || "").startsWith("idf-scraper-") ||
    ["idf.il", "israel_defense_forces", "idf"].includes(
      dataset.organization || "",
    );
  let explainKey = "versions.archive_explain_default";
  if (dataset.source_type === "govmap") {
    explainKey = "versions.archive_explain_govmap";
  } else if (dataset.source_type === "scraper") {
    explainKey = isIdf
      ? "versions.archive_explain_idf"
      : "versions.archive_explain_scraper";
  } else if (
    dataset.source_type === "ckan" ||
    dataset.source_type === undefined ||
    dataset.source_type === ""
  ) {
    explainKey = "versions.archive_explain_ckan";
  }
  // A metadata stub has no original files, so every per-source copy above is
  // false for it — archive_explain_ckan promises "the dataset's original files
  // from data.gov.il as they were on the scan date", which for רישוי מערך
  // האוטובוסים is a 200-row excerpt of 688,256. The reality strip in the header
  // now says so plainly, and this card was contradicting it two lines down.
  const stub =
    dataset.archive?.fidelity === "sample" ||
    dataset.archive?.fidelity === "none";
  if (stub) explainKey = "versions.archive_explain_sample";
  return (
    <section
      className="card"
      aria-label={t("versions.archive_section_title")}
      style={{
        marginBottom: "1.5rem",
        padding: "1rem 1.25rem",
        background: "var(--surface-2)",
        borderInlineStart: "3px solid var(--primary)",
      }}
    >
      <div
        className="flex-between"
        style={{
          alignItems: "flex-start",
          gap: "1rem",
          flexWrap: "wrap",
          marginBottom: "0.5rem",
        }}
      >
        <h2 style={{ margin: 0, fontSize: "1.05rem", fontWeight: 600 }}>
          {t("versions.archive_section_title")}
        </h2>
        <a
          href={odataUrl}
          target="_blank"
          rel="noopener noreferrer"
          // Big visible CTA — repeats the header button for users who
          // landed on this card directly (anchor link, scroll position).
          style={{
            fontSize: "0.9rem",
            padding: "0.5rem 1rem",
            background: "var(--fill-brand)",
            color: "var(--on-fill-brand)",
            border: "none",
            borderRadius: 4,
            textDecoration: "none",
            fontWeight: 600,
            whiteSpace: "nowrap",
          }}
        >
          {t("tracked.open_archive")} &#8599;
        <span className="sr-only"> (נפתח בחלון חדש)</span></a>
      </div>
      <p
        style={{
          margin: "0 0 0.6rem 0",
          fontSize: "0.9rem",
          lineHeight: 1.5,
          color: "var(--text)",
        }}
      >
        {t(stub
          ? "versions.archive_section_intro_sample"
          : "versions.archive_section_intro")}
      </p>
      <p
        style={{
          margin: 0,
          fontSize: "0.9rem",
          lineHeight: 1.5,
          color: "var(--text-muted)",
        }}
      >
        {t(explainKey)}
      </p>
    </section>
  );
}
