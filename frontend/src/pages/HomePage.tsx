import { useState, useEffect, useMemo, useRef, FormEvent } from "react";
import { useTranslation } from "react-i18next";
import { Link, useNavigate, useSearchParams } from "react-router-dom";
import { ckan, publicApi, pageContent, govil, govmap, idf, health, registries, avodata, munidata, emun, servicescompass, mevaker, hatzav, mankal, jda, eden, knesset, sources, resolve, HomeDataset, HomeDatasetsPage, HomeFacets, GovIlValidation, GovMapValidation, RegistrySourceValidation, ResolveMatch, SiteStats } from "../api/client";
import CatalogTabs from "../components/CatalogTabs";
import TagChips from "../components/TagChips";
import Pagination from "../components/Pagination";
import { ProcessedChip } from "../components/AddressGazetteer";
import SourceChip from "../components/SourceChip";
import RequestForm from "../components/RequestForm";
import RegistrySourceCard from "../components/RegistrySourceCard";
import GovmapRequestForm from "../components/GovmapRequestForm";
import ResolvedMatches from "../components/ResolvedMatches";
import { sourceBadgeFor } from "../utils/sourceBadge";
// Site-wide totals are written in words ("67 מיליון") — see utils/bigNumber.ts.
import { splitBigNumber, BigNumberParts } from "../utils/bigNumber";
// idf.il section pattern lives in utils/idfPattern.ts so the
// HomePage and SearchPage versions can never drift when we add new
// sections.
import { IDF_PATTERN } from "../utils/idfPattern";
// practitioners.health.gov.il per-registry URL pattern. Mirror of
// HEALTH_PRACTITIONERS_RE in app/api/health.py.
import { HEALTH_PRACTITIONERS_PATTERN } from "../utils/healthPattern";
// registries.health.gov.il per-registry URL pattern. Mirror of the
// catalog in app/api/registries.py.
import { REGISTRIES_PATTERN } from "../utils/registriesPattern";
// avodata.labor.gov.il occupations-index URL pattern. Mirror of
// AVODATA_OCCUPATIONS_RE in app/api/avodata.py.
import { AVODATA_OCCUPATIONS_PATTERN } from "../utils/avodataPattern";
// gov.il/apps/servicescompass URL pattern. Mirror of
// SERVICESCOMPASS_PATH_RE in app/api/servicescompass.py.
import { SERVICESCOMPASS_PATTERN } from "../utils/servicescompassPattern";
// municipal-data.org per-metric URL pattern. Mirror of _parse_munidata_url
// in app/api/munidata.py.
import { MUNIDATA_METRIC_PATTERN } from "../utils/munidataPattern";
// govextra.gov.il/pmo/emun dashboard URL pattern. Mirror of _parse_emun_url
// in app/api/emun.py.
import { EMUN_DASHBOARD_PATTERN } from "../utils/emunPattern";
// mevaker.gov.il reports-index URL pattern. Mirror of MEVAKER_SUBJECTS_RE
// in app/api/mevaker.py.
import { MEVAKER_SUBJECTS_PATTERN } from "../utils/mevakerPattern";
// geo.mot.gov.il (חצב) portal URL pattern. Mirror of HATZAV_ROOT_RE in
// app/api/hatzav.py.
import { HATZAV_PATTERN } from "../utils/hatzavPattern";
// apps.education.gov.il/Mankal (חוזרי מנכ"ל) portal URL pattern. Mirror of
// MANKAL_INDEX_PATHS in app/api/mankal.py.
import { MANKAL_PATTERN } from "../utils/mankalPattern";
// jda.gov.il (הרשות לפיתוח ירושלים) tenders-portal URL pattern. Mirror of
// corpus_of in app/api/jda.py.
import { JDA_PATTERN } from "../utils/jdaPattern";
// jeden.co.il (חברת עדן / Eden) tenders + committee-decisions portal URL
// pattern. Host-only; the corpus comes from a ?category= marker and the
// backend /api/eden/validate is authoritative.
import { EDEN_PATTERN } from "../utils/edenPattern";
// knesset.gov.il committee-protocols URL pattern (KNS_Committee ODATA query).
// The committee scope (CategoryID / Id) is validated by the backend
// /api/knesset/validate, which is authoritative.
import { KNESSET_PATTERN } from "../utils/knessetPattern";

import { useDocumentTitle } from "../hooks/useDocumentTitle";
import { useAuth } from "../auth/AuthContext";
import { safeHref } from "../utils/safeHref";
const ODATA_BASE = "https://www.odata.org.il";

/** Detect gov.il collector URLs */
const GOV_IL_PATTERN = /^https?:\/\/(www\.)?gov\.il\/he\/(departments?\/dynamiccollectors?|collectors?|pages)\/([^/?#]+)/i;
/** Detect govmap.gov.il layer URLs (requires lay=<id>) */
// A layer (lay=) or a layer GROUP (g=), which validation expands to its layers,
// or a GovMap "sites" sub-site page (/sites/energy/...?map=solar_panels), which
// validation expands to the sub-site's layers the same way. אטלס ישראל
// (atlas.gov.il) is GovMap layers too: the bare site expands to all of them.
const GOVMAP_PATTERN = /^https?:\/\/(?:(www\.)?govmap\.gov\.il(?:\/?\?(?:.*&)?(?:lay(?:er|ers)?|g)=\d+|\/sites\/[\w-]+\/)|(www\.)?atlas\.gov\.il(?:[/?#]|$))/i;

interface CkanResource {
  id: string;
  name: string;
  description?: string;
  format?: string;
  url?: string;
}

interface SearchResult {
  id: string;
  name: string;
  title: string;
  notes: string;
  organization?: { title: string; name: string };
  metadata_modified: string;
  num_resources: number;
  resources?: CkanResource[];
  // Set by /api/ckan/search: OVER already tracks this dataset.
  over_tracked?: boolean;
}

/**
 * Stat row under the search bar.
 *
 * Mirrors the Ocal/Ocoi hero canonical: big white number, small primary-200
 * label. The first three (datasets / versions / organizations) arrive with the
 * first page of the dataset list (/api/home/datasets), computed server-side
 * over the whole catalog — the page no longer downloads the catalog to sum it.
 *
 * The last three (SQL tables, their total rows, archived files) are site-wide
 * totals that only the server can compute; they arrive separately from
 * /api/stats and each one renders only once its own number is in, so a slow or
 * unavailable total never holds up (or blanks) the rest of the row.
 *
 * While a number is still loading we render a placeholder ("—") instead of "0"
 * so the user doesn't read a zero for a few hundred ms.
 *
 * Row counts and file counts run into the tens of millions, where exact digits
 * are unreadable noise — those are written in words ("67 מיליון"), with the
 * scale word rendered as a small UNIT beside the value rather than as part of
 * it, so all six stats still scan as one row of same-size numbers.
 */
function HomeStats({
  stats,
  siteStats,
  siteStatsLoading,
  t,
  lang,
}: {
  stats: HomeDatasetsPage["stats"] | null;
  siteStats: SiteStats | null;
  siteStatsLoading: boolean;
  t: (k: string) => string;
  lang: string;
}) {
  const fmt = (n: number) => n.toLocaleString("he-IL");
  const catalogStat = (n: number | undefined) => (n == null ? "—" : fmt(n));
  // A site total is shown when we have it; still loading → "—"; failed on the
  // server (null) → the stat is dropped from the row entirely.
  const big = (n: number | null | undefined): BigNumberParts | null =>
    siteStatsLoading
      ? { value: "—", unit: null }
      : n == null
        ? null
        : splitBigNumber(n, lang);
  // Tables stay exact: a four-digit count is perfectly readable, and "1.1 אלף"
  // would round away a number that is meaningful to the digit. Only the totals
  // that run past a million (rows, files) get the word treatment.
  const tables = siteStatsLoading
    ? { value: "—", unit: null }
    : siteStats?.tables == null
      ? null
      : { value: fmt(siteStats.tables), unit: null };
  const rows = big(siteStats?.rows);
  const files = big(siteStats?.files);

  const statNumber = (parts: BigNumberParts) => (
    <div className="home-stat-number">
      {parts.value}
      {parts.unit && <span className="home-stat-unit">{parts.unit}</span>}
    </div>
  );

  return (
    <div className="home-stats" aria-label="סטטיסטיקות">
      <div className="home-stat">
        <div className="home-stat-number">{catalogStat(stats?.datasets)}</div>
        <div className="home-stat-label">{t("home.stats_datasets")}</div>
      </div>
      <div className="home-stat">
        <div className="home-stat-number">{catalogStat(stats?.versions)}</div>
        <div className="home-stat-label">{t("home.stats_versions")}</div>
      </div>
      <div className="home-stat">
        <div className="home-stat-number">{catalogStat(stats?.organizations)}</div>
        <div className="home-stat-label">{t("home.stats_organizations")}</div>
      </div>
      {tables && (
        <div className="home-stat">
          {statNumber(tables)}
          <div className="home-stat-label">{t("home.stats_tables")}</div>
        </div>
      )}
      {rows && (
        <div className="home-stat">
          {statNumber(rows)}
          <div className="home-stat-label">{t("home.stats_rows")}</div>
        </div>
      )}
      {files && (
        <div className="home-stat">
          {statNumber(files)}
          <div className="home-stat-label">{t("home.stats_files")}</div>
        </div>
      )}
    </div>
  );
}

function formatInterval(seconds: number, t: (k: string) => string): string {
  if (seconds < 60) return `${seconds} ${t("tracked.seconds")}`;
  const minutes = Math.round(seconds / 60);
  if (minutes < 60) return `${minutes} ${t("tracked.minutes")}`;
  const hours = Math.round(minutes / 60);
  if (hours < 24) return `${hours} ${t("tracked.hours")}`;
  const days = Math.round(hours / 24);
  if (days < 7) return `${days} ${t("tracked.days")}`;
  if (days < 28) { const weeks = Math.round(days / 7); return `${weeks} ${t("tracked.weeks")}`; }
  if (days < 90) { const months = Math.round(days / 30); return `${months} ${t("tracked.months")}`; }
  const quarters = Math.round(days / 90);
  return `${quarters} ${t("tracked.quarters")}`;
}

// page_content key holding the pinned datasets (see app/api/page_content.py).
const FEATURED_KEY = "featured_datasets";

export default function HomePage() {
  useDocumentTitle("מאגרי מידע ממשלתיים במעקב");
  const { t, i18n } = useTranslation();
  const { user } = useAuth();
  const isAdmin = !!user?.is_admin;
  const navigate = useNavigate();
  const [searchParams, setSearchParams] = useSearchParams();
  const [query, setQuery] = useState(() => searchParams.get("q") || "");
  const [results, setResults] = useState<SearchResult[]>([]);
  const [count, setCount] = useState(0);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [targetResourceId, setTargetResourceId] = useState<string | null>(null);
  // The last SUBMITTED keyword query (empty for URL-detect searches / no
  // search yet). Drives the in-site filter over already-tracked datasets.
  const [submittedQuery, setSubmittedQuery] = useState("");

  // Tracked datasets — one page at a time from /api/home/datasets. The page
  // used to download the whole catalog (~1,850 rows, 2.3MB) and filter, order
  // and slice it here; the server now does all three and sends 24 cards.
  const [homePage, setHomePage] = useState<HomeDatasetsPage | null>(null);
  // Which (query, page) homePage answers. While it differs from what the URL
  // asks for, the previous page stays on screen (dimmed) rather than blanking
  // the grid behind a loading line on every page change.
  const [homeKey, setHomeKey] = useState<string | null>(null);
  const [homeReload, setHomeReload] = useState(0);
  // A first load that failed: show the empty state, not an endless "loading".
  const [homeFailed, setHomeFailed] = useState(false);
  const [siteStats, setSiteStats] = useState<SiteStats | null>(null);
  const [siteStatsLoading, setSiteStatsLoading] = useState(true);

  // Up to FEATURED_MAX datasets an admin pinned to the head of the list, in
  // the order they were pinned. Stored as a JSON id list in the page_content
  // table (page "home"), so a pin goes live without a deploy. The server orders
  // the list by it; here it only drives the ★ badge and the admin toggle. The
  // badge says the position is an editorial choice, not the natural order.
  const FEATURED_MAX = 3;
  const [featuredIds, setFeaturedIds] = useState<string[]>([]);
  const featuredSet = useMemo(() => new Set(featuredIds), [featuredIds]);
  useEffect(() => {
    pageContent.get("home")
      .then((o) => {
        const ids = JSON.parse(o.he?.[FEATURED_KEY] || "[]");
        if (Array.isArray(ids)) setFeaturedIds(ids.filter((i) => typeof i === "string"));
      })
      .catch(() => {});
  }, []);
  const toggleFeatured = async (id: string) => {
    const next = featuredSet.has(id)
      ? featuredIds.filter((i) => i !== id)
      : [...featuredIds, id];
    if (next.length > FEATURED_MAX) {
      alert(`אפשר להציג עד ${FEATURED_MAX} מאגרים מומלצים. הסירו אחד קודם.`);
      return;
    }
    try {
      if (next.length) await pageContent.save("home", "he", FEATURED_KEY, JSON.stringify(next));
      else await pageContent.revert("home", "he", FEATURED_KEY);
      setFeaturedIds(next);
      // The order is the server's now — ask for the page again.
      setHomeReload((n) => n + 1);
    } catch (e: any) {
      alert(e?.message || "השמירה נכשלה");
    }
  };

  // ── Paging the tracked list ───────────────────────────────────────────────
  //
  // The section used to render every tracked dataset at once: ~1,250 cards,
  // 17,000 DOM nodes and 5,500 links on one screen. That is slow to paint, and
  // it is worse than slow to use — tabbing to the footer meant passing every
  // link on the site.
  //
  // 24 a page because the grid is `repeat(auto-fill, minmax(320px, 1fr))`, so
  // the column count follows the viewport: 24 divides evenly by 1, 2, 3 and 4
  // and never leaves a ragged last row at any of those widths. The server owns
  // the number (page_size) and slices the same way.
  const PAGE_SIZE = homePage?.page_size ?? 24;

  // Search facets — content fields (AND) and file formats (OR), mirrors of
  // app/services/dataset_facets.py. Held in the URL like the page, so a
  // filtered list is linkable and survives a reload.
  const selectedFields = searchParams.getAll("field");
  const selectedFormats = searchParams.getAll("format");
  const facetKey = `${selectedFields.join(",")}|${selectedFormats.join(",")}`;
  const filtering = selectedFields.length > 0 || selectedFormats.length > 0;
  const toggleFacet = (param: "field" | "format", value: string) => {
    const params = new URLSearchParams(searchParams);
    const current = params.getAll(param);
    params.delete(param);
    const next = current.includes(value) ? current.filter((v) => v !== value) : [...current, value];
    next.forEach((v) => params.append(param, v));
    params.delete("page");
    setSearchParams(params, { replace: true });
  };
  const clearFacets = () => {
    const params = new URLSearchParams(searchParams);
    params.delete("field");
    params.delete("format");
    params.delete("page");
    setSearchParams(params, { replace: true });
  };

  // Searching: the datasets matching every query word, committees included.
  // Otherwise: the whole list, pinned first, with the hundreds of Knesset
  // committees folded into ONE tile linking to /knesset (the server sends it
  // as `committee`, null while searching).
  const committeeGroup = homePage?.committee ?? null;
  const shownTotal = homePage?.total ?? 0;
  // The committee tile takes a slot in the same grid rather than sitting
  // outside the count — otherwise page 1 would render 25 tiles and break the
  // 3- and 4-column rows, which is the whole point of 24.
  const showCommitteeCard = !submittedQuery && !filtering && !!committeeGroup;
  const tileCount = shownTotal + (showCommitteeCard ? 1 : 0);
  const pageCount = Math.max(1, Math.ceil(tileCount / PAGE_SIZE));
  // Matching tracked datasets while a keyword search is active, else 0.
  const matchedCount = (submittedQuery || filtering) && homePage ? shownTotal : 0;

  // Derived from the URL, not held in state: a page is a place, so it should
  // survive a reload, be linkable, and answer the back button. The server
  // clamps an out-of-range ?page= and says which page it sent; until the
  // answer for this URL is in, the clamp uses the previous answer's count.
  const requestedPage = Math.max(1, Number(searchParams.get("page")) || 1);
  const trackedPage = homePage && homeKey === `${submittedQuery}\n${requestedPage}\n${facetKey}`
    ? homePage.page
    : Math.min(requestedPage, pageCount);
  const pageTracked: HomeDataset[] = homePage?.items ?? [];
  const trackedLoading = homePage === null && !homeFailed;
  const trackedStale = homePage !== null && homeKey !== `${submittedQuery}\n${requestedPage}\n${facetKey}`;

  useEffect(() => {
    let cancelled = false;
    const key = `${submittedQuery}\n${requestedPage}\n${facetKey}`;
    publicApi.homeDatasets(submittedQuery, requestedPage, selectedFields, selectedFormats)
      .then((data) => {
        if (cancelled) return;
        setHomePage(data);
        setHomeKey(key);
        setHomeFailed(false);
      })
      .catch(() => {
        // A later page failing leaves the current one on screen.
        if (!cancelled) setHomeFailed(true);
      });
    return () => {
      cancelled = true;
    };
    // facetKey stands in for the two arrays, which are new on every render.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [submittedQuery, requestedPage, homeReload, facetKey]);

  const trackedHeadingRef = useRef<HTMLHeadingElement>(null);

  // Set when the pager is used, consumed once the new page has rendered.
  // A requestAnimationFrame inside the click handler is NOT enough: React
  // commits the new list after that frame, and the commit puts focus back on
  // the button that was clicked — so the caret never actually moved.
  const pagerMovedRef = useRef(false);
  const goToTrackedPage = (next: number) => {
    const params = new URLSearchParams(searchParams);
    if (next <= 1) params.delete("page");
    else params.set("page", String(next));
    pagerMovedRef.current = true;
    setSearchParams(params, { replace: false });
  };

  // Land the reader at the top of the new list rather than wherever the old one
  // left them. Focus, not just scroll: without it the next Tab carries on from
  // the pager at the bottom, and a screen reader is left reading the old page's
  // position in a list that has already been replaced.
  useEffect(() => {
    if (!pagerMovedRef.current) return;
    pagerMovedRef.current = false;
    trackedHeadingRef.current?.focus();
    trackedHeadingRef.current?.scrollIntoView({ block: "start", behavior: "auto" });
  }, [trackedPage]);

  // Request form state — which dataset has form open
  const [requestFormFor, setRequestFormFor] = useState<string | null>(null);

  // Datasets that already track the pasted source URL. Only ever populated
  // when the URL is ambiguous (several datasets cut from one page) — a single
  // match navigates straight to its versions page instead.
  const [resolvedMatches, setResolvedMatches] = useState<ResolveMatch[]>([]);

  // Gov.il scraper result
  const [govIlResult, setGovIlResult] = useState<GovIlValidation | null>(null);
  // GovMap layer result (single seed URL — the form lets the user add more)
  const [govMapResult, setGovMapResult] = useState<GovMapValidation | null>(null);
  // IDF (idf.il) Military-Prosecution scraper result — same shape as
  // GovIlValidation (validator returns page_type/collector_name/title/url).
  const [idfResult, setIdfResult] = useState<GovIlValidation | null>(null);
  // practitioners.health.gov.il per-registry scraper result — same
  // shape as GovIlValidation.
  const [healthResult, setHealthResult] = useState<GovIlValidation | null>(null);
  // registries.health.gov.il per-registry scraper result — same shape.
  const [registriesResult, setRegistriesResult] = useState<GovIlValidation | null>(null);
  // avodata.labor.gov.il per-scope scraper result — same shape.
  const [avodataResult, setAvodataResult] = useState<GovIlValidation | null>(null);
  // gov.il/apps/servicescompass scraper result — same shape.
  const [servicescompassResult, setServicescompassResult] = useState<GovIlValidation | null>(null);
  // municipal-data.org per-metric scraper result — same shape.
  const [munidataResult, setMunidataResult] = useState<GovIlValidation | null>(null);
  const [emunResult, setEmunResult] = useState<GovIlValidation | null>(null);
  // mevaker.gov.il reports scraper result — same shape.
  const [mevakerResult, setMevakerResult] = useState<GovIlValidation | null>(null);
  // geo.mot.gov.il (חצב) catalog scraper result — same shape.
  const [hatzavResult, setHatzavResult] = useState<GovIlValidation | null>(null);
  // apps.education.gov.il/Mankal (חוזרי מנכ"ל) scraper result — same shape.
  const [mankalResult, setMankalResult] = useState<GovIlValidation | null>(null);
  // jda.gov.il (הרשות לפיתוח ירושלים) scraper result — same shape.
  const [jdaResult, setJdaResult] = useState<GovIlValidation | null>(null);
  // jeden.co.il (חברת עדן / Eden) scraper results. The two corpora
  // (מכרזים / החלטות ועדת מכרזים) share ONE page, so a bare URL can't be
  // validated — instead we probe both ?category= variants and show one
  // card per valid corpus.
  const [edenResults, setEdenResults] = useState<GovIlValidation[]>([]);
  // knesset.gov.il committee-protocols scraper result — same shape. One
  // committee (CategoryID / Id scope) per pasted URL.
  const [knessetResult, setKnessetResult] = useState<GovIlValidation | null>(null);
  // A source declared by the scraper worker's manifest instead of hardcoded
  // here. One state and one card cover every such source — the chip colours,
  // the site name and the poll cadence all arrive with the validation.
  const [registryResult, setRegistryResult] =
    useState<RegistrySourceValidation | null>(null);

  // Site-wide totals (SQL tables / rows / archived files) for the hero. Its own
  // request: server-side cached, but seconds long on a cold cache — the dataset
  // list and the whole page must not wait for it.
  useEffect(() => {
    publicApi.siteStats()
      .then(setSiteStats)
      .catch(() => {})
      .finally(() => setSiteStatsLoading(false));
  }, []);

  const extractDatasetName = (input: string): string | null => {
    const trimmed = input.trim();
    if (!trimmed.includes("data.gov.il") && !trimmed.includes("gov.il/he/dataset")) return null;
    const fullMatch = trimmed.match(/\/datasets\/([^/]+)\/([^/?#]+)/);
    if (fullMatch) return fullMatch[2];
    const simpleMatch = trimmed.match(/\/dataset\/([^/?#]+)/);
    if (simpleMatch) return simpleMatch[1];
    return null;
  };

  const extractResourceId = (input: string): string | null => {
    const trimmed = input.trim();
    const match = trimmed.match(/\/datasets\/[^/]+\/[^/]+\/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})/i);
    return match ? match[1] : null;
  };

  const detectGovIlUrl = (input: string): boolean => {
    return GOV_IL_PATTERN.test(input.trim());
  };

  // Worth asking the server whether a manifest claims this URL. Deliberately
  // shape-only — the manifests' regexes are Python-flavoured and live on the
  // server, so the browser can't match them itself. data.gov.il is excluded
  // because it has its own dedicated handling further down.
  const looksLikeTrackableUrl = (input: string): boolean => {
    const trimmed = input.trim();
    if (!/^https?:\/\//i.test(trimmed)) return false;
    try {
      return !new URL(trimmed).hostname.endsWith("data.gov.il");
    } catch {
      return false;
    }
  };

  // Worth asking the catalog "do we already track this?". Unlike
  // looksLikeTrackableUrl this INCLUDES data.gov.il — a tracked CKAN resource
  // should resolve from its package link just like a scraper source does.
  const isAbsoluteUrl = (input: string): boolean =>
    /^https?:\/\//i.test(input.trim());

  const detectGovMapUrl = (input: string): boolean => {
    return GOVMAP_PATTERN.test(input.trim());
  };

  const detectIdfUrl = (input: string): boolean => {
    return IDF_PATTERN.test(input.trim());
  };

  const detectHealthUrl = (input: string): boolean => {
    return HEALTH_PRACTITIONERS_PATTERN.test(input.trim());
  };

  const detectRegistriesUrl = (input: string): boolean => {
    return REGISTRIES_PATTERN.test(input.trim());
  };

  const detectAvodataUrl = (input: string): boolean => {
    return AVODATA_OCCUPATIONS_PATTERN.test(input.trim());
  };

  const detectServicescompassUrl = (input: string): boolean => {
    return SERVICESCOMPASS_PATTERN.test(input.trim());
  };

  const detectMunidataUrl = (input: string): boolean => {
    return MUNIDATA_METRIC_PATTERN.test(input.trim());
  };

  const detectEmunUrl = (input: string): boolean => {
    return EMUN_DASHBOARD_PATTERN.test(input.trim());
  };

  const detectMevakerUrl = (input: string): boolean => {
    return MEVAKER_SUBJECTS_PATTERN.test(input.trim());
  };

  const detectHatzavUrl = (input: string): boolean => {
    return HATZAV_PATTERN.test(input.trim());
  };

  const detectMankalUrl = (input: string): boolean => {
    return MANKAL_PATTERN.test(input.trim());
  };

  const detectJdaUrl = (input: string): boolean => {
    return JDA_PATTERN.test(input.trim());
  };

  const detectEdenUrl = (input: string): boolean => {
    return EDEN_PATTERN.test(input.trim());
  };

  const detectKnessetUrl = (input: string): boolean => {
    return KNESSET_PATTERN.test(input.trim());
  };

  const stripHtml = (html: string) => {
    const doc = new DOMParser().parseFromString(html, "text/html");
    return doc.body.textContent || "";
  };

  const search = async (e?: FormEvent) => {
    e?.preventDefault();
    const trimmed = query.trim();
    if (!trimmed) return;
    // Reflect the query in the URL so a search is shareable / bookmarkable.
    const params = new URLSearchParams(searchParams);
    params.set("q", trimmed);
    params.delete("page");
    setSearchParams(params, { replace: true });
    setLoading(true);
    setError("");
    setTargetResourceId(null);
    setRequestFormFor(null);
    setGovIlResult(null);
    setGovMapResult(null);
    setIdfResult(null);
    setHealthResult(null);
    setRegistriesResult(null);
    setAvodataResult(null);
    setServicescompassResult(null);
    setMunidataResult(null);
    setEmunResult(null);
    setMevakerResult(null);
    setHatzavResult(null);
    setMankalResult(null);
    setJdaResult(null);
    setEdenResults([]);
    setKnessetResult(null);
    setRegistryResult(null);
    setResolvedMatches([]);
    setSubmittedQuery("");
    try {
      // 0. Is this URL ALREADY TRACKED? Runs before every detector below,
      // because those only answer "could we scrape this?" — they never look
      // at the catalog, so a pasted link to a layer OVER already has used to
      // open a request form for it. Matching is by identity (see
      // app/services/url_identity.py), so the viewport params GovMap writes
      // into a copied link ("?c=219143.61,618345.06&lay=11") don't hide the
      // dataset stored as "?lay=11".
      if (isAbsoluteUrl(trimmed)) {
        const hit = await resolve.lookup(trimmed).catch(() => null);
        // Only an IDENTITY match is a destination. A "path" match means "some
        // dataset is cut from this same page" — which for a hash-routed SPA is
        // every route of the site, since they all share one path. Treating a
        // lone path match as the answer is how pasting the documents route of
        // ykpubdata landed on its register and the request form became
        // unreachable: the one corpus already tracked absorbed every other
        // corpus on the host. See app/services/dataset_lookup.py, which labels
        // the two kinds precisely for this reason.
        const identityHits = (hit?.matches ?? []).filter((m) => m.match === "identity");
        if (identityHits.length === 1) {
          // Unambiguous — go straight to the versions the user came for.
          navigate(`/versions/${identityHits[0].id}`, { replace: true });
          return;
        }
        if (identityHits.length > 1) {
          // Several datasets ARE this URL — let the user pick rather than
          // guess, and don't offer to re-request any of them.
          setResolvedMatches(identityHits);
          setResults([]);
          setCount(0);
          setLoading(false);
          return;
        }
        if (hit?.found) {
          // Path-only. Show them as "did you mean", then fall through to the
          // detectors so the pasted URL can still be requested — it is a
          // different corpus of a site we happen to track something else from.
          setResolvedMatches(hit.matches);
        }
      }

      // 1. Check for govmap.gov.il layer URL
      if (detectGovMapUrl(query)) {
        const validation = await govmap.validate(query.trim());
        if (validation.valid) {
          setGovMapResult(validation);
          setRequestFormFor("govmap");
          setResults([]);
          setCount(0);
        } else {
          setError(validation.error || "Invalid govmap URL");
        }
        setLoading(false);
        return;
      }

      // 2. Check for gov.il collector URL
      if (detectGovIlUrl(query)) {
        // A registered source written for ONE specific gov.il page beats the
        // generic gov.il handling, which matches every page on the site by
        // construction. Same precedence the backend applies when it creates
        // the dataset (GENERIC_GOVIL_PAGE_TYPES); without it the card would
        // say gov.il while the dataset came out as the specific source.
        const registry = await sources.validate(query.trim());
        if (registry.valid) {
          setRegistryResult(registry);
          setRequestFormFor(registry.source_id || "registry");
          setResults([]);
          setCount(0);
          setLoading(false);
          return;
        }
        const validation = await govil.validate(query.trim());
        if (validation.valid) {
          setGovIlResult(validation);
          setRequestFormFor("govil");
          setResults([]);
          setCount(0);
        } else {
          setError(validation.error || "Invalid gov.il URL");
        }
        setLoading(false);
        return;
      }

      // 2b. Check for idf.il Military-Prosecution URL
      if (detectIdfUrl(query)) {
        const validation = await idf.validate(query.trim());
        if (validation.valid) {
          setIdfResult(validation);
          setRequestFormFor("idf");
          setResults([]);
          setCount(0);
        } else {
          setError(validation.error || "Invalid idf.il URL");
        }
        setLoading(false);
        return;
      }

      // 2c. Check for practitioners.health.gov.il per-registry URL.
      // Same auto-treat-as-scraper flow as idf.il — the backend's
      // /api/health/validate returns the same shape so we render
      // through the existing scraper card.
      if (detectHealthUrl(query)) {
        const validation = await health.validate(query.trim());
        if (validation.valid) {
          setHealthResult(validation);
          setRequestFormFor("health");
          setResults([]);
          setCount(0);
        } else {
          setError(validation.error || "Invalid practitioners.health.gov.il URL");
        }
        setLoading(false);
        return;
      }

      // 2c-registries. Check for registries.health.gov.il per-registry URL.
      // Same auto-treat-as-scraper flow — /api/registries/validate returns
      // the same shape so we render through the existing scraper card.
      if (detectRegistriesUrl(query)) {
        const validation = await registries.validate(query.trim());
        if (validation.valid) {
          setRegistriesResult(validation);
          setRequestFormFor("registries");
          setResults([]);
          setCount(0);
        } else {
          setError(validation.error || "Invalid registries.health.gov.il URL");
        }
        setLoading(false);
        return;
      }

      // 2d. Check for avodata.labor.gov.il per-scope URL.
      if (detectAvodataUrl(query)) {
        const validation = await avodata.validate(query.trim());
        if (validation.valid) {
          setAvodataResult(validation);
          setRequestFormFor("avodata");
          setResults([]);
          setCount(0);
        } else {
          setError(validation.error || "Invalid avodata.labor.gov.il URL");
        }
        setLoading(false);
        return;
      }

      // 2d-1. Check for gov.il/apps/servicescompass URL.
      if (detectServicescompassUrl(query)) {
        const validation = await servicescompass.validate(query.trim());
        if (validation.valid) {
          setServicescompassResult(validation);
          setRequestFormFor("servicescompass");
          setResults([]);
          setCount(0);
        } else {
          setError(validation.error || "Invalid gov.il/apps/servicescompass URL");
        }
        setLoading(false);
        return;
      }

      // 2d-2. Check for municipal-data.org per-metric URL.
      if (detectMunidataUrl(query)) {
        const validation = await munidata.validate(query.trim());
        if (validation.valid) {
          setMunidataResult(validation);
          setRequestFormFor("munidata");
          setResults([]);
          setCount(0);
        } else {
          setError(validation.error || "Invalid municipal-data.org URL");
        }
        setLoading(false);
        return;
      }

      // 2d-3. Check for the govextra.gov.il/pmo/emun dashboard URL.
      if (detectEmunUrl(query)) {
        const validation = await emun.validate(query.trim());
        if (validation.valid) {
          setEmunResult(validation);
          setRequestFormFor("emun");
          setResults([]);
          setCount(0);
        } else {
          setError(validation.error || "Invalid govextra.gov.il/pmo/emun URL");
        }
        setLoading(false);
        return;
      }

      // 2e. Check for mevaker.gov.il reports-index URL.
      if (detectMevakerUrl(query)) {
        const validation = await mevaker.validate(query.trim());
        if (validation.valid) {
          setMevakerResult(validation);
          setRequestFormFor("mevaker");
          setResults([]);
          setCount(0);
        } else {
          setError(validation.error || "Invalid mevaker.gov.il URL");
        }
        setLoading(false);
        return;
      }

      // 2f. Check for geo.mot.gov.il (חצב) portal URL.
      if (detectHatzavUrl(query)) {
        const validation = await hatzav.validate(query.trim());
        if (validation.valid) {
          setHatzavResult(validation);
          setRequestFormFor("hatzav");
          setResults([]);
          setCount(0);
        } else {
          setError(validation.error || "Invalid geo.mot.gov.il URL");
        }
        setLoading(false);
        return;
      }

      // 2g. Check for apps.education.gov.il/Mankal (חוזרי מנכ"ל) portal URL.
      if (detectMankalUrl(query)) {
        const validation = await mankal.validate(query.trim());
        if (validation.valid) {
          setMankalResult(validation);
          setRequestFormFor("mankal");
          setResults([]);
          setCount(0);
        } else {
          setError(validation.error || "Invalid apps.education.gov.il URL");
        }
        setLoading(false);
        return;
      }

      // 2h. Check for jda.gov.il (הרשות לפיתוח ירושלים) tenders-portal URL.
      if (detectJdaUrl(query)) {
        const validation = await jda.validate(query.trim());
        if (validation.valid) {
          setJdaResult(validation);
          setRequestFormFor("jda");
          setResults([]);
          setCount(0);
        } else {
          setError(validation.error || "Invalid jda.gov.il URL");
        }
        setLoading(false);
        return;
      }

      // 2i. Check for jeden.co.il (חברת עדן / Eden) URL. The two corpora
      // (מכרזים / החלטות ועדת מכרזים) share ONE page, so we can't validate
      // the raw pasted URL — instead probe BOTH ?category= variants off the
      // site origin and show one card per valid corpus.
      if (detectEdenUrl(query)) {
        let origin = "https://jeden.co.il";
        try { origin = new URL(query.trim()).origin; } catch {}
        const [tenders, decisions] = await Promise.all([
          eden.validate(`${origin}/?category=tenders`),
          eden.validate(`${origin}/?category=decisions`),
        ]);
        const valid = [tenders, decisions].filter((r) => r.valid);
        if (valid.length > 0) {
          setEdenResults(valid);
          setResults([]);
          setCount(0);
        } else {
          setError("כתובת jeden.co.il לא תקינה");
        }
        setLoading(false);
        return;
      }

      // 2j. Check for a knesset.gov.il committee (KNS_Committee ODATA) URL —
      // one committee (CategoryID / Id scope) per pasted URL. The backend
      // probes the ODATA feed for the committee's real name.
      if (detectKnessetUrl(query)) {
        const validation = await knesset.validate(query.trim());
        if (validation.valid) {
          setKnessetResult(validation);
          setRequestFormFor("knesset");
          setResults([]);
          setCount(0);
        } else {
          setError(validation.error || "כתובת knesset.gov.il לא תקינה");
        }
        setLoading(false);
        return;
      }

      // 2k. Sources the scraper worker declared (no code for them here). Runs
      // after every hardcoded detector so it can never intercept one of them,
      // and only for an absolute non-data.gov.il URL so a keyword search
      // doesn't pay a round-trip. An unrecognised URL falls through silently
      // to the search below, exactly as before this path existed.
      if (looksLikeTrackableUrl(query)) {
        const validation = await sources.validate(query.trim());
        if (validation.valid) {
          setRegistryResult(validation);
          setRequestFormFor(validation.source_id || "registry");
          setResults([]);
          setCount(0);
          setLoading(false);
          return;
        }
      }

      // 3. Check for data.gov.il URL
      const datasetName = extractDatasetName(query);
      const resourceId = extractResourceId(query);
      if (datasetName) {
        const pkg = await ckan.dataset(datasetName);
        if (resourceId) setTargetResourceId(resourceId);
        setResults([pkg]);
        setCount(1);
      } else {
        // 3. Keyword search — the datasets already tracked here (via
        // submittedQuery: /api/home/datasets ?q=, the list section) AND
        // data.gov.il. The site's own list is asked first and shown first; it
        // does not wait for data.gov.il, which is the slower of the two.
        setSubmittedQuery(trimmed);
        const data = await ckan.search(query);
        setResults(data.results);
        setCount(data.count);
      }
    } catch (err: any) {
      setError(err.message);
    }
    setLoading(false);
  };

  const resultKey = (datasetId: string, resourceId?: string) =>
    resourceId ? `${datasetId}::${resourceId}` : datasetId;

  // Deep link: a page opened at /?q=... runs that search on mount (query
  // was seeded from the URL in useState). Runs once.
  useEffect(() => {
    if (query.trim()) search();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // One tracked-dataset card. A function, not inline JSX, because the
  // featured cards render before the Knesset-committees tile and the rest
  // after it — two passes over the same page slice.
  const renderTrackedCard = (ds: HomeDataset) => (
    <article
      key={ds.id}
      className="card"
      style={featuredSet.has(ds.id) ? { borderInlineStart: "3px solid var(--tint-warn-fg)" } : undefined}
    >
      {featuredSet.has(ds.id) && (
        <p
          className="text-sm"
          style={{ margin: "0 0 0.35rem", color: "var(--tint-warn-fg)", fontWeight: 600 }}
          title="המאגר הוצב בראש הרשימה בבחירת עורכי האתר, לא לפי הסדר הרגיל"
        >
          <span aria-hidden="true">★ </span>מומלץ · הוצב בראש הרשימה
        </p>
      )}
      <div className="flex-between mb-1">
        <h3 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>
          <Link to={`/versions/${ds.id}`}>{ds.title}</Link>
        </h3>
        <div className="flex" style={{ gap: "0.4rem", alignItems: "center" }}>
          {isAdmin && (
            <button
              type="button"
              onClick={() => toggleFeatured(ds.id)}
              aria-pressed={featuredSet.has(ds.id)}
              aria-label={`${featuredSet.has(ds.id) ? "הסרה מהמומלצים" : "הצבה בראש הרשימה"} — ${ds.title}`}
              title={featuredSet.has(ds.id) ? "הסרה מהמומלצים" : `הצבה בראש הרשימה (עד ${FEATURED_MAX})`}
              style={{
                background: "none",
                border: "none",
                cursor: "pointer",
                fontSize: "1.1rem",
                lineHeight: 1,
                padding: "0.1rem 0.2rem",
                color: featuredSet.has(ds.id) ? "var(--tint-warn-fg)" : "var(--text-muted)",
              }}
            >
              {featuredSet.has(ds.id) ? "★" : "☆"}
            </button>
          )}
          <SourceChip
            sourceType={ds.source_type}
            organization={ds.organization}
            ckanId={ds.ckan_id}
          />
          <span className="badge badge-info">
            {ds.version_count} {t("home.versions_count")}
          </span>
        </div>
      </div>

      {ds.resource_name && (
        <p className="text-sm mb-1" style={{ color: "var(--primary)", fontWeight: 500 }}>
          {ds.resource_name}
        </p>
      )}

      <p className="text-sm text-muted mb-1">
        <ProcessedChip ckanId={ds.ckan_id} />{" "}
        {ds.organization_id ? (
          <Link
            to={`/organizations/${ds.organization_id}`}
            style={{ color: "var(--primary)", textDecoration: "none" }}
          >
            {ds.organization_title || ds.organization}
          </Link>
        ) : (
          ds.organization
        )}
        {" · "}
        {t("tracked.poll_interval")}: {formatInterval(ds.poll_interval, t)}
      </p>

      <TagChips tags={ds.tags} />
      <DatasetFacetChips fields={ds.content_fields} formats={ds.file_formats} />

      {ds.matched_files && ds.matched_files.length > 0 && (
        <p className="text-sm text-muted" style={{ margin: "0.35rem 0 0" }}>
          {t("home.matched_files")}: {ds.matched_files.join(" · ")}
        </p>
      )}

      <div className="flex mt-1" style={{ gap: "0.75rem", flexWrap: "wrap" }}>
        <Link
          to={`/versions/${ds.id}`}
          className="btn-primary"
          // The visible word is "גרסאות" on every card. Out of
          // context that names nothing, so the accessible name
          // carries the dataset (WCAG 2.4.9).
          aria-label={`${t("tracked.versions")} — ${ds.title}`}
          style={{ textDecoration: "none", fontSize: "0.85rem", padding: "0.35rem 0.85rem" }}
        >
          {t("tracked.versions")}
        </Link>

        {ds.odata_dataset_id && (
          <a
            href={`${ODATA_BASE}/dataset/${ds.odata_dataset_id}`}
            target="_blank"
            rel="noopener noreferrer"
            className="card-source-link"
            // Promoted from "small underlined ODATA text"
            // to a visible outlined button so casual users
            // notice the archived files exist. Outlined
            // (not filled) so it stays clearly secondary
            // to the primary "גרסאות" button next to it.
            style={{
              fontSize: "0.85rem",
              padding: "0.35rem 0.85rem",
              background: "var(--surface)",
              color: "var(--primary)",
              border: "1px solid var(--primary)",
              borderRadius: 4,
              textDecoration: "none",
              fontWeight: 500,
            }}
            aria-label={`${t("tracked.open_archive_short")} — ${ds.title}`}
          >
            {t("tracked.open_archive_short")}
            <span aria-hidden="true"> &#8599;</span>
            <span className="sr-only"> (נפתח בחלון חדש)</span>
          </a>
        )}

        {(() => {
          const sourceHref =
            ds.source_type === "scraper" || ds.source_type === "govmap"
              ? safeHref(ds.source_url)
              : (safeHref(ds.source_url) || `https://data.gov.il/he/datasets/${ds.organization}/${ds.ckan_name}`);
          if (!sourceHref) return null;
          const dsBadge = sourceBadgeFor(ds.source_type, ds.organization, ds.ckan_id);
          // Worker-declared sources label themselves from their manifest.
          const linkLabel = dsBadge.sourceLinkLabel ?? t(dsBadge.sourceLinkKey);
          return (
            <a
              href={sourceHref}
              target="_blank"
              rel="noopener noreferrer"
              className="text-sm card-source-link"
              aria-label={`${linkLabel} — ${ds.title}`}
              style={{ color: "var(--text-muted)", textDecoration: "none" }}
            >
              {linkLabel}
              <span aria-hidden="true"> &#8599;</span>
              <span className="sr-only"> (נפתח בחלון חדש)</span>
            </a>
          );
        })()}

      </div>
    </article>
  );

  // data.gov.il results. For a keyword search they are the "more datasets you
  // can ask us to track" section, BELOW the site's own results; the ones OVER
  // already tracks are left out there (they are in the site's list). The
  // server orders them by the same relevance score as the site's list.
  const alreadyTrackedCount = submittedQuery ? results.filter((r) => r.over_tracked).length : 0;
  const shownResults = submittedQuery ? results.filter((r) => !r.over_tracked) : results;
  const ckanSection = !loading && shownResults.length > 0 ? (
          <section
            aria-labelledby={submittedQuery ? "external-heading" : undefined}
            aria-label={submittedQuery ? undefined : t("search.title")}
            style={submittedQuery ? { marginTop: "2.5rem", paddingTop: "1.5rem", borderTop: "1px solid var(--border)" } : { marginBottom: "2rem" }}
          >
            {submittedQuery && (
              <>
                <h2 id="external-heading" style={{ fontSize: "1.25rem", fontWeight: 700, marginBottom: "0.35rem" }}>
                  {t("home.external_title")} ({shownResults.length})
                </h2>
                <p className="text-sm text-muted" style={{ marginBottom: "1rem" }}>
                  {t("home.external_intro")}
                  {alreadyTrackedCount > 0 && <> {t("home.external_already_tracked", { count: alreadyTrackedCount })}</>}
                </p>
              </>
            )}
            <div className="grid grid-2">
              {shownResults.map((r) => {
                const targetResource = targetResourceId
                  ? r.resources?.find((res) => res.id === targetResourceId)
                  : null;

                const formKey = resultKey(r.id, targetResource?.id);

                return (
                  <article key={r.id} className="card">
                    <div className="flex-between mb-1">
                      <h2 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>{r.title}</h2>
                    </div>
                    {r.notes && (
                      <p className="text-sm text-muted mb-1" style={{ maxHeight: "3em", overflow: "hidden" }}>
                        {stripHtml(r.notes).slice(0, 200)}
                      </p>
                    )}
                    <div className="flex text-sm text-muted">
                      {r.organization && (
                        <span>{t("search.organization")}: {r.organization.title}</span>
                      )}
                      <span>{t("search.resources")}: {r.num_resources}</span>
                      <span>{t("search.last_modified")}: {r.metadata_modified?.slice(0, 10)}</span>
                    </div>

                    {/* Targeted resource */}
                    {targetResource && (
                      <div style={{
                        marginTop: "0.75rem",
                        padding: "0.75rem",
                        background: "var(--surface-2)",
                        borderRadius: "6px",
                        border: "1px solid var(--border)",
                      }}>
                        <div className="flex-between">
                          <div>
                            <span style={{ fontWeight: 600, fontSize: "0.9rem" }}>
                              {targetResource.name || targetResource.id}
                            </span>
                            {targetResource.format && (
                              <span className="badge" style={{ marginInlineStart: "0.5rem", fontSize: "0.7rem" }}>
                                {targetResource.format}
                              </span>
                            )}
                          </div>
                        </div>
                      </div>
                    )}

                    {/* Resources list when URL-based search.
                        When the request form is open for THIS dataset we
                        hide the read-only list — the form has its own
                        interactive picker for the same resources, and
                        showing both is just visual noise that confused
                        the admin into thinking nothing was clickable. */}
                    {!targetResource &&
                      r.resources &&
                      r.resources.length > 0 &&
                      extractDatasetName(query) &&
                      requestFormFor !== formKey && (
                      <div style={{ marginTop: "0.75rem" }}>
                        <div style={{ fontSize: "0.85rem", fontWeight: 600, marginBottom: "0.4rem" }}>
                          {t("search.resources")}:
                        </div>
                        {r.resources.map((res) => (
                          <div
                            key={res.id}
                            style={{
                              padding: "0.5rem 0.75rem",
                              marginBottom: "0.3rem",
                              background: "var(--surface-2)",
                              borderRadius: "4px",
                              border: "1px solid var(--border)",
                              display: "flex",
                              justifyContent: "space-between",
                              alignItems: "center",
                            }}
                          >
                            <div>
                              <span style={{ fontSize: "0.85rem" }}>{res.name || res.id}</span>
                              {res.format && (
                                <span className="badge" style={{ marginInlineStart: "0.5rem", fontSize: "0.7rem" }}>
                                  {res.format}
                                </span>
                              )}
                            </div>
                          </div>
                        ))}
                      </div>
                    )}

                    {/* Request Tracking button */}
                    <div style={{ marginTop: "0.75rem" }}>
                      {requestFormFor === formKey ? (
                        <RequestForm
                          ckanId={r.id}
                          resourceId={targetResource?.id}
                          availableResources={
                            r.resources?.map((res) => ({
                              id: res.id,
                              name: res.name,
                              format: res.format,
                            }))
                          }
                          datasetTitle={r.title}
                          onClose={() => setRequestFormFor(null)}
                        />
                      ) : (
                        <button
                          className="btn-primary"
                          onClick={() => setRequestFormFor(formKey)}
                          style={{ fontSize: "0.85rem" }}
                        >
                          {t("home.request_btn")}
                        </button>
                      )}
                    </div>
                  </article>
                );
              })}
            </div>

            {count > results.length && (
              <p className="text-sm text-muted mt-2" style={{ textAlign: "center" }}>
                {t("search.results_count", { count })}
              </p>
            )}
          </section>
  ) : null;

  return (
    <div>
      {/* Hero Section — לעם family canonical (single white search pill + 3 stats) */}
      <section className="home-hero" aria-labelledby="hero-title">
        <div className="container home-hero-inner">
          <h1 id="hero-title" className="home-hero-title">
            {t("home.hero_title")}
          </h1>
          <p className="home-hero-subtitle">
            {t("home.hero_subtitle")}
          </p>

          <form onSubmit={search} className="home-search-form" role="search">
            <label htmlFor="home-search" className="sr-only">
              {t("home.search_placeholder")}
            </label>
            <svg
              className="home-search-icon"
              viewBox="0 0 24 24"
              width="20"
              height="20"
              fill="none"
              stroke="currentColor"
              strokeWidth="2"
              strokeLinecap="round"
              strokeLinejoin="round"
              aria-hidden="true"
            >
              <circle cx="11" cy="11" r="7" />
              <path d="m21 21-4.3-4.3" />
            </svg>
            <input
              id="home-search"
              type="search"
              value={query}
              onChange={(e) => {
                const v = e.target.value;
                setQuery(v);
                // Emptying the box returns to the full browse view.
                if (!v.trim()) {
                  setSubmittedQuery("");
                  setResults([]);
                  setCount(0);
                  const params = new URLSearchParams(searchParams);
                  params.delete("q");
                  params.delete("page");
                  setSearchParams(params, { replace: true });
                }
              }}
              placeholder={t("home.search_placeholder")}
              className="home-search-input"
              disabled={loading}
            />
            {/* Submit happens on Enter — no visible button, matching Ocal/Ocoi. */}
            <button type="submit" className="sr-only" disabled={loading} aria-label={t("search.search_btn")}>
              {t("search.search_btn")}
            </button>
          </form>

          <HomeStats
            stats={homePage?.stats ?? null}
            siteStats={siteStats}
            siteStatsLoading={siteStatsLoading}
            t={t}
            lang={i18n.language}
          />
        </div>
      </section>

      {/* No role="main" here — App.tsx already wraps every route in a
          <main>, and two main landmarks on one page is not a thing. */}
      <div className="container mt-3">
        {/* The catalog's other entry points, one click from the search box. */}
        <CatalogTabs active="search" />

        {/* Search Results */}
        {error && <div role="alert" className="badge badge-danger mb-2" style={{ display: "block", textAlign: "center" }}>{error}</div>}

        <div aria-live="polite" aria-atomic="true">
          {loading && <div className="loading" role="status">{t("common.loading")}</div>}
        </div>

        {/* Already tracked — a pasted source URL that resolved to more than
            one dataset. A single match never lands here (it redirects). */}
        {!loading && resolvedMatches.length > 0 && (
          <ResolvedMatches matches={resolvedMatches} sourceUrl={query.trim()} />
        )}

        {/* GovMap layer result */}
        {!loading && govMapResult && (
          <section aria-label="govmap result" style={{ marginBottom: "2rem" }}>
            <div className="grid grid-2">
              <article className="card" style={{ borderRight: "4px solid var(--tint-sky-fg)" }}>
                <div className="flex-between mb-1">
                  <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
                    <h2 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>
                      {govMapResult.title}
                    </h2>
                    <span style={{
                      display: "inline-block",
                      padding: "0.15rem 0.5rem",
                      borderRadius: "9999px",
                      fontSize: "0.65rem",
                      fontWeight: 600,
                      background: "var(--tint-sky-bg)",
                      color: "var(--tint-sky-fg)",
                    }}>
                      GOVMAP
                    </span>
                  </div>
                </div>
                <div className="flex text-sm text-muted" style={{ gap: "0.75rem" }}>
                  <span>{govMapResult.site_id === "atlas" ? `${govMapResult.layers?.length ?? 0} layers` : govMapResult.site_id ? `sites/${govMapResult.site_id}` : govMapResult.group_id ? `g=${govMapResult.group_id}` : `lay=${govMapResult.layer_id}`}</span>
                  <span>{govMapResult.site_id === "atlas" || /atlas\.gov\.il/i.test(govMapResult.url || "") ? "atlas.gov.il" : "govmap.gov.il"}</span>
                </div>
                <p className="text-sm text-muted mt-1" style={{ wordBreak: "break-all", direction: "ltr" }}>
                  <a href={govMapResult.url} target="_blank" rel="noopener noreferrer" style={{ color: "var(--primary)" }}>
                    {govMapResult.url}
                  <span className="sr-only"> (נפתח בחלון חדש)</span></a>
                </p>

                {/* A layer group is not a dataset: list its layers and request those. */}
                {govMapResult.layers && govMapResult.layers.length > 0 && (
                  <div className="text-sm mt-1">
                    <p className="text-muted" style={{ margin: "0 0 0.25rem" }}>
                      {t(govMapResult.site_id === "atlas" ? "home.govmap_atlas_hint" : govMapResult.site_id ? "home.govmap_site_hint" : "home.govmap_group_hint", { count: govMapResult.layers.length })}
                    </p>
                    <ul style={{ margin: 0, paddingInlineStart: "1.25rem", maxHeight: "18rem", overflowY: "auto" }}>
                      {govMapResult.layers.map((l) => (
                        <li key={l.layer_id}>
                          {l.caption} <span className="text-muted">(lay={l.layer_id})</span>
                        </li>
                      ))}
                    </ul>
                  </div>
                )}

                <div style={{ marginTop: "0.75rem" }}>
                  {requestFormFor === "govmap" ? (
                    <GovmapRequestForm
                      initialUrl={
                        govMapResult.layers && govMapResult.layers.length > 0
                          ? govMapResult.layers.map((l) => l.url).join("\n")
                          : govMapResult.url || ""
                      }
                      onClose={() => setRequestFormFor(null)}
                    />
                  ) : (
                    <button
                      className="btn-primary"
                      onClick={() => setRequestFormFor("govmap")}
                      style={{ fontSize: "0.85rem" }}
                    >
                      {govMapResult.group_id || govMapResult.site_id ? t("home.govmap_group_request_btn") : t("home.govmap_request_btn")}
                    </button>
                  )}
                </div>
              </article>
            </div>
          </section>
        )}

        {/* Gov.il scraper result */}
        {!loading && govIlResult && (
          <section aria-label="gov.il result" style={{ marginBottom: "2rem" }}>
            <div className="grid grid-2">
              <article className="card" style={{ borderRight: "4px solid var(--tint-warn-bd)" }}>
                <div className="flex-between mb-1">
                  <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
                    <h2 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>{govIlResult.title}</h2>
                    <span style={{
                      display: "inline-block",
                      padding: "0.15rem 0.5rem",
                      borderRadius: "9999px",
                      fontSize: "0.65rem",
                      fontWeight: 600,
                      background: "var(--tint-warn-bg)",
                      color: "var(--warning)",
                    }}>
                      GOV.IL
                    </span>
                  </div>
                </div>
                <div className="flex text-sm text-muted" style={{ gap: "0.75rem" }}>
                  <span>
                    {govIlResult.page_type === "dynamic_collector" ? "Dynamic Collector" : "Traditional Collector"}
                  </span>
                  <span>gov.il</span>
                </div>
                <p className="text-sm text-muted mt-1" style={{ wordBreak: "break-all" }}>
                  <a href={govIlResult.url} target="_blank" rel="noopener noreferrer" style={{ color: "var(--primary)" }}>
                    {govIlResult.url}
                  <span className="sr-only"> (נפתח בחלון חדש)</span></a>
                </p>

                {/* Request form for scraper dataset */}
                <div style={{ marginTop: "0.75rem" }}>
                  {requestFormFor === "govil" ? (
                    <RequestForm
                      datasetTitle={govIlResult.title || ""}
                      onClose={() => setRequestFormFor(null)}
                      sourceType="scraper"
                      sourceUrl={govIlResult.url}
                    />
                  ) : (
                    <button
                      className="btn-primary"
                      onClick={() => setRequestFormFor("govil")}
                      style={{ fontSize: "0.85rem" }}
                    >
                      {t("home.request_btn")}
                    </button>
                  )}
                </div>
              </article>
            </div>
          </section>
        )}

        {/* IDF scraper result — same card layout as gov.il, different
            badge colour so it's obviously a separate source. */}
        {!loading && idfResult && (
          <section aria-label="idf.il result" style={{ marginBottom: "2rem" }}>
            <div className="grid grid-2">
              <article className="card" style={{ borderRight: "4px solid var(--tint-teal-fg)" }}>
                <div className="flex-between mb-1">
                  <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
                    <h2 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>{idfResult.title}</h2>
                    <span style={{
                      display: "inline-block",
                      padding: "0.15rem 0.5rem",
                      borderRadius: "9999px",
                      fontSize: "0.65rem",
                      fontWeight: 600,
                      background: "var(--tint-teal-bg)",
                      color: "var(--tint-teal-fg)",
                    }}>
                      IDF.IL
                    </span>
                  </div>
                </div>
                <div className="flex text-sm text-muted" style={{ gap: "0.75rem" }}>
                  <span>הפרקליטות הצבאית</span>
                  <span>idf.il</span>
                </div>
                <p className="text-sm text-muted mt-1" style={{ wordBreak: "break-all" }}>
                  <a href={idfResult.url} target="_blank" rel="noopener noreferrer" style={{ color: "var(--primary)" }}>
                    {idfResult.url}
                  <span className="sr-only"> (נפתח בחלון חדש)</span></a>
                </p>

                <div style={{ marginTop: "0.75rem" }}>
                  {requestFormFor === "idf" ? (
                    <RequestForm
                      datasetTitle={idfResult.title || ""}
                      onClose={() => setRequestFormFor(null)}
                      sourceType="scraper"
                      sourceUrl={idfResult.url}
                    />
                  ) : (
                    <button
                      className="btn-primary"
                      onClick={() => setRequestFormFor("idf")}
                      style={{ fontSize: "0.85rem" }}
                    >
                      {t("home.request_btn")}
                    </button>
                  )}
                </div>
              </article>
            </div>
          </section>
        )}

        {/* practitioners.health.gov.il scraper result — same card
            layout, distinct badge so it's obvious this is a health
            ministry registry. */}
        {!loading && healthResult && (
          <section aria-label="practitioners.health.gov.il result" style={{ marginBottom: "2rem" }}>
            <div className="grid grid-2">
              <article className="card" style={{ borderRight: "4px solid var(--tint-violet-fg)" }}>
                <div className="flex-between mb-1">
                  <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
                    <h2 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>{healthResult.title}</h2>
                    <span style={{
                      display: "inline-block",
                      padding: "0.15rem 0.5rem",
                      borderRadius: "9999px",
                      fontSize: "0.65rem",
                      fontWeight: 600,
                      background: "var(--tint-violet-bg)",
                      color: "var(--tint-violet-fg)",
                    }}>
                      PRACTITIONERS
                    </span>
                  </div>
                </div>
                <div className="flex text-sm text-muted" style={{ gap: "0.75rem" }}>
                  <span>בעלי מקצועות בריאות</span>
                  <span>practitioners.health.gov.il</span>
                </div>
                <p className="text-sm text-muted mt-1" style={{ wordBreak: "break-all" }}>
                  <a href={healthResult.url} target="_blank" rel="noopener noreferrer" style={{ color: "var(--primary)" }}>
                    {healthResult.url}
                  <span className="sr-only"> (נפתח בחלון חדש)</span></a>
                </p>

                <div style={{ marginTop: "0.75rem" }}>
                  {requestFormFor === "health" ? (
                    <RequestForm
                      datasetTitle={healthResult.title || ""}
                      onClose={() => setRequestFormFor(null)}
                      sourceType="scraper"
                      sourceUrl={healthResult.url}
                    />
                  ) : (
                    <button
                      className="btn-primary"
                      onClick={() => setRequestFormFor("health")}
                      style={{ fontSize: "0.85rem" }}
                    >
                      {t("home.request_btn")}
                    </button>
                  )}
                </div>
              </article>
            </div>
          </section>
        )}

        {/* registries.health.gov.il scraper result — teal בריאות chip,
            distinct from the purple practitioners.health.gov.il card. */}
        {!loading && registriesResult && (
          <section aria-label="registries.health.gov.il result" style={{ marginBottom: "2rem" }}>
            <div className="grid grid-2">
              <article className="card" style={{ borderRight: "4px solid var(--tint-teal-fg)" }}>
                <div className="flex-between mb-1">
                  <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
                    <h2 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>{registriesResult.title}</h2>
                    <span style={{
                      display: "inline-block",
                      padding: "0.15rem 0.5rem",
                      borderRadius: "9999px",
                      fontSize: "0.65rem",
                      fontWeight: 600,
                      background: "var(--tint-teal-bg)",
                      color: "var(--tint-teal-fg)",
                    }}>
                      בריאות
                    </span>
                  </div>
                </div>
                <div className="flex text-sm text-muted" style={{ gap: "0.75rem" }}>
                  <span>מאגרי מידע — משרד הבריאות</span>
                  <span>registries.health.gov.il</span>
                </div>
                <p className="text-sm text-muted mt-1" style={{ wordBreak: "break-all" }}>
                  <a href={registriesResult.url} target="_blank" rel="noopener noreferrer" style={{ color: "var(--primary)" }}>
                    {registriesResult.url}
                  <span className="sr-only"> (נפתח בחלון חדש)</span></a>
                </p>

                <div style={{ marginTop: "0.75rem" }}>
                  {requestFormFor === "registries" ? (
                    <RequestForm
                      datasetTitle={registriesResult.title || ""}
                      onClose={() => setRequestFormFor(null)}
                      sourceType="scraper"
                      sourceUrl={registriesResult.url}
                    />
                  ) : (
                    <button
                      className="btn-primary"
                      onClick={() => setRequestFormFor("registries")}
                      style={{ fontSize: "0.85rem" }}
                    >
                      {t("home.request_btn")}
                    </button>
                  )}
                </div>
              </article>
            </div>
          </section>
        )}

        {/* avodata.labor.gov.il scraper result — sky-blue AVODATA chip
            to keep it visually distinct from the purple practitioners
            and green idf badges. */}
        {!loading && avodataResult && (
          <section aria-label="avodata.labor.gov.il result" style={{ marginBottom: "2rem" }}>
            <div className="grid grid-2">
              <article className="card" style={{ borderRight: "4px solid var(--tint-sky-fg)" }}>
                <div className="flex-between mb-1">
                  <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
                    <h2 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>{avodataResult.title}</h2>
                    <span style={{
                      display: "inline-block",
                      padding: "0.15rem 0.5rem",
                      borderRadius: "9999px",
                      fontSize: "0.65rem",
                      fontWeight: 600,
                      background: "var(--tint-sky-bg)",
                      color: "var(--tint-sky-fg)",
                    }}>
                      AVODATA
                    </span>
                  </div>
                </div>
                <div className="flex text-sm text-muted" style={{ gap: "0.75rem" }}>
                  <span>עולמות תעסוקה — משרד העבודה</span>
                  <span>avodata.labor.gov.il</span>
                </div>
                <p className="text-sm text-muted mt-1" style={{ wordBreak: "break-all" }}>
                  <a href={avodataResult.url} target="_blank" rel="noopener noreferrer" style={{ color: "var(--primary)" }}>
                    {avodataResult.url}
                  <span className="sr-only"> (נפתח בחלון חדש)</span></a>
                </p>

                <div style={{ marginTop: "0.75rem" }}>
                  {requestFormFor === "avodata" ? (
                    <RequestForm
                      datasetTitle={avodataResult.title || ""}
                      onClose={() => setRequestFormFor(null)}
                      sourceType="scraper"
                      sourceUrl={avodataResult.url}
                    />
                  ) : (
                    <button
                      className="btn-primary"
                      onClick={() => setRequestFormFor("avodata")}
                      style={{ fontSize: "0.85rem" }}
                    >
                      {t("home.request_btn")}
                    </button>
                  )}
                </div>
              </article>
            </div>
          </section>
        )}

        {/* gov.il/apps/servicescompass scraper result — amber "מצפן
            השירותים" chip, distinct from the sky-blue AVODATA and lime
            municipal-data badges. */}
        {!loading && servicescompassResult && (
          <section aria-label="gov.il services compass result" style={{ marginBottom: "2rem" }}>
            <div className="grid grid-2">
              <article className="card" style={{ borderRight: "4px solid var(--tint-warn-fg)" }}>
                <div className="flex-between mb-1">
                  <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
                    <h2 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>{servicescompassResult.title}</h2>
                    <span style={{
                      display: "inline-block",
                      padding: "0.15rem 0.5rem",
                      borderRadius: "9999px",
                      fontSize: "0.65rem",
                      fontWeight: 600,
                      background: "var(--tint-warn-bg)",
                      color: "var(--warning)",
                    }}>
                      מצפן השירותים
                    </span>
                  </div>
                </div>
                <div className="flex text-sm text-muted" style={{ gap: "0.75rem" }}>
                  <span>מערך הדיגיטל הלאומי</span>
                  <span>gov.il/apps/servicescompass</span>
                </div>
                <p className="text-sm text-muted mt-1" style={{ wordBreak: "break-all" }}>
                  <a href={servicescompassResult.url} target="_blank" rel="noopener noreferrer" style={{ color: "var(--primary)" }}>
                    {servicescompassResult.url}
                  <span className="sr-only"> (נפתח בחלון חדש)</span></a>
                </p>

                <div style={{ marginTop: "0.75rem" }}>
                  {requestFormFor === "servicescompass" ? (
                    <RequestForm
                      datasetTitle={servicescompassResult.title || ""}
                      onClose={() => setRequestFormFor(null)}
                      sourceType="scraper"
                      sourceUrl={servicescompassResult.url}
                    />
                  ) : (
                    <button
                      className="btn-primary"
                      onClick={() => setRequestFormFor("servicescompass")}
                      style={{ fontSize: "0.85rem" }}
                    >
                      {t("home.request_btn")}
                    </button>
                  )}
                </div>
              </article>
            </div>
          </section>
        )}

        {/* municipal-data.org scraper result — lime "מצב השלטון המקומי" chip. */}
        {!loading && munidataResult && (
          <section aria-label="municipal-data.org result" style={{ marginBottom: "2rem" }}>
            <div className="grid grid-2">
              <article className="card" style={{ borderRight: "4px solid var(--tint-lime-fg)" }}>
                <div className="flex-between mb-1">
                  <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
                    <h2 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>{munidataResult.title}</h2>
                    <span style={{
                      display: "inline-block",
                      padding: "0.15rem 0.5rem",
                      borderRadius: "9999px",
                      fontSize: "0.65rem",
                      fontWeight: 600,
                      background: "var(--tint-lime-bg)",
                      color: "var(--tint-lime-fg)",
                    }}>
                      מצב השלטון המקומי
                    </span>
                  </div>
                </div>
                <div className="flex text-sm text-muted" style={{ gap: "0.75rem" }}>
                  <span>מצב השלטון המקומי — משרד הפנים</span>
                  <span>municipal-data.org</span>
                </div>
                <p className="text-sm text-muted mt-1" style={{ wordBreak: "break-all" }}>
                  <a href={munidataResult.url} target="_blank" rel="noopener noreferrer" style={{ color: "var(--primary)" }}>
                    {munidataResult.url}
                  <span className="sr-only"> (נפתח בחלון חדש)</span></a>
                </p>

                <div style={{ marginTop: "0.75rem" }}>
                  {requestFormFor === "munidata" ? (
                    <RequestForm
                      datasetTitle={munidataResult.title || ""}
                      onClose={() => setRequestFormFor(null)}
                      sourceType="scraper"
                      sourceUrl={munidataResult.url}
                    />
                  ) : (
                    <button
                      className="btn-primary"
                      onClick={() => setRequestFormFor("munidata")}
                      style={{ fontSize: "0.85rem" }}
                    >
                      {t("home.request_btn")}
                    </button>
                  )}
                </div>
              </article>
            </div>
          </section>
        )}

{/* govextra.gov.il/pmo/emun scraper result — indigo אמו"ן chip. */}
        {!loading && emunResult && (
          <section aria-label="emun result" style={{ marginBottom: "2rem" }}>
            <div className="grid grid-2">
              <article className="card" style={{ borderRight: "4px solid var(--tint-indigo-fg)" }}>
                <div className="flex-between mb-1">
                  <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
                    <h2 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>{emunResult.title}</h2>
                    <span style={{
                      display: "inline-block",
                      padding: "0.15rem 0.5rem",
                      borderRadius: "9999px",
                      fontSize: "0.65rem",
                      fontWeight: 600,
                      background: "var(--tint-indigo-bg)",
                      color: "var(--tint-indigo-fg)",
                    }}>
                      מערכת אמו"ן
                    </span>
                  </div>
                </div>
                <div className="flex text-sm text-muted" style={{ gap: "0.75rem" }}>
                  <span>מעקב יישום החלטות הממשלה — משרד ראש הממשלה</span>
                  <span>govextra.gov.il</span>
                </div>
                <p className="text-sm text-muted mt-1" style={{ wordBreak: "break-all" }}>
                  <a href={emunResult.url} target="_blank" rel="noopener noreferrer" style={{ color: "var(--primary)" }}>
                    {emunResult.url}
                  <span className="sr-only"> (נפתח בחלון חדש)</span></a>
                </p>

                <div style={{ marginTop: "0.75rem" }}>
                  {requestFormFor === "emun" ? (
                    <RequestForm
                      datasetTitle={emunResult.title || ""}
                      onClose={() => setRequestFormFor(null)}
                      sourceType="scraper"
                      sourceUrl={emunResult.url}
                    />
                  ) : (
                    <button
                      className="btn-primary"
                      onClick={() => setRequestFormFor("emun")}
                      style={{ fontSize: "0.85rem" }}
                    >
                      {t("home.request_btn")}
                    </button>
                  )}
                </div>
              </article>
            </div>
          </section>
        )}

                {/* mevaker.gov.il scraper result — deep-red MEVAKER chip. */}
        {!loading && mevakerResult && (
          <section aria-label="mevaker.gov.il result" style={{ marginBottom: "2rem" }}>
            <div className="grid grid-2">
              <article className="card" style={{ borderRight: "4px solid var(--danger)" }}>
                <div className="flex-between mb-1">
                  <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
                    <h2 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>{mevakerResult.title}</h2>
                    <span style={{
                      display: "inline-block",
                      padding: "0.15rem 0.5rem",
                      borderRadius: "9999px",
                      fontSize: "0.65rem",
                      fontWeight: 600,
                      background: "var(--tint-bad-bg)",
                      color: "var(--tint-bad-fg)",
                    }}>
                      MEVAKER
                    </span>
                  </div>
                </div>
                <div className="flex text-sm text-muted" style={{ gap: "0.75rem" }}>
                  <span>מבקר המדינה ונציב תלונות הציבור</span>
                  <span>mevaker.gov.il</span>
                </div>
                <p className="text-sm text-muted mt-1" style={{ wordBreak: "break-all" }}>
                  <a href={mevakerResult.url} target="_blank" rel="noopener noreferrer" style={{ color: "var(--primary)" }}>
                    {mevakerResult.url}
                  <span className="sr-only"> (נפתח בחלון חדש)</span></a>
                </p>

                <div style={{ marginTop: "0.75rem" }}>
                  {requestFormFor === "mevaker" ? (
                    <RequestForm
                      datasetTitle={mevakerResult.title || ""}
                      onClose={() => setRequestFormFor(null)}
                      sourceType="scraper"
                      sourceUrl={mevakerResult.url}
                    />
                  ) : (
                    <button
                      className="btn-primary"
                      onClick={() => setRequestFormFor("mevaker")}
                      style={{ fontSize: "0.85rem" }}
                    >
                      {t("home.request_btn")}
                    </button>
                  )}
                </div>
              </article>
            </div>
          </section>
        )}

        {/* geo.mot.gov.il (חצב) scraper result — indigo חצב chip. */}
        {!loading && hatzavResult && (
          <section aria-label="geo.mot.gov.il result" style={{ marginBottom: "2rem" }}>
            <div className="grid grid-2">
              <article className="card" style={{ borderRight: "4px solid var(--tint-indigo-fg)" }}>
                <div className="flex-between mb-1">
                  <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
                    <h2 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>{hatzavResult.title}</h2>
                    <span style={{
                      display: "inline-block",
                      padding: "0.15rem 0.5rem",
                      borderRadius: "9999px",
                      fontSize: "0.65rem",
                      fontWeight: 600,
                      background: "var(--tint-indigo-bg)",
                      color: "var(--tint-indigo-fg)",
                    }}>
                      חצב
                    </span>
                  </div>
                </div>
                <div className="flex text-sm text-muted" style={{ gap: "0.75rem" }}>
                  <span>משרד התחבורה — מערכת חצב</span>
                  <span>geo.mot.gov.il</span>
                </div>
                <p className="text-sm text-muted mt-1" style={{ wordBreak: "break-all" }}>
                  <a href={hatzavResult.url} target="_blank" rel="noopener noreferrer" style={{ color: "var(--primary)" }}>
                    {hatzavResult.url}
                  <span className="sr-only"> (נפתח בחלון חדש)</span></a>
                </p>

                <div style={{ marginTop: "0.75rem" }}>
                  {requestFormFor === "hatzav" ? (
                    <RequestForm
                      datasetTitle={hatzavResult.title || ""}
                      onClose={() => setRequestFormFor(null)}
                      sourceType="scraper"
                      sourceUrl={hatzavResult.url}
                    />
                  ) : (
                    <button
                      className="btn-primary"
                      onClick={() => setRequestFormFor("hatzav")}
                      style={{ fontSize: "0.85rem" }}
                    >
                      {t("home.request_btn")}
                    </button>
                  )}
                </div>
              </article>
            </div>
          </section>
        )}

        {/* apps.education.gov.il/Mankal (חוזרי מנכ"ל) scraper result —
            emerald חוזרי מנכ"ל chip. */}
        {!loading && mankalResult && (
          <section aria-label="apps.education.gov.il result" style={{ marginBottom: "2rem" }}>
            <div className="grid grid-2">
              <article className="card" style={{ borderRight: "4px solid var(--tint-good-fg)" }}>
                <div className="flex-between mb-1">
                  <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
                    <h2 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>{mankalResult.title}</h2>
                    <span style={{
                      display: "inline-block",
                      padding: "0.15rem 0.5rem",
                      borderRadius: "9999px",
                      fontSize: "0.65rem",
                      fontWeight: 600,
                      background: "var(--tint-good-bg)",
                      color: "var(--success)",
                    }}>
                      חוזרי מנכ"ל
                    </span>
                  </div>
                </div>
                <div className="flex text-sm text-muted" style={{ gap: "0.75rem" }}>
                  <span>משרד החינוך — חוזרי מנכ"ל</span>
                  <span>apps.education.gov.il</span>
                </div>
                <p className="text-sm text-muted mt-1" style={{ wordBreak: "break-all" }}>
                  <a href={mankalResult.url} target="_blank" rel="noopener noreferrer" style={{ color: "var(--primary)" }}>
                    {mankalResult.url}
                  <span className="sr-only"> (נפתח בחלון חדש)</span></a>
                </p>

                <div style={{ marginTop: "0.75rem" }}>
                  {requestFormFor === "mankal" ? (
                    <RequestForm
                      datasetTitle={mankalResult.title || ""}
                      onClose={() => setRequestFormFor(null)}
                      sourceType="scraper"
                      sourceUrl={mankalResult.url}
                    />
                  ) : (
                    <button
                      className="btn-primary"
                      onClick={() => setRequestFormFor("mankal")}
                      style={{ fontSize: "0.85rem" }}
                    >
                      {t("home.request_btn")}
                    </button>
                  )}
                </div>
              </article>
            </div>
          </section>
        )}

        {/* jda.gov.il (הרשות לפיתוח ירושלים) scraper result — rose/pink
            JDA chip. */}
        {!loading && jdaResult && (
          <section aria-label="jda.gov.il result" style={{ marginBottom: "2rem" }}>
            <div className="grid grid-2">
              <article className="card" style={{ borderRight: "4px solid var(--tint-pink-fg)" }}>
                <div className="flex-between mb-1">
                  <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
                    <h2 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>{jdaResult.title}</h2>
                    <span style={{
                      display: "inline-block",
                      padding: "0.15rem 0.5rem",
                      borderRadius: "9999px",
                      fontSize: "0.65rem",
                      fontWeight: 600,
                      background: "var(--tint-pink-bg)",
                      color: "var(--tint-pink-fg)",
                    }}>
                      JDA
                    </span>
                  </div>
                </div>
                <div className="flex text-sm text-muted" style={{ gap: "0.75rem" }}>
                  <span>הרשות לפיתוח ירושלים</span>
                  <span>jda.gov.il</span>
                </div>
                <p className="text-sm text-muted mt-1" style={{ wordBreak: "break-all" }}>
                  <a href={jdaResult.url} target="_blank" rel="noopener noreferrer" style={{ color: "var(--primary)" }}>
                    {jdaResult.url}
                  <span className="sr-only"> (נפתח בחלון חדש)</span></a>
                </p>

                <div style={{ marginTop: "0.75rem" }}>
                  {requestFormFor === "jda" ? (
                    <RequestForm
                      datasetTitle={jdaResult.title || ""}
                      onClose={() => setRequestFormFor(null)}
                      sourceType="scraper"
                      sourceUrl={jdaResult.url}
                    />
                  ) : (
                    <button
                      className="btn-primary"
                      onClick={() => setRequestFormFor("jda")}
                      style={{ fontSize: "0.85rem" }}
                    >
                      {t("home.request_btn")}
                    </button>
                  )}
                </div>
              </article>
            </div>
          </section>
        )}

        {/* jeden.co.il (חברת עדן / Eden) scraper results — orange EDEN
            chip. One card per valid corpus (מכרזים / החלטות ועדת מכרזים),
            each trackable independently. */}
        {!loading && edenResults.length > 0 && (
          <section aria-label="jeden.co.il result" style={{ marginBottom: "2rem" }}>
            <div className="grid grid-2">
              {edenResults.map((r) => {
                const formKey = `eden:${r.page_type}`;
                return (
                  <article key={formKey} className="card" style={{ borderRight: "4px solid var(--tint-warn-fg)" }}>
                    <div className="flex-between mb-1">
                      <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
                        <h2 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>{r.title}</h2>
                        <span style={{
                          display: "inline-block",
                          padding: "0.15rem 0.5rem",
                          borderRadius: "9999px",
                          fontSize: "0.65rem",
                          fontWeight: 600,
                          background: "var(--tint-warn-bg)",
                          color: "var(--warning)",
                        }}>
                          EDEN
                        </span>
                      </div>
                    </div>
                    <div className="flex text-sm text-muted" style={{ gap: "0.75rem" }}>
                      <span>חברת עדן</span>
                      <span>jeden.co.il</span>
                    </div>
                    <p className="text-sm text-muted mt-1" style={{ wordBreak: "break-all" }}>
                      <a href={r.url} target="_blank" rel="noopener noreferrer" style={{ color: "var(--primary)" }}>
                        {r.url}
                      <span className="sr-only"> (נפתח בחלון חדש)</span></a>
                    </p>

                    <div style={{ marginTop: "0.75rem" }}>
                      {requestFormFor === formKey ? (
                        <RequestForm
                          datasetTitle={r.title || ""}
                          onClose={() => setRequestFormFor(null)}
                          sourceType="scraper"
                          sourceUrl={r.url}
                        />
                      ) : (
                        <button
                          className="btn-primary"
                          onClick={() => setRequestFormFor(formKey)}
                          style={{ fontSize: "0.85rem" }}
                        >
                          {t("home.request_btn")}
                        </button>
                      )}
                    </div>
                  </article>
                );
              })}
            </div>
          </section>
        )}

        {/* knesset.gov.il committee-protocols scraper result — indigo "כנסת"
            chip, distinct from the orange EDEN / rose JDA / sky AVODATA. */}
        {!loading && knessetResult && (
          <section aria-label="knesset.gov.il result" style={{ marginBottom: "2rem" }}>
            <div className="grid grid-2">
              <article className="card" style={{ borderRight: "4px solid var(--tint-indigo-fg)" }}>
                <div className="flex-between mb-1">
                  <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
                    <h2 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>{knessetResult.title}</h2>
                    <span style={{
                      display: "inline-block",
                      padding: "0.15rem 0.5rem",
                      borderRadius: "9999px",
                      fontSize: "0.65rem",
                      fontWeight: 600,
                      background: "var(--tint-indigo-bg)",
                      color: "var(--tint-indigo-fg)",
                    }}>
                      כנסת
                    </span>
                  </div>
                </div>
                <div className="flex text-sm text-muted" style={{ gap: "0.75rem" }}>
                  <span>פרוטוקולי ועדות הכנסת</span>
                  <span>knesset.gov.il</span>
                </div>
                <p className="text-sm text-muted mt-1" style={{ wordBreak: "break-all" }}>
                  <a href={knessetResult.url} target="_blank" rel="noopener noreferrer" style={{ color: "var(--primary)" }}>
                    {knessetResult.url}
                  <span className="sr-only"> (נפתח בחלון חדש)</span></a>
                </p>

                <div style={{ marginTop: "0.75rem" }}>
                  {requestFormFor === "knesset" ? (
                    <RequestForm
                      datasetTitle={knessetResult.title || ""}
                      onClose={() => setRequestFormFor(null)}
                      sourceType="scraper"
                      sourceUrl={knessetResult.url}
                    />
                  ) : (
                    <button
                      className="btn-primary"
                      onClick={() => setRequestFormFor("knesset")}
                      style={{ fontSize: "0.85rem" }}
                    >
                      {t("home.request_btn")}
                    </button>
                  )}
                </div>
              </article>
            </div>
          </section>
        )}

        {/* Worker-declared source — one card serves all of them. */}
        {!loading && registryResult && (
          <RegistrySourceCard
            result={registryResult}
            formOpen={requestFormFor === (registryResult.source_id || "registry")}
            onOpenForm={() => setRequestFormFor(registryResult.source_id || "registry")}
            onCloseForm={() => setRequestFormFor(null)}
          />
        )}

        {/* data.gov.il results for a pasted link: the dataset to request, on top. */}
        {!submittedQuery && ckanSection}

        {!loading && shownResults.length === 0 && matchedCount === 0 && resolvedMatches.length === 0 && !govIlResult && !govMapResult && !idfResult && query && !error && (
          <div className="empty-state mb-2">{t("search.no_results")}</div>
        )}

        {/* Tracked Datasets Section. During an in-site keyword search this
            is filtered (server-side) to the datasets that match so the
            search covers "my own site", not just data.gov.il; otherwise it
            lists everything tracked. */}
        <section aria-labelledby="tracked-heading" style={{ marginTop: "1rem" }}>
          <h2
            id="tracked-heading"
            ref={trackedHeadingRef}
            // Focusable so a page change can put the caret here — see
            // goToTrackedPage. tabIndex -1 keeps it out of the Tab order.
            tabIndex={-1}
            style={{ fontSize: "1.5rem", fontWeight: 700, marginBottom: "0.35rem", outline: "none" }}
          >
            {submittedQuery || filtering
              ? `${t("home.tracked_matches_title")} (${matchedCount})`
              : t("home.tracked_title")}
          </h2>

          {homePage?.facets && (
            <FacetBar
              facets={homePage.facets}
              fields={selectedFields}
              formats={selectedFormats}
              onToggle={toggleFacet}
              onClear={clearFacets}
            />
          )}

          {/* Which slice of what — announced on every page change, because the
              cards themselves swap silently under a screen reader. */}
          {!trackedLoading && tileCount > 0 && (
            <p
              className="text-sm text-muted"
              role="status"
              aria-live="polite"
              style={{ marginBottom: "1rem" }}
            >
              {pageCount > 1
                ? t("home.tracked_range", {
                    from: ((trackedPage - 1) * PAGE_SIZE + 1).toLocaleString("he-IL"),
                    to: Math.min(trackedPage * PAGE_SIZE, tileCount).toLocaleString("he-IL"),
                    total: tileCount.toLocaleString("he-IL"),
                    page: trackedPage.toLocaleString("he-IL"),
                    pages: pageCount.toLocaleString("he-IL"),
                    defaultValue: "מוצגים {{from}}–{{to}} מתוך {{total}} · עמוד {{page}} מתוך {{pages}}",
                  })
                : t("home.tracked_total", {
                    total: tileCount.toLocaleString("he-IL"),
                    defaultValue: "{{total}} מאגרים",
                  })}
            </p>
          )}

          {trackedLoading ? (
            // Placeholder cards, so the grid takes its final shape at once. The
            // status text is for screen readers; the shapes are decoration.
            <div className="grid grid-2" aria-busy="true">
              <span className="sr-only" role="status" aria-live="polite">{t("common.loading")}</span>
              {Array.from({ length: 6 }, (_, i) => (
                <div key={i} className="card skeleton-card" aria-hidden="true">
                  <div className="skeleton-line is-title" />
                  <div className="skeleton-line is-short" />
                  <div className="skeleton-line" />
                  <div className="skeleton-line is-button" />
                </div>
              ))}
            </div>
          ) : tileCount === 0 ? (
            <div className="empty-state">
              {submittedQuery || filtering ? t("home.tracked_matches_empty") : t("home.no_tracked")}
            </div>
          ) : (
            <div
              className="grid grid-2"
              aria-busy={trackedStale}
              style={trackedStale ? { opacity: 0.55, transition: "opacity 0.15s" } : undefined}
            >
              {/* Pins lead the plain list only. A search is ordered by
                  relevance (the server ranks it), so its cards keep that order. */}
              {!submittedQuery && pageTracked.filter((ds) => featuredSet.has(ds.id)).map(renderTrackedCard)}
              {showCommitteeCard && trackedPage === 1 && committeeGroup && (
                <article key="knesset-committees" className="card" style={{ borderInlineStart: "3px solid var(--tint-indigo-fg)" }}>
                  <div className="flex-between mb-1">
                    <h3 style={{ fontSize: "1rem", fontWeight: 600, margin: 0 }}>
                      <Link to="/knesset"><span aria-hidden="true">🏛️</span> פרוטוקולי ועדות הכנסת</Link>
                    </h3>
                    <div className="flex" style={{ gap: "0.4rem", alignItems: "center" }}>
                      <span style={{ display: "inline-block", padding: "0.15rem 0.45rem", borderRadius: "9999px", fontSize: "0.65rem", fontWeight: 600, background: "var(--fill-brand)", color: "var(--on-fill-brand)" }}>
                        כנסת
                      </span>
                      <span className="badge badge-info">{committeeGroup.count.toLocaleString()} ועדות</span>
                    </div>
                  </div>
                  <p className="text-sm text-muted mb-1" style={{ lineHeight: 1.6 }}>
                    כל ועדות הכנסת במקום אחד — חיפוש פרוטוקולים לפי שם ועדה, מספר כנסת וטקסט חופשי.
                    {committeeGroup.versions > 0 && <> · {committeeGroup.versions.toLocaleString()} גרסאות במעקב.</>}
                  </p>
                  <div className="flex mt-1" style={{ gap: "0.75rem", flexWrap: "wrap" }}>
                    <Link to="/knesset" className="btn-primary" style={{ textDecoration: "none", fontSize: "0.85rem", padding: "0.35rem 0.85rem" }}>
                      חיפוש פרוטוקולים ←
                    </Link>
                  </div>
                </article>
              )}
              {pageTracked.filter((ds) => !!submittedQuery || !featuredSet.has(ds.id)).map(renderTrackedCard)}
            </div>
          )}

          {!trackedLoading && (
            <Pagination
              page={trackedPage}
              pageCount={pageCount}
              onChange={goToTrackedPage}
              label={t("home.tracked_title")}
            />
          )}
        </section>

        {/* Keyword search: data.gov.il datasets not on the site yet, after it. */}
        {!!submittedQuery && ckanSection}
      </div>
    </div>
  );
}

// ── Search facets ────────────────────────────────────────────────────────────
// Labels for the codes app/services/dataset_facets.py sends; order = display
// order. The classification itself is the /data console's (field_flags).
const CONTENT_FIELD_LABELS: Record<string, { label: string; title: string }> = {
  locality: { label: "יישוב", title: "כולל עמודת שם יישוב" },
  authority: { label: "רשות מקומית", title: "כולל עמודת רשות מקומית" },
  ministry: { label: "משרד ממשלתי", title: "כולל עמודת משרד ממשלתי" },
  date: { label: "תאריך", title: "כולל עמודת תאריך — אפשר לנתח לאורך זמן" },
  geometry: { label: "מידע מרחבי", title: "כולל גאומטריה או קואורדינטות — אפשר להציג על מפה" },
  parcel: { label: "גוש/חלקה", title: "כולל גוש/חלקה — אפשר להצליב עם מפת החלקות" },
  address: { label: "כתובת", title: "כולל עמודת כתובת (רחוב ומספר בית)" },
  abroad: { label: "חו\"ל", title: "שכבת GovMap שחלק מהפריטים שלה נמצאים מחוץ לישראל, לאיו\"ש ולמרחב הימי של ישראל" },
};
const FILE_FORMAT_LABELS: Record<string, string> = {
  csv: "CSV", xlsx: "Excel", json: "JSON", geojson: "GeoJSON", shp: "Shapefile",
  gpkg: "GeoPackage", parquet: "Parquet", kml: "KML", pdf: "PDF", docx: "Word",
  xml: "XML", txt: "TXT", zip: "ZIP",
};

function FacetChip({ label, title, count, pressed, onClick }: {
  label: string; title?: string; count: number; pressed: boolean; onClick: () => void;
}) {
  return (
    <button
      type="button"
      className="facet-chip"
      aria-pressed={pressed}
      title={title}
      onClick={onClick}
      // A chip that would leave nothing stays clickable only to un-press it.
      disabled={!pressed && count === 0}
    >
      {label} <span className="facet-chip-count">{count.toLocaleString("he-IL")}</span>
    </button>
  );
}

function FacetBar({ facets, fields, formats, onToggle, onClear }: {
  facets: HomeFacets;
  fields: string[];
  formats: string[];
  onToggle: (param: "field" | "format", value: string) => void;
  onClear: () => void;
}) {
  const formatCodes = Object.keys(FILE_FORMAT_LABELS)
    .filter((c) => (facets.file_formats[c] ?? 0) > 0 || formats.includes(c));
  return (
    <div className="facet-bar" role="group" aria-label="סינון לפי סוג השדות וסוג הקבצים">
      <div className="facet-row">
        <span className="facet-row-label" title="מאגרים שיש בהם את כל השדות שנבחרו">שדות תוכן:</span>
        {Object.entries(CONTENT_FIELD_LABELS).map(([key, f]) => (
          <FacetChip key={key} label={f.label} title={f.title}
            count={facets.content_fields[key] ?? 0} pressed={fields.includes(key)}
            onClick={() => onToggle("field", key)} />
        ))}
      </div>
      <div className="facet-row">
        <span className="facet-row-label" title="מאגרים שיש בגרסאות שלהם קובץ מאחד הסוגים שנבחרו">סוג קבצים:</span>
        {formatCodes.map((code) => (
          <FacetChip key={code} label={FILE_FORMAT_LABELS[code]}
            count={facets.file_formats[code] ?? 0} pressed={formats.includes(code)}
            onClick={() => onToggle("format", code)} />
        ))}
        {(fields.length > 0 || formats.length > 0) && (
          <button type="button" className="facet-clear" onClick={onClear}>ניקוי הסינון</button>
        )}
      </div>
    </div>
  );
}

// What a card holds, in the same words as the filter above the list.
function DatasetFacetChips({ fields, formats }: { fields?: string[]; formats?: string[] }) {
  const f = (fields ?? []).filter((k) => CONTENT_FIELD_LABELS[k]);
  const fm = (formats ?? []).filter((k) => FILE_FORMAT_LABELS[k]);
  if (!f.length && !fm.length) return null;
  return (
    <p className="text-sm text-muted dataset-facets">
      {f.length > 0 && <>שדות: {f.map((k) => CONTENT_FIELD_LABELS[k].label).join(" · ")}</>}
      {f.length > 0 && fm.length > 0 && " | "}
      {fm.length > 0 && <>קבצים: {fm.map((k) => FILE_FORMAT_LABELS[k]).join(" · ")}</>}
    </p>
  );
}
