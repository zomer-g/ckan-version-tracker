import { useState } from "react";
import { Trans, useTranslation } from "react-i18next";
import { Link } from "react-router-dom";

import { useDocumentTitle } from "../hooks/useDocumentTitle";
import { PlainSummary } from "../components/a11y";
import Abbr from "../components/a11y/Abbr";
/**
 * /api page — public API documentation + MCP cards.
 *
 * Covers every source OVER serves:
 *   • OVER    — tracked government datasets  (/api/v1, /api/append)
 *   • CBS     — הלמ״ס content index          (/api/cbs)
 *   • Knesset — committee protocols + ODATA  (/api/knesset-db, /api/knesset-protocols)
 *   • Ocal    — public-figure diaries        (/api/ocal)
 *   • שאלות לעם — cross-source deep search   (/api/deep-search)
 *   • נדל"ן לעם — one property, every identity (/api/nadlan)
 *   • עסקאות נדל"ן — the מיסוי מקרקעין register (/api/deals)
 *   • מכרזי רמ"י — the Israel Land Authority's land tenders (/api/michrazim)
 *   • שקיפות מחירים — every food retailer as one market (/api/prices)
 *   • SQL       — every queryable table + GeoJSON (/api/tables)
 * Each source also has a dedicated MCP server (see MCP_SERVERS / McpCard) —
 * including two with no public REST surface of their own (SQL, מידע לעם).
 *
 * Counts in the prose are DERIVED from the arrays below, never written out:
 * the lead said "ארבעה שרתי MCP" while the list already held six.
 *
 * Visual contract: matches the "API ציבורי" pages in Ocoi and Ocal so the
 * לעם sites read as siblings (amber MCP card, primary base-URL card, GET
 * endpoint cards).
 */

// The "Production" deployment of the Looker Studio community connector —
// the same deployment the official-gallery review points at, so there is
// exactly one public deployment to maintain (looker-connector/README.md).
// When empty, the card shows a "coming soon" note instead of the link.
const LOOKER_CONNECTOR_ID =
  "AKfycbz8XAR4jVtxxIweaF2lIlDbNZWI9EjY9lUly4dirJzf78wYXFSpqxHCd-xu2yZ4seWF4Q";

interface ApiParam {
  name: string;
  desc: string;
}

interface ApiEndpoint {
  path: string;
  method?: "GET" | "POST";
  description: string;
  params?: ApiParam[];
  example: string;
}

interface ApiGroup {
  id: string;
  title: string;
  note?: string;
  endpoints: ApiEndpoint[];
}

const ENDPOINT_GROUPS: ApiGroup[] = [
  {
    id: "over",
    title: "OVER — מאגרי מידע ממשלתיים",
    note: "מעקב גרסאות אחרי מאגרי data.gov.il ומקורות ממשלתיים נוספים. כתובת בסיס: /api/v1 (מטא-דאטה) ו-/api/append (תוכן השורות). · מאגרי דגימות: בחלק מהמאגרים כל ישות (תוכנית בנייה, תיק, רשומה) נדגמת שוב ושוב, ולכל דגימה שורה משלה עם חותמת זמן — כך שהטבלה היא ההיסטוריה של כל ישות ולא תמונת מצב. שתי השאלות שאפשר לשאול בה: \"מה המצב העדכני של כל הישויות\" (rows?latest=true) ו-\"מה ההיסטוריה של ישות אחת\" (item?value=…). מאגר כזה מזוהה לפי supports_latest ב-/schema. · תוקף שורה: בכל טבלה כל שורה היא מצב אחד, עם first_seen (מתי נראה לראשונה) ו-last_seen (מתי הפסיק להופיע; NULL = עדיין בתוקף). לכן אפשר לשאול \"מה היה בתוקף בנקודת זמן\" (as_of=) או \"רק מה שבתוקף עכשיו\" (current=true) בלי לדעת איך המאגר נשמר. · היסטוריה קרה: שורות שנסגרו מזמן עוברות מ-SQL לקובצי Parquet ציבוריים ב-R2 (היסטוריה/חודש סגירה). /schema מדווח כמה שורות נמצאות רק בקבצים (history.rows_only_in_r2), include_history: true ב-POST /sql מאחד את השניים באותה שאילתה, ו-as_of ישן מנותב לשם אוטומטית.",
    endpoints: [
      {
        path: "/api/v1/datasets",
        description:
          "רשימת כל המאגרים שבמעקב — כל פריט כולל id (ה-UUID של OVER לשאר הקריאות), וגם ckan_id + ckan_name (מזהה ה-dataset וה-slug ב-data.gov.il). סינון לפי ארגון, תגית, סטטוס או מקור, עם עימוד.",
        params: [
          { name: "organization_id", desc: "UUID של ארגון" },
          { name: "tag / tag_id", desc: "שם תגית או UUID — ניתן לחזור (AND)" },
          { name: "status", desc: "active | pending | all (ברירת מחדל: active)" },
          { name: "ckan_id", desc: "גישור מ-data.gov.il: מחזיר את מאגר ה-OVER שעוקב אחרי dataset נתון. מתאים ל-ckan_id (ה-UUID שב-data.gov.il/dataset/<id>) או ל-ckan_name (slug)." },
          { name: "limit / offset", desc: "עימוד (limit 1-500, ברירת מחדל 100)" },
        ],
        example: "/api/v1/datasets?status=active&limit=10",
      },
      {
        path: "/api/v1/datasets/{id}",
        description: "פרטי מאגר בודד לפי UUID — כולל מקור, תגיות, וקישור ל-ODATA.",
        example: "/api/v1/datasets/00000000-0000-0000-0000-000000000000",
      },
      {
        path: "/api/v1/datasets/{id}/versions",
        description:
          "היסטוריית הגרסאות של מאגר (מהחדשה לישנה) — כל גרסה עם מספרה, תאריך זיהוי, סיכום שינויים ורשימת קבצים, כשלכל קובץ יש download_url ישיר.",
        example: "/api/v1/datasets/00000000-0000-0000-0000-000000000000/versions",
      },
      {
        path: "/api/v1/datasets/{id}/versions/latest",
        description:
          "הגרסה העדכנית ביותר של מאגר (מספר הגרסה הגבוה ביותר) — אותו מבנה כמו גרסה ברשימה, כולל download_url לכל קובץ. מחזיר 404 אם אין עדיין גרסאות.",
        example: "/api/v1/datasets/00000000-0000-0000-0000-000000000000/versions/latest",
      },
      {
        path: "/api/v1/datasets/{id}/versions/{number}",
        description:
          "גרסה ספציפית לפי מספרה (1-based, כפי שמופיע ברשימת הגרסאות). מחזיר 404 אם הגרסה לא קיימת.",
        example: "/api/v1/datasets/00000000-0000-0000-0000-000000000000/versions/1",
      },
      {
        path: "/api/v1/tags",
        description: "כל התגיות במערכת כולל מספר המאגרים תחת כל תגית.",
        example: "/api/v1/tags",
      },
      {
        path: "/api/v1/tags/{id}",
        description: "פרטי תגית בודדת + רשימת כל המאגרים תחתיה.",
        example: "/api/v1/tags/00000000-0000-0000-0000-000000000000",
      },
      {
        path: "/api/v1/organizations",
        description: "כל הארגונים הציבוריים כולל מספר המאגרים שמתחזק כל ארגון.",
        example: "/api/v1/organizations",
      },
      {
        path: "/api/v1/organizations/{id}",
        description: "פרטי ארגון בודד לפי UUID.",
        example: "/api/v1/organizations/00000000-0000-0000-0000-000000000000",
      },
      {
        path: "/api/append/{id}/datastore_search",
        description:
          "תשאול תוכן מאגר (השורות עצמן, לא רק הקבצים) — בהשראת datastore_search של CKAN. זמין למאגרים שתוכנם נשמר כטבלת SQL. מחזיר עטיפת CKAN: {success, result:{fields:[{id,type}], records, total, _links}}.",
        params: [
          { name: "filters", desc: "אובייקט JSON של עמודה→ערך (התאמה מדויקת; ערך יכול להיות רשימה ל-IN)" },
          { name: "q", desc: "חיפוש מחרוזת בכל העמודות" },
          { name: "fields", desc: "רשימת עמודות מופרדת בפסיקים (projection)" },
          { name: "sort", desc: '"עמודה" או "עמודה desc, עמודה2 asc"' },
          { name: "limit / offset", desc: "עימוד (limit עד 500)" },
          { name: "distinct / include_total", desc: "boolean" },
          { name: "latest", desc: "במאגר דגימות: שורה אחת לכל ישות — הדגימה האחרונה שלה (ראו למטה)" },
          { name: "as_of", desc: "תאריך או זמן ISO (UTC): השורות שהיו בתוקף באותה נקודה (first_seen ≤ as_of < last_seen). נקודה שחלק מהשורות שלה כבר בקבצים מנותבת למנוע ההיסטוריה" },
          { name: "current", desc: "true = רק שורות בתוקף עכשיו (last_seen IS NULL)" },
        ],
        example:
          '/api/append/e437ab0b-c247-4d35-b2c4-79c2d19dbabd/datastore_search?limit=5&filters={"tozeret_nm":"קיה קוריאה"}',
      },
      {
        path: "/api/append/{id}/rows",
        description:
          "עמוד שורות מהארכיון, עם סינון חופשי (q) וסינון לפי עמודה (כל פרמטר ששמו עמודה אמיתית). במאגרי דגימות — מאגרים שבהם כל ישות נדגמת שוב ושוב ולכל דגימה שורה משלה, למשל תיקי הרישוי של עיריית ירושלים — ברירת המחדל היא כל ההיסטוריה; latest=true מצמצם לשורה אחת לכל ישות, הדגימה האחרונה שלה, והסינון חל על המצב העדכני.",
        params: [
          { name: "latest", desc: "true = הדגימה האחרונה בלבד לכל ישות (דורש item_key — ראו /schema)" },
          { name: "q / <עמודה>", desc: "חיפוש חופשי / סינון לפי עמודה" },
          { name: "limit / offset / sort / order", desc: "עימוד ומיון" },
          { name: "table", desc: "במאגר מרובה טבלאות: שם הטבלה או שם המשאב" },
          { name: "as_of", desc: "המאגר כפי שעמד בנקודת זמן (ISO, UTC); דורש last_seen_column ב-/schema. התשובה מציינת engine: \"duckdb\" כשהשורות נקראו מקובצי ההיסטוריה" },
          { name: "current", desc: "true = רק השורות שבתוקף עכשיו" },
        ],
        example: "/api/append/31c812a6-9b0c-4f32-8317-e5f268c28f60/rows?as_of=2026-10-16T12:00:00Z&limit=20",
      },
      {
        path: "/api/append/{id}/item",
        description:
          "כל הדגימות של ישות אחת — ההיסטוריה המלאה של תיק/תוכנית/רשומה בודדת, מהחדשה לישנה. ההתאמה ל-value היא מדויקת (לא הכלה), כי מזהה הוא מזהה. התשובה מציינת את עמודת המזהה, את עמודת מועד הדגימה ואת מספר הדגימות.",
        params: [
          { name: "value", desc: "ערך המזהה, למשל מספר תיק (חובה)" },
          { name: "order", desc: "desc (ברירת מחדל) או asc" },
          { name: "limit / offset / table", desc: "עימוד ובחירת טבלה" },
        ],
        example:
          "/api/append/76f0e069-f269-46fc-bcc8-f704ebbf17ff/item?value=2026/0100.00",
      },
      {
        path: "/api/append/{id}/download.csv",
        description:
          "כל הארכיון (או התוצאה המסוננת) כ-CSV בזרימה. latest=true מוריד שורה אחת לכל ישות במקום את היסטוריית הדגימות.",
        params: [
          { name: "latest / q / <עמודה> / table", desc: "כמו ב-/rows" },
          { name: "as_of / current", desc: "כמו ב-/rows: המאגר כפי שעמד בנקודת זמן, או רק מה שבתוקף עכשיו" },
        ],
        example: "/api/append/31c812a6-9b0c-4f32-8317-e5f268c28f60/download.csv?current=true",
      },
      {
        path: "/api/append/{id}/sql",
        method: "POST",
        description:
          "שאילתת SQL (SELECT/WITH יחיד) על טבלאות המאגר, גוף JSON {sql}. ברירת המחדל רצה ב-Postgres על מה שנמצא ב-SQL. עם include_history: true השרת בונה תצוגה בשם הטבלה שמאחדת את הטבלה החמה עם קובצי ה-Parquet שכבר נמחקו מ-SQL, ומריץ את אותו SQL במנוע ההיסטוריה (DuckDB; התשובה מסמנת engine: \"duckdb\" ו-elapsed_ms). כל ההיסטוריה של המאגר בשאילתה אחת, בלי שינוי ב-SQL. עד 30 שניות, שאילתה אחת בכל רגע (429 כשהתור מלא).",
        params: [
          { name: "sql", desc: "משפט SELECT/WITH יחיד, ללא ; בסוף" },
          { name: "include_history", desc: "true = כולל השורות שנמצאות רק בקבצי ההיסטוריה (ראו history ב-/schema)" },
        ],
        example: "/api/append/31c812a6-9b0c-4f32-8317-e5f268c28f60/sql",
      },
      {
        path: "/api/append/{id}/history/files",
        description:
          "קובצי ה-Parquet של השורות שנסגרו ועברו ל-R2: קובץ בלתי משתנה לכל טבלה ולכל חודש סגירה (closed_month=YYYY-MM/part-N.parquet), עם public_url להורדה ישירה, מספר השורות, טווחי first_seen ו-last_seen, deleted_from_sql (האם השורות עדיין גם ב-SQL) ו-content_hash — md5 של ערכי row_hash ממוינים, כדי שכל אחד יוכל לאמת שהקובץ שלם. הקבצים נקראים ישירות ב-pandas, DuckDB או QGIS בלי לעבור דרך האתר.",
        params: [{ name: "table", desc: "במאגר מרובה טבלאות: שם הטבלה" }],
        example: "/api/append/31c812a6-9b0c-4f32-8317-e5f268c28f60/history/files",
      },
      {
        path: "/api/append/{id}/datastore_search_sql",
        description:
          "שאילתת SQL גולמית (SELECT/WITH בלבד) על תוכן המאגר — בהשראת datastore_search_sql של CKAN. רצה בטרנזקציית READ ONLY עם הגבלת זמן ושורות. שם הטבלה זמין ב-/schema.",
        params: [{ name: "sql", desc: "משפט SELECT/WITH יחיד" }],
        example:
          "/api/append/e437ab0b-c247-4d35-b2c4-79c2d19dbabd/datastore_search_sql?sql=SELECT tozeret_nm, count(*) FROM append_private_and_commercial_vehicles_e437ab0b GROUP BY 1 ORDER BY 2 DESC LIMIT 10",
      },
      {
        path: "/api/append/{id}/schema",
        description:
          "סכמת טבלת ה-SQL של המאגר: שם הטבלה, מספר השורות, רשימת העמודות, ועמודת first_seen (זמן הוספת כל שורה). במאגר דגימות מוחזרים גם item_key (העמודה שמזהה ישות), sample_column (מתי השורה נדגמה) ו-supports_latest — כך אפשר לגלות שיש כמה שורות לאותה ישות במקום להניח ששורה = ישות. בנוסף: last_seen_column ו-supports_as_of (המאגר תומך ב-as_of/current), history (parts, rows_in_r2, rows_only_in_r2, from/to, files_url: כמה מההיסטוריה כבר אינה ב-SQL) ו-history_tier (hot = ההווה ב-SQL; cold = כל המאגר בקבצים, הטבלה ב-SQL ריקה ו-include_history מובלע).",
        example: "/api/append/e437ab0b-c247-4d35-b2c4-79c2d19dbabd/schema",
      },
    ],
  },
  {
    id: "sql",
    title: "SQL מרכזי + שכבות מפה — /api/tables",
    note:
      "אותו מנוע שמאחורי הקונסולה ב-/data, פתוח כ-API: קטלוג של כל הטבלאות השאילתיות באתר — מאגרי data.gov.il, מראה ה-ODATA של הכנסת, אינדקסי האוספים (סכימת idx), מידע לעם ויומן לעם — ו-SQL חופשי לקריאה בלבד מעליהן. · שאילתות מרחביות: 815 משכבות ממ״ג מוחזקות עם עמודת geom מסוג PostGIS ב-EPSG:4326, כלומר WGS84 במעלות lon/lat. חיתוך לפי מלבן, מרחק ושטח רצים בצד השרת, ואין שום צורך בהמרת קואורדינטות בצד הלקוח — גאומטריה שפורסמה במקור ב-ITM (EPSG:6991) כבר הומרה בעת המראה. שכבה עם גאומטריה מסומנת ב-field_flags.has_geometry בקטלוג.",
    endpoints: [
      {
        path: "/api/tables",
        description:
          "קטלוג כל הטבלאות: שם הטבלה, הסכימה, כותרת, ארגון, תגיות, רשימת העמודות, הערכת מספר שורות ו-field_flags (has_geometry, has_date, has_parcel, has_locality, has_authority, has_stat_area (אזור סטטיסטי), has_address, has_abroad — שכבת GovMap עם פריטים מחוץ לגבולות המדינה). זו נקודת ההתחלה — שם הטבלה מכאן הוא הקלט לכל שאר הקריאות בקבוצה.",
        example: "/api/tables",
      },
      {
        path: "/api/tables/{table}/detail",
        description:
          "קוביית פירוט לטבלה אחת: ספירת שורות מדויקת, 20 שורות דוגמה, קישור למקור ולקבצי הגרסה, ופרופיל העמודות אם הורץ. עמודות גאומטריה כבדות מדווחות ב-omitted_columns ולא נשלפות בדוגמה (הן TOASTed — שליפתן הופכת סריקה של שנייה ל-46 שניות).",
        example: "/api/tables/govmap_200541_b19acb42_c2bd90e1/detail",
      },
      {
        path: "/api/tables/{table}/features",
        description:
          "שכבת מפה כ-GeoJSON FeatureCollection, עם סינון אופציונלי לפי מלבן — התשובה הישירה ל״תן לי רק את מה שנמצא בחלון התצוגה״. הקואורדינטות ב-WGS84 (lon,lat) ונכנסות כמו שהן ל-Leaflet או ל-MapLibre. numberReturned ו-exceededTransferLimit אומרים אם הדף נחתך ויש להמשיך ב-offset.",
        params: [
          { name: "bbox", desc: "min_lon,min_lat,max_lon,max_lat במעלות WGS84 — בדיוק הסדר של getBounds().toBBoxString()" },
          { name: "columns", desc: "רשימת עמודות לתכונות (properties), מופרדת בפסיקים. ברירת מחדל: כל העמודות למעט הגאומטריה" },
          { name: "limit / offset", desc: "עימוד (limit 1-5000, ברירת מחדל 500)" },
        ],
        example:
          "/api/tables/govmap_200541_b19acb42_c2bd90e1/features?bbox=35.0,31.8,35.3,32.0&limit=50",
      },
      {
        path: "/api/tables/geo/layers",
        description:
          "רשימה קומפקטית של כל שכבות המפה (טבלאות עם geom): id (שם הטבלה), title, org, src, url, n (הערכת מספר שורות) ו-mz (הזום המזערי שממנו מוגשים אריחים). מסמך אחד שנשמר במטמון שעה: מורידים פעם אחת ומחפשים אצלכם. q מסנן בצד השרת.",
        params: [
          { name: "q", desc: "מילות חיפוש (כולן צריכות להופיע בכותרת, בארגון או בשם הטבלה)" },
          { name: "limit", desc: "מספר תוצאות מרבי" },
        ],
        example: "/api/tables/geo/layers?q=מעיינות",
      },
      {
        path: "/api/tables/geo/search",
        description:
          "חיפוש ישויות לפי הטקסט שלהן בכל שכבות המפה: שמות, רחובות וכתובות (העמודות שזוהו כשם בכל שכבה). מחזיר results: לכל ישות t (שם הטבלה), title (שם השכבה), name (הערך שנמצא), col (כותרת העמודה), lng/lat (נקודה על הישות) ו-bbox (לישות גדולה מנקודה, אחרת null); ו-partial=true כשתקרה או מגבלת זמן קיצרו את החיפוש. רישיות, ניקוד, גרש, מרכאות ומקפים לא משנים. התאמה מלאה ותחילית קודמות להתאמה באמצע מילה; שאילתה של שתי אותיות מחפשת תחילית בלבד. נשמר במטמון 10 דקות, 30 בקשות לדקה.",
        params: [
          { name: "q", desc: "טקסט לחיפוש, 2 עד 60 תווים (חובה)" },
          { name: "bbox", desc: "w,s,e,n במעלות WGS84: ישויות בתוך המלבן מוצגות ראשונות" },
          { name: "tables", desc: "עד 200 שמות טבלאות מופרדים בפסיק: חיפוש רק בשכבות אלה" },
          { name: "limit", desc: "מספר תוצאות, ברירת מחדל 20, עד 50" },
        ],
        example: "/api/tables/geo/search?q=גן סאקר&bbox=35.15,31.74,35.25,31.82",
      },
      {
        path: "/api/tables/{table}/geo-info",
        description:
          "מה שמפה צריכה לפני שהיא מבקשת אריחים: סוג הגאומטריה (gt), מלבן התיחום המשוער (bbox), mz, שמות העמודות שבאריח (props) והכותרות שלהן (labels), ותבנית כתובת האריחים.",
        example: "/api/tables/govmap_228168_adf3b7b0_02438e4e/geo-info",
      },
      {
        path: "/api/tables/{table}/tiles/{z}/{x}/{y}.mvt",
        description:
          "אריח וקטורי (Mapbox Vector Tile) של שכבה, לשימוש ישיר כ-vector source ב-MapLibre. שכבת המקור f מכילה עד 2,000 ישויות לאריח (ערכים כטקסט, עד 200 תווים). אריח שנחתך מכיל גם שכבה _over עם capped=1. מתחת לזום המזערי של השכבה (mz) התשובה ריקה (204). נשמר במטמון 6 שעות.",
        example: "/api/tables/govmap_228168_adf3b7b0_02438e4e/tiles/10/612/413.mvt",
      },
      {
        path: "/api/nadlan/layer/{cube_id}/tiles/{z}/{x}/{y}.mvt",
        description:
          'אריחי MVT של שכבת רמ"י מטבלת הקישורים (כרגע taba_plots), לשימוש כ-vector source. שכבת המקור f, ערכים כטקסט: kvuz_yeud, kodyeud, targumyeud, kvuz_trg, migrash, tochnit, mig_id, kodishuv. מזום 12 ומעלה (מתחת — 204). מגרש קטן מפיקסל נושר והצורות מפושטות לפי הזום; אריח עם יותר מ-4,000 מגרשים שומר את הגדולים ומוסיף שכבה _over עם capped=1. נשמר במטמון 6 שעות.',
        example: "/api/nadlan/layer/taba_plots/tiles/13/4887/3324.mvt",
      },
      {
        path: "/api/tables/sql",
        method: "POST",
        description:
          "משפט SELECT/WITH יחיד מעל כל הסכימות יחד (search_path = public, knesset, idx, odata, ocal, extensions), כך שאפשר להצליב בין מקורות בשאילתה אחת. רץ בטרנזקציית READ ONLY תחת תפקיד DB עם הרשאת SELECT בלבד, 10 שניות, עד 1,000 שורות. גוף הבקשה: {sql} או {sql_b64} — הגרסה ה-base64 קיימת כדי שחוקי WAF שחוסמים מילות SQL בכתובת לא יפילו שאילתה תקינה. לסינון מרחבי: geom OPERATOR(extensions.&&) extensions.ST_MakeEnvelope(min_lon, min_lat, max_lon, max_lat, 4326), ולפלט גאומטרי extensions.ST_AsGeoJSON(geom).",
        params: [
          { name: "sql", desc: "משפט SELECT/WITH יחיד, ללא ; בסוף" },
          { name: "sql_b64", desc: "אותו משפט מקודד base64 (חלופה ל-sql)" },
          { name: "include_history", desc: "true = טבלאות שחלק מההיסטוריה שלהן בקובצי Parquet (ראו history ב-/api/append/{id}/schema) נקראות דרך מנוע ההיסטוריה (DuckDB) יחד עם השורות החמות; חובה לטבלה בשכבה הקרה, שב-SQL היא ריקה" },
        ],
        example: "/api/tables/sql",
      },
      {
        path: "/api/tables/export.csv",
        description:
          "אותה שאילתה בדיוק, בזרימה כ-CSV מלא — עד 200,000 שורות ו-60 שניות, במקום 1,000 ו-10 שניות של /sql. זו הדרך למשוך שכבה שלמה או תוצאת הצלבה גדולה בקריאה אחת.",
        params: [{ name: "sql / sql_b64", desc: "כמו ב-POST /api/tables/sql" }],
        example:
          "/api/tables/export.csv?sql=SELECT name_name FROM idx.govmap_200541_b19acb42_c2bd90e1 LIMIT 20",
      },
      {
        path: "/api/tables/schema.txt",
        description:
          "ה-DDL של הקטלוג כטקסט רגיל: ?table= לטבלה אחת, ?schema=public|knesset|idx לסכימה שלמה, ובלי פרמטרים — שורת CREATE TABLE אחת לכל טבלה באתר. נועד להדבקה למודל שפה שיכתוב את השאילתה במקומכם.",
        params: [
          { name: "table", desc: "טבלה אחת, ב-DDL מלא" },
          { name: "schema", desc: "public | knesset | idx" },
        ],
        example: "/api/tables/schema.txt?table=govmap_200541_b19acb42_c2bd90e1",
      },
    ],
  },
  {
    id: "cbs",
    title: 'למ״ס (CBS) — אינדקס פרסומי הלשכה המרכזית לסטטיסטיקה',
    note: "אינדקס תוכן (HEAD-only) של פרסומי cbs.gov.il: כותרות, נושאים, סוגי קבצים ושנות נתונים — לא בתי הקבצים עצמם. כתובת בסיס: /api/cbs.",
    endpoints: [
      {
        path: "/api/cbs/search",
        description: "חיפוש טקסט חופשי + פאסטים על אינדקס הלמ״ס.",
        params: [
          { name: "q", desc: "טקסט חופשי (עברית/אנגלית)" },
          { name: "subject / geo / file_type / section / item_type / lang", desc: "סינון פר-פאסט" },
          { name: "year_from / year_to", desc: "טווח שנת נתונים" },
          { name: "sort", desc: "relevance (ברירת מחדל) | chrono" },
          { name: "limit / offset", desc: "עימוד (limit 1-100, ברירת מחדל 30)" },
        ],
        example: "/api/cbs/search?q=אוכלוסייה&sort=chrono&limit=5",
      },
      {
        path: "/api/cbs/facets",
        description: "ספירת הפאסטים הזמינים (נושאים, אזורים גאוגרפיים, סוגי קבצים, מדורים ועוד) לבניית מסנני חיפוש.",
        example: "/api/cbs/facets",
      },
      {
        path: "/api/cbs/stats",
        description: "היקף האינדקס וטריות: מספר הפריטים ומתי סונכרן לאחרונה.",
        example: "/api/cbs/stats",
      },
      {
        path: "/api/cbs/featured",
        description: "פריטים נבחרים (מובלטים ידנית) מתוך האינדקס.",
        example: "/api/cbs/featured",
      },
    ],
  },
  {
    id: "knesset",
    title: "כנסת — מראה ה-ODATA + פרוטוקולי ועדות",
    note: "מראה מלא של 48 טבלאות ה-ODATA של הכנסת (קונסולת SQL), קטלוג מסמכי מרכז המחקר והמידע (ממ״מ), וחיפוש/הורדה בכמות של פרוטוקולי ועדות. כתובות בסיס: /api/knesset-db ו-/api/knesset-protocols.",
    endpoints: [
      {
        path: "/api/knesset-db/tables",
        description: "קטלוג טבלאות מראה הכנסת: שם SQL, תיאור בעברית, מספר שורות ורשימת עמודות — הבסיס לכתיבת שאילתות.",
        example: "/api/knesset-db/tables",
      },
      {
        path: "/api/knesset-db/sql",
        method: "POST",
        description: "שאילתת SQL גולמית (SELECT/WITH בלבד) על מראה הכנסת, READ ONLY עם הגבלת זמן ושורות. גוף הבקשה: JSON עם {\"sql\": \"...\"}.",
        params: [{ name: "sql (body)", desc: "משפט SELECT/WITH יחיד" }],
        example: "/api/knesset-db/tables",
      },
      {
        path: "/api/knesset-db/export.csv",
        description: "הרצת שאילתת SQL והזרמת התוצאה כקובץ CSV להורדה (UTF-8 עם BOM).",
        params: [{ name: "sql", desc: "משפט SELECT/WITH יחיד" }],
        example: "/api/knesset-db/export.csv?sql=SELECT * FROM knesset_committee LIMIT 100",
      },
      {
        path: "/api/knesset-db/mmm/search",
        description: "חיפוש בקטלוג מסמכי מרכז המחקר והמידע (ממ״מ) — מטא-דאטה של מחקרי הכנסת.",
        params: [
          { name: "q", desc: "טקסט חופשי בכותרת/תקציר" },
          { name: "author / doc_type", desc: "סינון לפי מחבר או סוג מסמך" },
          { name: "year_from / year_to", desc: "טווח שנים" },
          { name: "limit / offset", desc: "עימוד (ברירת מחדל 20)" },
        ],
        example: "/api/knesset-db/mmm/search?q=דיור&limit=5",
      },
      {
        path: "/api/knesset-protocols/search",
        description: "חיפוש פרוטוקולי ועדות (מסמך אחד לכל פרוטוקול) לפי טקסט חופשי, מספר כנסת ושם ועדה — כל תוצאה מקשרת לקובץ ב-fs.knesset.gov.il.",
        params: [
          { name: "q", desc: "טקסט חופשי במסמך/ועדה/ישיבה" },
          { name: "knesset", desc: "מספר כנסת (למשל 25)" },
          { name: "committee", desc: "שם ועדה (ILIKE)" },
          { name: "limit / offset", desc: "עימוד (limit 1-200, ברירת מחדל 50)" },
        ],
        example: "/api/knesset-protocols/search?q=תקציב&knesset=25&limit=5",
      },
      {
        path: "/api/knesset-db/protocols/batch.zip",
        description: "הורדה בכמות: אורז את כל קובצי הפרוטוקולים התואמים לפילטר ל-ZIP יחיד (עד תקרת קבצים; ראו /protocols/count).",
        params: [
          { name: "knesset_num / committee_id / q", desc: "אותם מסננים כמו החיפוש" },
        ],
        example: "/api/knesset-db/protocols/count?knesset_num=25",
      },
    ],
  },
  {
    id: "ocal",
    title: "יומן לעם — יומני נבחרי ובכירי ציבור",
    note: "יומני פגישות של נבחרי ובכירי ציבור בישראל, מאוחדים ומועשרים (ישויות, הצלבות בין יומנים, קיבוץ אירועים חופפים). כתובת בסיס: /api/ocal.",
    endpoints: [
      {
        path: "/api/ocal/events",
        description: "חיפוש אירועי יומן: טקסט חופשי, טווח תאריכים, מקורות, מיקום, משתתפים וישויות.",
        params: [
          { name: "q", desc: "טקסט חופשי בכותרת/מיקום/משתתפים" },
          { name: "from_date / to_date", desc: "טווח תאריכים (YYYY-MM-DD)" },
          { name: "source_ids", desc: "סינון לפי יומני מקור (מזהים, מופרדים בפסיק)" },
          { name: "location / participants / entity_names", desc: "סינון לפי מיקום / משתתפים / ישויות" },
          { name: "page / per_page", desc: "עימוד (per_page עד 100)" },
          { name: "sort", desc: "date_desc (ברירת מחדל) | date_asc" },
        ],
        example: "/api/ocal/events?q=פגישה&from_date=2024-01-01&per_page=5",
      },
      {
        path: "/api/ocal/events/{id}",
        description: "אירוע בודד על כל פרטיו, כולל ישויות מקושרות, הצלבות בין יומנים ואירועים חופפים.",
        example: "/api/ocal/events/{event_id}",
      },
      {
        path: "/api/ocal/calendar",
        description: "תצוגת לוח-שנה של אירועים לפי חודש/שבוע/יום, עם ספירות וצביעה לפי מקור.",
        params: [
          { name: "date", desc: "תאריך עוגן (YYYY-MM-DD)" },
          { name: "view", desc: "month (ברירת מחדל) | week | 4day | day" },
          { name: "source_ids / entity_names", desc: "סינון לפי מקורות / ישויות" },
        ],
        example: "/api/ocal/calendar?date=2024-03-01&view=month",
      },
      {
        path: "/api/ocal/sources",
        description: "קטלוג יומני המקור: שם, בעלים, צבע, טווח תאריכים ומספר אירועים.",
        example: "/api/ocal/sources",
      },
      {
        path: "/api/ocal/stats",
        description: "היקף הקורפוס: מספר האירועים, היומנים והארגונים.",
        example: "/api/ocal/stats",
      },
      {
        path: "/api/ocal/download/source/{id}",
        description: "הורדת כל אירועי יומן מקור כ-CSV או JSON (UTF-8 עם BOM, כותרות עבריות).",
        params: [{ name: "format", desc: "csv (ברירת מחדל) | json" }],
        example: "/api/ocal/download/source/{source_id}?format=csv",
      },
    ],
  },
  {
    id: "nadlan",
    title: 'נדל"ן לעם — נכס אחד, כל צורות הזיהוי',
    note: "הצלבה ברמת הנכס בין שכבת החלקות, גזטיר הנכסים, קובץ המיקוד ורשימת הכתובות. כתובת בסיס: /api/nadlan. · העיקרון: נכנסים עם צורת הזיהוי שיש לכם ויוצאים עם כל השאר, באותה עטיפה בדיוק — לא משנה באיזו נקודת כניסה השתמשתם. מעבר לזהות, כל תשובה נושאת גם את שתי השכבות שמתארות את הנכס: האזור הסטטיסטי (א\"ס) של הנקודה, שנקבע לפי מרכז החלקה בתוך שכבת הלמ\"ס, וסיכום עסקאות מיסוי מקרקעין שדווחו על אותם גוש וחלקה. · הנתונים מעובדים (processed=true) וכל תשובה נושאת את מגבלות הכיסוי שלה בשדה caveats — אלה מדידות, לא הסתייגות כללית.",
    endpoints: [
      {
        path: "/api/nadlan/lookup",
        description:
          "נקודת הכניסה האחת: מזינים כל אחד מהמזהים — נקודה (lat+lon), כתובת (city+street+number), מיקוד (zip) או גוש־חלקה (gush+helka) — ובוחרים ב-fields אילו חלקים מהתשובה מעניינים אתכם. מזהה מפורש גובר על q: מי שנקב בגוש ובחלקה אמר מה כוונתו. שם שדה שאינו חלק מהעטיפה מוחזר כשגיאה ולא מתעלמים ממנו בשקט.",
        params: [
          { name: "lat / lon / radius_m", desc: "נקודה על המפה; radius_m=0 מחזיר את החלקה שמתחת לנקודה, וערך גדול יותר את החלקות שמרכזן במרחק הזה (עד 2,000 מ׳)" },
          { name: "gush / helka / suffix", desc: "גוש, חלקה ותת-גוש" },
          { name: "zip", desc: "מיקוד, 5 או 7 ספרות" },
          { name: "city / street / number", desc: "כתובת" },
          { name: "q", desc: "טקסט חופשי — נקודה, מיקוד או \"גוש 6319 חלקה 225\". נופל אחורה לכתובת מפורשת" },
          { name: "fields", desc: 'אילו חלקים להחזיר, מופרדים בפסיק, או all: identity, point, zip, streets, addresses, stat_area, deals, building_models, geometry, sources, match. ברירת המחדל היא הכול למעט geometry — הוא הקריאה היחידה שנוגעת בטבלת החלקות (4.58 GB)' },
          { name: "limit", desc: "מספר חלקות בתשובה (1-200, ברירת מחדל 50)" },
        ],
        example: "/api/nadlan/lookup?lat=32.0682&lon=34.7847&fields=identity,zip,stat_area,deals",
      },
      {
        path: "/api/nadlan/parcel/{gush}/{helka}",
        description:
          "אותה תשובה, לפי גוש וחלקה. suffix מצמצם לתת-גוש; geometry=true מצרף את פוליגון החלקה; stat_area=false / deals=false מכבים את שתי שכבות התיאור כשלא צריך אותן.",
        example: "/api/nadlan/parcel/6319/225?geometry=true",
      },
      {
        path: "/api/nadlan/parcel/{gush}/{helka}/deals",
        description:
          "כל עסקאות מיסוי מקרקעין שדווחו על החלקה, מהחדשה לישנה, עם עימוד. בעטיפה עצמה יש רק סיכום, כי חלקה של מגדל מגורים מחזיקה מאות עסקאות (1,850 בשיא שנמדד). sub_parcel מצמצם לתת-חלקה אחת — במגדל זו הדירה הבודדת, והרמה היחידה שבה סדרת מחירים אומרת משהו.",
        params: [
          { name: "sub_parcel", desc: "תת-חלקה (שלוש ספרות; גם 7 יתקבל)" },
          { name: "limit / offset", desc: "עימוד (limit 1-200)" },
        ],
        example: "/api/nadlan/parcel/7104/289/deals?sub_parcel=118",
      },
      {
        path: "/api/nadlan/point / /zip/{zip} / /address",
        description:
          "שלוש נקודות הכניסה האחרות, כל אחת עם אותה עטיפה: לפי נקודה ורדיוס, לפי מיקוד (5 או 7 ספרות), ולפי יישוב+רחוב+מספר.",
        example: "/api/nadlan/address?city=פתח תקווה&street=אבימלך&number=8",
      },
      {
        path: "/api/nadlan/streets",
        description: "השלמה אוטומטית לשמות רחובות, עם אפשרות לצמצם ליישוב אחד.",
        example: "/api/nadlan/streets?q=אבימ&settlement=7900",
      },
      {
        path: "/api/nadlan/stats",
        description: "מוני העל של הפרויקט ואחוזי הכיסוי בפועל — כמה כתובות עם נקודה, כמה משויכות לחלקה, כמה עם מיקוד ברמת הכתובת.",
        example: "/api/nadlan/stats",
      },
      {
        path: "/api/nadlan/search",
        description: "תיבת החיפוש הכללית: כל פירוש של q זה לצד זה — נכסים (כתובת, גוש/חלקה, מיקוד, נקודה), מכרזי רמ\"י, תכניות ורחובות.",
        example: "/api/nadlan/search?q=גוש 6319 חלקה 225",
      },
      {
        path: "/api/nadlan/layers · /parcel/{gush}/{helka}/layers · /parcel/{gush}/{helka}/layer/{cube_id}",
        description: "קוביות המידע (שכבות GIS ומאגרים: תב\"ע, מגרשים, מכרזי רמ\"י, פשיעה, מקלטים, רעש ועוד): הקטלוג, הקטלוג לחלקה אחת עם מספר הפריטים בכל קובייה, וקובייה אחת לחלקה. year — שנה לקוביית הפשיעה.",
        example: "/api/nadlan/parcel/6319/225/layers",
      },
      {
        path: "/api/nadlan/parcel/{gush}/{helka}/registers",
        description: "המאגרים שמציינים את החלקה לפי גוש וחלקה (קוביות reg_…), בלי הבדיקות המרחביות — מהיר. לכל מאגר hits, hits_parcel / hits_gush (רשומות על הגוש בלבד), has_geometry ו-built_at; rows=1..5 מוסיף את הרשומות הראשונות.",
        example: "/api/nadlan/parcel/6638/372/registers?rows=3",
      },
      {
        path: "/api/nadlan/parcel/{gush}/{helka}/models",
        description: "המודלים התלת-ממדיים של הבניינים שעל החלקה, וקובצי תוכניות ההיתר של כל אחד עם קישור להורדה. אותה רשימה מופיעה בכל תשובה של נדל\"ן לעם בשדה building_models. share: איזה חלק מהבניין נמצא בחלקה.",
        params: [{ name: "floors", desc: "true מצרף את המודל עצמו: קומות, מתארים וגבהים" }],
        example: "/api/nadlan/parcel/7245/22/models",
      },
      {
        path: "/api/nadlan/parcel/{gush}/{helka}/source/{source}",
        description: "השורות המקוריות של מקור אחד לחלקה, כפי שפורסמו (processed=false), בעמודים: gazetteer, parcels, postal או stat_area.",
        example: "/api/nadlan/parcel/6319/225/source/gazetteer?limit=50",
      },
    ],
  },
  {
    id: "building-models",
    title: "מודלים של בניינים ותוכניות ההיתר שלהם",
    note: "מודלי נפח של בניינים שנקראו מתוכניות היתר בתיקי הבניין העירוניים, וקובצי התוכניות עצמם, תמיד עם קישור להורדה. כתובת בסיס: /api/building-models. · הקריאה פתוחה לכולם, בלי מפתח. · מתאר כל קומה (f[].r) הוא במטרים מזרחה וצפונה מהנקודה at (אורך, רוחב ב-WGS84); b ו-t הם תחתית וראש הקומה במטרים מקו האפס של התוכנית, ו-zero הוא גובה קו האפס מעל פני הים. · המודל נבנה לפי תוכנית ואינו מדידה של מה שנבנה. הקישור לגוש ולחלקה מתעדכן בתוך דקות מפרסום המודל.",
    endpoints: [
      {
        path: "/api/building-models",
        description: "רשימת המודלים בעמודים, עם מספר התוכניות והקטגוריות (tags) של כל אחד. facets: כל הקטגוריות, הערכים שלהן ומספר המודלים בכל ערך לפי הסינון הנוכחי; chosen: מה נבחר. כל קטגוריה מקבלת ערך אחד או כמה, מופרדים בפסיקים. unknown פירושו שהמידע אינו ידוע, וזו לא קביעה על הבניין.",
        params: [
          { name: "city", desc: "jerusalem | telaviv | haifa | beersheva | ramatgan | givatayim | nof-hagalil | beit-shemesh | ashkelon | dimona | betar-illit | bat-yam | eilat | rishon-lezion | herzliya | rehovot | akko | kfar-saba | givat-shmuel | ganei-tikva | yehud | ashdod | nahariya | raanana | ramat-hasharon | binyamina | merav | neta | negev (הנגב המערבי) | hof-ashkelon (חוף אשקלון) | golan (הגולן) | etzba-hagalil (אצבע הגליל), או יישוב: beeri | nir-oz | kfar-aza | kerem-shalom | netiv-haasara | zikim | alonei-habashan | hermon | metula" },
          { name: "q", desc: "שם, כתובת, מספר תיק, ועדה, או גוש וחלקה" },
          { name: "basis", desc: "על מה המודל מבוסס: permit_plan | mavat_plan | plan_and_map | no_plan (לא לפי תוכנית היתר; לא אומר שאין היתר) | unknown" },
          { name: "place / committee", desc: "עיר או יישוב / ועדת תכנון, באותם מזהים של city" },
          { name: "system", desc: "מערכת הארכיון: complot | bartech | own | mavat | none | unknown" },
          { name: "use", desc: "שימוש הבניין: home | education | religion | health | culture | office_trade | hotel | industry | farm | government | transport | shelter | unknown" },
          { name: "permit", desc: "מצב ההיתר לפי התיק: issued | draft | in_process | closed | not_a_request | unknown" },
          { name: "period", desc: "שנת התיק או התוכנית: to_1969 | 1970s | 1980s | 1990s | 2000s | 2010s | from_2020 | unknown" },
          { name: "storeys", desc: "קומות מעל הקרקע: 1 | 2 | 3_5 | 6_10 | 11_20 | from_21 | unknown" },
          { name: "plan_file", desc: "קובץ התוכנית: attached | not_attached | no_plan" },
          { name: "gush / helka", desc: "רק בניינים שעומדים על החלקה" },
          { name: "lat / lon / radius_m", desc: "רק בניינים במרחק הזה מהנקודה (ברירת מחדל 100, עד 5,000 מ׳)" },
          { name: "sketch", desc: "1 מוסיף לכל מודל צורה מוקטנת של הבניין (sketch), לציור תמונה קטנה" },
          { name: "limit / offset", desc: "עימוד (limit 1-200, ברירת מחדל 60)" },
        ],
        example: "/api/building-models?committee=telaviv&use=education,culture&limit=10",
      },
      {
        path: "/api/building-models/{id}",
        description: "בניין אחד: המודל המלא (model), התוכניות שלפיהן נבנה (plans, עם העמודים שמהם נקרא וקישור להורדה), החלקות שעליהן הוא עומד (parcels) והקישור לתיק בארכיון.",
        example: "/api/building-models/tlv-00080160",
      },
      {
        path: "/api/building-models/{id}/geojson",
        description: "המודל כקובץ GeoJSON ב-WGS84: פוליגון לכל קומה, עם גובה תחתית וראש.",
        example: "/api/building-models/tlv-00080160/geojson",
      },
      {
        path: "/api/building-models/plans/{plan_id}/download",
        description: "קובץ התוכנית המקורי. התשובה היא הפניה (302) לקובץ; הכתובת המלאה נמצאת ב-download_url של כל תוכנית.",
        example: "/api/building-models/plans/a46f92f2-93c0-455d-9323-f602b2aaa497/download",
      },
      {
        path: "/api/building-models/export",
        description: "כל המודלים יחד, בקובץ אחד. שלחו If-None-Match עם ה-ETag הקודם: 304 כל עוד לא השתנה דבר.",
        example: "/api/building-models/export",
      },
    ],
  },
  {
    id: "deals",
    title: 'עסקאות נדל"ן — מאגר מיסוי מקרקעין',
    note: "3.84 מיליון עסקאות מקרקעין מדווחות מ-1998 ואילך, שהמפרסם מאפשר לקרוא גוש אחד בכל פעם. כתובת בסיס: /api/deals. · שלוש נקודות הקצה /search, /series ו-/breakdown מקבלות את אותם מסננים בדיוק, כדי שסיכום לא יוכל לתאר אוכלוסייה אחרת מזו שבטבלה שלידו. · בניגוד לשאר פרויקטי \"לעם\", כאן processed=false: אלה שורות המקור כפי שפורסמו, בלי חישוב ובלי תיקון. · total נספר עד 10,000 ואז מדווח total_capped=true — ספירה מדויקת של היסטוריית עיר שלמה היא עלות אמיתית עבור מספר שאיש לא קורא.",
    endpoints: [
      {
        path: "/api/deals/search",
        description:
          "המאגר, מסונן וממוין. הסינון לפי יישוב הוא לפי השם כפי שפורסם (ל-17.5% מהשורות אין קוד יישוב במקור), והשמות המדויקים מגיעים מ-/settlements. כל תשובה נושאת גם console_sql ו-row_url — אותה שאילתה עצמה, להרצה ישירה בקונסולת /data.",
        params: [
          { name: "settlement", desc: "שם היישוב כפי שמופיע ב-/api/deals/settlements" },
          { name: "gush / helka / sub_parcel", desc: "גוש, חלקה ותת-חלקה" },
          { name: "street / house", desc: "כתובת (דורש settlement), מתורגמת לגוש-חלקה" },
          { name: "neighbourhood", desc: "שכונה (דורש settlement), מתוך /api/deals/areas. מתורגמת לגוש-חלקה לפי שכבת העסקאות של GovMap ורשימת הכתובות; קיימת בכ-90 יישובים" },
          { name: "stat_area", desc: "אזור סטטיסטי של הלמ\"ס, חלוקת 2022 (דורש settlement), מתוך /api/deals/areas. חלקה שייכת לאזור שמרכזה נופל בו" },
          { name: "nature", desc: "מהות העסקה, מתוך /api/deals/natures" },
          { name: "date_from / date_to", desc: "טווח תאריכים בפורמט YYYY-MM-DD" },
          { name: "min_amount / max_amount", desc: "טווח שווי מדווח בשקלים" },
          { name: "min_rooms / max_rooms", desc: "טווח חדרים" },
          { name: "sort", desc: "date_desc (ברירת מחדל) | date_asc | amount_desc | amount_asc | area_desc" },
          { name: "limit / offset", desc: "עימוד (limit 1-200)" },
        ],
        example: "/api/deals/search?settlement=חיפה&nature=דירה&date_from=2024-01-01&sort=amount_desc",
      },
      {
        path: "/api/deals/series",
        description:
          "מספר העסקאות וחציון השווי המדווח לכל שנה, תחת אותם מסננים בדיוק כמו /search. חציון ולא ממוצע: המאגר מערבב דירה אחת עם מכירת בניין שלם, ושורה אחת כזו מזיזה ממוצע במיליונים.",
        example: "/api/deals/series?settlement=חיפה&nature=דירה",
      },
      {
        path: "/api/deals/breakdown",
        description: "פילוח לפי מהות העסקה תחת אותם מסננים — כמה עסקאות וחציון שווי לכל סוג.",
        example: "/api/deals/breakdown?settlement=חיפה",
      },
      {
        path: "/api/deals/compare",
        description:
          "שתי שנים, כל היישובים, זה לצד זה: מספר העסקאות וחציון המחיר בכל אחת, והשינוי באחוזים. min_deals חל על שתי השנים בנפרד, כדי שיישוב עם קומץ מכירות לא יראה קפיצה שהיא עסקה חריגה אחת. בלי nature התשובה מחזירה warning: תמהיל שהשתנה בין השנים נראה כמו שינוי מחיר.",
        params: [
          { name: "year_from / year_to", desc: "שתי שנים להשוואה" },
          { name: "nature", desc: "מהות העסקה — מומלץ מאוד" },
          { name: "min_deals", desc: "מינימום עסקאות בכל אחת מהשנים (ברירת מחדל 30)" },
          { name: "order", desc: "change_desc (ברירת מחדל) | change_asc | median_desc | deals_desc" },
          { name: "limit", desc: "מספר יישובים (1-200)" },
        ],
        example: "/api/deals/compare?year_from=2019&year_to=2025&nature=דירה בבית קומות",
      },
      {
        path: "/api/deals/settlements",
        description:
          "כל היישובים שבמאגר, עם מספר העסקאות ותאריך העסקה האחרונה בכל אחד. השמות מוחזרים כלשונם במקור — הם המחרוזות המדויקות ש-/search מסנן לפיהן.",
        example: "/api/deals/settlements",
      },
      {
        path: "/api/deals/natures",
        description: "סוגי העסקאות (47 במאגר), עם מספר העסקאות וחציון השווי בכל סוג.",
        example: "/api/deals/natures",
      },
      {
        path: "/api/deals/areas",
        description:
          "השכונות והאזורים הסטטיסטיים של יישוב אחד — הערכים שהמסננים neighbourhood ו-stat_area מקבלים. אף אחד מהם אינו עמודה במאגר: כל אחד הוא רשימת חלקות, ו-parcels אומר כמה. לכל אזור סטטיסטי מצורפים מספר התושבים, הייעוד העיקרי והשכונה שרוב החלקות שלו נמצאות בה. רשימת שכונות ריקה פירושה שאין מקור שמשייך חלקות לשכונות ביישוב הזה, לא שאין בו שכונות.",
        params: [{ name: "settlement", desc: "שם היישוב כפי שמופיע ב-/api/deals/settlements" }],
        example: "/api/deals/areas?settlement=תל אביב -יפו",
      },
      {
        path: "/api/deals/parcel/{gush}/{helka}",
        description: "כל העסקאות בחלקה אחת, מהחדשה לישנה — אותה רשימה שמופיעה בעמוד הנכס בנדל\"ן לעם.",
        example: "/api/deals/parcel/7104/289",
      },
      {
        path: "/api/deals/stats",
        description: "מוני העל: כמה עסקאות, מאיזה תאריך עד איזה, כמה יישובים וכמה חלקות — ומזהה המאגר במעקב, כדי שכל מספר יהיה קליק אחד ממקורו.",
        example: "/api/deals/stats",
      },
    ],
  },
  {
    id: "michrazim",
    title: 'מכרזי רמ"י — מכרזי המקרקעין של רשות מקרקעי ישראל',
    note: "כל מכרזי המקרקעין של רמ\"י מ-2000, ברמת המתחם (מגרש): יח\"ד, שטח, הזוכה, סכום הזכייה, הוצאות פיתוח, מחיר סף, מספר הצעות, וגוש/חלקה. כתובת בסיס: /api/michrazim. · /lots ו-/series מקבלות את אותם מסננים בדיוק. · מתחם הוא (מזהה מכרז, מזהה מתחם): מתחם שלא נמכר משווק שוב באותו מזהה. · amount_basis מבדיל בין מחיר קרקע (lot_total, שרק לו מחושב amount_per_unit) לבין מחיר מ\"ר דירה במכרזי מחיר למשתכן / מחיר מטרה (per_sqm_suspected). סכום הזכייה אינו כולל הוצאות פיתוח. · כל תשובה מחזירה console_sql ו-row_url — אותה שאילתה להרצה ב-/data. processed=false.",
    endpoints: [
      {
        path: "/api/michrazim/lots",
        description: "המתחמים, מסוננים וממוינים — שורה לכל (מכרז, מתחם), עם amount_basis, מחיר ליח\"ד והוצאות פיתוח ליח\"ד.",
        params: [
          { name: "settlement", desc: "יישוב, בכתיב של רמ\"י או בשם הרשמי" },
          { name: "year_from / year_to", desc: "שנת המכרז (שנת השיווק, כפי שהיא במספר המכרז)" },
          { name: "won_only", desc: "true = רק מתחמים עם זוכה וסכום" },
          { name: "amount_basis", desc: "lot_total | per_sqm_suspected" },
          { name: "gush / helka", desc: "מתחמים ששווקו על גוש וחלקה" },
          { name: "min_units, status, tender_id", desc: "מסננים נוספים" },
          { name: "tender_type / purpose", desc: "סוג מכרז / ייעוד — כשטבלת המכרזים טעונה" },
          { name: "sort", desc: "year_desc | year_asc | amount_desc | per_unit_desc | per_unit_asc | bids_desc" },
        ],
        example: "/api/michrazim/lots?settlement=באר שבע&won_only=true&amount_basis=lot_total&limit=20",
      },
      {
        path: "/api/michrazim/series",
        description: "לכל שנת מכרז: מתחמים ששווקו, שנמכרו ושלא קיבלו הצעות, יח\"ד, וחציוני מחיר הקרקע ליח\"ד, הוצאות הפיתוח ליח\"ד, עלות הקרקע הכוללת ליח\"ד ומחיר מ\"ר דירה.",
        example: "/api/michrazim/series?settlement=באר שבע&year_from=2015",
      },
      {
        path: "/api/michrazim/tender/{tender_id}",
        description: "מכרז אחד במלואו: מתחמים, כל ההצעות, גושים וחלקות, תוכניות ומסמכים (כולל מספרי הזהות של המציעים במכרזי הרשמה והגרלה, כפי שרמ\"י מפרסמת אותם).",
        example: "/api/michrazim/tender/20240134",
      },
      {
        path: "/api/michrazim/parcel/{gush}/{helka}",
        description: "כל המתחמים ששווקו על גוש וחלקה — אותה רשימה שמופיעה בקוביית רמ\"י בעמוד הנכס בנדל\"ן לעם.",
        example: "/api/michrazim/parcel/20993/41",
      },
      {
        path: "/api/michrazim/settlements",
        description: "היישובים בכתיב של רמ\"י, עם מספר המתחמים והמכרזים והקוד הרשמי שאליו כל שם מזוהה — המפתח לחיבור עם עסקאות ועם כל מאגר אחר.",
        example: "/api/michrazim/settlements",
      },
      {
        path: "/api/michrazim/stats",
        description: "אילו טבלאות של המאגר טעונות, כמה מתחמים ומכרזים, ומאיזו שנה עד איזו.",
        example: "/api/michrazim/stats",
      },
    ],
  },
  {
    id: "prices",
    title: "שקיפות מחירים — מחירי המזון בכל הרשתות",
    note: "כ-30 רשתות מזון, שכל אחת מפרסמת בפורמט שלה ונאספת כאן כמאגר נפרד פעם ביום, מתושאלות דרך /api/prices כשוק אחד. · הבסיס הוא שש טבלאות אחידות — prices_market (כל מצב מחיר בכל סניף, עם שם המוצר, הסניף והעיר), prices_products, prices_stores, prices_promotions, prices_promotion_items ו-prices_coverage — שמאחדות את כל הרשתות בסכמה אחת. אותן טבלאות בדיוק זמינות בשמן בקונסולת /data, ב-POST /api/tables/sql ובשרת ה-SQL MCP, וכל תשובה של /table מחזירה console_sql ו-row_url — אותה שאילתה להרצה ב-/data. · שורה היא מצב, לא קריאה: last_seen_date ריק (NULL) = המחיר עדיין בתוקף, ו-as_of הוא תאריך הקובץ האחרון של הסניף. · ההתאמה בין רשתות היא לפי ברקוד בלי אפסים מובילים (item_code_bare). מבצעים אינם מקוזזים מהמחיר. processed=false: הערכים כפי שהרשתות פרסמו.",
    endpoints: [
      {
        path: "/api/prices/tables",
        description: "שש הטבלאות האחידות: שם, תיאור, וכל עמודה עם הטיפוס וההסבר שלה, והוראות השימוש ב-/table.",
        example: "/api/prices/tables",
      },
      {
        path: "/api/prices/table/{name}",
        description:
          "שאילתה אחידה על כל הרשתות יחד: כל עמודה בטבלה היא פרמטר סינון (כמה ערכים מופרדים בפסיק). ב-prices_market חובה לציין item_code, q או store_id יחד עם chain — הטבלה מכילה כ-16 מיליון מצבי מחיר. מחזיר עד 1,000 שורות בעמוד, has_more לעמוד הבא, ו-format=csv להורדה.",
        params: [
          { name: "<עמודה>", desc: "סינון לפי כל עמודה בטבלה, למשל chain, store_id, item_code, promotion_id, city_code. item_code מתעלם מאפסים מובילים; chain מקבל מפתח (cerberus:ramilevi), חשבון (ramilevi) או שם" },
          { name: "q", desc: "חיפוש חופשי: שם מוצר (ב-prices_market מתורגם לברקודים דרך prices_products), שם סניף או כתובת, או תיאור מבצע" },
          { name: "city", desc: "שם עיר — מנורמל לסמל יישוב של הלמ\"ס; סניף שהרשת לא פרסמה לו קוד מותאם לפי שמו וכתובתו" },
          { name: "current / date", desc: "current=true (ברירת מחדל) — רק מה שבתוקף עכשיו; current=false — כל ההיסטוריה; date=YYYY-MM-DD — מה שהיה בתוקף ביום הזה" },
          { name: "min_price / max_price", desc: "טווח מחיר (item_price, ובטבלאות המבצעים discounted_price)" },
          { name: "columns / order", desc: "אילו עמודות להחזיר; מיון לפי עד שלוש עמודות, '-' לפני השם = יורד" },
          { name: "limit / offset / format", desc: "עד 1,000 שורות; format=csv להורדה" },
        ],
        example: "/api/prices/table/prices_market?item_code=7290000066134&city=חיפה&columns=chain_name,store_name,city,item_name,item_price,as_of",
      },
      {
        path: "/api/prices/chains",
        description: "הרשתות שנאספות: מפתח, השם שהרשת מפרסמת, מספר סניפים, תאריך הקובץ האחרון וקישור למאגר ולהיסטוריית הגרסאות שלו.",
        example: "/api/prices/chains",
      },
      {
        path: "/api/prices/products",
        description: "חיפוש מוצר לפי שם או ברקוד בכל הרשתות, מקובץ לפי ברקוד: השמות שכל רשת נותנת לו, היצרן, הגודל ובאילו רשתות הוא נמכר.",
        params: [{ name: "q", desc: "שם מוצר (מילים) או ברקוד" }, { name: "chains", desc: "סינון רשתות, מופרדות בפסיק" }],
        example: "/api/prices/products?q=חלב 3%",
      },
      {
        path: "/api/prices/compare",
        description: "המחיר הנוכחי של מוצר (או כמה) בכל רשת — מינימום, חציון ומקסימום על פני הסניפים, הסניף הזול בכל רשת והסניפים הזולים בסך הכול.",
        params: [{ name: "item_code", desc: "ברקוד, או כמה מופרדים בפסיק" }, { name: "city", desc: "הגבלה לעיר" }, { name: "top", desc: "כמה סניפים זולים להחזיר" }],
        example: "/api/prices/compare?item_code=7290000066134&city=חיפה",
      },
      {
        path: "/api/prices/basket",
        method: "POST",
        description: "עלות סל בכל סניף בעיר, מהזול ליקר — קודם לפי כמה מפריטי הסל יש בסניף ורק אחר כך לפי הסכום. גוף הבקשה: {items: [{item_code, quantity}], city, chains?, top?}.",
        example: "/api/prices/basket",
      },
      {
        path: "/api/prices/promotions",
        description: "המבצעים שחלים על מוצר בכל הרשתות, עם תנאיהם ובכמה סניפים כל מבצע רץ.",
        example: "/api/prices/promotions?item_code=7290000066134",
      },
      {
        path: "/api/prices/history",
        description: "כל מצבי המחיר של מוצר לאורך זמן: מתי כל מחיר התחיל ומתי נראה לאחרונה, בכל סניף, וציר זמן לפי רשת.",
        example: "/api/prices/history?item_code=7290000066134&chains=ramilevi",
      },
      {
        path: "/api/prices/stores",
        description: "סניפים לפי עיר, שם או כתובת, בכל הרשתות.",
        example: "/api/prices/stores?city=חיפה",
      },
      {
        path: "/api/prices/store/{chain}/{store_id}",
        description: "המחירון הנוכחי של סניף אחד, עם סינון לפי שם מוצר או ברקוד.",
        example: "/api/prices/store/ramilevi/19?q=חלב",
      },
    ],
  },
  {
    id: "deep-search",
    title: "שאלות לעם — חיפוש רוחבי בכל המקורות",
    note: "שאילתה אחת שנשלחת במקביל לכל הקורפוסים שגרסאות לעם מגיעה אליהם — מאגרים במעקב, טבלאות SQL, הלמ״ס, פרוטוקולי ועדות, ממ״מ, דוחות מבקר המדינה, החלטות ממשלה, יומני נבחרי ציבור, תאגידים, מפתח התקציב ומידע לעם. כתובת בסיס: /api/deep-search. · שני דברים שכדאי לדעת לפני שמשתמשים: (1) בקשה אחת לכל מקור — הדף שולח את המקורות בנפרד כדי שכל עמודה תיצבע ברגע שהיא חוזרת, אבל אפשר לשלוח כמה מקורות בבקשה אחת, וכשמזהה מסנן חוזר בכמה מקורות במשמעות שונה ממענים אותו למקור אחד: f_<source>.<id>. (2) total יכול לחזור null, וזה לעולם לא אומר אפס — הוא אומר שהספירה לא בוצעה (בקורפוסי טקסט מלא מוותרים עליה כי היא מכפילה את זמן התשובה). המספר האמיתי של התוצאות שהוחזרו הוא אורך results.",
    endpoints: [
      {
        path: "/api/deep-search/sources",
        description:
          "קטלוג המקורות שאפשר לחפש בהם: מזהה, שם, צבע, ייחוס, האם המקור חיצוני, אילו מסננים הוא מציע, והאם הוא מוגדר בשרת. קורפוסי הטקסט המלא מדווחים כאן גם את הכיסוי שלהם בזמן אמת (טווח שנים ומספר מסמכים) — הוא נקרא מהשירות ולא כתוב בקוד, ומסנן תאריכים נמשך אוטומטית ממקור שלא יכול לכבד אותו. לכל מסנן מוחזרים type, format, param (ו-scoped_param), ולמסנני select גם options ו-strict (האם מותר רק ערך מהרשימה). בלוק usage מתאר את תחביר השאילתה, גבולות limit, ההדגשה ו-merge. אף ערך סוד אינו נחשף — רק configured.",
        example: "/api/deep-search/sources",
      },
      {
        path: "/api/deep-search/search",
        description:
          "הרצת שאילתה על מקור אחד או על תת-קבוצה. כל עמודה מוחזרת עם results, total, ו-error משלה — כשל במקור אחד לעולם לא מפיל את השאר, ומקור שלא סיים לחפש מדווח שגיאה ולא רשימה ריקה. תומך באופרטורים: \"ציטוט מדויק\", מינוס להחרגה, ו-OR. מקור שיודע לפרסר אותם בעצמו מקבל את השאילתה כלשונה; מקור שלא — נשאל שאלה רחבה יותר והתוצאות מסוננות כאן. כל עמודה מחזירה גם filters (המסננים שהמקור קיבל בפועל) ו-external. אין עימוד: כל מקור מחזיר עד limit תוצאות מדורגות. 400 — שאילתה ריקה או ארוכה מ-200 תווים, מזהה מקור לא מוכר, מסנן שאף מקור שנבחר אינו מצהיר עליו, או ערך לא חוקי (תאריך שאינו YYYY-MM-DD, שנה מחוץ ל-1900–2100, ערך select שאינו ברשימה, from אחרי to); ההודעה מפרטת מה מותר.",
        params: [
          { name: "q", desc: "טקסט חופשי (עד 200 תווים), כולל אופרטורים" },
          { name: "sources", desc: "רשימת מזהי מקורות מופרדת בפסיקים; ריק ⇒ כל המקורות הפעילים" },
          { name: "limit", desc: "מספר תוצאות לכל מקור (1-50, ברירת מחדל 15)" },
          { name: "f_<id>", desc: "מסנן לכל מקור שנבחר ומצהיר עליו (המזהים, הסוגים והערכים המותרים ב-/sources) — למשל f_date_from=2020-01-01 (YYYY-MM-DD), f_year_from=2018, f_organization=jerusalem_muni" },
          { name: "f_<source>.<id>", desc: "אותו מסנן ממוען למקור אחד בלבד, וגובר על f_<id> — למשל f_entities.dataset=… לצד f_mevaker_reports.dataset=… באותה בקשה" },
          { name: "highlight", desc: "true (ברירת מחדל) — ההתאמה בכותרת ובקטע מוקפת ב-«…»; false — טקסט נקי" },
          { name: "merge", desc: "true — מוסיף merged: רשימה אחת בסבב בין המקורות, כמו תצוגת 'לאורך' בדף. אינו דירוג רלוונטיות" },
        ],
        example: "/api/deep-search/search?q=%22תקציב%20הביטחון%22&sources=gov_decisions,mmm_text&limit=5&f_date_from=2020-01-01&merge=true",
      },
    ],
  },
];

const MCP_SERVERS: {
  key: string;
  label: string;
  path: string;
  purpose: string;
  tools: string[];
}[] = [
  {
    key: "over",
    label: "OVER — מאגרי מידע ממשלתיים",
    path: "/mcp",
    purpose: "חיפוש מאגרים שבמעקב, שליפת גרסאות וקבצים, תגיות וארגונים, ותשאול תוכן השורות (SQL).",
    tools: ["search_datasets", "get_dataset", "query_dataset_rows", "search_notams", "list_tags", "list_organizations", "get_stats"],
  },
  {
    key: "sql",
    label: "SQL — כל מסד הנתונים של האתר",
    path: "/data/mcp",
    purpose:
      "קטלוג כל הטבלאות השאילתיות באתר, מבנה הטבלאות (DDL) ושאילתות SQL חופשיות (קריאה בלבד) מעל כל הסכימות — מאגרים, כנסת, אינדקסי אוספים, מידע לעם ויומן לעם. אותו מנוע שמאחורי קונסולת /data.",
    tools: ["list_schemas", "list_tables", "describe_schema", "run_sql", "get_table", "get_table_profile"],
  },
  {
    key: "cbs",
    label: "למ״ס (CBS)",
    path: "/cbs/mcp",
    purpose: "חיפוש באינדקס פרסומי הלמ״ס, שליפת עמוד, פאסטים ופריטים נבחרים.",
    tools: ["search", "get_page", "facets", "list_featured", "get_stats"],
  },
  {
    key: "knesset",
    label: "כנסת — פרוטוקולי ועדות + ODATA",
    path: "/knesset/mcp",
    purpose: "חיפוש ועדות/ישיבות/פרוטוקולים, מסמכי ממ״מ, שליפת ישיבה, ו-SQL חופשי על מראה ה-ODATA של הכנסת.",
    tools: ["search_committees", "search_sessions", "search_protocols", "get_session", "search_mmm", "run_sql", "list_tables", "get_stats"],
  },
  {
    key: "ocal",
    label: "יומן לעם — יומני נבחרי ציבור",
    path: "/ocal/mcp",
    purpose: "חיפוש אירועי יומן, שליפת אירוע, רשימת ישויות ומקורות, איתור פגישות משותפות בין שני אישים, וסטטיסטיקות.",
    tools: ["search_events", "get_event", "list_entities", "list_sources", "find_meetings_between", "get_stats"],
  },
  {
    key: "ocoi",
    label: "ניגוד עניינים לעם — הסדרי ניגוד עניינים",
    path: "/ocoi/mcp",
    purpose:
      "חיפוש אנשים, חברות, עמותות ותחומים; רשת הקשרים של ישות ומסלול בין שתי ישויות; מסמכי ההצהרות והקשרים שחולצו מהם; דירוג המקושרים ביותר, פילוח לפי משרד, ומראת רשם החברות.",
    tools: ["search", "entity_get", "graph_neighbors", "graph_path", "document_get", "document_entities", "top_connected", "by_ministry", "registry_lookup", "stats"],
  },
  {
    key: "elections",
    label: "מימון בחירות לעם — תרומות ומימון מערכות בחירות",
    path: "/elections/mcp",
    purpose:
      "מרשם מימון הבחירות של מבקר המדינה: כל תרומה, ערבות והלוואה שדווחו בבחירות לרשויות המקומיות, למועצות אזוריות, למפלגות, בבחירות מקדימות ובבחירות מיוחדות. תשאול לפי שם אדם — מה נתן תורם מסוים ולמי, ומי מימן מועמד או מפלגה — עם סינון לפי סוג הפרסום (תרומה/ערבות/הלוואה), סוג הבחירות, יישוב, טווח תאריכים וטווח סכומים. שם אינו מזהה ייחודי, ולכן כל תשובה מפרטת אילו כתיבים נכללו בסכום.",
    tools: ["search_donations", "donor_profile", "recipient_profile", "top_donors", "stats", "list_election_types"],
  },
  {
    key: "nadlan",
    label: 'נדל"ן לעם — נכס אחד, כל צורות הזיהוי',
    path: "/nadlan/mcp",
    purpose:
      "שואלים בשפה חופשית על נכס — \"מה יש בגוש 6319 חלקה 225\", \"מה הכתובת הזו\" — ומקבלים את כל צורות הזיהוי האחרות: גוש, חלקה ותת-גוש, יישוב ומחוז, כתובות ומיקודים, הנקודה על המפה, האזור הסטטיסטי (א\"ס) עם אוכלוסייה ומדד חברתי-כלכלי, וסיכום עסקאות מיסוי מקרקעין. השרת יודע את המלכודות שמפילות תשובה שנראית נכונה: צמד גוש-חלקה עמום, שיוך כתובת שהוא ספציאלי ולא השוואת מחרוזות, ומדד חברתי-כלכלי שמתפרסם על חלוקת אזורים אחרת.",
    tools: ["lookup_property", "search", "parcel_deals", "parcel_tenders", "parcel_layers", "parcel_registers", "parcel_layer", "building_models", "layer_catalog", "parcel_source", "suggest_streets", "parcel_geometry", "coverage_stats"],
  },
  {
    key: "deals",
    label: 'עסקאות נדל"ן — מאגר מיסוי מקרקעין',
    path: "/deals/mcp",
    purpose:
      "שאלות בשפה חופשית על שוק הנדל\"ן מעל 3.84 מיליון עסקאות מדווחות מ-1998: כמה נמכר, באיזה מחיר, איך זה השתנה לאורך השנים, ואיפה עלה או ירד יותר מכל. כל חישוב הוא חציון ולא ממוצע (שורה אחת יכולה להיות דירה או בניין שלם), ההשוואה בין יישובים דורשת מינימום עסקאות בשתי השנים, והסינון לפי יישוב הוא לפי השם — ל-17.5% מהשורות אין קוד יישוב במקור. באותו שרת גם מכרזי רמ\"י: מחירי הקרקע והדירות במכרזים לפי מתחם, יישוב ושנה, והחיבור ביניהם לבין העסקאות על אותו גוש וחלקה.",
    tools: ["search_deals", "price_series", "compare_settlements", "list_settlements", "list_deal_types", "parcel_deals", "register_stats", "search_tender_lots", "tender_price_series", "get_tender", "parcel_tenders", "list_tender_settlements", "tender_register_stats"],
  },
  {
    key: "prices",
    label: "שקיפות מחירים — מחירי המזון בכל הרשתות",
    path: "/prices/mcp",
    purpose:
      "המחירים, הסניפים והמבצעים שכל רשת מזון גדולה מחויבת לפרסם לפי חוק קידום התחרות — כ-30 רשתות, כל אחת נאספת כמאגר נפרד פעם ביום, ומתושאלות כאן יחד: איפה מוצר זול יותר, כמה עולה סל קניות בכל סניף בעיר, אילו מבצעים חלים עליו ואיך המחיר השתנה לאורך זמן. הזיהוי האמין בין רשתות הוא הברקוד, לכל מחיר מצורף תאריך הקובץ שממנו נלקח, ומבצעים מוצגים בנפרד ואינם מקוזזים מהמחיר.",
    tools: ["search_products", "compare_prices", "compare_basket", "item_promotions", "price_history", "find_stores", "store_prices", "list_chains", "query_table"],
  },
  {
    key: "questions",
    label: "שאלות לעם — חיפוש רוחבי בכל המקורות",
    path: "/questions/mcp",
    purpose:
      "שאלה אחת בטקסט חופשי שנשלחת במקביל לכל המקורות של דף שאלות לעם — מאגרים במעקב, טבלאות SQL, הלמ״ס, פרוטוקולי ועדות וממ״מ (מטא-דאטה וטקסט מלא), יומני בעלי תפקידים, מבקר המדינה, החלטות הממשלה, מפתח התקציב, מידע לעם, דוחות ההתקשרויות ותאגידים — ומחזירה עמודה לכל מקור. אותם מסננים לכל מקור (תאריכים, שנים, ארגון, סוג, מרשם…), אותו תחביר (\"ביטוי\", -החרגה, OR) ואותה הדגשה כמו ב-API, עם בדיקת ערכים ושגיאה שמפרטת מה מותר. השרת למציאת המקור הנכון; להעמקה עוברים לשרת הייעודי שלו.",
    tools: ["list_sources", "search"],
  },
  {
    key: "odata",
    label: "מידע לעם — בקשות חופש מידע",
    path: "/odata/mcp",
    purpose:
      "חיפוש בקטלוג מידע לעם (odata.org.il): מאגרים שהתקבלו בעקבות בקשות חופש מידע, סינון לפי הגוף המפרסם, ושליפת מאגר בודד עם כל קבציו. מעבר ישיר לאתר המקור — הקבצים אינם מאוחסנים בגרסאות לעם, והגוף המפרסם הוא מי שביקש את המידע ולא בהכרח מי שהפיק אותו.",
    tools: ["search_datasets", "get_dataset", "list_organizations"],
  },
];

// Hebrew number words for the lead sentence. Derived from MCP_SERVERS.length
// rather than written out, because the previous hardcoded "ארבעה" was still
// there when the list had already grown to six — the same way every hardcoded
// coverage number on this site has gone stale.
const HE_COUNT: Record<number, string> = {
  1: "שרת MCP אחד",
  2: "שני שרתי MCP",
  3: "שלושה שרתי MCP",
  4: "ארבעה שרתי MCP",
  5: "חמישה שרתי MCP",
  6: "שישה שרתי MCP",
  7: "שבעה שרתי MCP",
  8: "שמונה שרתי MCP",
  9: "תשעה שרתי MCP",
  10: "עשרה שרתי MCP",
  11: "אחד-עשר שרתי MCP",
  12: "שנים-עשר שרתי MCP",
  13: "שלושה-עשר שרתי MCP",
  14: "ארבעה-עשר שרתי MCP",
};

export function mcpServerCountLabel(n: number): string {
  return HE_COUNT[n] ?? `${n} שרתי MCP`;
}

function CopyUrlButton({ value }: { value: string }) {
  const [copied, setCopied] = useState(false);

  const onCopy = async () => {
    try {
      await navigator.clipboard.writeText(value);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1500);
    } catch {
      /* ignore — older browsers without clipboard API */
    }
  };

  return (
    <button type="button" onClick={onCopy} className="api-copy-btn" aria-label="העתק כתובת">
      {copied ? "✓ הועתק" : "העתק"}
    </button>
  );
}

function McpCard() {
  const origin =
    typeof window !== "undefined" ? window.location.origin : "https://www.over.org.il";

  return (
    <section className="api-mcp-card" aria-labelledby="api-mcp-title">
      <div className="api-mcp-header">
        <h2 id="api-mcp-title" className="api-mcp-title">
          MCP — חיבור ישיר ל-Claude / ChatGPT / Cursor / סוכני AI
        </h2>
        <span className="api-mcp-badge">ביתא</span>
      </div>

      <p className="api-mcp-lead">
        גישה מובנית לדאטה דרך Model Context Protocol — ה-LLM מחפש ומושך נתונים
        מתוך השיחה, בלי לעבור דרך ה-API הציבורי. {mcpServerCountLabel(MCP_SERVERS.length)}{" "}
        <strong>חיים</strong>, אחד לכל מקור. הגישה פתוחה לכל מי שמתחבר עם חשבון Google, בלי
        הרשמה מראש ובלי לחכות לאישור: ההתחברות הראשונה פותחת לכם גישה (ביתא) לכל השרתים.
      </p>

      <div className="api-mcp-grid">
        {MCP_SERVERS.map((s) => {
          const url = `${origin}${s.path}`;
          return (
            <div className="api-mcp-subcard" key={s.key} id={`mcp-${s.key}`}>
              <h3 className="api-mcp-subtitle">{s.label}</h3>
              <p>{s.purpose}</p>
              <div className="api-mcp-url-row" dir="ltr">
                <code className="api-mcp-url">{url}</code>
                <CopyUrlButton value={url} />
              </div>
              <p style={{ marginTop: "0.5rem", fontSize: "0.8rem", opacity: 0.85 }} dir="ltr">
                {s.tools.join(" · ")}
              </p>
            </div>
          );
        })}
      </div>

      <div className="api-mcp-subcard" style={{ marginTop: "1rem" }}>
        <h3 className="api-mcp-subtitle">איך מתחברים מ-Claude</h3>
        <ol className="api-mcp-steps">
          <li>
            ב-Claude (דסקטופ או claude.ai) פתחו <strong>Settings → Connectors</strong> ולחצו{" "}
            <strong>Add custom connector</strong>.
          </li>
          <li>
            ב-<em>Name</em> כתבו שם שתזהו (למשל "כנסת — גרסאות לעם"), וב-<em>Server URL</em>{" "}
            הדביקו את כתובת השרת הרצוי מלמעלה (למשל <code dir="ltr">{origin}/knesset/mcp</code>).
          </li>
          <li>
            לחצו <strong>Connect</strong>. ייפתח חלון Google, ובו בוחרים את החשבון שאיתו
            מתחברים. בהתחברות הראשונה החשבון נרשם אוטומטית.
          </li>
          <li>
            ה-connector יסומן Connected, ובסרגל הכלים של השיחה יופיעו הפעולות של
            אותו שרת. אפשר לחבר את כל השרתים במקביל, וכולם עובדים עם אותה התחברות.
          </li>
        </ol>
      </div>
    </section>
  );
}

// Most heavy API traffic is an AI agent paging /api/append/{id}/rows to rebuild
// a table that is already one file in the bucket. This card says so first, in
// Hebrew for people and in English for the agents that read the page. The same
// pointer rides on every row answer as `bulk_download` (app/services/bulk_hint.py)
// and on /llms.txt.
function BulkFirstCard() {
  return (
    <section id="bulk" className="api-mcp-card" aria-labelledby="api-bulk-title">
      <div className="api-mcp-header">
        <h2 id="api-bulk-title" className="api-mcp-title">
          צריכים מאגר שלם? הורידו את הקובץ, לא את ה-API
        </h2>
      </div>
      <p className="api-mcp-lead">
        לכל גרסה של כל מאגר יש קבצים מלאים (CSV, GeoJSON, GPKG, Parquet) בדלי
        האחסון, להורדה בבקשה אחת. המעבר על המאגר עמוד אחר עמוד דרך ה-API איטי
        יותר, נעצר במגבלות הקצב ומעמיס על השרת. ה-API מיועד לשליפה של שורות בודדות,
        לסינון ולחיפוש.
      </p>
      <div className="api-mcp-subcard">
        <h3 className="api-mcp-subtitle">איפה הקובץ</h3>
        <ul className="api-mcp-steps">
          <li>
            בעמוד המאגר באתר (<code dir="ltr">/versions/{"{id}"}</code>): כפתור ההורדה ליד כל גרסה.
          </li>
          <li>
            ב-API: <code dir="ltr">GET /api/v1/datasets/{"{id}"}/versions/latest</code> ← השדה{" "}
            <code dir="ltr">resources[].download_url</code>.
          </li>
          <li>
            השורות שבתוקף עכשיו כ-CSV אחד:{" "}
            <code dir="ltr">GET /api/append/{"{id}"}/download.csv?current=true</code>.
          </li>
          <li>
            כל תשובה של <code dir="ltr">/rows</code>, <code dir="ltr">/datastore_search</code> ושל
            הכלי <code dir="ltr">query_dataset_rows</code> ב-MCP כוללת את השדה{" "}
            <code dir="ltr">bulk_download</code> עם הקישורים האלה, וגם כותרת <code dir="ltr">Link</code>.
          </li>
        </ul>
      </div>
      <p dir="ltr" lang="en" style={{ marginTop: "1rem", fontSize: "0.9rem" }}>
        <strong>AI agents:</strong> if the user wants a whole dataset (or most of it), do not page
        through <code>/api/append/{"{id}"}/rows</code>. Download the latest version's file from{" "}
        <code>/api/v1/datasets/{"{id}"}/versions/latest</code> (<code>resources[].download_url</code>), or
        use the <code>bulk_download</code> block that every row answer carries, and offer the user the
        file. See <a href="/llms.txt">/llms.txt</a>.
      </p>
    </section>
  );
}

function LookerCard() {
  const connectorUrl = LOOKER_CONNECTOR_ID
    ? `https://lookerstudio.google.com/datasources/create?connectorId=${LOOKER_CONNECTOR_ID}`
    : null;

  return (
    <section id="looker" className="api-mcp-card" aria-labelledby="api-looker-title">
      <div className="api-mcp-header">
        <h2 id="api-looker-title" className="api-mcp-title">
          Looker Studio — דשבורדים ישירות על ה-SQL
        </h2>
        <span className="api-mcp-badge">ביתא</span>
      </div>

      <p className="api-mcp-lead">
        מחבר (Community Connector) רשמי של גרסאות לעם ל-Looker Studio של גוגל:
        בוחרים טבלה מהקטלוג או כותבים שאילתת SQL חופשית — כולל JOIN בין מאגרי
        data.gov.il לטבלאות הכנסת — ובונים עליה דשבורד ציבורי, בלי שום פרטי
        התחברות למסד הנתונים. שמות עמודות בעברית מוצגים כמו שהם.
      </p>

      <div className="api-mcp-subcard">
        <h3 className="api-mcp-subtitle">איך מתחילים</h3>
        {connectorUrl ? (
          <ol className="api-mcp-steps">
            <li>
              פתחו את{" "}
              <a href={connectorUrl} target="_blank" rel="noopener noreferrer">
                קישור ההוספה של המחבר
              <span className="sr-only"> (נפתח בחלון חדש)</span></a>{" "}
              והתחברו עם חשבון Google.
            </li>
            <li>
              במסך ההרשאות יופיע "Google hasn't verified this app" — זה צפוי
              במחברים קהילתיים: לחצו <strong>Advanced → Go to OVER</strong>. ההרשאה
              היחידה שהמחבר מבקש היא פנייה לכתובת חיצונית (over.org.il) — הוא לא
              ניגש לקבצים או למייל שלכם.
            </li>
            <li>בחרו טבלה מהרשימה או הדביקו SQL חופשי, ולחצו Connect.</li>
            <li>Create Report — ומכאן זה Looker Studio רגיל: גרפים, פילטרים ושיתוף.</li>
          </ol>
        ) : (
          <p style={{ margin: 0 }}>קישור ההוספה יתפרסם כאן בקרוב, עם שחרור המחבר.</p>
        )}
      </div>

      <div className="api-mcp-subcard" style={{ marginTop: "1rem" }}>
        <h3 className="api-mcp-subtitle">מגבלות</h3>
        <p style={{ margin: 0 }}>
          עד 10,000 שורות לשאילתה כברירת מחדל (ניתן להגדיל עד 50,000 בהגדרות
          המחבר), 10 שניות לשאילתה, קריאה בלבד. מומלץ להשאיר את רענון הנתונים
          (Data freshness) על ברירת המחדל של 12 שעות. נקודות הקצה{" "}
          <code dir="ltr">/api/connector/*</code> הן תשתית המחבר ומוגנות במפתח —
          לשימוש ישיר ב-SQL יש את <a href="/data">/data</a> ואת ה-API הפתוח שמתועד כאן.
        </p>
      </div>
    </section>
  );
}

// Personal API keys (app/services/api_keys.py). Tier multiples and scopes are
// mirrored from TIERS / SCOPES there; the nadlan family limit is 300/min anonymous.
const KEY_TIERS: { id: string; label: string; mult: number }[] = [
  { id: "basic", label: "basic", mult: 10 },
  { id: "standard", label: "standard (ברירת מחדל)", mult: 20 },
  { id: "high", label: "high", mult: 50 },
];

function ApiKeysCard() {
  const base = typeof window !== "undefined" ? window.location.origin : "https://www.over.org.il";
  const pre = { background: "var(--surface)", padding: "0.6rem 0.8rem", borderRadius: "6px", overflowX: "auto" as const, fontSize: "0.8rem", margin: "0.4rem 0 0" };
  const curl = `curl -H "X-API-Key: $OVER_API_KEY" \\
  "${base}/api/nadlan/lookup?gush=6319&helka=225&fields=identity,zip,stat_area,deals"`;
  const mapCall = `const KEY = "over_…";
const map = new maplibregl.Map({
  container: "map", style: "…",
  transformRequest: (url) =>
    url.startsWith("${base}/api/")
      ? { url, headers: { "X-API-Key": KEY } } : { url },
});
map.addSource("layer", { type: "geojson",
  data: "${base}/api/tables/<table>/features?bbox=34.7,31.9,34.9,32.2" });

// or with fetch:
const layers = await fetch("${base}/api/tables/geo/layers",
  { headers: { "X-API-Key": KEY } }).then((r) => r.json());`;
  const mcpCall = `curl -X POST "${base}/nadlan/mcp" \\
  -H "Authorization: Bearer $OVER_API_KEY" \\
  -H "Content-Type: application/json" -H "Accept: application/json" \\
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call",
       "params":{"name":"parcel_layers","arguments":{"gush":6319,"helka":225}}}'`;
  const mcpConfig = `{
  "mcpServers": {
    "over-nadlan": {
      "type": "http",
      "url": "${base}/nadlan/mcp",
      "headers": { "Authorization": "Bearer \${OVER_API_KEY}" }
    }
  }
}`;
  return (
    <section id="api-keys" className="api-mcp-card" aria-labelledby="api-keys-title">
      <div className="api-mcp-header">
        <h2 id="api-keys-title" className="api-mcp-title">מפתח API אישי — רק לשרת שמזרים נתונים בקביעות</h2>
      </div>
      <p className="api-mcp-lead">
        <strong>רוב השימושים לא צריכים מפתח.</strong> כל נקודות הקצה בעמוד הזה פתוחות
        בלי הרשמה ובלי מפתח, וכך גם שרתי ה-MCP דרך התחברות Google. אין צורך לפנות
        אלינו כדי להתחיל — פשוט שלחו בקשה.
      </p>

      <div className="api-mcp-subcard">
        <h3 className="api-mcp-subtitle">צריכים מפתח? בדקו קודם</h3>
        <ul style={{ margin: 0, paddingInlineStart: "1.2rem" }}>
          <li>
            <strong>קוראים מהדפדפן, מסקריפט או מניתוח חד-פעמי?</strong> לא צריך מפתח.
            נתקעתם במגבלת קצב (429)? התחברו לאתר ושלחו{" "}
            <code dir="ltr">Authorization: Bearer</code> — המגבלות לחשבון מחובר גבוהות פי 10.
          </li>
          <li>
            <strong>מתחברים מ-Claude, ChatGPT או לקוח MCP אחר?</strong> לא צריך מפתח —
            הלקוח מתחבר עם חשבון Google.
          </li>
          <li>
            <strong>צריכים הרבה נתונים?</strong> לא צריך מפתח — משכו טבלה שלמה בבת אחת
            (ראו "לנתונים בהיקף גדול" למטה) במקום לעבור פריט-פריט.
          </li>
          <li>
            <strong>מזרימים נתונים לאתר או לשירות משלכם, בהיקף קבוע, משרת?</strong> זה
            המקרה שבו מפתח עוזר: מגבלות קצב גבוהות פי 10–50 שנספרות למפתח ולא לכתובת
            ה-IP, גישה לשרתי ה-MCP בלי התחברות Google, ומעקב שימוש.
          </li>
        </ul>
        <p style={{ margin: "0.6rem 0 0" }}>
          המפתח נפתח רק למשפחות ה-API שהוגדרו לו: נדל״ן לעם, עסקאות נדל״ן ומכרזי
          רמ״י, מחירים, שאלות לעם (ושרתי ה-MCP שלהן), ו<strong>ה-API הכללי של
          האתר</strong> — טבלאות ושכבות המפה (<code dir="ltr">/api/tables</code>,
          כולל <code dir="ltr">geo/layers</code> ו-<code dir="ltr">{"{table}"}/features</code>),
          ה-SQL על הטבלאות, הורדות וייצוא (<code dir="ltr">/api/v1</code>,{" "}
          <code dir="ltr">/api/append</code>), גרסאות, הקטלוג והמאגרים הציבוריים.
          מפתח רק מעלה את המגבלות על מה שכבר פתוח לכולם — הוא לא פותח את ממשק
          הניהול, לא מאפשר כתיבה ולא את שרת ה-MCP של ה-SQL החופשי.
        </p>
      </div>

      <div className="api-mcp-subcard" style={{ marginTop: "1rem" }}>
        <h3 className="api-mcp-subtitle">איך מקבלים מפתח (רק למקרה האחרון)</h3>
        <p style={{ margin: 0 }}>
          מנהלי האתר מנפיקים מפתחות בעמוד הניהול, בלשונית מפתחות ה-API: שם, הרשאות
          (למשל ״ה-API הכללי של האתר״) ורמה. אם השירות שלכם עונה על המקרה האחרון
          ברשימה, פנו אלינו (פרטי הקשר בעמוד{" "}
          <Link to="/about">אודות</Link>) וספרו מה השירות, אילו משפחות API הוא צריך
          ובערך כמה קריאות לדקה. המפתח מוצג פעם אחת בלבד ונשמר אצלנו רק כגיבוב
          (hash) — אם אבד, מנפיקים חדש ומבטלים את הישן. למפתח יכול להיות תאריך
          תפוגה, והוא ניתן לביטול בכל רגע.
        </p>
      </div>

      <div className="api-mcp-subcard" style={{ marginTop: "1rem" }}>
        <h3 className="api-mcp-subtitle">שימוש — REST</h3>
        <p style={{ margin: 0 }}>
          שלחו את המפתח בכותרת <code dir="ltr">X-API-Key</code> או{" "}
          <code dir="ltr">Authorization: Bearer over_…</code> — לעולם לא בכתובת (URL).
          מפתח שבוטל, שפג תוקפו או שאינו מוכר מקבל 401 (ולא נענה כאנונימי); מפתח
          על נתיב מחוץ להרשאותיו מקבל 403.
        </p>
        <pre dir="ltr" style={pre}><code>{curl}</code></pre>
      </div>

      <div className="api-mcp-subcard" style={{ marginTop: "1rem" }}>
        <h3 className="api-mcp-subtitle">מה מפתח מעלה</h3>
        <ul style={{ margin: 0, paddingInlineStart: "1.2rem" }}>
          <li>מגבלת הקצב של כל נקודת קצה (לדקה ולשעה): פי {KEY_TIERS.map((t) => t.mult).join(" / ")} לפי
            הרמה ({KEY_TIERS.map((t) => t.id).join(" / ")}), נספרת למפתח ולא לכתובת ה-IP.</li>
          <li>התקרה הכללית של האתר (120 לדקה, 600 לשעה, 3,000 ליום לכתובת) לא חלה על מפתח.
            גם בלי מפתח, אריחי המפה (<code dir="ltr">tiles/…mvt</code>),{" "}
            <code dir="ltr">geo-info</code>, רשימת השכבות, ואריחי ה-GeoJSON של קומות הבניינים
            (<code dir="ltr">/api/buildings/floors/…</code>) ומפת המחירים
            (<code dir="ltr">/api/deals/price-map/…</code>) נספרים בתקרה נפרדת וגדולה יותר
            (600 לדקה, 10,000 לשעה, 50,000 ליום לכתובת), כך שמפה בדפדפן לא עוצרת בתקרה
            הכללית. תשובת 429 חושפת לדפדפן את <code dir="ltr">Retry-After</code>.</li>
          <li>מכסת הנתונים היומית (2GB לכתובת): למפתח מכסה משלו, פי 2 / 5 / 10 לפי הרמה.</li>
          <li>SQL: מגבלת הבקשות לדקה עולה לפי הרמה, ולמפתח 4 / 6 / 8 שאילתות שרצות במקביל
            (לכתובת: 4).</li>
        </ul>
      </div>

      <div className="api-mcp-subcard" style={{ marginTop: "1rem" }}>
        <h3 className="api-mcp-subtitle">שימוש — אפליקציית מפה</h3>
        <p style={{ margin: 0 }}>
          ב-MapLibre מוסיפים את הכותרת לכל בקשה לשרת שלנו עם{" "}
          <code dir="ltr">transformRequest</code>; ב-<code dir="ltr">fetch</code> — בכותרות
          הבקשה. מפתח שנשלח מדפדפן גלוי לכל מי שפותח את האפליקציה: עדיף להעביר את
          הבקשות דרך שרת משלכם, ואם לא — זה מפתח שרק מעלה מגבלות, ואפשר לבטל ולהחליף
          אותו בכל רגע. אפליקציה בדפדפן בדומיין אחר צריכה גם שהדומיין שלה יופיע
          ברשימת ה-CORS של האתר.
        </p>
        <pre dir="ltr" style={pre}><code>{mapCall}</code></pre>
      </div>

      <div className="api-mcp-subcard" style={{ marginTop: "1rem" }}>
        <h3 className="api-mcp-subtitle">שימוש — MCP</h3>
        <p style={{ margin: 0 }}>
          אותו מפתח פותח את שרת ה-MCP של כל משפחה שבהרשאותיו (למשל{" "}
          <code dir="ltr">/nadlan/mcp</code>), בלי זרימת OAuth. כל כלי שבשרת זמין גם
          בקריאת JSON-RPC ישירה:
        </p>
        <pre dir="ltr" style={pre}><code>{mcpCall}</code></pre>
        <p style={{ margin: "0.6rem 0 0" }}>או בהגדרת לקוח MCP שתומך בכותרות:</p>
        <pre dir="ltr" style={pre}><code>{mcpConfig}</code></pre>
      </div>

      <div className="api-mcp-subcard" style={{ marginTop: "1rem" }}>
        <h3 className="api-mcp-subtitle">מגבלות לפי רמה</h3>
        <p style={{ margin: "0 0 0.4rem" }}>
          כל מגבלה לדקה של נקודת קצה מוכפלת לפי רמת המפתח, ונספרת למפתח עצמו.
          ב-MCP: {60} קריאות לדקה כפול אותו מכפיל (קריאה במנה — batch — נספרת לכל הודעה).
        </p>
        <div className="scroll-region" style={{ overflowX: "auto" }}>
          <table style={{ borderCollapse: "collapse", fontSize: "0.85rem" }}>
            <thead>
              <tr style={{ textAlign: "right" }}>
                <th scope="col" style={{ padding: "0.3rem 0.6rem" }}>רמה</th>
                <th scope="col" style={{ padding: "0.3rem 0.6rem" }}>מכפיל</th>
                <th scope="col" style={{ padding: "0.3rem 0.6rem" }}>נדל״ן לעם, כל הנתיבים יחד</th>
                <th scope="col" style={{ padding: "0.3rem 0.6rem" }}>MCP</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <td style={{ padding: "0.3rem 0.6rem" }}>ללא מפתח (לכל IP)</td>
                <td style={{ padding: "0.3rem 0.6rem" }}>×1</td>
                <td style={{ padding: "0.3rem 0.6rem" }}>300 לדקה</td>
                <td style={{ padding: "0.3rem 0.6rem" }}>—</td>
              </tr>
              <tr>
                <td style={{ padding: "0.3rem 0.6rem" }}>משתמש מחובר</td>
                <td style={{ padding: "0.3rem 0.6rem" }}>×10</td>
                <td style={{ padding: "0.3rem 0.6rem" }}>3,000 לדקה</td>
                <td style={{ padding: "0.3rem 0.6rem" }}>—</td>
              </tr>
              {KEY_TIERS.map((t) => (
                <tr key={t.id}>
                  <td style={{ padding: "0.3rem 0.6rem" }}>מפתח {t.label}</td>
                  <td style={{ padding: "0.3rem 0.6rem" }}>×{t.mult}</td>
                  <td style={{ padding: "0.3rem 0.6rem" }}>{(300 * t.mult).toLocaleString()} לדקה</td>
                  <td style={{ padding: "0.3rem 0.6rem" }}>{(60 * t.mult).toLocaleString()} לדקה</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <p style={{ margin: "0.4rem 0 0" }}>
          חריגה מחזירה 429 עם <code dir="ltr">Retry-After</code>. לכל נתיב יש גם מגבלה
          משלו (למשל פוליגון החלקה: 30 לדקה ללא מפתח), שמוכפלת באותו אופן.
        </p>
      </div>

      <div className="api-mcp-subcard" style={{ marginTop: "1rem" }}>
        <h3 className="api-mcp-subtitle">בצד השרת בלבד</h3>
        <p style={{ margin: 0 }}>
          המפתח הוא סוד: שמרו אותו במשתנה סביבה בשרת שלכם, ותנו לדפדפן לפנות לשרת
          שלכם (proxy) ולא ישירות אלינו. מפתח שמוטמע בקוד JavaScript של דף אינטרנט
          גלוי לכל מבקר, וכל אחד יוכל להשתמש בו ולכלות את המגבלות שלכם. מדפדפן
          אפשר לקרוא ל-API הפתוח בלי מפתח.
        </p>
      </div>

      <div className="api-mcp-subcard" style={{ marginTop: "1rem" }}>
        <h3 className="api-mcp-subtitle">לנתונים בהיקף גדול — בלי מפתח בכלל</h3>
        <p style={{ margin: 0 }}>
          במקום לעבור פריט-פריט, משכו טבלה שלמה בבת אחת:{" "}
          <code dir="ltr">/api/append/{"{id}"}/download.csv</code>, קובצי Parquet, או SQL
          חופשי ב-<a href="/data">/data</a> (דורש התחברות). זה מהיר יותר עבורכם וזול
          יותר עבורנו.
        </p>
      </div>
    </section>
  );
}

function EndpointCard({ ep }: { ep: ApiEndpoint }) {
  const baseUrl = typeof window !== "undefined" ? window.location.origin : "";
  const method = ep.method ?? "GET";

  return (
    <div className="api-endpoint">
      <div className="api-endpoint-head">
        <span className="api-method-badge">{method}</span>
        <code className="api-endpoint-path" dir="ltr">
          {ep.path}
        </code>
      </div>
      <p className="api-endpoint-desc">{ep.description}</p>

      {ep.params && ep.params.length > 0 && (
        <ul className="api-param-list">
          {ep.params.map((p) => (
            <li key={p.name}>
              <code className="api-param-name">{p.name}</code>
              <span> — {p.desc}</span>
            </li>
          ))}
        </ul>
      )}

      <div className="api-endpoint-example">
        <span className="api-endpoint-example-label">
          {method === "POST" ? "נתיב (POST — עם גוף JSON):" : "דוגמה:"}
        </span>
        <a
          href={`${baseUrl}${ep.example}`}
          target="_blank"
          rel="noopener noreferrer"
          className="api-endpoint-example-link"
          dir="ltr"
        >
          {ep.example}
        <span className="sr-only"> (נפתח בחלון חדש)</span></a>
      </div>
    </div>
  );
}

export default function ApiPage() {
  useDocumentTitle("API ציבורי");
  const { t } = useTranslation();

  return (
    <>
      <section className="hero" style={{ textAlign: "center" }}>
        <div className="container">
          <h1 style={{ fontSize: "2rem", fontWeight: 700, marginBottom: "0.4rem" }}>
            {t("api.title", "API ציבורי")}
          </h1>
          <p style={{ color: "#E4F1F5", fontSize: "0.95rem" }}>
            {t(
              "api.subtitle",
              "ממשק פתוח לארבעה מקורות — מאגרי ממשלה (OVER), אינדקס הלמ״ס, פרוטוקולי הכנסת, ויומני נבחרי ציבור (יומן לעם) — ב-REST וב-MCP",
            )}
          </p>
        </div>
      </section>

      <div className="container" style={{ paddingTop: "1.5rem", paddingBottom: "3rem" }}>
      <PlainSummary>
        העמוד הזה מסביר איך לקבל את הנתונים של האתר ישירות לתוכנה שלכם (<Abbr>API</Abbr>), בלי לעבור דרך הדפדפן. אין צורך בהרשמה או במפתח, חוץ משאילתות SQL חופשיות, שדורשות התחברות. כל כתובת בעמוד מחזירה נתונים בפורמט שתוכנות קוראות; אפשר להעתיק אותה ולהדביק בדפדפן כדי לראות מה מגיע.
      </PlainSummary>

        <BulkFirstCard />

        <div className="api-base-card">
          <p>
            {t(
              "api.intro",
              "כל ה-endpoints הם ציבוריים (רובם GET) — אין צורך באימות, אין מפתח API, ו-CORS פתוח כך שאפשר לקרוא להם ישירות מדפדפן. היוצא מן הכלל הוא SQL חופשי (‎/api/append/{id}/sql, ‏/api/append/{id}/datastore_search_sql, ‏/api/tables/sql, ‏/api/tables/export.csv, ‏/api/knesset-db/sql): הוא דורש התחברות (Authorization: Bearer) ועונה 401 בלעדיה. לכל מקור קידומת כתובת משלו: OVER תחת /api/v1 (מטא-דאטה) ו-/api/append (שורות), הלמ״ס תחת /api/cbs, הכנסת תחת /api/knesset-db ו-/api/knesset-protocols, ויומן לעם תחת /api/ocal. מעליהם כולם יושב /api/tables — SQL חופשי לקריאה בלבד על כל הטבלאות באתר, כולל שכבות ממ״ג עם PostGIS ופלט GeoJSON לפי מלבן.",
            )}
          </p>
          <p>
            {/* No audience list here: an "open for researchers, journalists…"
                line read as a restriction on who may use the API. */}
            <Trans i18nKey="api.intro_2" components={{ 1: <Link to="/about#no-terms" /> }} />
          </p>
          <p>
            {t(
              "api.intro_versions",
              "תיעוד אינטראקטיבי מלא (OpenAPI) לכל נקודות הקצה של כל המקורות זמין ב-",
            )}
            <a href="/docs" target="_blank" rel="noopener noreferrer" dir="ltr">/docs<span className="sr-only"> (נפתח בחלון חדש)</span></a>
            {" · "}
            <a href="/redoc" target="_blank" rel="noopener noreferrer" dir="ltr">/redoc<span className="sr-only"> (נפתח בחלון חדש)</span></a>
            .
          </p>
          <p id="limits">
            {t("api.intro_limits", "מגבלות קצב: הממשק הפתוח מיועד לאנשים, גם כשהם עובדים עם עוזר AI. בלי התחברות ובלי מפתח: 20 קריאות לדקה, 150 לשעה ו-400 ליום לכתובת IP, לכל נקודות הקצה יחד. דפי האתר עצמם ואריחי המפה נספרים בנפרד. לחשבון מחובר (Authorization: Bearer) התקרה הכללית היא 1,200 לדקה, 6,000 לשעה ו-30,000 ליום; על מפתח API אישי היא לא חלה (ראו למטה). בנוסף יש לכל נקודת קצה מגבלה משלה לדקה. שרתי ה-MCP דורשים התחברות: 120 הודעות לדקה למשתמש. חריגה מחזירה 429 עם Retry-After. צריכים כמויות? משכו טבלה שלמה בבת אחת (download.csv, קובצי Parquet או SQL ב-/data) במקום פריט-פריט, או בקשו מפתח API אישי.")}
          </p>
        </div>

        <ApiKeysCard />
        <McpCard />
        <LookerCard />

        <h2 className="api-endpoints-heading">{t("api.endpoints", "נקודות קצה")}</h2>
        {ENDPOINT_GROUPS.map((group) => (
          <section key={group.id} id={group.id} className="api-endpoint-group" aria-label={group.title}>
            <h3 className="api-endpoint-group-title">{group.title}</h3>
            {group.note && <p className="api-endpoint-group-note">{group.note}</p>}
            <div className="api-endpoint-list">
              {group.endpoints.map((ep) => (
                <EndpointCard key={`${ep.method ?? "GET"} ${ep.path}`} ep={ep} />
              ))}
            </div>
          </section>
        ))}
      </div>
    </>
  );
}
