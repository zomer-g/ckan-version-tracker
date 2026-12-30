/**
 * The extended address gazetteer (app/services/address_extended.py) is built by
 * this site out of several sources, so it is marked "מידע מעובד" wherever a
 * reader meets it:
 *
 *   • ProcessedChip — the catalog card and the dataset page header.
 *   • AddressGazetteerNotice — the dataset page: what a row is, how much of it
 *     is filled in, what was not guessed, and how it differs from the plain
 *     address dataset next to it.
 *
 * The numbers come from the newest version's own change_summary, so they
 * describe the file being offered and cannot go stale in the bundle.
 */
import { Link } from "react-router-dom";
import { isAddressGazetteer, isProcessed } from "../utils/sourceBadge";

/** "נדל״ן לעם — כתובות ישראל", the address spine published as it is. */
const PLAIN_DATASET_ID = "88670e58-8320-41cf-8f30-b5856ee97f1b";

export function ProcessedChip({ ckanId }: { ckanId: string | null | undefined }) {
  if (!isProcessed(ckanId)) return null;
  return (
    <span
      className="badge"
      title="המאגר נבנה בגרסאות לעם ממקורות רשמיים, ואינו פרסום רשמי"
      style={{
        background: "var(--tint-warn-bg)",
        color: "var(--tint-warn-fg)",
        border: "1px solid var(--tint-warn-bd)",
        whiteSpace: "nowrap",
      }}
    >
      מידע מעובד
    </span>
  );
}

type Counts = Partial<Record<
  "rows" | "with_point" | "parcel_points" | "with_parcel" | "medium" | "zip7"
  | "zip7_locality" | "zip5_only" | "complete" | "duplicates", number>>;

export function AddressGazetteerNotice({
  ckanId,
  summary,
}: {
  ckanId: string | null | undefined;
  summary: unknown;
}) {
  if (!isAddressGazetteer(ckanId)) return null;
  const c = ((summary as { counts?: Counts } | null | undefined)?.counts ?? {}) as Counts;
  const rows = c.rows ?? 0;
  const n = (v: number | undefined) => (v ?? 0).toLocaleString("he-IL");
  const share = (v: number | undefined) =>
    `${n(v)} (${(((v ?? 0) / rows) * 100).toFixed(1)}%)`;

  return (
    <section
      aria-label="על המאגר"
      className="text-sm"
      style={{
        marginTop: "0.75rem",
        padding: "0.75rem 1rem",
        background: "var(--tint-warn-bg)",
        color: "var(--tint-warn-fg)",
        border: "1px solid var(--tint-warn-bd)",
        borderRadius: "var(--radius)",
        lineHeight: 1.7,
        maxWidth: "60rem",
      }}
    >
      <p style={{ margin: 0 }}>
        <strong>מידע מעובד, לא פרסום רשמי.</strong> שורה לכל כתובת: גוש וחלקה, קואורדינטות
        ומיקוד. כשיש כמה כתובות על אותה חלקה, יש כמה שורות. העמודות המשותפות לגזטיר של
        המרכז למיפוי ישראל נקראות כאן באותם שמות ובאותם קודים. הגזטיר מגיע עד רמת הרחוב. מספר הבית, המיקוד והמיקום נוספו כאן.
      </p>
      {rows > 0 && (
        <ul style={{ margin: "0.5rem 0 0", paddingInlineStart: "1.25rem" }}>
          <li>{n(rows)} כתובות עם רחוב ומספר בית</li>
          <li>
            קואורדינטות: {share(c.with_point)}. ב-{n(c.parcel_points)} מהן הנקודה היא מרכז
            החלקה ולא הבניין
          </li>
          <li>
            גוש וחלקה: {share(c.with_parcel)}. ב-{n(c.medium)} מהן רמת הוודאות בינונית
          </li>
          <li>
            מיקוד בן 7 ספרות: {share(c.zip7)}. {n(c.zip7_locality)} מהם הם מיקוד אחד לכל
            היישוב. לעוד {n(c.zip5_only)} יש רק מיקוד ישן בן 5 ספרות
          </li>
        </ul>
      )}
      <p style={{ margin: "0.5rem 0 0" }}>
        ערך שאינו ידוע נשאר ריק ולא הושלם בהשערה. עמודות PointSource,‏ ParcelSource
        ו-MatchConfidence מציינות מאיפה הגיע כל נתון ועד כמה הוא ודאי.
      </p>
      <p style={{ margin: "0.5rem 0 0" }}>
        מקורות: המרכז למיפוי ישראל, דואר ישראל, רשימת הכתובות, GovMap, הלמ״ס ושכבות
        כתובות של רשויות מקומיות. ההצלבה היא חלק מ
        <Link to="/projects/nadlan" style={{ color: "inherit", textDecoration: "underline" }}>פרויקט נדל״ן לעם</Link>.
        הנתונים לפני ההתאמה לגזטיר, כולל רחובות בלי מספר בית, נמצאים ב
        <Link to={`/versions/${PLAIN_DATASET_ID}`} style={{ color: "inherit", textDecoration: "underline" }}>
          מאגר הכתובות המקורי
        </Link>.
      </p>
    </section>
  );
}
