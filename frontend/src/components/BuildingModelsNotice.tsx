/**
 * The dataset page of the building models (app/services/building_model_dataset.py): what a row
 * is, how much of it is filled in, and what the model does not say. The numbers come from the
 * newest version's own change_summary, so they describe the file being offered.
 */
import { Link } from "react-router-dom";
import { isBuildingModels } from "../utils/sourceBadge";

type Counts = Partial<Record<
  "rows" | "with_height" | "with_parcel" | "with_plan" | "with_use" | "zero_estimated" | "places",
  number>>;

const LINK = { color: "inherit", textDecoration: "underline" };

export default function BuildingModelsNotice({
  ckanId,
  summary,
}: {
  ckanId: string | null | undefined;
  summary: unknown;
}) {
  if (!isBuildingModels(ckanId)) return null;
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
        <strong>מידע מעובד, לא פרסום רשמי.</strong> שורה לכל בניין שנבנה לו מודל תלת-ממדי:
        גובה, קומות, שטח, גוש וחלקה, מתאר, וקישורים למודל, לתוכנית ולמקור הרשמי. המודל מראה
        את מה שבתוכנית, ולא מדידה של מה שנבנה.
      </p>
      {rows > 0 && (
        <ul style={{ margin: "0.5rem 0 0", paddingInlineStart: "1.25rem" }}>
          <li>{n(rows)} מודלים ב-{n(c.places)} יישובים</li>
          <li>קובץ התוכנית המקורית מצורף: {share(c.with_plan)}. רוב השאר נבנו בלי תוכנית</li>
          <li>גוש וחלקה: {share(c.with_parcel)}</li>
          <li>שימוש הבניין: {share(c.with_use)}. הוא נקבע רק לפי מילים בשם הבניין</li>
          <li>גובה קו האפס מעל פני הים הוערך ולא נקרא מהתוכנית: {share(c.zero_estimated)}</li>
        </ul>
      )}
      <p style={{ margin: "0.5rem 0 0" }}>
        עמודת year היא שנת התיק או התוכנית, לא שנת הבנייה. ערך שאינו ידוע נשאר ריק, וההערות על
        כל מודל נמצאות בעמודת note.
      </p>
      <p style={{ margin: "0.5rem 0 0" }}>
        גרסה חדשה מתפרסמת פעם ביום, אם נוספו או תוקנו מודלים.{" "}
        <Link to="/data?table=over_building_models" style={LINK}>הטבלה בממשק ה-SQL</Link>{" "}
        מתעדכנת מיד. את המודלים עצמם אפשר לראות ב
        <Link to="/projects/models" style={LINK}>פרויקט המודלים</Link>.
      </p>
      <p style={{ margin: "0.5rem 0 0" }}>
        מקורות: ארכיוני הבנייה של העיריות והוועדות המקומיות, ומבא״ת. המקור של כל מודל נמצא
        בעמודת source_url.
      </p>
    </section>
  );
}
