/** One settlement or regional council on a page of its own, with an address that can be found and quoted. */
import { Link, useNavigate, useParams } from "react-router-dom";
import { useDocumentTitle } from "../../hooks/useDocumentTitle";
import Answer, { CopyButton } from "./Answer";
import { Failed, Ltr, PoliceNotes, useCrime, type PoliceOptions } from "./police";
import { CRIME_CSS } from "./styles";
import { Parts, type BreakdownAnswer } from "./TrendTab";

export default function CrimePlacePage() {
  const { code = "" } = useParams();
  const go = useNavigate();
  const options = useCrime<PoliceOptions>("police");
  const o = options.data;
  const place = o?.settlements.find((s) => String(s.code) === code);
  const council = o && !place ? o.settlements.find((s) => s.code === o.members[code]) : undefined;
  const year = o?.default_year;
  const parts = useCrime<BreakdownAnswer>(place ? `breakdown?settlement=${code}&year_from=${year}&year_to=${year}` : null);
  // Keep in sync with _crime_place in app/services/seo.py.
  useDocumentTitle(place ? `${place.name}: נתוני פשיעה` : o ? "היישוב לא נמצא" : undefined);
  const tab = (t: string, more = "") => `/projects/crime?tab=${t}&settlement=${code}${more}`;

  return (
    <div className="container crime-page" dir="rtl">
      <style>{CRIME_CSS}</style>
      <p style={{ margin: "0.5rem 0" }}><Link to="/projects/crime">חזרה לפשיעה לעם</Link></p>
      <h1>{place ? `${place.name}: נתוני פשיעה` : o ? "היישוב לא נמצא" : "נתוני פשיעה"}</h1>
      {options.error && <Failed text={options.error} retry={options.retry} />}
      {!o && !options.error && <p role="status">טוען…</p>}
      {o && !place && (council
        ? <p>המשטרה לא מפרסמת את היישוב הזה בנפרד. הוא נספר בתוך <Link to={`/projects/crime/place/${council.code}`}>{council.name}</Link>.</p>
        : <p>אין בקובצי המשטרה יישוב עם הסמל הזה. <Link to="/projects/crime">חיפוש יישוב במפה</Link></p>)}
      {o && place && (
        <>
          <p>
            <strong>אלה נתוני אכיפה, לא מדד לפשיעה.</strong> הם סופרים תיקי חקירה של המשטרה.{" "}
            <Link to="/projects/crime/enforcement">מה ההבדל</Link>
          </p>
          <Answer options={o} filter={{ settlement: code }}>
            <Link to={tab("map")}>במפה</Link>
            <Link to={tab("trend")}>המגמה לאורך זמן</Link>
            <Link to={tab("compare")}>השוואה למקומות דומים, מ-<Ltr>2010</Ltr></Link>
            {place.has_areas && <Link to={tab("map", "&level=stat_area")}>לפי שכונות ואזורים ביישוב</Link>}
            <Link to={tab("table")}>השורות מהמקור</Link>
            <CopyButton label="העתקת קישור" text={() => window.location.href} />
          </Answer>
          {parts.error && <Failed text={parts.error} retry={parts.retry} />}
          {parts.data && parts.data.data.length > 0 && (
            <section className="card" style={{ padding: "0.9rem", marginTop: "0.8rem" }}>
              <h2 style={{ fontSize: "1.1rem", margin: "0 0 0.2rem" }}>לפי קבוצת עבירות, <Ltr>{year}</Ltr></h2>
              <p className="text-muted" style={{ margin: "0 0 0.6rem", fontSize: "0.88rem" }}>
                לחיצה על קבוצה מציגה את המגמה שלה ביישוב. תיק עם עבירות משתי קבוצות נספר בשתיהן, ולכן אין לחבר את השורות.
              </p>
              <Parts data={parts.data.data} onPick={(c) => go(tab("trend", `&group=${c}`))} />
            </section>
          )}
          <PoliceNotes options={o} />
        </>
      )}
    </div>
  );
}
