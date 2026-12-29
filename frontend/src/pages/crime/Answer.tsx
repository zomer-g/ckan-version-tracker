/**
 * The answer in short: what the chosen place had, beside its own past, places
 * like it and the whole country. The map, the trend and the table show it in
 * the same spot, right under the filter; a settlement's own page opens with it.
 */
import { useEffect, useRef, useState } from "react";
import { Link } from "react-router-dom";
import { apiQuery, chosenNames, Ltr, useCrime, type Filter, type PoliceOptions, type Shown } from "./police";

interface Year extends Shown { year: number; partial: boolean }
interface Trend { data: Year[]; area_name?: string | null }
interface Peers {
  series: { points: { year: number; rate: number | null }[] }[];
  peers: { points: { year: number; rate: number | null; rate_band: [number, number] | null }[] } | null;
}

/** Groups that hold most of the offences the police find by looking (annex ב of the closure reply). */
const FOUND_BY_POLICE = [100, 200, 600];
/** Under this, one or two cases move the percentage by a lot. */
const MIN_BASE = 20;

export const signed = (p: number) => `${p > 0 ? "+" : p < 0 ? "−" : ""}${Math.abs(p)}%`;
const change = (a?: Year, b?: Year) =>
  a?.count != null && b?.count != null && a.count >= MIN_BASE ? Math.round((100 * (b.count - a.count)) / a.count) : null;

export function CopyButton({ text, label }: { text: () => string; label: string }) {
  const [said, setSaid] = useState("");
  const timer = useRef(0);
  useEffect(() => () => window.clearTimeout(timer.current), []);
  const copy = () => navigator.clipboard.writeText(text()).then(() => "הועתק", () => "ההעתקה נכשלה")
    .then((t) => { setSaid(t); timer.current = window.setTimeout(() => setSaid(""), 2500); });
  return (
    <span style={{ display: "inline-flex", alignItems: "center", gap: "0.5rem" }}>
      <button type="button" className="crime-link" onClick={copy}>{label}</button>
      <span role="status">{said}</span>
    </span>
  );
}

/** A settlement the police do not name is counted in its regional council. */
export function countedIn(o: PoliceOptions, settlement?: string): string | undefined {
  if (!settlement || o.settlements.some((s) => String(s.code) === settlement)) return settlement;
  return o.members[settlement] ? String(o.members[settlement]) : settlement;
}

export default function Answer({ options, filter, year, lead, children }: {
  options: PoliceOptions;
  filter: Filter;
  /** The year on screen; else the last whole one. */
  year?: number;
  /** Said by the tab itself, when it shows something other than one year of the police files. */
  lead?: React.ReactNode;
  children?: React.ReactNode;
}) {
  const code = countedIn(options, filter.settlement);
  const where: Filter = { settlement: code, area: filter.area, station: filter.station };
  const what: Filter = { group: filter.type ? undefined : filter.group, type: filter.type };
  const hasPlace = !!(code || filter.area || filter.station);
  const { group, offence, place: named } = chosenNames(options, { ...filter, settlement: code });

  const own = useCrime<Trend>(hasPlace ? `trend?${apiQuery({ ...where, ...what }, { grain: "year" })}` : null);
  const all = useCrime<Trend>(hasPlace ? `trend?${apiQuery(what, { grain: "year" })}` : null);
  const like = useCrime<Peers>(code && !filter.area
    ? `compare?places=${code}&peers=true${filter.type ? `&type=${filter.type}` : group ? `&group=${encodeURIComponent(group.name)}` : ""}` : null);

  const note = group && FOUND_BY_POLICE.includes(group.code) && (
    <p className="crime-note">
      חלק מהתיקים בקבוצה &quot;{group.name}&quot; נפתחים ביוזמת המשטרה ולא בעקבות תלונה, ולכן שינוי במספר יכול לשקף שינוי באכיפה.{" "}
      <Link to="/projects/crime/enforcement#exposure">מהן עבירות חשיפה</Link>
    </p>
  );
  if (!hasPlace) return note || null;
  if (!own.data) return own.error ? null : <div className="card crime-answer" role="status">טוען את נתוני המקום…</div>;

  const place = (filter.area && own.data.area_name) || named || "המקום שנבחר";
  const years = own.data.data;
  const whole = years.filter((y) => !y.partial);
  const now = years.find((y) => y.year === year) ?? whole[whole.length - 1];
  if (!now) return note || null;
  const before = years.find((y) => y.year === now.year - 1);
  const first = whole[0];
  const at = <T extends { year: number }>(rows?: T[]) => rows?.find((r) => r.year === now.year);
  const rate = at(like.data?.series[0]?.points)?.rate;
  const peers = at(like.data?.peers?.points);
  const moved = first && first.year < now.year && !now.partial ? change(first, now) : null;
  const country = all.data && first ? change(all.data.data.find((y) => y.year === first.year), at(all.data.data)) : null;
  const seen = whole.map((y) => y.count).filter((n): n is number => n != null);
  const [low, high] = [Math.min(...seen), Math.max(...seen)];
  const top = Math.max(high, 1);
  const edition = options.years.find((y) => y.year === now.year)?.edition;
  const cite = () => `${place}, ${offence ?? "כל העבירות"}, ${now.year}: ${now.label} תיקים. מקור: ${options.source}`
    + `${edition ? `, מהדורת ${edition.split("-").reverse().join(".")}` : ""}. גרסאות לעם, ${window.location.href}`;

  return (
    <>
      <section className="card crime-answer" aria-label={`התשובה בקצרה: ${place}`} style={{ opacity: own.loading ? 0.6 : 1 }}>
        <div className="crime-answer-main">
          <p className="crime-lead" role="status">
            {lead ?? <>
              <strong>{place}</strong>: <strong><Ltr>{now.label}</Ltr> תיקים</strong>{offence && <> של {offence}</>} ב-<Ltr>{now.year}</Ltr>
              {now.partial ? " (שנה חלקית)" : before && <>, לעומת <Ltr>{before.label}</Ltr> ב-<Ltr>{before.year}</Ltr></>}.
            </>}
          </p>
          {code !== filter.settlement && !filter.area && (
            <p style={{ margin: 0 }}>המשטרה לא מפרסמת את היישוב שנבחר בנפרד. המספרים הם של כל המועצה.</p>
          )}
          {!lead && (rate != null || moved != null) && (
            <dl className="crime-facts">
              {rate != null && (
                <div>
                  <dt>ל-1,000 תושבים</dt>
                  <dd><strong><Ltr>{rate}</Ltr></strong>
                    {peers?.rate != null && peers.rate_band && (
                      <span>במקומות דומים: <Ltr>{peers.rate}</Ltr>. מחציתם בין <Ltr>{peers.rate_band[0]}</Ltr> ל-<Ltr>{peers.rate_band[1]}</Ltr></span>
                    )}</dd>
                </div>
              )}
              {moved != null && (
                <div>
                  <dt>מול <Ltr>{first.year}</Ltr></dt>
                  <dd><strong><Ltr>{signed(moved)}</Ltr></strong>{country != null && <span>בכל הארץ: <Ltr>{signed(country)}</Ltr></span>}</dd>
                </div>
              )}
            </dl>
          )}
        </div>
        <ul className="crime-mini" aria-label="תיקים לפי שנה">
          {years.map((y) => (
            <li key={y.year}>
              <b><Ltr>{y.small ? "<5" : y.label}</Ltr></b>
              <i aria-hidden="true" className={`${y.year === now.year && !lead ? "on" : ""}${y.partial ? " part" : ""}`}
                style={{ height: Math.max(2, (56 * (y.count ?? 1)) / top) }} />
              <span><Ltr>{y.year}</Ltr>{y.partial && " (חלקית)"}</span>
            </li>
          ))}
        </ul>
        {seen.length > 2 && low >= 5 && high / low >= 1.5 && (
          <p className="crime-note">המספר נע בין <Ltr>{low.toLocaleString("he-IL")}</Ltr> ל-<Ltr>{high.toLocaleString("he-IL")}</Ltr> בשנים האלה. שינוי בין שתי שנים בלבד אינו מגמה.</p>
        )}
        <div className="crime-links">
          {children}
          <CopyButton label="העתקת ציטוט" text={cite} />
        </div>
      </section>
      {note}
    </>
  );
}
