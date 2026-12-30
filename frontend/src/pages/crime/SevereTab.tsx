/**
 * אלימות קשה: people admitted to hospital after violence, and homicide victims.
 * Neither depends on a victim's decision to go to the police. The two are
 * different counts and never share a chart. "s_measure" in the query string
 * switches the whole tab between people and people per 100,000 residents.
 */
import { useSearchParams } from "react-router-dom";
import { Failed, Ltr, useCrime } from "./police";
import { Bars, LineChart, SURVEY_CSS, YearTable, count, type Figure } from "./SurveyCharts";

interface Row { year: number; series: string; group: string; weapon: string; value: number; rate: number | null; partial: boolean }
interface Severe {
  rows: Row[]; groups: Record<string, string>; weapons: Record<string, string>;
  hospital_notes: string[]; homicide_notes: string[]; rate_notes: string[]; sources: { title: string; url: string }[];
}

const HOSPITAL_YEARS = Array.from({ length: 10 }, (_, i) => 2015 + i);
const HOMICIDE_YEARS = [2021, 2022, 2023, 2024, 2025];
const GROUPS: [string, string][] = [["arabs", "var(--crime-1)"], ["jews", "var(--crime-2)"], ["other", "var(--crime-3)"]];

const perResidents = (v: number) => v.toFixed(1);

export default function SevereTab() {
  const [params, setParams] = useSearchParams();
  const { data, error, retry } = useCrime<Severe>("severe");
  if (error) return <Failed text={error} retry={retry} />;
  if (!data) return <p role="status">טוען…</p>;

  const rates = params.get("s_measure") === "rate";
  const format = rates ? perResidents : count;
  const per = rates ? " ל-100,000 תושבים" : "";
  // Nobody publishes how many residents are "other or unknown", so that group has no rate.
  const groups = rates ? GROUPS.filter(([g]) => g !== "other") : GROUPS;

  const row = (series: string, year: number, group = "all", weapon = "all") =>
    data.rows.find((x) => x.series === series && x.year === year && x.group === group && x.weapon === weapon);
  const at = (...a: Parameters<typeof row>): Figure | null => {
    const r = row(...a);
    const value = rates ? r?.rate : r?.value;
    return value == null ? null : { value, quality: "ok" };
  };
  const n = (...a: Parameters<typeof row>) => <Ltr>{count(row(...a)?.value ?? 0)}</Ltr>;
  const rate = (...a: Parameters<typeof row>) => <Ltr>{perResidents(row(...a)?.rate ?? 0)}</Ltr>;
  const byGroup = (series: string, years: number[]) => groups.map(([g, color]) => ({
    key: g, name: data.groups[g], color, points: years.map((y) => at(series, y, g)),
  }));
  const hospital = byGroup("hospital", HOSPITAL_YEARS);
  const total = (series: string, name: string, years: number[]) => ({ key: series, name, points: years.map((y) => at(series, y)) });
  const homicide = [
    { ...total("homicide_victims", "קורבנות", HOMICIDE_YEARS), color: "var(--crime-1)" },
    ...(rates ? [] : [{ ...total("homicide_events", "אירועים", HOMICIDE_YEARS), color: "var(--crime-2)" }]),
  ];
  const homicideTitle = rates ? "קורבנות רצח ל-100,000 תושבים" : "קורבנות ואירועי רצח";
  const weaponMax = Math.max(...data.rows.filter((r) => r.weapon !== "all" && !r.partial && r.group !== "all")
    .map((r) => (rates ? r.rate : r.value) ?? 0));

  return (
    <section aria-label="אלימות קשה" className="crime-survey">
      <style>{SURVEY_CSS}</style>
      <div className="card">
        <p className="crime-lead">
          ב-<Ltr>2024</Ltr> אושפזו או נפטרו בבתי חולים <strong>{n("hospital", 2024)}</strong> נפגעי אלימות, לעומת{" "}
          {n("hospital", 2015)} ב-<Ltr>2015</Ltr>. ב-<Ltr>2025</Ltr> נרצחו <strong>{n("homicide_victims", 2025)}</strong> בני אדם,
          לעומת {n("homicide_victims", 2021)} ב-<Ltr>2021</Ltr>.
        </p>
        <p>
          ביחס לגודל האוכלוסייה, ב-<Ltr>2024</Ltr> אושפזו או נפטרו בבתי חולים {rate("hospital", 2024, "arabs")} נפגעים לכל{" "}
          <Ltr>100,000</Ltr> ערבים ו-{rate("hospital", 2024, "jews")} לכל <Ltr>100,000</Ltr> יהודים. ב-<Ltr>2015</Ltr>{" "}
          השיעורים היו {rate("hospital", 2015, "arabs")} ו-{rate("hospital", 2015, "jews")}.
        </p>
        <p>שני המדדים אינם תלויים בהחלטה של הנפגע אם לדווח למשטרה. הם מכסים רק את הקצה החמור של האלימות.</p>
        <div className="crime-pick" style={{ marginBottom: 0 }}>
          <label>מה מודדים בגרפים ובטבלאות
            <select value={rates ? "rate" : "count"} onChange={(e) => {
              const v = e.target.value;
              setParams((p) => { if (v === "rate") p.set("s_measure", v); else p.delete("s_measure"); return p; }, { replace: true });
            }}>
              <option value="count">מספר האנשים</option>
              <option value="rate">ל-100,000 תושבים</option>
            </select>
          </label>
        </div>
        {rates && <Notes title="איך מחושב השיעור" items={data.rate_notes} />}
      </div>

      <div className="card">
        <h2>נפגעי אלימות בבתי חולים{per}, לפי קבוצת אוכלוסייה</h2>
        <LineChart lines={hospital} years={HOSPITAL_YEARS} format={format} title={`מאושפזים ונפטרים בבתי חולים עקב אלימות${per}`} />
        <details>
          <summary>הטבלה</summary>
          <YearTable lines={[...hospital, total("hospital", "סך הכול", HOSPITAL_YEARS)]} years={HOSPITAL_YEARS} format={format}
            caption={`מאושפזים ונפטרים בבתי חולים עקב אלימות${per}`} />
        </details>

        <h2 style={{ marginTop: "1.2rem" }}>ירי, דקירה ואלימות אחרת{per && `,${per}`}</h2>
        <p>
          אצל ערבים מספר נפגעי הירי עלה מ-{n("hospital", 2015, "arabs", "gun")} ב-<Ltr>2015</Ltr> ל-{n("hospital", 2024, "arabs", "gun")}{" "}
          ב-<Ltr>2024</Ltr>. אצל יהודים הוא כמעט לא השתנה. לשנים שביניהן המקור מציג קו בלי מספרים.
        </p>
        <div className="crime-two">
          {["arabs", "jews"].map((g) => (
            <div key={g}>
              {[2015, 2024].map((y) => (
                <div key={y}>
                  <h3>{data.groups[g]}, <Ltr>{y}</Ltr></h3>
                  <Bars max={weaponMax} format={format} bars={["gun", "knife", "other"].map((w) => ({
                    key: w, name: data.weapons[w], value: at("hospital", y, g, w)?.value ?? null, quality: "ok" as const,
                    color: GROUPS.find(([k]) => k === g)![1],
                  }))} />
                </div>
              ))}
            </div>
          ))}
        </div>
        <h3><Ltr>2025</Ltr>, נתונים חלקיים</h3>
        <p>
          ב-24 בתי חולים נרשמו {n("hospital", 2025)} נפגעים: {n("hospital", 2025, "all", "gun")} מירי,{" "}
          {n("hospital", 2025, "all", "knife")} מדקירה ו-{n("hospital", 2025, "all", "other")} מאלימות אחרת.
          {" "}{n("hospital", 2025, "arabs")} מהם ערבים ו-{n("hospital", 2025, "jews")} יהודים.
        </p>
        <Notes items={data.hospital_notes} />
      </div>

      <div className="card">
        <h2>קורבנות רצח{per}</h2>
        <LineChart lines={homicide} years={HOMICIDE_YEARS} format={format} title={homicideTitle} />
        <details>
          <summary>הטבלה, גם לפי קבוצת אוכלוסייה</summary>
          <YearTable years={HOMICIDE_YEARS} format={format} caption={homicideTitle} lines={[
            ...homicide,
            ...byGroup("homicide_victims", HOMICIDE_YEARS).map((l) => ({ ...l, name: `קורבנות: ${l.name}` })),
          ]} />
          <p className="text-muted text-sm">במסמך יש פירוט לפי קבוצת אוכלוסייה רק מ-2023.</p>
        </details>
        <h3>לפי קבוצת אוכלוסייה{per}, <Ltr>2025</Ltr></h3>
        <Bars format={format} bars={groups.map(([g, color]) => ({
          key: g, name: data.groups[g], value: at("homicide_victims", 2025, g)?.value ?? null, quality: "ok" as const, color,
        }))} />
        <Notes items={data.homicide_notes} />
      </div>

      <div className="card">
        <h2>מקור והורדה</h2>
        <ul style={{ paddingInlineStart: "1.25rem" }}>
          {data.sources.map((s) => <li key={s.url}><a href={s.url} target="_blank" rel="noreferrer">{s.title}</a></li>)}
        </ul>
        <p style={{ marginBottom: 0 }}><a href="/api/crime/severe/download.csv">הורדת הנתונים שבלשונית (CSV)</a></p>
      </div>
    </section>
  );
}

const Notes = ({ items, title = "חשוב לדעת" }: { items: string[]; title?: string }) => (
  <><h3>{title}</h3><ul style={{ paddingInlineStart: "1.25rem", margin: 0 }}>{items.map((t) => <li key={t}>{t}</li>)}</ul></>
);
