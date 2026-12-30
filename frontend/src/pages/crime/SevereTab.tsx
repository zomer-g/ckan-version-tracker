/**
 * אלימות קשה: people admitted to hospital after violence, and homicide victims.
 * Neither depends on a victim's decision to go to the police. The two are
 * different counts and never share a chart.
 */
import { Failed, Ltr, useCrime } from "./police";
import { Bars, LineChart, SURVEY_CSS, YearTable, count, type Figure } from "./SurveyCharts";

interface Row { year: number; series: string; group: string; weapon: string; value: number; partial: boolean }
interface Severe {
  rows: Row[]; groups: Record<string, string>; weapons: Record<string, string>;
  hospital_notes: string[]; homicide_notes: string[]; sources: { title: string; url: string }[];
}

const HOSPITAL_YEARS = Array.from({ length: 10 }, (_, i) => 2015 + i);
const HOMICIDE_YEARS = [2021, 2022, 2023, 2024, 2025];
const GROUPS: [string, string][] = [["arabs", "var(--crime-1)"], ["jews", "var(--crime-2)"], ["other", "var(--crime-3)"]];

export default function SevereTab() {
  const { data, error, retry } = useCrime<Severe>("severe");
  if (error) return <Failed text={error} retry={retry} />;
  if (!data) return <p role="status">טוען…</p>;

  const at = (series: string, year: number, group = "all", weapon = "all"): Figure | null => {
    const r = data.rows.find((x) => x.series === series && x.year === year && x.group === group && x.weapon === weapon);
    return r ? { value: r.value, quality: "ok" } : null;
  };
  const n = (...a: Parameters<typeof at>) => <Ltr>{count(at(...a)?.value ?? 0)}</Ltr>;
  const byGroup = (series: string, years: number[]) => GROUPS.map(([g, color]) => ({
    key: g, name: data.groups[g], color, points: years.map((y) => at(series, y, g)),
  }));
  const hospital = byGroup("hospital", HOSPITAL_YEARS);
  const total = (series: string, name: string, years: number[]) => ({ key: series, name, points: years.map((y) => at(series, y)) });
  const homicide = [
    { ...total("homicide_victims", "קורבנות", HOMICIDE_YEARS), color: "var(--crime-1)" },
    { ...total("homicide_events", "אירועים", HOMICIDE_YEARS), color: "var(--crime-2)" },
  ];
  const weaponMax = Math.max(...data.rows.filter((r) => r.weapon !== "all" && !r.partial && r.group !== "all").map((r) => r.value));

  return (
    <section aria-label="אלימות קשה" className="crime-survey">
      <style>{SURVEY_CSS}</style>
      <div className="card">
        <p className="crime-lead">
          ב-<Ltr>2024</Ltr> אושפזו או נפטרו בבתי חולים <strong>{n("hospital", 2024)}</strong> נפגעי אלימות, לעומת{" "}
          {n("hospital", 2015)} ב-<Ltr>2015</Ltr>. ב-<Ltr>2025</Ltr> נרצחו <strong>{n("homicide_victims", 2025)}</strong> בני אדם,
          לעומת {n("homicide_victims", 2021)} ב-<Ltr>2021</Ltr>.
        </p>
        <p style={{ marginBottom: 0 }}>שני המדדים אינם תלויים בהחלטה של הנפגע אם לדווח למשטרה. הם מכסים רק את הקצה החמור של האלימות.</p>
      </div>

      <div className="card">
        <h2>נפגעי אלימות בבתי חולים, לפי קבוצת אוכלוסייה</h2>
        <LineChart lines={hospital} years={HOSPITAL_YEARS} format={count} title="מאושפזים ונפטרים בבתי חולים עקב אלימות" />
        <details>
          <summary>הטבלה</summary>
          <YearTable lines={[...hospital, total("hospital", "סך הכול", HOSPITAL_YEARS)]} years={HOSPITAL_YEARS} format={count}
            caption="מאושפזים ונפטרים בבתי חולים עקב אלימות" />
        </details>

        <h2 style={{ marginTop: "1.2rem" }}>ירי, דקירה ואלימות אחרת</h2>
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
                  <Bars max={weaponMax} format={count} bars={["gun", "knife", "other"].map((w) => ({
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
        <h2>קורבנות רצח</h2>
        <LineChart lines={homicide} years={HOMICIDE_YEARS} format={count} title="קורבנות ואירועי רצח" />
        <details>
          <summary>הטבלה, גם לפי קבוצת אוכלוסייה</summary>
          <YearTable years={HOMICIDE_YEARS} format={count} caption="קורבנות ואירועי רצח" lines={[
            homicide[0], homicide[1],
            ...byGroup("homicide_victims", HOMICIDE_YEARS).map((l) => ({ ...l, name: `קורבנות: ${l.name}` })),
          ]} />
          <p className="text-muted text-sm">במסמך יש פירוט לפי קבוצת אוכלוסייה רק מ-2023.</p>
        </details>
        <h3>לפי קבוצת אוכלוסייה, <Ltr>2025</Ltr></h3>
        <Bars format={count} bars={GROUPS.map(([g, color]) => ({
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

const Notes = ({ items }: { items: string[] }) => (
  <><h3>חשוב לדעת</h3><ul style={{ paddingInlineStart: "1.25rem", margin: 0 }}>{items.map((t) => <li key={t}>{t}</li>)}</ul></>
);
