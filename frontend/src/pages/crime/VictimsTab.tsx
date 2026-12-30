/**
 * נפגעי עבירה: the CBS crime victimization survey. Crime as people report it to
 * an interviewer, whether or not they went to the police.
 *
 * State lives in the query string under "v_" names. Persons and households are
 * never drawn on one chart, and only three household offences are set beside
 * the police's cases: in the others the units are too far apart.
 */
import { Link, useSearchParams } from "react-router-dom";
import { Failed, Ltr, useCrime } from "./police";
import { Bars, LineChart, SURVEY_CSS, Value, YearTable, count, percent, type Figure, type Quality } from "./SurveyCharts";

type Row = [year: number, table: string, offence: string, group: string, measure: string, value: number | null, quality: Quality];
interface Victims {
  rows: Row[]; offences: Record<string, string>; person: string[]; household: string[]; notes: string[];
  sources: { title: string; url: string; year?: number; sample?: number; response?: number | null }[];
}
interface Beside {
  rows: { year: number; offence: string; cases: number; hurt: number | null; hurt_quality: Quality; reported: number | null; reported_quality: Quality }[];
  source: string;
}

const YEARS = Array.from({ length: 12 }, (_, i) => 2014 + i);
const DETAILED = [2025, 2024, 2023, 2022, 2021, 2020];
const COLORS = ["var(--crime-1)", "var(--crime-2)", "var(--crime-3)", "var(--crime-5)"];
const WHO: [string, [string, string][]][] = [
  ["גיל", [["20-24", "20–24"], ["25-34", "25–34"], ["35-44", "35–44"], ["45-54", "45–54"], ["55-64", "55–64"], ["65+", "65 ומעלה"]]],
  ["מין", [["women", "נשים"], ["men", "גברים"]]],
  ["קבוצת אוכלוסייה", [["jews", "יהודים ואחרים"], ["arabs", "ערבים"]]],
];
const REASONS: [string, string][] = [
  ["reason_unable", "המשטרה לא יכולה לטפל במקרים כאלה"], ["reason_unwilling", "המשטרה לא רוצה לטפל במקרים כאלה"],
  ["reason_trivial", "מקרה קל ערך"], ["reason_elsewhere", "פנו לגורם אחר"], ["reason_other", "סיבה אחרת"],
];

export default function VictimsTab() {
  const { data, error, retry } = useCrime<Victims>("victims");
  if (error) return <Failed text={error} retry={retry} />;
  if (!data) return <p role="status">טוען…</p>;
  return <Survey data={data} />;
}

function Survey({ data }: { data: Victims }) {
  const [params, setParams] = useSearchParams();
  const all = new Map<string, Figure>(data.rows.map((r) => [r.slice(0, 5).join("|"), { value: r[5], quality: r[6] }]));
  const at = (year: number, table: string, offence: string, group: string, measure: string): Figure =>
    all.get([year, table, offence, group, measure].join("|")) ?? { value: null, quality: "hidden" };
  const pick = (name: string, options: string[]) => {
    const v = params.get(`v_${name}`) ?? "";
    return options.includes(v) ? v : options[0];
  };
  const set = (name: string, value: string) => setParams((p) => { p.set(`v_${name}`, value); return p; }, { replace: true });

  const unit = pick("unit", ["person", "household"]);
  const measure = pick("measure", ["percent", "reported_percent"]);
  const year = Number(pick("year", DETAILED.map(String)));
  const who = pick("who", ["any", ...data.person]);
  const why = pick("why", ["theft", ...data.person, ...data.household]);
  const short = (o: string) => data.offences[o];
  const last = YEARS[YEARS.length - 1];
  const told = (o: string) => at(last, "8.2", o, "all", "reported_percent");

  const offences = unit === "person" ? data.person : data.household;
  const lines = offences.map((o, i) => ({
    key: o, name: short(o), color: COLORS[i], points: YEARS.map((y) => at(y, "8.2", o, "all", measure)),
  }));
  const trendTitle = measure === "percent"
    ? unit === "person" ? "כמה מבני 20 ומעלה נפגעו בשנה" : "כמה ממשקי הבית נפגעו בשנה"
    : "כמה מהנפגעים דיווחו למשטרה";
  const places = data.rows.filter((r) => r[0] === year && r[1] === "4.1.2");
  const safe = (kind: string) => places.filter((r) => r[3].startsWith(`${kind}:`))
    .map((r) => ({ key: r[3], name: r[3].slice(kind.length + 1), value: r[5], quality: r[6] }))
    .sort((a, b) => (b.value ?? -1) - (a.value ?? -1));
  const country = (y: number) => at(y, "4.1.2", "safe_dark", "country:סך הכל", "percent");
  const whoMax = Math.max(...WHO.flatMap(([, groups]) => groups.map(([g]) => at(year, tableOf(g), who, g, "percent").value ?? 0)));

  return (
    <section aria-label="נפגעי עבירה" className="crime-survey">
      <style>{SURVEY_CSS}</style>
      <div className="card">
        <p className="crime-lead">
          <strong><Value f={at(last, "1.1", "any", "all", "percent")} format={percent} /></strong> מבני 20 ומעלה סיפרו בסקר{" "}
          <Ltr>{last}</Ltr> שנפגעו מעבירה בשנה שלפני הריאיון. ב-<Ltr>2023</Ltr>, השנה הגבוהה מאז <Ltr>2014</Ltr>, השיעור
          היה <Value f={at(2023, "1.1", "any", "all", "percent")} format={percent} />, וב-<Ltr>2020</Ltr>, הנמוכה,{" "}
          <Value f={at(2020, "1.1", "any", "all", "percent")} format={percent} />.
        </p>
        <p style={{ marginBottom: 0 }}>
          הסיכום כולל גנבה, אלימות או איום, הטרדה מינית, עבירות מין ועבירות מקוונות.{" "}
          <b>מספר בסוגריים, נקודה חלולה או עמודה חלולה</b>: אומדן שהלמ&quot;ס מסמנת במהימנות נמוכה. &quot;לא פורסם&quot;: אומדן חלש מכדי לפרסם.
        </p>
      </div>

      <div className="card">
        <h2>{trendTitle}</h2>
        <div className="crime-pick">
          <label>מי נפגע
            <select value={unit} onChange={(e) => set("unit", e.target.value)}>
              <option value="person">אנשים: גנבה, אלימות, הטרדה, מקוונת</option>
              <option value="household">משקי בית: דירה ומכונית</option>
            </select>
          </label>
          <label>מה מוצג
            <select value={measure} onChange={(e) => set("measure", e.target.value)}>
              <option value="percent">שיעור הנפגעים</option>
              <option value="reported_percent">שיעור המדווחים למשטרה, מהנפגעים</option>
            </select>
          </label>
        </div>
        <LineChart lines={lines} years={YEARS} format={percent} title={trendTitle} />
        <p className="text-muted text-sm">
          הבדל קטן בין שתי שנים יכול לנבוע מהמדגם בלבד. {measure === "reported_percent" && "הדיווח הוא על הפגיעה האחרונה. "}
          {unit === "household" && "עבירות נגד מכונית: מתוך משקי הבית שיש להם מכונית."}
        </p>
        <details><summary>הטבלה</summary><YearTable lines={lines} years={YEARS} format={percent} caption={trendTitle} /></details>
      </div>

      <div className="card">
        <h2>לפי גיל, מין וקבוצת אוכלוסייה</h2>
        <div className="crime-pick">
          <label>עבירה
            <select value={who} onChange={(e) => set("who", e.target.value)}>
              {["any", ...data.person].map((o) => <option key={o} value={o}>{short(o)}</option>)}
            </select>
          </label>
          <YearPick year={year} set={set} />
        </div>
        <p>שיעור הנפגעים מתוך כל קבוצה. בכל הקבוצות העמודות באותו קנה מידה.</p>
        <div className="crime-two">
          {WHO.map(([name, groups]) => (
            <div key={name}>
              <h3>{name}</h3>
              <Bars max={whoMax || 1} format={percent} bars={groups.map(([g, label]) => ({
                key: g, name: g === "jews" && year === 2020 ? "יהודים" : label, ...at(year, tableOf(g), who, g, "percent"),
              }))} />
            </div>
          ))}
        </div>
      </div>

      <div className="card">
        <h2>בין פשיעה לאכיפה</h2>
        <p>
          הסקר סופר נפגעים. נתוני המשטרה סופרים תיקים שנפתחו, ורוב הפגיעות לא מדווחות למשטרה. בסקר <Ltr>{last}</Ltr> דיווחו
          למשטרה <Value f={told("theft")} format={percent} /> מנפגעי הגנבה, <Value f={told("violence")} format={percent} /> מנפגעי
          האלימות או האיום ו-<Value f={told("cyber")} format={percent} /> מנפגעי העבירות המקוונות. בגנבת מכונית
          דיווחו <Value f={told("car_theft")} format={percent} />.
        </p>
        <ul style={{ paddingInlineStart: "1.25rem" }}>
          <li><b>יותר תיקים אינם בהכרח יותר פשיעה.</b> מספר התיקים עולה גם כשיותר נפגעים מדווחים, או כשהמשטרה יוזמת יותר אכיפה.</li>
          <li><b>עבירות בלי נפגע שמתלונן</b>, כמו סמים, אינן בסקר. מספר התיקים בהן תלוי בעיקר בפעילות המשטרה.</li>
          <li><b>הסקר נעצר בדיווח.</b> הוא לא שואל אם נתפס חשוד או הוגש כתב אישום. נתוני המשטרה על מה שקרה אחר כך
            נמצאים בלשונית <Link to="/projects/crime?tab=outcomes">אחרי התיק</Link>.</li>
        </ul>
        <p style={{ marginBottom: 0 }}><Link to="/projects/crime/enforcement">פשיעה או אכיפה: ההסבר המלא</Link></p>
      </div>

      <div className="card">
        <h2>דיווח למשטרה</h2>
        <div className="crime-pick"><YearPick year={year} set={set} /></div>
        <div className="crime-two">
          <div>
            <h3>כמה מהנפגעים דיווחו</h3>
            <Bars max={100} format={percent} bars={[...data.person, ...data.household].map((o) => ({
              key: o, name: short(o), ...at(year, "8.2", o, "all", "reported_percent"),
            }))} />
          </div>
          <div>
            <h3>הסיבה העיקרית לא לדווח</h3>
            <div className="crime-pick" style={{ marginTop: 0 }}>
              <label>עבירה
                <select value={why} onChange={(e) => set("why", e.target.value)}>
                  {[...data.person, ...data.household].map((o) => <option key={o} value={o}>{short(o)}</option>)}
                </select>
              </label>
            </div>
            <Bars max={100} format={percent} bars={REASONS.map(([m, name]) => ({
              key: m, name, ...at(year, data.person.includes(why) ? "1.5" : "2.3", why, "all", m),
            }))} />
            <p className="text-muted text-sm">מתוך הנפגעים שלא דיווחו.</p>
          </div>
          <div>
            <h3>מרוצים מטיפול המשטרה</h3>
            <Bars max={100} format={percent} bars={[...data.person, ...data.household].map((o) => ({
              key: o, name: short(o), ...at(year, data.person.includes(o) ? "1.5" : "2.3", o, "all", "satisfied"),
            }))} />
            <p className="text-muted text-sm">מתוך הנפגעים שדיווחו.</p>
          </div>
        </div>
      </div>

      <BesidePolice offences={data.offences} />

      <div className="card">
        <h2>תחושת ביטחון בחשכה</h2>
        <div className="crime-pick"><YearPick year={year} set={set} /></div>
        <p>
          השיעור שענו שהם מרגישים בטוחים במידה רבה או רבה מאוד ללכת לבד באזור מגוריהם בשעות החשכה.
          בכל הארץ: <strong><Value f={country(year)} format={percent} /></strong> ב-<Ltr>{year}</Ltr>
          {year !== 2020 && <>, לעומת <Value f={country(2020)} format={percent} /> ב-<Ltr>2020</Ltr></>}. זו תחושה, ולא מדד לכמות העבירות.
        </p>
        <div className="crime-two">
          <div><h3>מחוז</h3><Bars max={100} format={percent} bars={safe("district")} /></div>
          <div><h3>ערים שבהן 100,000 תושבים ויותר</h3><Bars max={100} format={percent} bars={safe("city")} /></div>
        </div>
        <p className="text-muted text-sm">הבדל של כמה נקודות אחוז בין ערים יכול לנבוע מהמדגם. מי שענו &quot;לא רלוונטי&quot; אינם נכללים בחישוב.</p>
      </div>

      <div className="card">
        <h2>הערות לנתונים</h2>
        <ul style={{ paddingInlineStart: "1.25rem", margin: 0 }}>{data.notes.map((n) => <li key={n}>{n}</li>)}</ul>
        <h3>מקור והורדה</h3>
        <ul style={{ paddingInlineStart: "1.25rem" }}>
          {data.sources.slice(0, 1).map((s) => <li key={s.url}><a href={s.url} target="_blank" rel="noreferrer">{s.title}</a></li>)}
        </ul>
        <details>
          <summary>דוחות הסקר לפי שנה</summary>
          <ul style={{ paddingInlineStart: "1.25rem" }}>
            {data.sources.slice(1).map((s) => (
              <li key={s.url}><a href={s.url} target="_blank" rel="noreferrer">{s.title}</a>: <Ltr>{count(s.sample ?? 0)}</Ltr> איש במדגם
                {s.response ? <>, <Ltr>{s.response}%</Ltr> השיבו</> : ""}</li>
            ))}
          </ul>
        </details>
        <p style={{ marginBottom: 0 }}><a href="/api/crime/victims/download.csv">הורדת כל הנתונים שבלשונית, עם סימון המהימנות (CSV)</a></p>
      </div>
    </section>
  );
}

const tableOf = (group: string) => (group === "jews" || group === "arabs" ? "1.1" : "1.3");

function YearPick({ year, set }: { year: number; set: (name: string, value: string) => void }) {
  return (
    <label>שנת הסקר
      <select value={year} onChange={(e) => set("year", e.target.value)}>
        {DETAILED.map((y) => <option key={y}>{y}</option>)}
      </select>
    </label>
  );
}

/** Three household offences, from the harm to the case that was opened. */
function BesidePolice({ offences }: { offences: Record<string, string> }) {
  const { data, error, retry } = useCrime<Beside>("victims/police");
  const last = data ? Math.max(...data.rows.map((r) => r.year)) : 0;
  const names = [...new Set(data?.rows.map((r) => r.offence))];
  return (
    <div className="card">
      <h2>הסקר מול תיקי המשטרה</h2>
      <p>
        כמה משקי בית נפגעו לפי הסקר, כמה מהם אמרו שדיווחו, וכמה תיקים פתחה המשטרה על עבירות מאותם חודשים.
        ההשוואה מראה סדר גודל בלבד: משק בית שנפגע פעמיים נספר פעם אחת בסקר, ויכולים להיות לו שני תיקים.
      </p>
      {error && <Failed text={error} retry={retry} />}
      {!error && !data && <p role="status">טוען את נתוני המשטרה…</p>}
      {data && data.rows.length > 0 && (
        <>
          <h3>סקר <Ltr>{last}</Ltr></h3>
          <div className="crime-two">
            {names.map((o) => {
              const r = data.rows.find((x) => x.offence === o && x.year === last)!;
              return (
                <div key={o}>
                  <h3>{offences[o]}</h3>
                  <Bars format={count} bars={[
                    { key: "hurt", name: "משקי בית שנפגעו", value: r.hurt, quality: r.hurt_quality, color: "var(--crime-1)" },
                    { key: "told", name: "מהם אמרו שדיווחו", value: r.reported, quality: r.reported_quality, color: "var(--crime-3)" },
                    { key: "cases", name: "תיקים במשטרה", value: r.cases, quality: "ok", color: "var(--crime-2)" },
                  ]} />
                </div>
              );
            })}
          </div>
          <ul className="text-sm">
            <li>בכל עבירה העמודות בקנה מידה משלה.</li>
            <li><b>גנבה מהדירה:</b> השאלה בסקר רחבה מסוג העבירה במשטרה, וכוללת גם רכוש שנגנב מחוץ לדירה. מהמשטרה נלקחו רק תיקי התפרצות לדירה, ולכן חלק מהפער נובע מההגדרה.</li>
            <li><b>חלקי רכב וחפצים:</b> אלה תיקי גניבה מתוך רכב וגניבת חלקי רכב.</li>
            <li>המשטרה סופרת גם רכבים של עסקים, והסקר לא.</li>
            <li>אין כאן אלימות, הטרדה ועבירות מקוונות: הסקר סופר בהן אנשים והמשטרה תיקים, וההגדרות שונות מדי.</li>
            <li>כל רבעון של המשטרה נכלל לפי חלק הריאיונות שהשאלה בהם נגעה אליו. נתוני הסוגים במשטרה מתחילים ב-2021, ולכן ההשוואה מתחילה בסקר 2023.</li>
          </ul>
          <details>
            <summary>הטבלה לכל השנים</summary>
            <div className="scroll-region" tabIndex={0} role="region" aria-label="הסקר מול תיקי המשטרה" style={{ overflowX: "auto" }}>
              <table className="crime-table">
                <thead><tr><th scope="col">עבירה</th><th scope="col">סקר</th><th scope="col">משקי בית שנפגעו</th><th scope="col">אמרו שדיווחו</th><th scope="col">תיקים במשטרה</th></tr></thead>
                <tbody>{data.rows.map((r) => (
                  <tr key={r.offence + r.year}>
                    <th scope="row">{offences[r.offence]}</th><td><Ltr>{r.year}</Ltr></td>
                    <td><Value f={{ value: r.hurt, quality: r.hurt_quality }} format={count} /></td>
                    <td><Value f={{ value: r.reported, quality: r.reported_quality }} format={count} /></td>
                    <td><Ltr>{count(r.cases)}</Ltr></td>
                  </tr>
                ))}</tbody>
              </table>
            </div>
          </details>
        </>
      )}
    </div>
  );
}
