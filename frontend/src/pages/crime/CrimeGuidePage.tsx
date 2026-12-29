/**
 * פשיעה לעם, the documentation: what is counted, which places appear, what each
 * tab shows, every source behind it and what was done to the rows.
 *
 * The lists of files and the yearly figures are read from the API, so they are
 * the ones the page works with now; the text around them is by hand. When a
 * rule changes in app/services/crime, change it here as well.
 */
import { useEffect } from "react";
import { Link, useLocation } from "react-router-dom";
import { useDocumentTitle } from "../../hooks/useDocumentTitle";
import CrimeHead from "./CrimeHead";
import { Ltr, num, TABLE_CSS, useCrime, type PoliceOptions } from "./police";

interface Titled { title: string; url: string }
interface Topics { topics: { key: string; title: string; years: number[]; notes: string[]; sources: Titled[] }[] }

const PARTS: [string, string][] = [
  ["count", "מה נספר"], ["places", "אילו מקומות מופיעים"], ["offences", "קבוצות וסוגי עבירה"], ["tabs", "הלשוניות"],
  ["sources", "המקורות"], ["processing", "העיבוד"], ["hidden", "מה לא מוצג"], ["limits", "מגבלות"],
  ["download", "הורדה, SQL ו-API"],
];

const TABS: [string, string, React.ReactNode][] = [
  ["map", "מפה", <>תיקים לפי יישוב ומועצה אזורית, לפי אזור סטטיסטי או לפי אזור תחנה. <b>ציר זמן</b>: מחוון שעובר בין התקופות, עם הפעלה אוטומטית. <b>מה השתנה</b>: השינוי באחוזים בין שתי תקופות, במקום שיש בו לפחות 50 תיקים בכל אחת מהן. בתוך יישוב אחד התצוגה היא <b>לפני ואחרי</b>: שתי תקופות זו לצד זו, עם קו שגוררים. <b>טווח שנים</b>: מספר אחד לכמה שנים יחד. מפת היישובים לפי שנה מתחילה ב-2010. מפות של אזורים, תחנות, רבעונים וסוגי עבירה מתחילות ב-2021.</>],
  ["trend", "מגמה", <>המספרים לאורך זמן, לפי רבעון או שנה, למקום ולעבירה שנבחרו, ופירוט לפי עבירות. מ-2021.</>],
  ["compare", "השוואה", <>עד חמישה מקומות זה מול זה, או מקום אחד מול חציון של מקומות דומים בגודל ובאשכול חברתי-כלכלי. מ-2010, ולסוג עבירה מ-2021. הקו נקטע בין 2020 ל-2021, כי שם מתחלף המקור.</>],
  ["outcomes", "אחרי התיק", <>סגירת תיקים, גם כשיעור מתוך 100 תיקים, מעצרים, כתבי אישום, סמים וקריאות למוקד 100. כל נושא בא מתשובת חופש מידע אחרת, עם יחידת ספירה ושנים משלו, ולכן הנושאים אינם מוצגים יחד.</>],
  ["table", "טבלה", <>השורות של קובצי המשטרה כפי שפורסמו, עם סינון והורדה.</>],
  ["sources", "מקורות", <>רשימה של כל מקורות הפשיעה שנמצאו במידע לעם ובגרסאות לעם, גם כאלה שלא נכנסו למפות ולגרפים. הלשונית נפתחת על המקורות שבשימוש, ואפשר לעבור לכל הרשימה.</>],
];

export default function CrimeGuidePage() {
  useDocumentTitle("פשיעה לעם: תיעוד הנתונים, המקורות והעיבוד");
  const { hash } = useLocation();
  const police = useCrime<PoliceOptions>("police");
  const series = useCrime<{ files: Titled[] }>("series");
  const outcomes = useCrime<Topics>("outcomes/topics");
  const o = police.data;
  const types = o?.groups.reduce((n, g) => n + g.types.length, 0);

  useEffect(() => {
    if (hash) document.getElementById(hash.slice(1))?.scrollIntoView();
  }, [hash, police.loading, series.loading, outcomes.loading]);

  return (
    <div className="container crime-guide" dir="rtl">
      <style>{`${TABLE_CSS} .crime-guide > section { max-width: 75ch; margin-top: 2rem } .crime-guide h2 { font-size: 1.35rem }
        .crime-guide h3 { font-size: 1.05rem; margin: 1.2rem 0 0.3rem } .crime-guide section :is(ul, ol) { padding-inline-start: 1.3rem } .crime-guide li { margin-bottom: 0.4rem } .crime-guide :is(p, section li) a { text-decoration: underline } .crime-table th[scope="row"] { font-weight: 400 }`}</style>
      <CrimeHead active="guide" />
      <h1>תיעוד הנתונים</h1>
      <p style={{ maxWidth: "75ch" }}>
        העמוד מסביר מאיפה הנתונים, מה נעשה בהם ומה אי אפשר ללמוד מהם. רוב הנתונים הם קובצי תיקי החקירה שמשטרת ישראל מפרסמת
        ב-data.gov.il מ-2021. השנים 2010 עד 2020, וכל מה שקורה אחרי פתיחת התיק, מגיעים מתשובות לבקשות חופש מידע שפורסמו באתר מידע לעם.
      </p>
      <nav aria-label="תוכן העניינים">
        <ul style={{ display: "flex", flexWrap: "wrap", gap: "0.3rem 1.1rem", listStyle: "none", padding: 0 }}>
          {PARTS.map(([id, name]) => <li key={id}><a href={`#${id}`}>{name}</a></li>)}
        </ul>
      </nav>

      <section id="count">
        <h2>מה נספר</h2>
        <ul>
          <li><b>תיק חקירה שנפתח</b>, ולא עבירה, חשוד או הרשעה. עבירה שלא דווחה או שלא נפתח בה תיק אינה כאן.</li>
          <li><b>השנה והרבעון הם מועד העבירה.</b> כך כותבת המשטרה בתיאור הקבצים מ-2021. זה לא המועד שבו נפתח התיק, ולכן קפיצה ברבעון מסוים אינה אומרת שהמשטרה פעלה בו יותר. בתשובות חופש המידע ל-2010 עד 2020 לא בדקנו לפי איזה מועד נספרו התיקים.</li>
          <li>תיק עם כמה עבירות נספר פעם אחת בסך הכול, ופעם אחת בכל קבוצה ובכל סוג שיש בו. לכן הקבוצות אינן מסתכמות לסך הכול.</li>
          <li>התיק נרשם לפי מקום העבירה, ולא לפי מקום המגורים של המעורבים. במרכזי ערים, באזורי בילוי ובאזורי תעסוקה נרשמים גם תיקים של מי שאינם גרים שם.</li>
          <li><b>אלה נתוני אכיפה, לא מדד לפשיעה.</b> המספר תלוי גם בנכונות לדווח ובפעילות יזומה של המשטרה. <Link to="/projects/crime/enforcement">ההבדל בין פשיעה לאכיפה</Link></li>
        </ul>
      </section>

      <section id="places">
        <h2>אילו מקומות מופיעים</h2>
        <p>
          אין אצלנו סף של 2,000 תושבים. מי שקובע אילו יישובים מופיעים בשמם היא המשטרה, ולפי הקבצים הכלל קרוב למעמד מוניציפלי:
        </p>
        <ul>
          <li>בקבצים של 2021 עד 2025 מופיעים בשמם 254 מקומות. ב-214 מהם גרים תושבים: עיריות ומועצות מקומיות, ועוד 11 יישובים שבתוך מועצות אזוריות, כמו קיסריה ועתלית. השאר הם אזורי תעשייה, בתי חולים, נמל התעופה ומקומות דומים.</li>
          <li>תיק ביישוב אחר נרשם במועצה האזורית שלו, בלי שם היישוב. כך זה בכ-1,000 יישובים, וב-77 מהם גרים לפחות 2,000 תושבים. במפה כל יישובי המועצה מוצגים כשטח אחד, עם המספר של המועצה כולה.</li>
          <li>מועצה אזורית נספרת בלי היישובים שתשובות 2014 עד 2020 מפרטות בנפרד, כדי שהמספר יהיה בר-השוואה לאורך השנים.</li>
          <li>בחלק מהתיקים כתוב במקור &quot;מקום אחר&quot; או &quot;ישוב פלסטיני&quot;. הם נכללים בסך הארצי ואינם במפה.</li>
          <li>ב-2010 עד 2013 פורסמו מספרים כמעט לכל יישוב. הם זמינים בלשונית <Link to="/projects/crime?tab=compare">השוואה</Link>. במפה מוצגת גם לשנים האלה המועצה, כדי שהמעבר ל-2014 לא ייראה כמו קפיצה.</li>
          <li><b>אזור סטטיסטי</b> הוא חלוקה של הלמ&quot;ס לשכונות, לפי מפת 2011. בקבצים הוא קיים רק בחלק מהיישובים וחסר בכשליש מהתיקים. שם השכונה הוא השם שהמשטרה רושמת לאזור בקובץ.</li>
          <li><b>שטח מקווקו</b> במפה פירושו שלא פורסם נתון. זה לא אפס.</li>
        </ul>
      </section>

      <section id="offences">
        <h2>קבוצות וסוגי עבירה</h2>
        <p>
          המשטרה מסווגת כל עבירה בשתי רמות: קבוצה (כמו &quot;עבירות כלפי הרכוש&quot;) וסוג בתוכה.
          {o && <> אפשר לבחור כאן <Ltr>{o.groups.length}</Ltr> קבוצות ו-<Ltr>{num(types ?? 0)}</Ltr> סוגים.</>}{" "}
          <b>הסוג הוא הרמה המפורטת ביותר בקובצי התיקים.</b> סעיף החוק או שם העבירה המדויק אינם מופיעים בשורות של התיקים.
          המשטרה מפרסמת בנפרד רשימה של שמות העבירות בכל סוג, בלי מספרים.
        </p>
        <ul>
          <li>סוגים קיימים מ-2021. תשובות חופש המידע לשנים קודמות מפרטות קבוצות בלבד.</li>
          <li>לפי אזור סטטיסטי מוצגים הסך וארבע קבוצות: סדר ציבורי, גוף, רכוש ומרמה.</li>
          <li>עבירות מין מוצגות לפי שנה, ולא לפי רבעון או אזור סטטיסטי.</li>
        </ul>
        <h3 id="murder">למה אין סוגים בקבוצה &quot;עבירות נגד אדם&quot;</h3>
        <p>
          בקבוצה הזאת נמצא סוג העבירה &quot;רצח&quot;, ולגביו המקורות הרשמיים אינם מתיישבים. ל-2024 יש בקובצי המשטרה 458 תיקים שבהם מופיע סעיף של רצח,
          ובתשובת חופש מידע לאותה שנה יש 263. ברבים מ-458 התיקים מופיעות גם עבירות ביטחון, ולכן ייתכן שנספר בהם דבר אחר. עד שההבדל יוסבר איננו מציגים מספר
          שייקרא כמספר מקרי הרצח. הסך של הקבוצה מוצג, והשורות עצמן נמצאות בלשונית טבלה.
        </p>
      </section>

      <section id="tabs">
        <h2>הלשוניות</h2>
        {TABS.map(([key, name, text]) => (
          <div key={key}>
            <h3><Link to={`/projects/crime?tab=${key}`}>{name}</Link></h3>
            <p style={{ marginTop: 0 }}>{text}</p>
          </div>
        ))}
        <p>כשנבחר מקום, המפה, המגמה והטבלה נפתחות בכרטיס קצר: המספר בשנה האחרונה, השיעור מול מקומות דומים והשינוי מול הארץ. לכל יישוב ומועצה יש גם עמוד קבוע, שהקישור אליו נמצא בכרטיס.</p>
        <p>הבחירות נשמרות בכתובת העמוד, ולכן אפשר להעתיק אותה ולשלוח תצוגה מסוימת.</p>
      </section>

      <section id="sources">
        <h2>המקורות</h2>
        <h3>קובצי תיקי החקירה, 2021 ואילך</h3>
        <p style={{ marginTop: 0 }}>משטרת ישראל, data.gov.il, קובץ לכל שנה. גרסאות לעם שומר כל מהדורה שלהם. משמשים את המפה, המגמה, הטבלה וההשוואה.</p>
        {police.error && <p role="alert">{police.error}</p>}
        {o && (
          <div className="scroll-region" tabIndex={0} role="region" aria-label="קובצי המשטרה לפי שנה" style={{ overflowX: "auto" }}>
            <table className="crime-table">
              <thead><tr><th scope="col">שנה</th><th scope="col">רבעונים</th><th scope="col">שורות</th><th scope="col">תיקים</th><th scope="col">בלי שם יישוב</th><th scope="col">בלי אזור סטטיסטי</th><th scope="col">מהדורה</th></tr></thead>
              <tbody>{o.years.map((y) => (
                <tr key={y.year}>
                  <th scope="row">{y.dataset_id ? <Link to={`/versions/${y.dataset_id}`}><Ltr>{y.year}</Ltr></Link> : <Ltr>{y.year}</Ltr>}</th>
                  <td>{y.quarters}</td><td>{num(y.rows)}</td><td>{num(y.cases)}</td>
                  <td>{num(y.cases_without_settlement)}</td><td>{num(y.cases_without_area)}</td>
                  <td>{y.edition ? <Ltr>{y.edition.split("-").reverse().join(".")}</Ltr> : "—"}</td>
                </tr>
              ))}</tbody>
            </table>
          </div>
        )}
        <h3>תיקים לפי יישוב, 2010 עד 2020</h3>
        <p style={{ marginTop: 0 }}>תשובות של המשטרה לבקשות חופש מידע, מאתר מידע לעם. משמשות את ההשוואה ואת מפת היישובים לפי שנה. קבצים שמסומנים &quot;בקרה בלבד&quot; שימשו לבדיקה ולא נוספו למספרים.</p>
        <Files files={series.data?.files} error={series.error} />
        <h3>מה קורה אחרי התיק</h3>
        <p style={{ marginTop: 0 }}>תשובות נוספות לבקשות חופש מידע, מאתר מידע לעם. לכל נושא הערות משלו, שמופיעות גם בלשונית.</p>
        {outcomes.error && <p role="alert">{outcomes.error}</p>}
        {outcomes.data?.topics.map((t) => (
          <details key={t.key}>
            <summary style={{ cursor: "pointer", padding: "0.3rem 0" }}>{t.title}, <Ltr>{t.years[0]}</Ltr> עד <Ltr>{t.years[t.years.length - 1]}</Ltr></summary>
            <Files files={t.sources} />
            <ul className="text-sm">{t.notes.map((n) => <li key={n}>{n}</li>)}</ul>
          </details>
        ))}
        <h3>גבולות ואוכלוסייה</h3>
        <ul>
          <li>גבולות האזורים הסטטיסטיים והיישובים: הלמ&quot;ס, חלוקת 2011. גבול יישוב הוא איחוד האזורים שלו.</li>
          <li>אזורי התחנות: שכבת תחנות המשטרה ב-GovMap.</li>
          <li>אוכלוסייה לפי יישוב ושנה, 2011 עד 2024, ואשכול חברתי-כלכלי 2021: הלמ&quot;ס.</li>
          <li>אוכלוסייה לפי אזור סטטיסטי: הלמ&quot;ס, 2022, השנה האחרונה שפורסמה בחלוקת 2011.</li>
        </ul>
        <h3>מקורות שלא נכנסו לגרפים</h3>
        <p style={{ marginTop: 0 }}>
          בשני האתרים יש עוד מאות קבצים, של המשטרה, הפרקליטות, שירות בתי הסוהר, רשויות מקומיות ואחרים. כולם רשומים, עם קישור, בלשונית <Link to="/projects/crime?tab=sources">מקורות</Link>.
          מסמכי PDF ו-Word רשומים שם ולא נקראו. את רוב השדות ברשימה, כמו יחידת הספירה והרמה הגאוגרפית, קבע כלל אוטומטי, ובכל שורה כתוב אם היא נבדקה ידנית.
        </p>
      </section>

      <section id="processing">
        <h2>העיבוד</h2>
        <ol>
          <li><b>קליטה.</b> המערכת בודקת כמה פעמים ביום אם נשמרה מהדורה חדשה של קובצי המשטרה, ובונה את הנתונים מחדש כשיש שינוי.</li>
          <li><b>שחזור שורות.</b> בקבצים של 2021 ו-2022 יש מירכאות שלא נסגרו, ובגללן מאות אלפי שורות נבלעות בתוך תאים בודדים. שחזרנו אותן, ורק כשכל שורה שנוצרת מתאימה למבנה הקובץ.</li>
          <li><b>קודים.</b> אותו קוד נכתב בכמה צורות, כמו <Ltr>00005000</Ltr> ו-<Ltr>5000</Ltr>. איחדנו אותן. שם של קבוצה או סוג הוא השם בקובץ החדש ביותר.</li>
          <li><b>ספירה.</b> לכל מקום, תקופה ועבירה נספרים תיקים שונים לפי מזהה התיק בתוך השנה, ולא שורות.</li>
          <li><b>שיוך למקום.</b> לפי סמל היישוב שבקובץ. כשאין יישוב, לפי שם המועצה האזורית. לא ניחשנו מיקום לתיק שאין לו.</li>
          <li><b>2010 עד 2020.</b> שמות היישובים בתשובות הותאמו לסמלי הלמ&quot;ס. 2020 היא סכום של שלוש תשובות שמכסות יחד את השנה. ל-2010 עד 2013 המספר של מועצה הוא סכום של יישוביה.</li>
          <li><b>שיעור ל-1,000 תושבים.</b> מספר התיקים חלקי האוכלוסייה באותה שנה. 2010 לפי 2011, ומ-2025 לפי 2024. באזור סטטיסטי תמיד לפי 2022. אין שיעור לשנה חלקית, לרבעון, לתחנה או למקום שיש בו פחות מ-1,000 תושבים. שיעור נמוך מ-10 מוצג עם שתי ספרות אחרי הנקודה.</li>
          <li><b>צבעי המפה.</b> חמש דרגות שבכל אחת מספר דומה של ערכים. בציר הזמן ובתצוגת לפני ואחרי הדרגות מחושבות מכל התקופות יחד, ולכן אותו צבע מציין אותו טווח בכל תקופה.</li>
        </ol>
      </section>

      <section id="hidden">
        <h2>מה לא מוצג</h2>
        <ul>
          <li>1 עד 4 תיקים מוצגים כ&quot;פחות מ-5&quot;, ובלי שיעור. זה כלל שלנו, מחמיר מהמקור, כדי שלא יהיה אפשר לזהות אנשים. הוא אינו חל על השורות המקוריות בטבלה ובהורדה שלה.</li>
          <li>אין דירוג של יישובים או שכונות. אפשר למיין לפי שינוי רק תחנות משטרה.</li>
          <li>פילוחים לפי דת או מוצא שהופיעו בתשובות על מעצרים לא הוכנסו.</li>
        </ul>
      </section>

      <section id="limits">
        <h2>מגבלות</h2>
        <ul>
          <li><b>שני מקורות.</b> עד 2020 המספרים מתשובות חופש מידע, ומ-2021 מהקבצים. בינואר עד מרץ 2021, שנמצאים בשניהם, יש 72,321 תיקים בתשובות ו-71,949 בקבצים. ההפרש הארצי קטן, אבל ביישוב מסוים הוא יכול להיות גדול יותר.</li>
          <li><b>2026.</b> השנה חלקית: יש בה רק הרבעונים שהמשטרה כבר פרסמה. לכן היא מופיעה במספר התיקים ולא בשיעור לתושבים.</li>
          <li><b>שנה אחרונה.</b> שנה שלא פורסמו כל הרבעונים שלה מסומנת כחלקית, ואין להשוות אותה לשנה מלאה.</li>
          <li><b>מהדורות מתעדכנות.</b> תיק יכול להתווסף או לשנות סיווג במהדורה מאוחרת, ולכן מספרים יכולים להשתנות מעט.</li>
          <li><b>שינוי במספרים אינו הסבר.</b> שינוי יכול לנבוע מפשיעה, מדיווח, מאכיפה, מרישום או ממעבר תושבים, כמו ביישובים שפונו.</li>
          <li><b>תחנות.</b> אזורי התחנות במפה הם הגבולות העדכניים, גם כשמוצגות שנים קודמות.</li>
        </ul>
      </section>

      <section id="download">
        <h2>הורדה, SQL ו-API</h2>
        <ul>
          <li>בכל לשונית יש הורדה של הנתונים שמוצגים בה. במפה אפשר להוריד את כל התקופות יחד.</li>
          <li>הטבלאות <Ltr><code>over_crime_stat_area</code></Ltr> ו-<Ltr><code>over_crime_station</code></Ltr> זמינות ב<Link to="/data">קונסולת ה-SQL</Link>, עם הגבולות.</li>
          <li>
            הנתונים זמינים גם כ-JSON, לדוגמה:{" "}
            <a href="/api/crime/map/timeline?level=settlement&grain=year"><Ltr>/api/crime/map/timeline</Ltr></a>,{" "}
            <a href="/api/crime/trend?settlement=5000"><Ltr>/api/crime/trend?settlement=5000</Ltr></a>,{" "}
            <a href="/api/crime/compare?places=5000,4000"><Ltr>/api/crime/compare?places=5000,4000</Ltr></a>.
          </li>
          <li>מצאתם טעות? <Link to="/feedback">כתבו לנו</Link>.</li>
        </ul>
      </section>
    </div>
  );
}

function Files({ files, error }: { files?: Titled[]; error?: string | null }) {
  if (error) return <p role="alert">{error}</p>;
  if (!files) return <p role="status">טוען…</p>;
  return <ul>{files.map((f) => <li key={f.url}><a href={f.url} target="_blank" rel="noopener noreferrer">{f.title}</a></li>)}</ul>;
}
