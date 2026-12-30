/**
 * Crime or enforcement: why the police figures are a record of what the police
 * did, and not a measure of crime. Our own figures are read from the API; the
 * outside ones are by hand, each with its source beside it.
 */
import { useEffect } from "react";
import { Link, useLocation } from "react-router-dom";
import { useDocumentTitle } from "../../hooks/useDocumentTitle";
import CrimeHead from "./CrimeHead";
import { Failed, Ltr, num, TABLE_CSS, useCrime } from "./police";
import { Bars, type TrendAnswer } from "./TrendTab";

interface Outcome { points: { period: string; count: number | null }[] }

const KNESSET = "https://fs.knesset.gov.il/globaldocs/MMM/a194dc90-2b7e-ef11-8160-005056aac6c3/2_a194dc90-2b7e-ef11-8160-005056aac6c3_11_20715.pdf";
const CBS_ONLINE = "https://www.cbs.gov.il/he/mediarelease/DocLib/2024/062/18_24_062b.pdf";
const FOI_CANNABIS = "https://www.gov.il/BlobFolder/dynamiccollectorresultitem/police_606/he/info%2026-23.pdf";
/** Offence types in the police files. */
const USE = 608, TRADE = 609;

const Out = ({ to, children }: { to: string; children: React.ReactNode }) => (
  <a href={to} target="_blank" rel="noopener noreferrer">{children}</a>
);

export default function CrimeEnforcementPage() {
  useDocumentTitle("פשיעה או אכיפה: מה נתוני המשטרה מודדים");
  const quarters = useCrime<TrendAnswer>(`trend?type=${USE}&grain=quarter`);
  const use = useCrime<TrendAnswer>(`trend?type=${USE}&grain=year`);
  const trade = useCrime<TrendAnswer>(`trend?type=${TRADE}&grain=year`);
  const all = useCrime<Outcome>("outcomes/series?topic=closure&measure=opened");
  const found = useCrime<Outcome>("outcomes/series?topic=exposure&measure=opened");

  // The table comes after the page: a link to a section waits for it.
  const { hash } = useLocation();
  const ready = !all.loading && !found.loading && !quarters.loading;
  useEffect(() => {
    if (hash) document.getElementById(hash.slice(1))?.scrollIntoView();
  }, [hash, ready]);

  const q = (y: number, n: number) => quarters.data?.data.find((d) => d.year === y && d.quarter === n)?.count;
  const [before, after] = [q(2022, 1), q(2022, 2)];
  const share = all.data && found.data ? found.data.points.map((p) => {
    const total = all.data!.points.find((x) => x.period === p.period)?.count;
    return { year: p.period, found: p.count, total, pct: total && p.count ? Math.round((100 * p.count) / total) : null };
  }) : null;

  return (
    <div className="container crime-enf" dir="rtl">
      <style>{`${TABLE_CSS} .crime-enf > :is(section, p) { max-width: 75ch } .crime-enf > section { margin-top: 2rem } .crime-enf :is(p, li) a { text-decoration: underline } .crime-table th[scope="row"] { font-weight: 400 } .crime-enf h2 { font-size: 1.35rem }
        .crime-enf h3 { font-size: 1.05rem; margin: 1.2rem 0 0.3rem } .crime-enf li { margin-bottom: 0.4rem } .crime-enf p { margin-bottom: 0.8rem } .crime-enf .scroll-region { margin-bottom: 0.8rem } .crime-enf section :is(ul, ol) { padding-inline-start: 1.3rem }`}</style>
      <CrimeHead active="enforcement" />
      <h1>פשיעה או אכיפה: מה הנתונים מודדים</h1>
      <p style={{ fontSize: "1.1rem" }}>
        <strong>רוב הנתונים בפרויקט הזה הם נתוני אכיפה.</strong> הם סופרים תיקי חקירה שהמשטרה פתחה, ולכן משקפים את פעילות המשטרה.
        הם לא מודדים כמה עבירות בוצעו. את זה קשה מאוד למדוד.
      </p>
      <p>
        בין עבירה שבוצעה לבין תיק שמופיע כאן יש שני פערים עיקריים: עבירות שאיש לא דיווח עליהן, ועבירות שמתגלות רק כשהמשטרה מחפשת אותן.
        בגללם מספר התיקים יכול לרדת גם כשהפשיעה לא ירדה, ולעלות גם כשהיא לא עלתה.
      </p>

      <section id="reporting">
        <h2>פער ראשון: תת-דיווח</h2>
        <p>
          ברוב העבירות שיש בהן נפגע, התיק נפתח כי מישהו פנה למשטרה. מי שלא פנה אינו בנתונים.
        </p>
        <p>
          בשנת 2023 דיווחו למשטרה כ-26% מנפגעי העבירה, השיעור הנמוך ביותר בעשור שהסתיים באותה שנה. כך לפי סקר הביטחון האישי של הלמ&quot;ס,
          כפי שמצוטט ב<Out to={KNESSET}>מסמך של מרכז המחקר והמידע של הכנסת</Out> (עמ&#39; 1).
        </p>
        <p>
          הנכונות לדווח תלויה גם באמון במשטרה. אם האמון יורד, פחות אנשים מדווחים על עבירות שנפגעו מהן, נפתחים פחות תיקים, והפשיעה כביכול יורדת.
        </p>
        <p>
          דוגמה מעבירות מקוונות, לפי <Out to={CBS_ONLINE}>סקר הלמ&quot;ס לשנת 2022</Out> (עמ&#39; 5): 93.2% מהנפגעים לא דיווחו למשטרה.
          מבין מי שלא דיווחו, 18.5% הסבירו שהמשטרה אינה יכולה לטפל במקרים כאלה, ו-10.4% שהיא אינה רוצה.
        </p>
      </section>

      <section id="exposure">
        <h2>פער שני: עבירות חשיפה</h2>
        <p>
          יש עבירות שבדרך כלל אין מי שיתלונן עליהן. המשטרה מחפשת אותן, יוזמת את ההליך ויוצרת את התיק. אלה נקראות <b>עבירות חשיפה</b>, וסמים הם הדוגמה הקלאסית.
          אם המשטרה משקיעה בהן פחות שוטרים וזמן, מספר התיקים יורד. אם היא יוצאת למבצע, הוא עולה. בשני המקרים ייתכן שמספר העבירות עצמו לא השתנה.
        </p>
        <h3>כמה מהתיקים הם עבירות חשיפה</h3>
        <p style={{ marginTop: 0 }}>
          בתשובת המשטרה לבקשת חופש מידע, לשנים 2013 עד 2018, כחמישית מהתיקים היו עבירות חשיפה. סך התיקים ירד בשנים האלה, ותיקי החשיפה לא ירדו איתו.
        </p>
        {(all.error || found.error) && <Failed text={(all.error || found.error)!} retry={all.error ? all.retry : found.retry} />}
        {share && (
          <div className="scroll-region" tabIndex={0} role="region" aria-label="עבירות חשיפה מתוך כלל התיקים" style={{ overflowX: "auto" }}>
            <table className="crime-table">
              <thead><tr><th scope="col">שנה</th><th scope="col">כלל התיקים</th><th scope="col">עבירות חשיפה</th><th scope="col">חלקן</th></tr></thead>
              <tbody>{share.map((r) => (
                <tr key={r.year}><th scope="row"><Ltr>{r.year}</Ltr></th><td>{r.total != null ? num(r.total) : "—"}</td><td>{r.found != null ? num(r.found) : "—"}</td><td>{r.pct != null ? <Ltr>{r.pct}%</Ltr> : "—"}</td></tr>
              ))}</tbody>
            </table>
          </div>
        )}
        <p className="text-muted text-sm">הקובץ עצמו אינו מגדיר מהי עבירת חשיפה. ההגדרה מתיאור הקבצים במידע לעם. <Link to="/projects/crime?tab=outcomes&o_topic=exposure">הנתונים והקבצים בלשונית אחרי התיק</Link></p>

        <h3>הדוגמה: תיקי שימוש בסמים</h3>
        {quarters.error ? <Failed text={quarters.error} retry={quarters.retry} /> : quarters.data && (
          <div className="card" style={{ padding: "0.9rem" }}>
            <strong>תיקים בסוג &quot;שימוש בסמים מסוכנים&quot;, לפי הרבעון שבו התרחשה העבירה</strong>
            <Bars data={quarters.data.data} />
          </div>
        )}
        <p>
          {before != null && after != null && <>על עבירות מהרבעון הראשון של 2022 יש <Ltr>{num(before)}</Ltr> תיקים, ועל עבירות מהרבעון השני <Ltr>{num(after)}</Ltr>. </>}
          ב-1 באפריל 2022, בדיוק בין שני הרבעונים, <Out to={FOI_CANNABIS}>נכנסו לתוקף תקנות</Out> שקבעו קנס מינהלי על החזקת קנאביס ושימוש בו לצריכה עצמית.
          הירידה התלכדה עם שינוי באופן האכיפה. מי שרואה רק את הגרף יכול לחשוב בטעות שהשימוש בסמים צנח.
        </p>
        {use.data && trade.data && (
          <>
            <p>באותן שנים לא הייתה ירידה כזאת בתיקי סחר בסמים:</p>
            <div className="scroll-region" tabIndex={0} role="region" aria-label="תיקי שימוש וסחר בסמים לפי שנה" style={{ overflowX: "auto" }}>
              <table className="crime-table">
                <thead><tr><th scope="col">שנה</th><th scope="col">שימוש</th><th scope="col">סחר, יבוא ויצוא</th></tr></thead>
                <tbody>{use.data.data.map((d) => (
                  <tr key={d.year}><th scope="row"><Ltr>{d.year}</Ltr>{d.partial && " (חלקית)"}</th><td><Ltr>{d.label}</Ltr></td><td><Ltr>{trade.data!.data.find((t) => t.year === d.year)?.label ?? "—"}</Ltr></td></tr>
                ))}</tbody>
              </table>
            </div>
          </>
        )}
        <p>גם תיקי הסחר הם במידה רבה תוצאה של פעילות יזומה. לכן גם מהם אי אפשר ללמוד כמה סחר יש.</p>
      </section>

      <section id="reading">
        <h2>איך לקרוא את המספרים</h2>
        <ul>
          <li><b>אפשר לומר:</b> &quot;יש פחות תיקים על עבירות מהתקופה הזאת&quot;. <b>אי אפשר לומר רק לפי הנתונים:</b> &quot;יש פחות פשיעה&quot;.</li>
          <li><b>מספר נמוך ביישוב</b> יכול להעיד על מעט עבירות, על מעט דיווחים או על מעט אכיפה. גם <Out to={KNESSET}>מרכז המחקר של הכנסת</Out> כותב שהנתונים אינם מאפשרים להבחין ביניהם (עמ&#39; 12).</li>
          <li><b>לפני שמסבירים שינוי</b>, כדאי לבדוק אם מדובר בעבירה שמדווחים עליה או בעבירת חשיפה, ואם השתנו החוק, הנוהל או סדר העדיפויות של המשטרה.</li>
          <li><b>יש הבדל בין סוגי עבירות.</b> ככל שרוב הנפגעים מדווחים, מספר התיקים קרוב יותר למספר העבירות. בעבירות שכמעט אין עליהן דיווח, הוא רחוק ממנו מאוד.</li>
        </ul>
        <h3>ומה כן מודד פשיעה?</h3>
        <p style={{ marginTop: 0 }}>
          סקרים ששואלים אנשים אם נפגעו מעבירה, גם אם לא דיווחו עליה, כמו סקר הביטחון האישי של הלמ&quot;ס. גם להם יש מגבלות: הם נשענים על מדגם ועל זיכרון,
          ואינם מכסים עבירות שאין בהן נפגע שאפשר לשאול. הסקר מוצג
          בלשונית <Link to="/projects/crime?tab=victims">נפגעי עבירה</Link>, גם מול תיקי המשטרה על אותם חודשים.
        </p>
        <p>
          אלימות קשה אפשר למדוד גם בלי דיווח של הנפגע: לפי מי שאושפזו ולפי מי שנרצחו. המספרים בלשונית <Link to="/projects/crime?tab=severe">אלימות קשה</Link>.
        </p>
        <p><Link to="/projects/crime/guide">תיעוד הנתונים: המקורות, העיבוד והמגבלות</Link></p>
      </section>
    </div>
  );
}
